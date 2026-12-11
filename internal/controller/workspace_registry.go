/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/registry"
)

const (
	robotSlotA       = "a"
	robotSlotB       = "b"
	harborKindProj   = "project"
	harborResRepo    = "repository"
	harborActionPull = "pull"
	harborActionPush = "push"

	registryPhaseReady        = "Ready"
	registryPhaseConflict     = "Conflict"
	registryPhaseError        = "Error"
	registryPhaseDisabled     = "Disabled"
	reasonReservedProjectName = "ReservedProjectName"

	registrySAFieldOwner = client.FieldOwner("workspace-controller-registry-sa")

	// registryConflictRetry re-checks a conflicting or misnamed project so an
	// admin fix in Harbor (or a freed name) is picked up without a spec edit.
	registryConflictRetry = 5 * time.Minute

	defaultServiceAccount = "default"
)

var reservedHarborProjects = map[string]struct{}{
	"library":             {},
	defaultServiceAccount: {},
	"kube-system":         {},
	"kube-public":         {},
	"kube-node-lease":     {},
}

func (r *WorkspaceReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

func (r *WorkspaceReconciler) getRegistryOIDCGroup(wsName string) (string, bool) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if r.registryOIDCGroup == nil {
		return "", false
	}
	v, ok := r.registryOIDCGroup[wsName]
	return v, ok
}

func (r *WorkspaceReconciler) setRegistryOIDCGroup(wsName, group string) {
	r.stateMu.Lock()
	if r.registryOIDCGroup == nil {
		r.registryOIDCGroup = map[string]string{}
	}
	r.registryOIDCGroup[wsName] = group
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) clearRegistryOIDCGroup(wsName string) {
	r.stateMu.Lock()
	delete(r.registryOIDCGroup, wsName)
	r.stateMu.Unlock()
}

// reconcileRegistry provisions the workspace's Harbor project, dual-slot
// pull/push robot Secrets, and non-sensitive connection details in
// ws.Status.Registry. Pull credentials are written to the business namespace
// and attached to the default ServiceAccount; push credentials are written
// directly to <ns>-build so business-namespace members cannot read them.
func (r *WorkspaceReconciler) reconcileRegistry(
	ctx context.Context, ws *v1.Workspace, ns string,
) (time.Duration, error) {
	return r.reconcileRegistryWithConfig(ctx, ws, ws, nil, ns)
}

func (r *WorkspaceReconciler) reconcileRegistryWithConfig(
	ctx context.Context, ws, orig *v1.Workspace, platformCfg *platform.Config, ns string,
) (time.Duration, error) {
	if isNilRegistryProvider(r.Harbor) {
		return 0, nil
	}
	prevConflict := ws.Status.Registry != nil && ws.Status.Registry.Phase == registryPhaseConflict
	if ws.Spec.Registry != nil && ws.Spec.Registry.Enabled != nil && !*ws.Spec.Registry.Enabled {
		if err := r.revokeRegistryCredentials(ctx, ws, ns, true); err != nil {
			setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "RevokeFailed", err.Error())
			return 0, fmt.Errorf("revoke registry credentials: %w", err)
		}
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseDisabled,
			Message: "registry integration disabled via spec.registry.enabled",
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionTrue, "Disabled", ws.Status.Registry.Message)
		return 0, nil
	}

	cfg := r.Harbor.Config()
	projectName := resolveHarborProjectName(r.Harbor, ws, ns)
	var extraReserved []string
	if platformCfg != nil {
		extraReserved = platformCfg.Registry.ReservedProjects
	}
	if reason, msg := validateHarborProjectName(projectName, cfg.PublicProject, extraReserved...); reason != "" {
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseConflict,
			Project: projectName,
			Message: msg,
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, reason, msg)
		if !prevConflict {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonRegistryConflict, "ProvisionRegistry",
				"Registry project %q rejected: %s", projectName, msg)
		}
		return registryConflictRetry, nil
	}

	quotaBytes := cfg.StorageQuotaBytes
	if ws.Spec.Registry != nil && ws.Spec.Registry.StorageQuota != nil {
		quotaBytes = ws.Spec.Registry.StorageQuota.Value()
	}
	robotBase := harborRobotBaseName(projectName, cfg.ClusterName)
	oidcGroup := ""
	if ws.Spec.Registry != nil {
		oidcGroup = strings.TrimSpace(ws.Spec.Registry.OIDCAdminGroup)
	}

	projectSynced := isWorkspaceRegistryProjectSynced(r.Harbor, ws, orig, projectName, quotaBytes)
	proj, retryAfter, err := r.ensureWorkspaceHarborProject(ctx, ws, orig, ns, projectName, robotBase, quotaBytes, projectSynced, prevConflict)
	if err != nil || retryAfter > 0 {
		return retryAfter, err
	}
	if err := r.syncWorkspaceHarborOIDCGroup(ctx, ws, proj, oidcGroup, projectSynced); err != nil {
		return 0, err
	}

	bns := naming.BuildNamespace(ns)
	if err := r.ensureBuildNamespace(ctx, ws, platformCfg, bns); err != nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "BuildNamespaceFailed", err.Error())
		return 0, fmt.Errorf("ensure build namespace %s: %w", bns, err)
	}

	pullPerms := harborPullPermissions(proj.Name, cfg.PublicProject)
	pullRequeue, err := r.reconcileRobotSecret(ctx, ws, ns, naming.RegistryPullSecretName, robotBase+"-pull", pullPerms)
	if err != nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "PullSecretFailed", err.Error())
		return 0, fmt.Errorf("reconcile pull robot secret: %w", err)
	}

	saRequeue, err := ensureDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, naming.RegistryPullSecretName)
	if err != nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "ServiceAccountPatchFailed", err.Error())
		return 0, fmt.Errorf("patch default serviceaccount imagePullSecrets: %w", err)
	}

	pushPerms := harborPushPermissions(proj.Name)
	pushRequeue, err := r.reconcileRobotSecret(ctx, ws, bns, naming.RegistryPushSecretName, robotBase+"-push", pushPerms)
	if err != nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "PushSecretFailed", err.Error())
		return 0, fmt.Errorf("reconcile push robot secret: %w", err)
	}

	qCopy := quotaBytes
	ws.Status.Registry = &v1.WorkspaceRegistryStatus{
		Phase:             registryPhaseReady,
		Project:           proj.Name,
		ProjectID:         proj.ProjectID,
		OCIPrefix:         r.Harbor.OCIPrefix(proj.Name),
		PublicOCIPrefix:   r.Harbor.PublicOCIPrefix(),
		ConsoleURL:        r.Harbor.ConsoleURL(proj.ProjectID),
		APIURL:            r.Harbor.ProjectAPIURL(proj.Name),
		PullSecret:        naming.RegistryPullSecretName,
		PushSecret:        naming.RegistryPushSecretName,
		StorageQuotaBytes: &qCopy,
	}
	setCondition(ws, v1.ConditionRegistry, metav1.ConditionTrue, "Provisioned",
		fmt.Sprintf("harbor project %s is ready", proj.Name))

	return minPositiveDuration(pullRequeue, saRequeue, pushRequeue), nil
}

func isWorkspaceRegistryProjectSynced(
	hc registry.Provider, ws, orig *v1.Workspace, projectName string, quotaBytes int64,
) bool {
	return orig != nil &&
		orig.Status.ObservedGeneration == ws.Generation &&
		orig.Status.Registry != nil &&
		orig.Status.Registry.Phase == registryPhaseReady &&
		orig.Status.Registry.Project == projectName &&
		orig.Status.Registry.ProjectID > 0 &&
		orig.Status.Registry.StorageQuotaBytes != nil && *orig.Status.Registry.StorageQuotaBytes == quotaBytes &&
		orig.Status.Registry.OCIPrefix == hc.OCIPrefix(projectName) &&
		orig.Status.Registry.PublicOCIPrefix == hc.PublicOCIPrefix() &&
		orig.Status.Registry.ConsoleURL == hc.ConsoleURL(orig.Status.Registry.ProjectID) &&
		orig.Status.Registry.APIURL == hc.ProjectAPIURL(projectName)
}

func (r *WorkspaceReconciler) ensureWorkspaceHarborProject(
	ctx context.Context,
	ws, orig *v1.Workspace,
	ns, projectName, robotBase string,
	quotaBytes int64,
	projectSynced, prevConflict bool,
) (*registry.ProjectInfo, time.Duration, error) {
	if projectSynced {
		return &registry.ProjectInfo{
			Name:      orig.Status.Registry.Project,
			ProjectID: orig.Status.Registry.ProjectID,
		}, 0, nil
	}
	allowAdopt := ws.Spec.Registry != nil && ws.Spec.Registry.AllowAdopt
	owner := workspaceRegistryOwner(r.Harbor.Config().ClusterName, ws)
	var knownID int64
	if ws.Status.Registry != nil && ws.Status.Registry.Project == projectName {
		knownID = ws.Status.Registry.ProjectID
	}
	claim, err := r.holdsRobotFor(ctx, ws, ns, projectName, robotBase)
	if err != nil {
		return nil, 0, err
	}

	proj, err := r.Harbor.EnsureProject(ctx, registry.EnsureProjectRequest{
		Name:              projectName,
		StorageQuotaBytes: quotaBytes,
		Owner:             owner,
		AllowAdopt:        allowAdopt,
		KnownProjectID:    knownID,
		ClaimUnlabeled:    claim,
	})
	if err != nil {
		if errors.Is(err, registry.ErrProjectConflict) {
			ws.Status.Registry = &v1.WorkspaceRegistryStatus{
				Phase:   registryPhaseConflict,
				Project: projectName,
				Message: err.Error(),
			}
			setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, reasonRegistryConflict, err.Error())
			if !prevConflict {
				recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonRegistryConflict, "ProvisionRegistry",
					"Registry project %q conflict: %s", projectName, err.Error())
			}
			return nil, registryConflictRetry, nil
		}
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseError,
			Project: projectName,
			Message: err.Error(),
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "RegistryError", err.Error())
		return nil, 0, fmt.Errorf("ensure harbor project %s: %w", projectName, err)
	}
	return proj, 0, nil
}

func (r *WorkspaceReconciler) syncWorkspaceHarborOIDCGroup(
	ctx context.Context, ws *v1.Workspace, proj *registry.ProjectInfo, oidcGroup string, projectSynced bool,
) error {
	if oidcGroup == "" {
		r.setRegistryOIDCGroup(ws.Name, "")
		return nil
	}
	prevGroup, recorded := r.getRegistryOIDCGroup(ws.Name)
	if !projectSynced || (recorded && prevGroup != oidcGroup) {
		if err := r.Harbor.EnsureOIDCGroupMember(ctx, proj.Name, oidcGroup); err != nil {
			ws.Status.Registry = &v1.WorkspaceRegistryStatus{
				Phase:     registryPhaseError,
				Project:   proj.Name,
				ProjectID: proj.ProjectID,
				Message:   err.Error(),
			}
			setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "OIDCGroupBindFailed", err.Error())
			return fmt.Errorf("bind harbor oidc admin group: %w", err)
		}
	}
	r.setRegistryOIDCGroup(ws.Name, oidcGroup)
	return nil
}

// finalizeRegistryWithOptions revokes Harbor robot accounts created for this workspace and,
// when spec.registry.deletionPolicy is Delete, removes the Harbor project if
// this workspace owns it and it is empty. A non-empty project is retained so
// workspace deletion never blocks on (or silently destroys) stored images.
func (r *WorkspaceReconciler) finalizeRegistryWithOptions(ctx context.Context, ws *v1.Workspace, ns string, deleteSecrets bool) error {
	if isNilRegistryProvider(r.Harbor) {
		return nil
	}
	log := logf.FromContext(ctx)
	if err := r.revokeRegistryCredentials(ctx, ws, ns, deleteSecrets); err != nil {
		return err
	}
	if ws.Spec.Registry == nil || ws.Spec.Registry.DeletionPolicy != v1.DeletionDelete ||
		ws.Status.Registry == nil || ws.Status.Registry.Project == "" {
		return nil
	}
	project := ws.Status.Registry.Project
	owner, found, err := r.Harbor.ProjectOwner(ctx, project)
	if err != nil {
		return fmt.Errorf("check harbor project %s owner: %w", project, err)
	}
	if !found {
		return nil
	}
	if want := workspaceRegistryOwner(r.Harbor.Config().ClusterName, ws); owner != want {
		log.Info("Retaining Harbor project not owned by this workspace",
			"workspace", ws.Name, "project", project, "owner", owner)
		return nil
	}
	if err := r.Harbor.DeleteProject(ctx, project); err != nil {
		if errors.Is(err, registry.ErrProjectNotEmpty) {
			log.Info("Retaining non-empty Harbor project", "workspace", ws.Name, "project", project)
			return nil
		}
		return fmt.Errorf("delete harbor project %s: %w", project, err)
	}
	log.Info("Deleted Harbor project on workspace deletion", "workspace", ws.Name, "project", project)
	return nil
}

// revokeRegistryCredentials deletes the Harbor robots recorded on the managed
// pull/push Secrets. With deleteSecrets it also removes the Secrets and the
// default ServiceAccount reference (registry disabled on a live workspace);
// on finalization the namespaces are torn down separately.
func (r *WorkspaceReconciler) revokeRegistryCredentials(
	ctx context.Context, ws *v1.Workspace, ns string, deleteSecrets bool,
) error {
	r.clearRegistryOIDCGroup(ws.Name)
	bns := naming.BuildNamespace(ns)
	requiredLabels := workspaceLabels(ws)
	for _, target := range []types.NamespacedName{
		{Namespace: ns, Name: naming.RegistryPullSecretName},
		{Namespace: bns, Name: naming.RegistryPushSecretName},
	} {
		if err := revokeHarborRobotSecret(ctx, r.Client, r.apiReader(), r.Harbor, ws.Name, target, requiredLabels, deleteSecrets); err != nil {
			return err
		}
	}
	if deleteSecrets {
		return removeDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, naming.RegistryPullSecretName)
	}
	return nil
}

// holdsRobotFor reports whether the workspace's managed pull Secret already
// carries a robot for project (current or pre-ownership-label naming), which
// proves an earlier reconcile provisioned that project for this workspace.
func (r *WorkspaceReconciler) holdsRobotFor(ctx context.Context, ws *v1.Workspace, ns, project, robotBase string) (bool, error) {
	sec := &corev1.Secret{}
	err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.RegistryPullSecretName}, sec)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !registrySecretOwned(sec, workspaceLabels(ws)) {
		return false, nil
	}
	name := sec.Annotations[naming.AnnotationRobotName]
	slot := sec.Annotations[naming.AnnotationRobotSlot]
	if name == "" || slot == "" {
		return false, nil
	}
	for _, base := range []string{robotBase, project} {
		if strings.HasSuffix(name, "$"+base+"-pull-"+slot) {
			return true, nil
		}
	}
	return false, nil
}

func resolveHarborProjectName(hc registry.Provider, ws *v1.Workspace, ns string) string {
	if ws.Spec.Registry != nil && strings.TrimSpace(ws.Spec.Registry.Project) != "" {
		return strings.ToLower(strings.TrimSpace(ws.Spec.Registry.Project))
	}
	return hc.ProjectName(ns)
}

func validateHarborProjectName(projectName, publicProject string, extraReserved ...string) (reason, msg string) {
	if len(projectName) < 2 {
		return "InvalidProjectName", fmt.Sprintf("harbor project name %q must be at least 2 characters", projectName)
	}
	if _, reserved := reservedHarborProjects[projectName]; reserved {
		return reasonReservedProjectName, fmt.Sprintf("harbor project name %q is reserved by the platform", projectName)
	}
	for _, raw := range extraReserved {
		if reserved := strings.TrimSpace(raw); reserved != "" && strings.EqualFold(projectName, reserved) {
			return reasonReservedProjectName, fmt.Sprintf("harbor project name %q is reserved by the platform", projectName)
		}
	}
	if publicProject != "" && strings.EqualFold(projectName, publicProject) {
		return reasonReservedProjectName, fmt.Sprintf("harbor project name %q conflicts with platform public project", projectName)
	}
	return "", ""
}

func workspaceRegistryOwner(clusterName string, ws *v1.Workspace) string {
	id := string(ws.UID)
	if id == "" {
		id = ws.Name
	}
	return formatRegistryOwner(clusterName, id)
}

func harborRobotBaseName(projectName, clusterName string) string {
	slug := naming.SanitizeName(strings.TrimSpace(clusterName))
	if slug == "" {
		return projectName
	}
	return projectName + "-" + slug
}

func buildNamespaceLabels(ws *v1.Workspace) map[string]string {
	return map[string]string{
		naming.LabelManagedBy:                naming.ManagedBy,
		naming.LabelBuildFor:                 ws.Name,
		"pod-security.kubernetes.io/enforce": platform.PodSecurityBaseline,
		"pod-security.kubernetes.io/audit":   platform.PodSecurityBaseline,
		"pod-security.kubernetes.io/warn":    platform.PodSecurityBaseline,
	}
}

func (r *WorkspaceReconciler) ensureBuildNamespace(
	ctx context.Context, ws *v1.Workspace, platformCfg *platform.Config, bns string,
) error {
	cur := &corev1.Namespace{}
	err := r.Get(ctx, types.NamespacedName{Name: bns}, cur)
	if err == nil {
		if owner := cur.Labels[naming.LabelBuildFor]; owner != "" && owner != ws.Name {
			return &namespaceConflictError{ns: bns}
		}
		if wsOwner := cur.Labels[naming.LabelWorkspace]; wsOwner != "" {
			if wsOwner != ws.Name {
				return &namespaceConflictError{ns: bns}
			}
			// Remove stale workspace.scclabs.dev/name from pre-hardening build namespaces
			// so <ns>-build is never misclassified as a primary tenant Workspace namespace.
			if patchErr := patchNamespaceLabel(ctx, r.Client, cur, naming.LabelWorkspace, ""); patchErr != nil {
				return patchErr
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	if _, err := applyIfChanged(ctx, r.Client, &corev1.Namespace{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: kindNamespace},
		ObjectMeta: metav1.ObjectMeta{Name: bns, Labels: buildNamespaceLabels(ws)},
	}); err != nil {
		return fmt.Errorf("apply build Namespace: %w", err)
	}
	if err := r.ensureDefaultServiceAccount(ctx, bns); err != nil {
		return fmt.Errorf("ensure build default ServiceAccount: %w", err)
	}
	if _, err := applyIfChanged(ctx, r.Client, buildBuildNamespaceNetworkPolicy(platformCfg, bns, ws.Name)); err != nil {
		return fmt.Errorf("apply build NetworkPolicy: %w", err)
	}
	return nil
}

func (r *WorkspaceReconciler) reconcileRobotSecret(
	ctx context.Context,
	ws *v1.Workspace,
	ns, secretName, robotPrefix string,
	perms []registry.Permission,
) (time.Duration, error) {
	return reconcileHarborRobotSecret(
		ctx, r.Client, r.apiReader(), r.Harbor, r.now(), ws.Name, ns, secretName, robotPrefix, workspaceLabels(ws), perms,
	)
}

func parsePendingRetirement(ann map[string]string) (int64, time.Time) {
	if len(ann) == 0 {
		return 0, time.Time{}
	}
	id, err := strconv.ParseInt(ann[naming.AnnotationRobotPrevID], 10, 64)
	if err != nil || id <= 0 {
		return 0, time.Time{}
	}
	t, err := time.Parse(time.RFC3339, ann[naming.AnnotationRobotPrevRetireAt])
	if err != nil {
		return id, time.Time{}
	}
	return id, t
}

func minPositiveDuration(ds ...time.Duration) time.Duration {
	var best time.Duration
	for _, d := range ds {
		if d <= 0 {
			continue
		}
		if best == 0 || d < best {
			best = d
		}
	}
	return best
}
