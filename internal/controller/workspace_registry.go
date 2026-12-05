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
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	robotSlotA       = "a"
	robotSlotB       = "b"
	harborKindProj   = "project"
	harborResRepo    = "repository"
	harborActionPull = "pull"
	harborActionPush = "push"

	registryPhaseReady    = "Ready"
	registryPhaseConflict = "Conflict"
	registryPhaseError    = "Error"
	registryPhaseDisabled = "Disabled"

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
	"kubeport-system":     {},
}

func (r *WorkspaceReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

// reconcileRegistry provisions the workspace's Harbor project, dual-slot
// pull/push robot Secrets, and non-sensitive connection details in
// ws.Status.Registry. Pull credentials are written to the business namespace
// and attached to the default ServiceAccount; push credentials are written
// directly to <ns>-build so business-namespace members cannot read them.
func (r *WorkspaceReconciler) reconcileRegistry(
	ctx context.Context, ws *v1.Workspace, ns string,
) (time.Duration, error) {
	if r.Harbor == nil {
		return 0, nil
	}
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
	if reason, msg := validateHarborProjectName(projectName, cfg.PublicProject); reason != "" {
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseConflict,
			Project: projectName,
			Message: msg,
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, reason, msg)
		return registryConflictRetry, nil
	}

	quotaBytes := cfg.StorageQuotaBytes
	if ws.Spec.Registry != nil && ws.Spec.Registry.StorageQuota != nil {
		quotaBytes = ws.Spec.Registry.StorageQuota.Value()
	}
	allowAdopt := ws.Spec.Registry != nil && ws.Spec.Registry.AllowAdopt
	owner := workspaceRegistryOwner(cfg.ClusterName, ws)
	robotBase := harborRobotBaseName(projectName, cfg.ClusterName)
	var knownID int64
	if ws.Status.Registry != nil && ws.Status.Registry.Project == projectName {
		knownID = ws.Status.Registry.ProjectID
	}
	claim, err := r.holdsRobotFor(ctx, ns, projectName, robotBase)
	if err != nil {
		return 0, err
	}

	proj, err := r.Harbor.EnsureProject(ctx, harbor.EnsureProjectRequest{
		Name:              projectName,
		StorageQuotaBytes: quotaBytes,
		Owner:             owner,
		AllowAdopt:        allowAdopt,
		KnownProjectID:    knownID,
		ClaimUnlabeled:    claim,
	})
	if err != nil {
		if errors.Is(err, harbor.ErrProjectConflict) {
			ws.Status.Registry = &v1.WorkspaceRegistryStatus{
				Phase:   registryPhaseConflict,
				Project: projectName,
				Message: err.Error(),
			}
			setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "RegistryConflict", err.Error())
			return registryConflictRetry, nil
		}
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseError,
			Project: projectName,
			Message: err.Error(),
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "RegistryError", err.Error())
		return 0, fmt.Errorf("ensure harbor project %s: %w", projectName, err)
	}

	if ws.Spec.Registry != nil && strings.TrimSpace(ws.Spec.Registry.OIDCAdminGroup) != "" {
		if err := r.Harbor.EnsureOIDCGroupMember(ctx, proj.Name, ws.Spec.Registry.OIDCAdminGroup); err != nil {
			ws.Status.Registry = &v1.WorkspaceRegistryStatus{
				Phase:     registryPhaseError,
				Project:   proj.Name,
				ProjectID: proj.ProjectID,
				Message:   err.Error(),
			}
			setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "OIDCGroupBindFailed", err.Error())
			return 0, fmt.Errorf("bind harbor oidc admin group: %w", err)
		}
	}

	bns := naming.BuildNamespace(ns)
	if err := r.ensureBuildNamespace(ctx, ws, bns); err != nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "BuildNamespaceFailed", err.Error())
		return 0, fmt.Errorf("ensure build namespace %s: %w", bns, err)
	}

	pullPerms := []harbor.Permission{
		{
			Kind:      harborKindProj,
			Namespace: proj.Name,
			Access:    []harbor.Access{{Resource: harborResRepo, Action: harborActionPull}},
		},
	}
	if cfg.PublicProject != "" && cfg.PublicProject != proj.Name {
		pullPerms = append(pullPerms, harbor.Permission{
			Kind:      harborKindProj,
			Namespace: cfg.PublicProject,
			Access:    []harbor.Access{{Resource: harborResRepo, Action: harborActionPull}},
		})
	}
	pullRequeue, err := r.reconcileRobotSecret(ctx, ws, ns, naming.RegistryPullSecretName, robotBase+"-pull", pullPerms)
	if err != nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "PullSecretFailed", err.Error())
		return 0, fmt.Errorf("reconcile pull robot secret: %w", err)
	}

	saRequeue, err := r.ensureDefaultSAPullSecret(ctx, ns, naming.RegistryPullSecretName)
	if err != nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "ServiceAccountPatchFailed", err.Error())
		return 0, fmt.Errorf("patch default serviceaccount imagePullSecrets: %w", err)
	}

	pushPerms := []harbor.Permission{
		{
			Kind:      harborKindProj,
			Namespace: proj.Name,
			Access: []harbor.Access{
				{Resource: harborResRepo, Action: harborActionPull},
				{Resource: harborResRepo, Action: harborActionPush},
			},
		},
	}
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

// finalizeRegistry revokes Harbor robot accounts created for this workspace and,
// when spec.registry.deletionPolicy is Delete, removes the Harbor project if
// this workspace owns it and it is empty. A non-empty project is retained so
// workspace deletion never blocks on (or silently destroys) stored images.
func (r *WorkspaceReconciler) finalizeRegistry(ctx context.Context, ws *v1.Workspace, ns string) error {
	if r.Harbor == nil {
		return nil
	}
	log := logf.FromContext(ctx)
	if err := r.revokeRegistryCredentials(ctx, ws, ns, false); err != nil {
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
		if errors.Is(err, harbor.ErrProjectNotEmpty) {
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
	log := logf.FromContext(ctx)
	bns := naming.BuildNamespace(ns)
	for _, target := range []types.NamespacedName{
		{Namespace: ns, Name: naming.RegistryPullSecretName},
		{Namespace: bns, Name: naming.RegistryPushSecretName},
	} {
		sec := &corev1.Secret{}
		err := r.APIReader.Get(ctx, target, sec)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		for _, key := range []string{naming.AnnotationRobotID, naming.AnnotationRobotPrevID} {
			id, _ := strconv.ParseInt(sec.Annotations[key], 10, 64)
			if id > 0 {
				if err := r.Harbor.DeleteRobot(ctx, id); err != nil {
					return fmt.Errorf("revoke harbor robot %d for %s: %w", id, target, err)
				}
				log.Info("Revoked Harbor robot", "workspace", ws.Name, "robotID", id)
			}
		}
		if deleteSecrets {
			if err := r.Delete(ctx, sec); client.IgnoreNotFound(err) != nil {
				return err
			}
		}
	}
	if deleteSecrets {
		return r.removeDefaultSAPullSecret(ctx, ns, naming.RegistryPullSecretName)
	}
	return nil
}

// holdsRobotFor reports whether the workspace's managed pull Secret already
// carries a robot for project (current or pre-ownership-label naming), which
// proves an earlier reconcile provisioned that project for this workspace.
func (r *WorkspaceReconciler) holdsRobotFor(ctx context.Context, ns, project, robotBase string) (bool, error) {
	sec := &corev1.Secret{}
	err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.RegistryPullSecretName}, sec)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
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

func resolveHarborProjectName(hc *harbor.Client, ws *v1.Workspace, ns string) string {
	if ws.Spec.Registry != nil && strings.TrimSpace(ws.Spec.Registry.Project) != "" {
		return strings.ToLower(strings.TrimSpace(ws.Spec.Registry.Project))
	}
	return hc.ProjectName(ns)
}

func validateHarborProjectName(projectName, publicProject string) (reason, msg string) {
	if len(projectName) < 2 {
		return "InvalidProjectName", fmt.Sprintf("harbor project name %q must be at least 2 characters", projectName)
	}
	if _, reserved := reservedHarborProjects[projectName]; reserved {
		return "ReservedProjectName", fmt.Sprintf("harbor project name %q is reserved by the platform", projectName)
	}
	if publicProject != "" && strings.EqualFold(projectName, publicProject) {
		return "ReservedProjectName", fmt.Sprintf("harbor project name %q conflicts with platform public project", projectName)
	}
	return "", ""
}

func workspaceRegistryOwner(clusterName string, ws *v1.Workspace) string {
	id := string(ws.UID)
	if id == "" {
		id = ws.Name
	}
	cluster := strings.TrimSpace(clusterName)
	if cluster == "" {
		return id
	}
	return cluster + "/" + id
}

func harborRobotBaseName(projectName, clusterName string) string {
	slug := sanitizeRobotSlug(clusterName)
	if slug == "" {
		return projectName
	}
	return projectName + "-" + slug
}

func sanitizeRobotSlug(s string) string {
	var b strings.Builder
	lastDash := false
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			lastDash = false
		default:
			if !lastDash && b.Len() > 0 {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	return strings.Trim(b.String(), "-")
}

func (r *WorkspaceReconciler) ensureBuildNamespace(ctx context.Context, ws *v1.Workspace, bns string) error {
	labels := workspaceLabels(ws)
	labels["pod-security.kubernetes.io/enforce"] = platform.PodSecurityBaseline
	labels["pod-security.kubernetes.io/audit"] = platform.PodSecurityBaseline
	labels["pod-security.kubernetes.io/warn"] = platform.PodSecurityBaseline
	return apply(ctx, r.Client, &corev1.Namespace{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{Name: bns, Labels: labels},
	})
}

func (r *WorkspaceReconciler) reconcileRobotSecret(
	ctx context.Context,
	ws *v1.Workspace,
	ns, secretName, robotPrefix string,
	perms []harbor.Permission,
) (time.Duration, error) {
	log := logf.FromContext(ctx)
	cfg := r.Harbor.Config()
	now := r.now()

	cur := &corev1.Secret{}
	err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: secretName}, cur)
	exists := true
	if apierrors.IsNotFound(err) {
		exists = false
		cur = nil
	} else if err != nil {
		return 0, err
	}

	var requeue time.Duration
	if exists {
		prevID, retireAt := parsePendingRetirement(cur.Annotations)
		if prevID > 0 {
			if !now.Before(retireAt) {
				if err := r.Harbor.DeleteRobot(ctx, prevID); err != nil {
					return 0, fmt.Errorf("retire previous harbor robot %d: %w", prevID, err)
				}
				log.Info("Retired previous Harbor robot slot", "workspace", ws.Name, "secret", secretName, "robotID", prevID)
				if err := r.clearRetirementAnnotations(ctx, cur); err != nil {
					return 0, err
				}
			} else {
				requeue = retireAt.Sub(now)
			}
		}
	}

	needsProvision := !exists || len(cur.Data[corev1.DockerConfigJsonKey]) == 0
	var curSlot string
	var curID int64
	if !needsProvision {
		curSlot = cur.Annotations[naming.AnnotationRobotSlot]
		curID, _ = strconv.ParseInt(cur.Annotations[naming.AnnotationRobotID], 10, 64)
		curRobotName := cur.Annotations[naming.AnnotationRobotName]
		exp, parseErr := time.Parse(time.RFC3339, cur.Annotations[naming.AnnotationRobotExpiresAt])
		if parseErr != nil {
			needsProvision = true
		} else if !strings.HasSuffix(curRobotName, "$"+robotPrefix+"-"+curSlot) &&
			!strings.HasSuffix(curRobotName, "+"+robotPrefix+"-"+curSlot) &&
			curRobotName != robotPrefix+"-"+curSlot {
			// Project name or cluster robot prefix changed; rotate immediately.
			needsProvision = true
		} else {
			rotateWindow := time.Duration(float64(cfg.RobotTTL) * cfg.RotationThreshold)
			if exp.Sub(now) <= rotateWindow {
				needsProvision = true
			}
		}
	}
	if !needsProvision {
		return requeue, nil
	}

	nextSlot := robotSlotA
	if curSlot == robotSlotA {
		nextSlot = robotSlotB
	}
	shortName := robotPrefix + "-" + nextSlot
	robot, err := r.Harbor.CreateRobot(ctx, harbor.CreateRobotRequest{
		Name:        shortName,
		Description: fmt.Sprintf("Managed by workspace operator for %s (slot %s)", ws.Name, nextSlot),
		Level:       "system",
		Permissions: perms,
	})
	if err != nil {
		return 0, err
	}

	dockerCfg, err := harbor.DockerConfigJSON(r.Harbor.RegistryHost(), robot.Name, robot.Secret)
	if err != nil {
		return 0, err
	}

	annotations := map[string]string{
		naming.AnnotationRobotSlot:      nextSlot,
		naming.AnnotationRobotName:      robot.Name,
		naming.AnnotationRobotID:        strconv.FormatInt(robot.ID, 10),
		naming.AnnotationRobotExpiresAt: robot.ExpiresAt.UTC().Format(time.RFC3339),
	}
	if curID > 0 && curID != robot.ID {
		retireAt := now.Add(cfg.RotationGracePeriod)
		annotations[naming.AnnotationRobotPrevID] = strconv.FormatInt(curID, 10)
		annotations[naming.AnnotationRobotPrevRetireAt] = retireAt.UTC().Format(time.RFC3339)
		requeue = minPositiveDuration(requeue, cfg.RotationGracePeriod)
	}

	if err := apply(ctx, r.Client, &corev1.Secret{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        secretName,
			Namespace:   ns,
			Labels:      workspaceLabels(ws),
			Annotations: annotations,
		},
		Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: dockerCfg},
	}); err != nil {
		return 0, err
	}
	log.Info("Provisioned Harbor robot Secret",
		"workspace", ws.Name, "namespace", ns, "secret", secretName, "slot", nextSlot, "robot", robot.Name)
	return requeue, nil
}

func (r *WorkspaceReconciler) clearRetirementAnnotations(ctx context.Context, cur *corev1.Secret) error {
	orig := cur.DeepCopy()
	delete(cur.Annotations, naming.AnnotationRobotPrevID)
	delete(cur.Annotations, naming.AnnotationRobotPrevRetireAt)
	return r.Patch(ctx, cur, client.MergeFrom(orig))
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

func (r *WorkspaceReconciler) ensureDefaultSAPullSecret(ctx context.Context, ns, secretName string) (time.Duration, error) {
	sa := &corev1.ServiceAccount{}
	if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: defaultServiceAccount}, sa); err != nil {
		if apierrors.IsNotFound(err) {
			return 2 * time.Second, nil
		}
		return 0, err
	}
	for _, ref := range sa.ImagePullSecrets {
		if ref.Name == secretName {
			return 0, nil
		}
	}
	orig := sa.DeepCopy()
	sa.ImagePullSecrets = append(sa.ImagePullSecrets, corev1.LocalObjectReference{Name: secretName})
	// ServiceAccount.imagePullSecrets has no merge key, so any patch replaces
	// the whole list; the optimistic lock keeps concurrent writers' entries.
	return 0, r.Patch(ctx, sa, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}), registrySAFieldOwner)
}

func (r *WorkspaceReconciler) removeDefaultSAPullSecret(ctx context.Context, ns, secretName string) error {
	sa := &corev1.ServiceAccount{}
	if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: defaultServiceAccount}, sa); err != nil {
		return client.IgnoreNotFound(err)
	}
	orig := sa.DeepCopy()
	kept := sa.ImagePullSecrets[:0]
	for _, ref := range sa.ImagePullSecrets {
		if ref.Name != secretName {
			kept = append(kept, ref)
		}
	}
	if len(kept) == len(orig.ImagePullSecrets) {
		return nil
	}
	sa.ImagePullSecrets = kept
	return r.Patch(ctx, sa, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}), registrySAFieldOwner)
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
