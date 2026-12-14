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
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	minRobotRotateRequeue = time.Minute
	registryConflictRetry = 5 * time.Minute

	robotSlotA       = "a"
	robotSlotB       = "b"
	harborKindProj   = "project"
	harborResRepo    = "repository"
	harborActionPull = "pull"

	registryPhaseReady    = "Ready"
	registryPhaseConflict = "Conflict"
	registryPhaseError    = "Error"
	registryPhaseDisabled = "Disabled"

	reasonReservedProjectName = "ReservedProjectName"
	reasonProjectConflict     = "ProjectConflict"
	reasonRegistryError       = "RegistryError"
)

var reservedHarborProjects = map[string]struct{}{
	"library":             {},
	defaultServiceAccount: {},
	"kube-system":         {},
	"kube-public":         {},
	"kube-node-lease":     {},
}

func (r *WorkspaceReconciler) reconcileRegistryStage(
	ctx context.Context,
	ws, orig *v1.Workspace,
	curNS *corev1.Namespace,
	ns string,
) (bool, time.Duration, error) {
	if ws.Spec.Registry == nil {
		if !harbor.IsNil(r.Harbor) && orig.Status.Registry != nil && orig.Status.Registry.Phase != registryPhaseDisabled {
			if err := r.cleanupRegistryPullSecret(ctx, ws.Name, ns); err != nil {
				return false, 0, fmt.Errorf("revoke registry pull secret: %w", err)
			}
		}
		ws.Status.Registry = nil
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionRegistry)
		return true, 0, nil
	}

	if !ws.Spec.Registry.Enabled {
		if !harbor.IsNil(r.Harbor) && (orig.Status.Registry == nil || orig.Status.Registry.Phase != registryPhaseDisabled) {
			if err := r.cleanupRegistryPullSecret(ctx, ws.Name, ns); err != nil {
				setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "RevokeFailed", err.Error())
				return false, 0, fmt.Errorf("revoke registry pull secret: %w", err)
			}
		}
		msg := "registry integration disabled via spec.registry.enabled"
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseDisabled,
			Message: msg,
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionTrue, reasonDisabled, msg)
		return true, 0, nil
	}

	if harbor.IsNil(r.Harbor) {
		msg := "harbor integration is not enabled on this operator"
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseDisabled,
			Message: msg,
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionTrue, reasonDisabled, msg)
		return true, 0, nil
	}

	return r.reconcileHarborRegistry(ctx, ws, orig, curNS, ns)
}

func (r *WorkspaceReconciler) reconcileHarborRegistry(
	ctx context.Context,
	ws, orig *v1.Workspace,
	curNS *corev1.Namespace,
	ns string,
) (bool, time.Duration, error) {
	reg := ws.Spec.Registry
	prevConflict := orig.Status.Registry != nil && orig.Status.Registry.Phase == registryPhaseConflict
	cfg := r.Harbor.Config()

	projectName := r.Harbor.ProjectName(ns)
	if p := strings.TrimSpace(reg.Project); p != "" {
		projectName = strings.ToLower(p)
	}
	if reason, msg := validateHarborProjectName(projectName, cfg.PublicProject); reason != "" {
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseConflict,
			Project: projectName,
			Message: msg,
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, reason, msg)
		if !prevConflict {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonProjectConflict, "ProvisionRegistry",
				"Registry project %q rejected: %s", projectName, msg)
		}
		return false, registryConflictRetry, nil
	}

	if curNS == nil || curNS.UID == "" {
		freshNS := &corev1.Namespace{}
		if err := r.apiReader().Get(ctx, types.NamespacedName{Name: ns}, freshNS); err != nil {
			return false, 0, fmt.Errorf("read Namespace %s for Harbor project ownership: %w", ns, err)
		}
		curNS = freshNS
	}

	quotaBytes := cfg.StorageQuotaBytes
	if reg.StorageQuota != nil {
		quotaBytes = reg.StorageQuota.Value()
	}

	var knownID int64
	var prevNonce string
	if orig.Status.Registry != nil {
		if orig.Status.Registry.Project == projectName {
			knownID = orig.Status.Registry.ProjectID
		}
		prevNonce = orig.Status.Registry.LastRotatedNonce
	}

	owner := formatRegistryOwner(cfg.ClusterName, string(curNS.UID))
	proj, err := r.Harbor.EnsureProject(ctx, harbor.EnsureProjectRequest{
		Name:              projectName,
		StorageQuotaBytes: quotaBytes,
		Owner:             owner,
		AllowAdopt:        reg.AllowAdopt,
		KnownProjectID:    knownID,
		ClaimUnlabeled:    false,
	})
	if err != nil {
		if errors.Is(err, harbor.ErrProjectConflict) {
			ws.Status.Registry = &v1.WorkspaceRegistryStatus{
				Phase:            registryPhaseConflict,
				Project:          projectName,
				Message:          err.Error(),
				LastRotatedNonce: prevNonce,
			}
			setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, reasonProjectConflict, err.Error())
			if !prevConflict {
				recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonProjectConflict, "ProvisionRegistry",
					"Registry project %q conflict: %s", projectName, err.Error())
			}
			return false, registryConflictRetry, nil
		}
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:            registryPhaseError,
			Project:          projectName,
			Message:          err.Error(),
			LastRotatedNonce: prevNonce,
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, reasonRegistryError, err.Error())
		return false, 0, fmt.Errorf("ensure harbor project %s: %w", projectName, err)
	}

	if owner == "" || proj.Owner == owner {
		if err := r.syncHarborProjectPolicies(ctx, ws, proj); err != nil {
			ws.Status.Registry = &v1.WorkspaceRegistryStatus{
				Phase:            registryPhaseError,
				Project:          proj.Name,
				ProjectID:        proj.ProjectID,
				Message:          err.Error(),
				LastRotatedNonce: prevNonce,
			}
			return false, 0, err
		}
	}

	rotateNonce := strings.TrimSpace(ws.Annotations[naming.AnnotationRotateRegistryAt])
	forceRotate := rotateNonce != "" && rotateNonce != prevNonce

	robotBase := harborRobotBaseName(proj.Name, cfg.ClusterName)
	pullLabels := r.workspaceLabels(ws)
	pullRequeue, err := reconcileHarborPullSecret(
		ctx, r.Client, r.apiReader(), r.Harbor, r.now(), ws.Name,
		ns, naming.DefaultRegistryPullSecretName, robotBase+"-pull", pullLabels,
		harborPullPermissions(proj.Name, cfg.PublicProject), forceRotate,
	)
	if err != nil {
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:            registryPhaseError,
			Project:          proj.Name,
			ProjectID:        proj.ProjectID,
			Message:          err.Error(),
			LastRotatedNonce: prevNonce,
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "PullSecretFailed", err.Error())
		return false, 0, fmt.Errorf("reconcile pull robot Secret %s/%s: %w", ns, naming.DefaultRegistryPullSecretName, err)
	}

	var saRequeue time.Duration
	attachDefault := reg.AttachToDefaultSA == nil || *reg.AttachToDefaultSA
	if attachDefault {
		saRequeue, err = ensureDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, naming.DefaultRegistryPullSecretName)
	} else {
		err = removeDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, naming.DefaultRegistryPullSecretName)
	}
	if err != nil {
		ws.Status.Registry = &v1.WorkspaceRegistryStatus{
			Phase:            registryPhaseError,
			Project:          proj.Name,
			ProjectID:        proj.ProjectID,
			Message:          err.Error(),
			LastRotatedNonce: prevNonce,
		}
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "ServiceAccountPatchFailed", err.Error())
		return false, 0, fmt.Errorf("sync default ServiceAccount imagePullSecrets in %s: %w", ns, err)
	}

	lastRotated := prevNonce
	if forceRotate {
		lastRotated = rotateNonce
	}
	quotaCopy := quotaBytes
	ws.Status.Registry = &v1.WorkspaceRegistryStatus{
		Phase:             registryPhaseReady,
		Project:           proj.Name,
		ProjectID:         proj.ProjectID,
		OCIPrefix:         r.Harbor.OCIPrefix(proj.Name),
		PublicOCIPrefix:   r.Harbor.PublicOCIPrefix(),
		ConsoleURL:        r.Harbor.ConsoleURL(proj.ProjectID),
		PullSecret:        naming.DefaultRegistryPullSecretName,
		StorageQuotaBytes: &quotaCopy,
		StorageUsedBytes:  proj.StorageUsedBytes,
		Message:           "",
		LastRotatedNonce:  lastRotated,
	}
	setCondition(ws, v1.ConditionRegistry, metav1.ConditionTrue, reasonApplied,
		fmt.Sprintf("harbor project %s is ready", proj.Name))
	return true, minPositiveDuration(pullRequeue, saRequeue), nil
}

func (r *WorkspaceReconciler) syncHarborProjectPolicies(
	ctx context.Context,
	ws *v1.Workspace,
	proj *harbor.Project,
) error {
	reg := ws.Spec.Registry
	if reg == nil || (reg.AutoScan == nil && reg.ImmutableTagPatterns == nil && reg.TagRetention == nil) {
		return nil
	}
	var ret *harbor.TagRetentionPolicy
	if reg.TagRetention != nil {
		ret = &harbor.TagRetentionPolicy{
			KeepLastCount:     reg.TagRetention.KeepLastCount,
			KeepDays:          reg.TagRetention.KeepDays,
			ExcludeTagPattern: reg.TagRetention.ExcludeTagPattern,
			Schedule:          reg.TagRetention.Schedule,
		}
	}
	if err := r.Harbor.SyncProjectPolicies(ctx, proj.ProjectID, proj.Name, harbor.ProjectPolicies{
		AutoScan:             reg.AutoScan,
		ImmutableTagPatterns: reg.ImmutableTagPatterns,
		TagRetention:         ret,
	}); err != nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "PolicySyncFailed", err.Error())
		return fmt.Errorf("sync harbor project policies for %s: %w", proj.Name, err)
	}
	return nil
}

func (r *WorkspaceReconciler) cleanupRegistryPullSecret(ctx context.Context, wsName, ns string) error {
	if err := revokeHarborPullSecret(
		ctx, r.Client, r.apiReader(), r.Harbor, wsName,
		types.NamespacedName{Namespace: ns, Name: naming.DefaultRegistryPullSecretName},
	); err != nil {
		return err
	}
	return removeDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, naming.DefaultRegistryPullSecretName)
}

func (r *WorkspaceReconciler) finalizeRegistry(
	ctx context.Context,
	ws *v1.Workspace,
	ns string,
	curNS *corev1.Namespace,
	nsOwned bool,
) error {
	if harbor.IsNil(r.Harbor) {
		return nil
	}
	log := logf.FromContext(ctx)
	if nsOwned {
		if err := r.cleanupRegistryPullSecret(ctx, ws.Name, ns); err != nil {
			return err
		}
	}
	if !nsOwned || ws.Spec.Registry == nil ||
		ws.Spec.Registry.DeletionPolicy != string(v1.DeletionDelete) ||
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
	want := formatRegistryOwner(r.Harbor.Config().ClusterName, string(curNS.UID))
	if want == "" || owner != want {
		log.Info("Retaining Harbor project not owned by Workspace",
			"workspace", ws.Name, "namespace", ns, "project", project, "owner", owner)
		return nil
	}
	if err := r.Harbor.DeleteProject(ctx, project); err != nil {
		if errors.Is(err, harbor.ErrProjectNotEmpty) {
			log.Info("Retaining non-empty Harbor project for Workspace",
				"workspace", ws.Name, "namespace", ns, "project", project)
			return nil
		}
		return fmt.Errorf("delete harbor project %s: %w", project, err)
	}
	log.Info("Deleted Harbor project for Workspace",
		"workspace", ws.Name, "namespace", ns, "project", project)
	return nil
}

func validateHarborProjectName(projectName, publicProject string) (reason, msg string) {
	if len(projectName) < 2 {
		return "InvalidProjectName", fmt.Sprintf("harbor project name %q must be at least 2 characters", projectName)
	}
	if _, reserved := reservedHarborProjects[projectName]; reserved {
		return reasonReservedProjectName, fmt.Sprintf("harbor project name %q is reserved by the platform", projectName)
	}
	if publicProject != "" && strings.EqualFold(projectName, publicProject) {
		return reasonReservedProjectName, fmt.Sprintf("harbor project name %q conflicts with platform public project", projectName)
	}
	return "", ""
}

func harborRobotBaseName(projectName, clusterName string) string {
	slug := naming.SanitizeName(strings.TrimSpace(clusterName))
	if slug == "" {
		return projectName
	}
	return projectName + "-" + slug
}

func formatRegistryOwner(clusterName, id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	cluster := strings.TrimSpace(clusterName)
	if cluster == "" {
		return id
	}
	return cluster + "/" + id
}

func harborPullPermissions(projectName, publicProject string) []harbor.RobotPermission {
	perms := []harbor.RobotPermission{
		{
			Kind:      harborKindProj,
			Namespace: projectName,
			Access:    []harbor.RobotAccess{{Resource: harborResRepo, Action: harborActionPull}},
		},
	}
	if publicProject != "" && publicProject != projectName {
		perms = append(perms, harbor.RobotPermission{
			Kind:      harborKindProj,
			Namespace: publicProject,
			Access:    []harbor.RobotAccess{{Resource: harborResRepo, Action: harborActionPull}},
		})
	}
	return perms
}

// isManagedRegistryPullSecret accepts Secrets managed by workspace (matching
// wsName when labeled) as well as legacy imgbuild-managed pull Secrets for
// zero-downtime migration takeover.
func isManagedRegistryPullSecret(sec *corev1.Secret, wsName string) bool {
	if sec == nil {
		return false
	}
	switch sec.Labels[naming.LabelManagedBy] {
	case naming.ManagedBy:
		owner := sec.Labels[naming.LabelWorkspace]
		return owner == "" || wsName == "" || owner == wsName
	case naming.LegacyManagedByImgbuild:
		return sec.Name == naming.DefaultRegistryPullSecretName
	default:
		return false
	}
}

func robotAnnotation(ann map[string]string, primaryKey, legacyKey string) string {
	if len(ann) == 0 {
		return ""
	}
	if v := ann[primaryKey]; v != "" {
		return v
	}
	return ann[legacyKey]
}

func hasLegacyRobotAnnotations(ann map[string]string) bool {
	for _, k := range legacyRobotAnnotationKeys {
		if _, ok := ann[k]; ok {
			return true
		}
	}
	return false
}

var legacyRobotAnnotationKeys = []string{
	naming.LegacyAnnotationRobotSlot,
	naming.LegacyAnnotationRobotName,
	naming.LegacyAnnotationRobotID,
	naming.LegacyAnnotationRobotExpiresAt,
	naming.LegacyAnnotationRobotPrevID,
	naming.LegacyAnnotationRobotPrevRetireAt,
}

func parsePendingRetirement(ann map[string]string) (int64, time.Time) {
	if len(ann) == 0 {
		return 0, time.Time{}
	}
	rawID := robotAnnotation(ann, naming.AnnotationRobotPrevID, naming.LegacyAnnotationRobotPrevID)
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil || id <= 0 {
		return 0, time.Time{}
	}
	rawAt := robotAnnotation(ann, naming.AnnotationRobotPrevRetireAt, naming.LegacyAnnotationRobotPrevRetireAt)
	t, err := time.Parse(time.RFC3339, rawAt)
	if err != nil {
		return id, time.Time{}
	}
	return id, t
}

func nextRobotRotateDelay(now, exp time.Time, cfg harbor.Config) time.Duration {
	if exp.IsZero() {
		return 0
	}
	rotateWindow := time.Duration(float64(cfg.RobotTTL) * cfg.RotationThreshold)
	delay := exp.Sub(now) - rotateWindow
	if delay < minRobotRotateRequeue {
		return minRobotRotateRequeue
	}
	return delay
}

func reconcileHarborPullSecret(
	ctx context.Context,
	c client.Client,
	reader client.Reader,
	hc harbor.Provider,
	now time.Time,
	wsName, ns, secretName, robotPrefix string,
	labels map[string]string,
	perms []harbor.RobotPermission,
	forceRotate bool,
) (time.Duration, error) {
	log := logf.FromContext(ctx)
	cfg := hc.Config()
	if reader == nil {
		reader = c
	}

	key := types.NamespacedName{Namespace: ns, Name: secretName}
	cur := &corev1.Secret{}
	err := reader.Get(ctx, key, cur)
	exists := true
	if apierrors.IsNotFound(err) {
		exists = false
		cur = nil
	} else if err != nil {
		return 0, err
	}

	if exists && !isManagedRegistryPullSecret(cur, wsName) {
		return 0, fmt.Errorf("registry Secret %s/%s already exists and is not managed by Workspace %s", ns, secretName, wsName)
	}

	var requeue time.Duration
	if exists {
		prevID, retireAt := parsePendingRetirement(cur.Annotations)
		if prevID > 0 {
			if !now.Before(retireAt) {
				if err := hc.DeleteRobot(ctx, prevID); err != nil {
					return 0, fmt.Errorf("retire previous harbor robot %d: %w", prevID, err)
				}
				log.Info("Retired previous Harbor pull robot slot",
					"workspace", wsName, "secret", secretName, "robotID", prevID)
				if err := clearSecretRetirementAnnotations(ctx, c, cur); err != nil {
					return 0, err
				}
			} else {
				requeue = retireAt.Sub(now)
			}
		}
	}

	needsProvision := !exists || len(cur.Data[corev1.DockerConfigJsonKey]) == 0 || forceRotate
	var curSlot string
	var curID int64
	var curExp time.Time
	var curRobotName string
	if exists && len(cur.Data[corev1.DockerConfigJsonKey]) > 0 {
		curSlot = robotAnnotation(cur.Annotations, naming.AnnotationRobotSlot, naming.LegacyAnnotationRobotSlot)
		rawID := robotAnnotation(cur.Annotations, naming.AnnotationRobotID, naming.LegacyAnnotationRobotID)
		curID, _ = strconv.ParseInt(rawID, 10, 64)
		curRobotName = robotAnnotation(cur.Annotations, naming.AnnotationRobotName, naming.LegacyAnnotationRobotName)
		rawExp := robotAnnotation(cur.Annotations, naming.AnnotationRobotExpiresAt, naming.LegacyAnnotationRobotExpiresAt)
		exp, parseErr := time.Parse(time.RFC3339, rawExp)
		if parseErr != nil {
			needsProvision = true
		} else if !matchesRobotPrefixSlot(curRobotName, robotPrefix, curSlot) {
			needsProvision = true
		} else {
			curExp = exp
			rotateWindow := time.Duration(float64(cfg.RobotTTL) * cfg.RotationThreshold)
			if exp.Sub(now) <= rotateWindow {
				needsProvision = true
			}
		}
	}
	if !needsProvision {
		// Seamlessly migrate legacy imgbuild labels/annotations without rotating active credentials.
		if needsLegacyPullSecretMigration(cur, labels) {
			adoptedAnns := adoptedRobotAnnotations(cur.Annotations, curSlot, curRobotName, curID, curExp)
			if err := syncManagedPullSecret(ctx, c, reader, wsName, ns, secretName, labels, adoptedAnns, cur.Data[corev1.DockerConfigJsonKey]); err != nil {
				return 0, err
			}
			log.Info("Adopted existing Harbor pull Secret for Workspace",
				"workspace", wsName, "namespace", ns, "secret", secretName, "robot", curRobotName)
		}
		return minPositiveDuration(requeue, nextRobotRotateDelay(now, curExp, cfg)), nil
	}

	nextSlot := robotSlotA
	if curSlot == robotSlotA {
		nextSlot = robotSlotB
	}
	shortName := robotPrefix + "-" + nextSlot
	robot, err := hc.CreateRobot(ctx, harbor.CreateRobotRequest{
		Name:        shortName,
		Description: fmt.Sprintf("Managed by workspace operator for %s (slot %s)", wsName, nextSlot),
		Level:       "system",
		Permissions: perms,
	})
	if err != nil {
		return 0, err
	}

	dockerCfg, err := harbor.DockerConfigJSON(hc.RegistryHost(), robot.Name, robot.Secret)
	if err != nil {
		rollbackProvisionedRobot(ctx, hc, robot.ID, wsName, ns, secretName)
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

	if exists {
		retireSupersededPreviousRobot(ctx, hc, cur, curID, robot.ID, wsName, ns, secretName)
	}

	if err := syncManagedPullSecret(ctx, c, reader, wsName, ns, secretName, labels, annotations, dockerCfg); err != nil {
		rollbackProvisionedRobot(ctx, hc, robot.ID, wsName, ns, secretName)
		return 0, err
	}
	log.Info("Provisioned Harbor pull robot Secret",
		"workspace", wsName, "namespace", ns, "secret", secretName, "slot", nextSlot, "robot", robot.Name)
	return minPositiveDuration(requeue, nextRobotRotateDelay(now, robot.ExpiresAt, cfg)), nil
}

func matchesRobotPrefixSlot(robotName, robotPrefix, slot string) bool {
	if slot == "" || robotName == "" {
		return false
	}
	want := robotPrefix + "-" + slot
	return robotName == want ||
		strings.HasSuffix(robotName, "$"+want) ||
		strings.HasSuffix(robotName, "+"+want)
}

func needsLegacyPullSecretMigration(sec *corev1.Secret, wantLabels map[string]string) bool {
	if sec == nil {
		return false
	}
	for k, v := range wantLabels {
		if sec.Labels[k] != v {
			return true
		}
	}
	return hasLegacyRobotAnnotations(sec.Annotations)
}

func adoptedRobotAnnotations(curAnn map[string]string, slot, name string, id int64, exp time.Time) map[string]string {
	ann := map[string]string{
		naming.AnnotationRobotSlot:      slot,
		naming.AnnotationRobotName:      name,
		naming.AnnotationRobotID:        strconv.FormatInt(id, 10),
		naming.AnnotationRobotExpiresAt: exp.UTC().Format(time.RFC3339),
	}
	if prevID, retireAt := parsePendingRetirement(curAnn); prevID > 0 {
		ann[naming.AnnotationRobotPrevID] = strconv.FormatInt(prevID, 10)
		if !retireAt.IsZero() {
			ann[naming.AnnotationRobotPrevRetireAt] = retireAt.UTC().Format(time.RFC3339)
		}
	}
	return ann
}

func syncManagedPullSecret(
	ctx context.Context,
	c client.Client,
	reader client.Reader,
	wsName, ns, name string,
	labels, annotations map[string]string,
	dockerCfg []byte,
) error {
	if reader == nil {
		reader = c
	}
	existing := &corev1.Secret{}
	err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
	switch {
	case apierrors.IsNotFound(err):
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   ns,
				Labels:      maps.Clone(labels),
				Annotations: maps.Clone(annotations),
			},
			Type: corev1.SecretTypeDockerConfigJson,
			Data: map[string][]byte{corev1.DockerConfigJsonKey: dockerCfg},
		}
		return c.Create(ctx, sec)
	case err != nil:
		return err
	}
	if !isManagedRegistryPullSecret(existing, wsName) {
		return fmt.Errorf("registry Secret %s/%s already exists and is not managed by Workspace %s", ns, name, wsName)
	}
	labelsMatch := true
	for k, v := range labels {
		if existing.Labels[k] != v {
			labelsMatch = false
			break
		}
	}
	annMatch := !hasLegacyRobotAnnotations(existing.Annotations)
	if annMatch {
		for k, v := range annotations {
			if existing.Annotations[k] != v {
				annMatch = false
				break
			}
		}
		for _, k := range []string{naming.AnnotationRobotPrevID, naming.AnnotationRobotPrevRetireAt} {
			if _, keep := annotations[k]; !keep {
				if _, exists := existing.Annotations[k]; exists {
					annMatch = false
					break
				}
			}
		}
	}
	if labelsMatch && annMatch && existing.Type == corev1.SecretTypeDockerConfigJson &&
		bytes.Equal(existing.Data[corev1.DockerConfigJsonKey], dockerCfg) {
		return nil
	}
	updated := existing.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	maps.Copy(updated.Labels, labels)
	if updated.Annotations == nil && len(annotations) > 0 {
		updated.Annotations = map[string]string{}
	}
	if updated.Annotations != nil {
		for _, k := range legacyRobotAnnotationKeys {
			delete(updated.Annotations, k)
		}
		for _, k := range []string{naming.AnnotationRobotPrevID, naming.AnnotationRobotPrevRetireAt} {
			if _, keep := annotations[k]; !keep {
				delete(updated.Annotations, k)
			}
		}
		maps.Copy(updated.Annotations, annotations)
	}
	updated.Type = corev1.SecretTypeDockerConfigJson
	if updated.Data == nil {
		updated.Data = map[string][]byte{}
	}
	updated.Data[corev1.DockerConfigJsonKey] = dockerCfg
	return c.Update(ctx, updated)
}

func retireSupersededPreviousRobot(
	ctx context.Context,
	hc harbor.Provider,
	cur *corev1.Secret,
	curID, newID int64,
	wsName, ns, secretName string,
) {
	prevID, _ := parsePendingRetirement(cur.Annotations)
	if prevID <= 0 || prevID == curID || prevID == newID {
		return
	}
	if derr := hc.DeleteRobot(ctx, prevID); derr != nil {
		logf.FromContext(ctx).Error(derr, "Failed to retire superseded previous Harbor robot",
			"workspace", wsName, "namespace", ns, "secret", secretName, "robotID", prevID)
	}
}

func rollbackProvisionedRobot(
	ctx context.Context,
	hc harbor.Provider,
	robotID int64,
	wsName, ns, secretName string,
) {
	if derr := hc.DeleteRobot(ctx, robotID); derr != nil {
		logf.FromContext(ctx).Error(derr, "Failed to roll back Harbor robot after Secret sync error",
			"workspace", wsName, "namespace", ns, "secret", secretName, "robotID", robotID)
	}
}

func clearSecretRetirementAnnotations(ctx context.Context, c client.Client, cur *corev1.Secret) error {
	orig := cur.DeepCopy()
	delete(cur.Annotations, naming.AnnotationRobotPrevID)
	delete(cur.Annotations, naming.AnnotationRobotPrevRetireAt)
	delete(cur.Annotations, naming.LegacyAnnotationRobotPrevID)
	delete(cur.Annotations, naming.LegacyAnnotationRobotPrevRetireAt)
	return c.Patch(ctx, cur, client.MergeFrom(orig))
}

func revokeHarborPullSecret(
	ctx context.Context,
	c client.Client,
	reader client.Reader,
	hc harbor.Provider,
	wsName string,
	target types.NamespacedName,
) error {
	log := logf.FromContext(ctx)
	if reader == nil {
		reader = c
	}
	sec := &corev1.Secret{}
	err := reader.Get(ctx, target, sec)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !isManagedRegistryPullSecret(sec, wsName) {
		log.Info("Skipping unmanaged Secret during Harbor pull robot revocation",
			"workspace", wsName, "namespace", target.Namespace, "secret", target.Name)
		return nil
	}
	if !harbor.IsNil(hc) {
		seen := map[int64]struct{}{}
		for _, pair := range [][2]string{
			{naming.AnnotationRobotID, naming.LegacyAnnotationRobotID},
			{naming.AnnotationRobotPrevID, naming.LegacyAnnotationRobotPrevID},
		} {
			rawID := robotAnnotation(sec.Annotations, pair[0], pair[1])
			id, _ := strconv.ParseInt(rawID, 10, 64)
			if id <= 0 {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			if err := hc.DeleteRobot(ctx, id); err != nil {
				return fmt.Errorf("revoke harbor robot %d for %s: %w", id, target, err)
			}
			log.Info("Revoked Harbor pull robot", "workspace", wsName, "robotID", id)
		}
	}
	return client.IgnoreNotFound(c.Delete(ctx, sec))
}

func rotateRegistryAnnotationChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				e.ObjectOld.GetAnnotations()[naming.AnnotationRotateRegistryAt] != e.ObjectNew.GetAnnotations()[naming.AnnotationRotateRegistryAt]
		},
	}
}

func registryPullSecretWatchPredicate() predicate.Predicate {
	matches := func(o client.Object) bool {
		return o != nil && o.GetName() == naming.DefaultRegistryPullSecretName && isManagedByWorkspace(o)
	}
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSec, ok1 := e.ObjectOld.(*corev1.Secret)
			newSec, ok2 := e.ObjectNew.(*corev1.Secret)
			if !ok1 || !ok2 {
				return false
			}
			if !matches(oldSec) && !matches(newSec) {
				return false
			}
			return oldSec.DeletionTimestamp.IsZero() != newSec.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldSec.Labels, newSec.Labels) ||
				!byteMapEqual(oldSec.Data, newSec.Data)
		},
	}
}
