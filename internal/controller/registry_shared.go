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
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/registry"
)

const (
	minRobotRotateRequeue = time.Minute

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

	registrySAFieldOwner  = client.FieldOwner("workspace-controller-registry-sa")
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

func harborRobotBaseName(projectName, clusterName string) string {
	slug := naming.SanitizeName(strings.TrimSpace(clusterName))
	if slug == "" {
		return projectName
	}
	return projectName + "-" + slug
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

func sameClientReader(c client.Client, reader client.Reader) bool {
	if reader == nil || c == nil {
		return true
	}
	rt, ct := reflect.TypeOf(reader), reflect.TypeOf(c)
	return rt.Comparable() && ct.Comparable() && reader == c
}

// registrySecretOwned verifies that sec is managed by the workspace operator and
// carries every required owner label before reading/deleting robot IDs or modifying it.
func registrySecretOwned(sec *corev1.Secret, requiredLabels map[string]string) bool {
	if sec == nil || sec.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		return false
	}
	for k, v := range requiredLabels {
		if sec.Labels[k] != v {
			return false
		}
	}
	return true
}

func nextRobotRotateDelay(now, exp time.Time, cfg registry.Config) time.Duration {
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

func formatRegistryOwner(clusterName, id string) string {
	cluster := strings.TrimSpace(clusterName)
	if cluster == "" {
		return id
	}
	return cluster + "/" + id
}

func harborPullPermissions(projectName, publicProject string) []registry.Permission {
	perms := []registry.Permission{
		{
			Kind:      harborKindProj,
			Namespace: projectName,
			Access:    []registry.Access{{Resource: harborResRepo, Action: harborActionPull}},
		},
	}
	if publicProject != "" && publicProject != projectName {
		perms = append(perms, registry.Permission{
			Kind:      harborKindProj,
			Namespace: publicProject,
			Access:    []registry.Access{{Resource: harborResRepo, Action: harborActionPull}},
		})
	}
	return perms
}

func harborPushPermissions(projectName string) []registry.Permission {
	return []registry.Permission{
		{
			Kind:      harborKindProj,
			Namespace: projectName,
			Access: []registry.Access{
				{Resource: harborResRepo, Action: harborActionPull},
				{Resource: harborResRepo, Action: harborActionPush},
			},
		},
	}
}

func reconcileHarborRobotSecret(
	ctx context.Context,
	c client.Client,
	reader client.Reader,
	hc registry.Provider,
	now time.Time,
	ownerDesc string,
	ns, secretName, robotPrefix string,
	labels map[string]string,
	perms []registry.Permission,
) (time.Duration, error) {
	log := logf.FromContext(ctx)
	cfg := hc.Config()
	if reader == nil {
		reader = c
	}

	key := types.NamespacedName{Namespace: ns, Name: secretName}
	cur := &corev1.Secret{}
	err := c.Get(ctx, key, cur)
	exists := true
	if apierrors.IsNotFound(err) {
		exists = false
		cur = nil
		// Check live APIReader on cache miss so unmanaged Secrets carrying reserved
		// registry names are detected and never adopted or overwritten.
		if reader != nil && !sameClientReader(c, reader) {
			live := &corev1.Secret{}
			liveErr := reader.Get(ctx, key, live)
			switch {
			case liveErr == nil:
				exists = true
				cur = live
			case apierrors.IsNotFound(liveErr):
			default:
				return 0, liveErr
			}
		}
	} else if err != nil {
		return 0, err
	}

	if exists && !registrySecretOwned(cur, labels) {
		return 0, fmt.Errorf("registry Secret %s/%s already exists and is not managed by %s", ns, secretName, ownerDesc)
	}

	var requeue time.Duration
	if exists {
		prevID, retireAt := parsePendingRetirement(cur.Annotations)
		if prevID > 0 {
			if !now.Before(retireAt) {
				if err := hc.DeleteRobot(ctx, prevID); err != nil {
					metrics.IncRegistryRotationFailure(ns, secretName)
					return 0, fmt.Errorf("retire previous harbor robot %d: %w", prevID, err)
				}
				log.Info("Retired previous Harbor robot slot", "owner", ownerDesc, "secret", secretName, "robotID", prevID)
				if err := clearSecretRetirementAnnotations(ctx, c, cur); err != nil {
					metrics.IncRegistryRotationFailure(ns, secretName)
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
	var curExp time.Time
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
			curExp = exp
			rotateWindow := time.Duration(float64(cfg.RobotTTL) * cfg.RotationThreshold)
			if exp.Sub(now) <= rotateWindow {
				needsProvision = true
			}
		}
	}
	if !needsProvision {
		metrics.ObserveRegistryRobotExpiryAt(ns, secretName, curExp)
		requeue = minPositiveDuration(requeue, nextRobotRotateDelay(now, curExp, cfg))
		return requeue, nil
	}

	nextSlot := robotSlotA
	if curSlot == robotSlotA {
		nextSlot = robotSlotB
	}
	shortName := robotPrefix + "-" + nextSlot
	robot, err := hc.CreateRobot(ctx, registry.CreateRobotRequest{
		Name:        shortName,
		Description: fmt.Sprintf("Managed by workspace operator for %s (slot %s)", ownerDesc, nextSlot),
		Level:       "system",
		Permissions: perms,
	})
	if err != nil {
		metrics.IncRegistryRotationFailure(ns, secretName)
		return 0, err
	}

	dockerCfg, err := registry.DockerConfigJSON(hc.RegistryHost(), robot.Name, robot.Secret)
	if err != nil {
		metrics.IncRegistryRotationFailure(ns, secretName)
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

	if err := apply(ctx, c, &corev1.Secret{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        secretName,
			Namespace:   ns,
			Labels:      labels,
			Annotations: annotations,
		},
		Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: dockerCfg},
	}); err != nil {
		metrics.IncRegistryRotationFailure(ns, secretName)
		return 0, err
	}
	metrics.ObserveRegistryRobotExpiryAt(ns, secretName, robot.ExpiresAt)
	requeue = minPositiveDuration(requeue, nextRobotRotateDelay(now, robot.ExpiresAt, cfg))
	log.Info("Provisioned Harbor robot Secret",
		"owner", ownerDesc, "namespace", ns, "secret", secretName, "slot", nextSlot, "robot", robot.Name)
	return requeue, nil
}

func clearSecretRetirementAnnotations(ctx context.Context, c client.Client, cur *corev1.Secret) error {
	orig := cur.DeepCopy()
	delete(cur.Annotations, naming.AnnotationRobotPrevID)
	delete(cur.Annotations, naming.AnnotationRobotPrevRetireAt)
	return c.Patch(ctx, cur, client.MergeFrom(orig))
}

func revokeHarborRobotSecret(
	ctx context.Context,
	c client.Client,
	reader client.Reader,
	hc registry.Provider,
	ownerDesc string,
	target types.NamespacedName,
	requiredLabels map[string]string,
	deleteSecret bool,
) error {
	log := logf.FromContext(ctx)
	if reader == nil {
		reader = c
	}
	sec := &corev1.Secret{}
	err := reader.Get(ctx, target, sec)
	if apierrors.IsNotFound(err) {
		metrics.DeleteRegistryRobotMetrics(target.Namespace, target.Name)
		return nil
	}
	if err != nil {
		return err
	}
	if !registrySecretOwned(sec, requiredLabels) {
		log.Info("Skipping unmanaged Secret during Harbor robot revocation",
			"owner", ownerDesc, "namespace", target.Namespace, "secret", target.Name)
		return nil
	}
	if !isNilRegistryProvider(hc) {
		for _, key := range []string{naming.AnnotationRobotID, naming.AnnotationRobotPrevID} {
			id, _ := strconv.ParseInt(sec.Annotations[key], 10, 64)
			if id > 0 {
				if err := hc.DeleteRobot(ctx, id); err != nil {
					return fmt.Errorf("revoke harbor robot %d for %s: %w", id, target, err)
				}
				log.Info("Revoked Harbor robot", "owner", ownerDesc, "robotID", id)
			}
		}
	}
	if deleteSecret {
		if err := c.Delete(ctx, sec); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	metrics.DeleteRegistryRobotMetrics(target.Namespace, target.Name)
	return nil
}

func ensureDefaultSAPullSecret(ctx context.Context, c client.Client, reader client.Reader, ns, secretName string) (time.Duration, error) {
	if reader == nil {
		reader = c
	}
	sa := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: defaultServiceAccount}, sa); err != nil {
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
	return 0, c.Patch(ctx, sa, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}), registrySAFieldOwner)
}

func removeDefaultSAPullSecret(ctx context.Context, c client.Client, reader client.Reader, ns, secretName string) error {
	if reader == nil {
		reader = c
	}
	sa := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: defaultServiceAccount}, sa); err != nil {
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
	return c.Patch(ctx, sa, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}), registrySAFieldOwner)
}
