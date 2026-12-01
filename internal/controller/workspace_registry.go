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
	"strconv"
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
)

const (
	robotSlotA       = "a"
	robotSlotB       = "b"
	harborKindProj   = "project"
	harborResRepo    = "repository"
	harborActionPull = "pull"
	harborActionPush = "push"
)

func (r *WorkspaceReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

// reconcileRegistry provisions the workspace's Harbor project and dual-slot
// pull/push robot Secrets. Pull credentials are written to the business
// namespace and attached to the default ServiceAccount; push credentials are
// written directly to <ns>-build so business-namespace members cannot read them.
func (r *WorkspaceReconciler) reconcileRegistry(
	ctx context.Context, ws *v1.Workspace, ns string,
) (time.Duration, error) {
	if r.Harbor == nil {
		return 0, nil
	}
	cfg := r.Harbor.Config()
	projectName := r.Harbor.ProjectName(ws.Name)
	if _, err := r.Harbor.EnsureProject(ctx, projectName, cfg.StorageQuotaBytes); err != nil {
		return 0, fmt.Errorf("ensure harbor project %s: %w", projectName, err)
	}

	bns := naming.BuildNamespace(ns)
	if err := r.ensureBuildNamespace(ctx, ws, bns); err != nil {
		return 0, fmt.Errorf("ensure build namespace %s: %w", bns, err)
	}

	pullPerms := []harbor.Permission{
		{
			Kind:      harborKindProj,
			Namespace: projectName,
			Access:    []harbor.Access{{Resource: harborResRepo, Action: harborActionPull}},
		},
	}
	if cfg.PublicProject != "" && cfg.PublicProject != projectName {
		pullPerms = append(pullPerms, harbor.Permission{
			Kind:      harborKindProj,
			Namespace: cfg.PublicProject,
			Access:    []harbor.Access{{Resource: harborResRepo, Action: harborActionPull}},
		})
	}
	pullRequeue, err := r.reconcileRobotSecret(ctx, ws, ns, naming.RegistryPullSecretName, projectName+"-pull", pullPerms)
	if err != nil {
		return 0, fmt.Errorf("reconcile pull robot secret: %w", err)
	}

	saRequeue, err := r.ensureDefaultSAPullSecret(ctx, ns, naming.RegistryPullSecretName)
	if err != nil {
		return 0, fmt.Errorf("patch default serviceaccount imagePullSecrets: %w", err)
	}

	pushPerms := []harbor.Permission{
		{
			Kind:      harborKindProj,
			Namespace: projectName,
			Access: []harbor.Access{
				{Resource: harborResRepo, Action: harborActionPull},
				{Resource: harborResRepo, Action: harborActionPush},
			},
		},
	}
	pushRequeue, err := r.reconcileRobotSecret(ctx, ws, bns, naming.RegistryPushSecretName, projectName+"-push", pushPerms)
	if err != nil {
		return 0, fmt.Errorf("reconcile push robot secret: %w", err)
	}

	return minPositiveDuration(pullRequeue, saRequeue, pushRequeue), nil
}

func (r *WorkspaceReconciler) ensureBuildNamespace(ctx context.Context, ws *v1.Workspace, bns string) error {
	labels := workspaceLabels(ws)
	labels["pod-security.kubernetes.io/enforce"] = "baseline"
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
		exp, parseErr := time.Parse(time.RFC3339, cur.Annotations[naming.AnnotationRobotExpiresAt])
		if parseErr != nil {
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
	if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: "default"}, sa); err != nil {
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
	return 0, r.Patch(ctx, sa, client.MergeFrom(orig))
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
