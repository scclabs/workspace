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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
)

func formatRegistryOwner(clusterName, id string) string {
	cluster := strings.TrimSpace(clusterName)
	if cluster == "" {
		return id
	}
	return cluster + "/" + id
}

func harborPullPermissions(projectName, publicProject string) []harbor.Permission {
	perms := []harbor.Permission{
		{
			Kind:      harborKindProj,
			Namespace: projectName,
			Access:    []harbor.Access{{Resource: harborResRepo, Action: harborActionPull}},
		},
	}
	if publicProject != "" && publicProject != projectName {
		perms = append(perms, harbor.Permission{
			Kind:      harborKindProj,
			Namespace: publicProject,
			Access:    []harbor.Access{{Resource: harborResRepo, Action: harborActionPull}},
		})
	}
	return perms
}

func harborPushPermissions(projectName string) []harbor.Permission {
	return []harbor.Permission{
		{
			Kind:      harborKindProj,
			Namespace: projectName,
			Access: []harbor.Access{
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
	hc *harbor.Client,
	now time.Time,
	ownerDesc string,
	ns, secretName, robotPrefix string,
	labels map[string]string,
	perms []harbor.Permission,
) (time.Duration, error) {
	log := logf.FromContext(ctx)
	cfg := hc.Config()
	if reader == nil {
		reader = c
	}

	cur := &corev1.Secret{}
	err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: secretName}, cur)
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
				if err := hc.DeleteRobot(ctx, prevID); err != nil {
					return 0, fmt.Errorf("retire previous harbor robot %d: %w", prevID, err)
				}
				log.Info("Retired previous Harbor robot slot", "owner", ownerDesc, "secret", secretName, "robotID", prevID)
				if err := clearSecretRetirementAnnotations(ctx, c, cur); err != nil {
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
	robot, err := hc.CreateRobot(ctx, harbor.CreateRobotRequest{
		Name:        shortName,
		Description: fmt.Sprintf("Managed by workspace operator for %s (slot %s)", ownerDesc, nextSlot),
		Level:       "system",
		Permissions: perms,
	})
	if err != nil {
		return 0, err
	}

	dockerCfg, err := harbor.DockerConfigJSON(hc.RegistryHost(), robot.Name, robot.Secret)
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
		return 0, err
	}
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
	hc *harbor.Client,
	ownerDesc string,
	target types.NamespacedName,
	deleteSecret bool,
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
	if hc != nil {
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
