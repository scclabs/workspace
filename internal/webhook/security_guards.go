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

package webhook

import (
	"context"
	"fmt"
	"path"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/workspace/pkg/naming"
)

const (
	juiceFSProvisioner     = "csi.juicefs.com"
	juiceFSClassPrefix     = "shared-juice"
	juiceFSMaskKey         = "empty"
	juiceFSConfigFilename  = ".config"
	managedByDevBox        = "devbox"
	annBetaStorageProv     = "volume.beta.kubernetes.io/storage-provisioner"
	annStorageProvisioner  = "volume.kubernetes.io/storage-provisioner"
	juiceFSMaskDefaultMode = int32(0444)
)

func isPlatformManagedSecret(sec *corev1.Secret) bool {
	if sec == nil || len(sec.Labels) == 0 {
		return false
	}
	if sec.Labels[naming.LabelPlatformSecret] == valueTrue {
		return true
	}
	switch sec.Labels[naming.LabelManagedBy] {
	case naming.ManagedBy:
		if sec.Labels[naming.LabelSharedResource] == valueTrue {
			return false
		}
		return true
	case managedByDevBox:
		return true
	}
	return false
}

// validateForbiddenPlatformSecrets rejects non-trusted workloads or Pods that
// attempt to mount or read platform-managed Secrets (e.g. DevBox SSH hostkeys
// or workspace Harbor registry Secrets) via volumes, projected volumes, env, or envFrom.
func validateForbiddenPlatformSecrets(ctx context.Context, c client.Reader, namespace string, ps *corev1.PodSpec) error {
	if c == nil || namespace == "" || ps == nil {
		return nil
	}
	checked := map[string]bool{}
	denyIfPlatformSecret := func(scope, secretName string) error {
		name := strings.TrimSpace(secretName)
		if name == "" {
			return nil
		}
		if forbidden, ok := checked[name]; ok {
			if forbidden {
				return fmt.Errorf("%s: referencing platform-managed Secret %q is forbidden in Workspace namespaces", scope, name)
			}
			return nil
		}
		sec := &corev1.Secret{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, sec); err != nil {
			if apierrors.IsNotFound(err) {
				checked[name] = false
				return nil
			}
			return fmt.Errorf("%s: read Secret %q: %w", scope, name, err)
		}
		forbidden := isPlatformManagedSecret(sec)
		checked[name] = forbidden
		if forbidden {
			return fmt.Errorf("%s: referencing platform-managed Secret %q is forbidden in Workspace namespaces", scope, name)
		}
		return nil
	}

	for i := range ps.Volumes {
		v := &ps.Volumes[i]
		scope := fmt.Sprintf("volume %q", v.Name)
		if v.Secret != nil {
			if err := denyIfPlatformSecret(scope, v.Secret.SecretName); err != nil {
				return err
			}
		}
		if v.Projected != nil {
			for j := range v.Projected.Sources {
				if src := v.Projected.Sources[j].Secret; src != nil {
					if err := denyIfPlatformSecret(scope, src.Name); err != nil {
						return err
					}
				}
			}
		}
	}

	checkEnvAndEnvFrom := func(scope string, env []corev1.EnvVar, envFrom []corev1.EnvFromSource) error {
		for i := range env {
			if vf := env[i].ValueFrom; vf != nil && vf.SecretKeyRef != nil {
				if err := denyIfPlatformSecret(scope, vf.SecretKeyRef.Name); err != nil {
					return err
				}
			}
		}
		for i := range envFrom {
			if sr := envFrom[i].SecretRef; sr != nil {
				if err := denyIfPlatformSecret(scope, sr.Name); err != nil {
					return err
				}
			}
		}
		return nil
	}

	for i := range ps.Containers {
		cSpec := &ps.Containers[i]
		if err := checkEnvAndEnvFrom(fmt.Sprintf("container %q", cSpec.Name), cSpec.Env, cSpec.EnvFrom); err != nil {
			return err
		}
	}
	for i := range ps.InitContainers {
		cSpec := &ps.InitContainers[i]
		if err := checkEnvAndEnvFrom(fmt.Sprintf("initContainer %q", cSpec.Name), cSpec.Env, cSpec.EnvFrom); err != nil {
			return err
		}
	}
	for i := range ps.EphemeralContainers {
		cSpec := &ps.EphemeralContainers[i]
		if err := checkEnvAndEnvFrom(fmt.Sprintf("ephemeralContainer %q", cSpec.Name), cSpec.Env, cSpec.EnvFrom); err != nil {
			return err
		}
	}
	return nil
}

func isJuiceFSStorageClass(ctx context.Context, c client.Reader, scName string, scCache map[string]bool) (bool, error) {
	scName = strings.TrimSpace(scName)
	if scName == "" {
		return false, nil
	}
	if strings.HasPrefix(scName, juiceFSClassPrefix) {
		return true, nil
	}
	if cached, ok := scCache[scName]; ok {
		return cached, nil
	}
	sc := &storagev1.StorageClass{}
	if err := c.Get(ctx, types.NamespacedName{Name: scName}, sc); err != nil {
		if apierrors.IsNotFound(err) {
			scCache[scName] = false
			return false, nil
		}
		return false, fmt.Errorf("read StorageClass %q: %w", scName, err)
	}
	isJFS := sc.Provisioner == juiceFSProvisioner
	scCache[scName] = isJFS
	return isJFS, nil
}

func isJuiceFSPVC(ctx context.Context, pvcReader, scReader client.Reader, namespace, claimName string, scCache map[string]bool) (bool, error) {
	pvc := &corev1.PersistentVolumeClaim{}
	if err := pvcReader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: claimName}, pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read PVC %q: %w", claimName, err)
	}
	if pvc.Annotations[annBetaStorageProv] == juiceFSProvisioner ||
		pvc.Annotations[annStorageProvisioner] == juiceFSProvisioner {
		return true, nil
	}
	if pvc.Spec.StorageClassName == nil {
		return false, nil
	}
	return isJuiceFSStorageClass(ctx, scReader, *pvc.Spec.StorageClassName, scCache)
}

func isJuiceFSVolumeSource(ctx context.Context, pvcReader, scReader client.Reader, namespace string, v *corev1.Volume, scCache map[string]bool) (bool, error) {
	if v.PersistentVolumeClaim != nil && strings.TrimSpace(v.PersistentVolumeClaim.ClaimName) != "" {
		return isJuiceFSPVC(ctx, pvcReader, scReader, namespace, v.PersistentVolumeClaim.ClaimName, scCache)
	}
	if v.Ephemeral != nil && v.Ephemeral.VolumeClaimTemplate != nil {
		tmpl := v.Ephemeral.VolumeClaimTemplate
		if tmpl.Annotations[annBetaStorageProv] == juiceFSProvisioner ||
			tmpl.Annotations[annStorageProvisioner] == juiceFSProvisioner {
			return true, nil
		}
		if tmpl.Spec.StorageClassName != nil {
			return isJuiceFSStorageClass(ctx, scReader, *tmpl.Spec.StorageClassName, scCache)
		}
	}
	return false, nil
}

func isValidJuiceFSMaskVolume(v *corev1.Volume) bool {
	if v.Projected == nil || len(v.Projected.Sources) != 1 {
		return false
	}
	cm := v.Projected.Sources[0].ConfigMap
	if cm == nil || cm.Name != naming.JuiceFSMaskConfigMapName || len(cm.Items) != 1 {
		return false
	}
	return cm.Items[0].Key == juiceFSMaskKey && cm.Items[0].Path == juiceFSMaskKey
}

func findJuiceFSVolumes(ctx context.Context, pvcReader, scReader client.Reader, namespace string, volumes []corev1.Volume) (map[string]bool, error) {
	scCache := map[string]bool{}
	juiceVols := map[string]bool{}
	for i := range volumes {
		v := &volumes[i]
		isJFS, err := isJuiceFSVolumeSource(ctx, pvcReader, scReader, namespace, v, scCache)
		if err != nil {
			return nil, err
		}
		if isJFS {
			juiceVols[v.Name] = true
		}
	}
	return juiceVols, nil
}

func maskContainerJuiceFSMounts(scope string, juiceVols map[string]bool, mounts *[]corev1.VolumeMount) (bool, error) {
	existing := map[string]bool{}
	for i := range *mounts {
		existing[path.Clean((*mounts)[i].MountPath)] = true
	}
	var additions []corev1.VolumeMount
	for i := range *mounts {
		vm := (*mounts)[i]
		if !juiceVols[vm.Name] {
			continue
		}
		cleanSub := strings.Trim(path.Clean("/"+vm.SubPath), "/")
		if cleanSub == juiceFSConfigFilename ||
			strings.HasPrefix(cleanSub, juiceFSConfigFilename+"/") {
			return false, fmt.Errorf("%s: mounting JuiceFS internal file %s via subPath is forbidden", scope, juiceFSConfigFilename)
		}
		// subPathExpr is expanded by the kubelet from env vars at container
		// start, so a value like "$(SUBDIR)" cannot be checked statically and
		// would let a tenant reach .config despite the mask below.
		if vm.SubPathExpr != "" {
			return false, fmt.Errorf("%s: subPathExpr is not allowed on JuiceFS volumes, use subPath instead", scope)
		}
		if cleanSub != "" {
			continue
		}
		maskPath := path.Join(path.Clean(vm.MountPath), juiceFSConfigFilename)
		if existing[maskPath] {
			continue
		}
		existing[maskPath] = true
		additions = append(additions, corev1.VolumeMount{
			Name:      naming.JuiceFSMaskConfigMapName,
			MountPath: maskPath,
			SubPath:   juiceFSMaskKey,
			ReadOnly:  true,
		})
	}
	if len(additions) == 0 {
		return false, nil
	}
	*mounts = append(*mounts, additions...)
	return true, nil
}

func ensureJuiceFSMaskVolume(pod *corev1.Pod) error {
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].Name == naming.JuiceFSMaskConfigMapName {
			if !isValidJuiceFSMaskVolume(&pod.Spec.Volumes[i]) {
				return fmt.Errorf("volume name %q is reserved for platform JuiceFS masking", naming.JuiceFSMaskConfigMapName)
			}
			return nil
		}
	}
	mode := juiceFSMaskDefaultMode
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: naming.JuiceFSMaskConfigMapName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				DefaultMode: &mode,
				Sources: []corev1.VolumeProjection{{
					ConfigMap: &corev1.ConfigMapProjection{
						LocalObjectReference: corev1.LocalObjectReference{Name: naming.JuiceFSMaskConfigMapName},
						Items: []corev1.KeyToPath{{
							Key:  juiceFSMaskKey,
							Path: juiceFSMaskKey,
						}},
					},
				}},
			},
		},
	})
	return nil
}

// maskJuiceFSConfigMounts masks JuiceFS virtual .config files inside every
// container, initContainer, and ephemeralContainer that mounts a JuiceFS PVC
// root by injecting a read-only projected empty-file volumeMount at
// <mountPath>/.config. Direct subPath mounts targeting .config are rejected.
func maskJuiceFSConfigMountsWithCatalog(ctx context.Context, pvcReader, scReader client.Reader, namespace string, pod *corev1.Pod) (bool, error) {
	if pvcReader == nil || namespace == "" || pod == nil || len(pod.Spec.Volumes) == 0 {
		return false, nil
	}
	if scReader == nil {
		scReader = pvcReader
	}
	juiceVols, err := findJuiceFSVolumes(ctx, pvcReader, scReader, namespace, pod.Spec.Volumes)
	if err != nil || len(juiceVols) == 0 {
		return false, err
	}

	changed := false
	for i := range pod.Spec.Containers {
		cChanged, mErr := maskContainerJuiceFSMounts(fmt.Sprintf("container %q", pod.Spec.Containers[i].Name), juiceVols, &pod.Spec.Containers[i].VolumeMounts)
		if mErr != nil {
			return false, mErr
		}
		changed = changed || cChanged
	}
	for i := range pod.Spec.InitContainers {
		cChanged, mErr := maskContainerJuiceFSMounts(fmt.Sprintf("initContainer %q", pod.Spec.InitContainers[i].Name), juiceVols, &pod.Spec.InitContainers[i].VolumeMounts)
		if mErr != nil {
			return false, mErr
		}
		changed = changed || cChanged
	}
	for i := range pod.Spec.EphemeralContainers {
		cChanged, mErr := maskContainerJuiceFSMounts(fmt.Sprintf("ephemeralContainer %q", pod.Spec.EphemeralContainers[i].Name), juiceVols, &pod.Spec.EphemeralContainers[i].VolumeMounts)
		if mErr != nil {
			return false, mErr
		}
		changed = changed || cChanged
	}
	if !changed {
		return false, nil
	}
	if err := ensureJuiceFSMaskVolume(pod); err != nil {
		return false, err
	}
	return true, nil
}
