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

package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

type fakeCoreClient struct {
	workspaces *fakeResourceStore[v1.Workspace, v1.WorkspaceList]
	pools      *fakeResourceStore[v1.ResourcePool, v1.ResourcePoolList]
	instTypes  *fakeResourceStore[v1.InstanceType, v1.InstanceTypeList]
	templates  *fakeResourceStore[v1.WorkspaceTemplate, v1.WorkspaceTemplateList]
}

func newFakeCoreClient(objs ...runtime.Object) *fakeCoreClient {
	c := &fakeCoreClient{
		workspaces: newFakeResourceStore[v1.Workspace, v1.WorkspaceList](
			"workspaces",
			func(l *v1.WorkspaceList, items []v1.Workspace) { l.Items = items },
		),
		pools: newFakeResourceStore[v1.ResourcePool, v1.ResourcePoolList](
			"resourcepools",
			func(l *v1.ResourcePoolList, items []v1.ResourcePool) { l.Items = items },
		),
		instTypes: newFakeResourceStore[v1.InstanceType, v1.InstanceTypeList](
			"instancetypes",
			func(l *v1.InstanceTypeList, items []v1.InstanceType) { l.Items = items },
		),
		templates: newFakeResourceStore[v1.WorkspaceTemplate, v1.WorkspaceTemplateList](
			"workspacetemplates",
			func(l *v1.WorkspaceTemplateList, items []v1.WorkspaceTemplate) { l.Items = items },
		),
	}
	for _, obj := range objs {
		switch o := obj.(type) {
		case *v1.Workspace:
			c.workspaces.put(o.Name, o)
		case *v1.ResourcePool:
			c.pools.put(o.Name, o)
		case *v1.InstanceType:
			c.instTypes.put(o.Name, o)
		case *v1.WorkspaceTemplate:
			c.templates.put(o.Name, o)
		}
	}
	return c
}

func (c *fakeCoreClient) Workspaces() ResourceClient[v1.Workspace, v1.WorkspaceList] {
	return c.workspaces
}

func (c *fakeCoreClient) ResourcePools() ResourceClient[v1.ResourcePool, v1.ResourcePoolList] {
	return c.pools
}

func (c *fakeCoreClient) InstanceTypes() ResourceClient[v1.InstanceType, v1.InstanceTypeList] {
	return c.instTypes
}

func (c *fakeCoreClient) WorkspaceTemplates() ResourceClient[v1.WorkspaceTemplate, v1.WorkspaceTemplateList] {
	return c.templates
}

type fakeResourceStore[T any, L any] struct {
	mu       sync.RWMutex
	resource string
	items    map[string][]byte
	setItems func(*L, []T)
}

func newFakeResourceStore[T any, L any](resource string, setItems func(*L, []T)) *fakeResourceStore[T, L] {
	return &fakeResourceStore[T, L]{
		resource: resource,
		items:    map[string][]byte{},
		setItems: setItems,
	}
}

func (s *fakeResourceStore[T, L]) gr() schema.GroupResource {
	return schema.GroupResource{Group: v1.GroupVersion.Group, Resource: s.resource}
}

func (s *fakeResourceStore[T, L]) put(name string, obj *T) {
	raw, err := json.Marshal(obj)
	if err != nil {
		panic(fmt.Sprintf("marshal %s/%s: %v", s.resource, name, err))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[name] = raw
}

func (s *fakeResourceStore[T, L]) Get(_ context.Context, name string) (*T, error) {
	s.mu.RLock()
	raw, ok := s.items[name]
	s.mu.RUnlock()
	if !ok {
		return nil, apierrors.NewNotFound(s.gr(), name)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (s *fakeResourceStore[T, L]) List(_ context.Context) (*L, error) {
	s.mu.RLock()
	raws := make([][]byte, 0, len(s.items))
	for _, r := range s.items {
		raws = append(raws, r)
	}
	s.mu.RUnlock()

	items := make([]T, 0, len(raws))
	for _, raw := range raws {
		var item T
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	var out L
	s.setItems(&out, items)
	return &out, nil
}

func (s *fakeResourceStore[T, L]) Create(_ context.Context, obj *T) (*T, error) {
	metaObj, ok := any(obj).(metav1.Object)
	if !ok || metaObj.GetName() == "" {
		return nil, fmt.Errorf("%s create requires metadata.name", s.resource)
	}
	name := metaObj.GetName()
	raw, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.items[name]; exists {
		return nil, apierrors.NewAlreadyExists(s.gr(), name)
	}
	s.items[name] = raw
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (s *fakeResourceStore[T, L]) Update(_ context.Context, obj *T) (*T, error) {
	metaObj, ok := any(obj).(metav1.Object)
	if !ok || metaObj.GetName() == "" {
		return nil, fmt.Errorf("%s update requires metadata.name", s.resource)
	}
	name := metaObj.GetName()
	raw, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.items[name]; !exists {
		return nil, apierrors.NewNotFound(s.gr(), name)
	}
	s.items[name] = raw
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (s *fakeResourceStore[T, L]) Patch(_ context.Context, name string, _ types.PatchType, data []byte) (*T, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, exists := s.items[name]
	if !exists {
		return nil, apierrors.NewNotFound(s.gr(), name)
	}
	var baseMap map[string]any
	if err := json.Unmarshal(raw, &baseMap); err != nil {
		return nil, err
	}
	var patchMap map[string]any
	if err := json.Unmarshal(data, &patchMap); err != nil {
		return nil, err
	}
	merged := mergeJSONMaps(baseMap, patchMap)
	mergedRaw, err := json.Marshal(merged)
	if err != nil {
		return nil, err
	}
	s.items[name] = mergedRaw
	var out T
	if err := json.Unmarshal(mergedRaw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (s *fakeResourceStore[T, L]) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.items[name]; !exists {
		return apierrors.NewNotFound(s.gr(), name)
	}
	delete(s.items, name)
	return nil
}

func mergeJSONMaps(base, patch map[string]any) map[string]any {
	out := maps.Clone(base)
	if out == nil {
		out = map[string]any{}
	}
	for k, v := range patch {
		if v == nil {
			delete(out, k)
			continue
		}
		if patchSub, ok := v.(map[string]any); ok {
			if baseSub, ok2 := out[k].(map[string]any); ok2 {
				out[k] = mergeJSONMaps(baseSub, patchSub)
				continue
			}
		}
		out[k] = v
	}
	return out
}
