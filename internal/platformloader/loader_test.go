package platformloader

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/scclabs/workspace/pkg/platform"
)

func TestLoaderFallbackWhenMissing(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().Build()
	l := &Loader{Reader: c, Namespace: "workspace-system"}

	cfg, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("expected zero-config fallback without error, got %v", err)
	}
	if cfg.PodSecurity.Enforce != "baseline" || cfg.InstanceTypes.Reserved.CPU.String() != "2" ||
		cfg.Compute.DefaultHotSpareNodes != 1 {
		t.Fatalf("unexpected fallback defaults: %+v", cfg)
	}
}

func TestLoaderInvalidate(t *testing.T) {
	ctx := context.Background()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: platform.ConfigMapName},
		Data:       map[string]string{platform.ConfigKey: "namespacePrefix: old-\n"},
	}
	c := fake.NewClientBuilder().WithObjects(cm).Build()
	l := &Loader{Reader: c, Namespace: "workspace-system"}

	prefix := func() string {
		t.Helper()
		cfg, err := l.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return cfg.NamespacePrefix
	}
	if got := prefix(); got != "old-" {
		t.Fatalf("prefix = %q, want old-", got)
	}

	update(t, c, "namespacePrefix: new-\n")
	if got := prefix(); got != "old-" {
		t.Fatalf("cached prefix = %q, want old- before invalidation", got)
	}

	l.Invalidate()
	if got := prefix(); got != "new-" {
		t.Fatalf("prefix after invalidation = %q, want new-", got)
	}
}

func TestLoaderResourceVersionShortCircuit(t *testing.T) {
	ctx := context.Background()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "workspace-system",
			Name:            platform.ConfigMapName,
			ResourceVersion: "100",
		},
		Data: map[string]string{platform.ConfigKey: "namespacePrefix: rv-\n"},
	}
	c := fake.NewClientBuilder().WithObjects(cm).Build()
	l := &Loader{Reader: c, Namespace: "workspace-system", TTL: time.Millisecond}

	first, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("first Get: %v", err)
	}
	time.Sleep(5 * time.Millisecond)

	second, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("second Get: %v", err)
	}
	if first != second {
		t.Fatalf("expected ResourceVersion short-circuit to reuse *Config pointer")
	}

	update(t, c, "namespacePrefix: rv2-\n")
	time.Sleep(5 * time.Millisecond)
	third, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("third Get: %v", err)
	}
	if third == first || third.NamespacePrefix != "rv2-" {
		t.Fatalf("expected new *Config with prefix rv2-, got %+v", third)
	}
}

type blockingReader struct {
	client.Reader
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (b *blockingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	b.calls.Add(1)
	if b.entered != nil {
		select {
		case b.entered <- struct{}{}:
		default:
		}
	}
	if b.release != nil {
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.Reader.Get(ctx, key, obj, opts...)
}

func TestLoaderSingleFlightAndContextCancellation(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: platform.ConfigMapName},
		Data:       map[string]string{platform.ConfigKey: "namespacePrefix: sf-\n"},
	}
	base := fake.NewClientBuilder().WithObjects(cm).Build()
	br := &blockingReader{
		Reader:  base,
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	l := &Loader{Reader: br, Namespace: "workspace-system"}

	const workers = 32
	var wg sync.WaitGroup
	results := make([]*platform.Config, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = l.Get(context.Background())
		}(i)
	}

	<-br.entered

	cancelCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := l.Get(cancelCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected cancelled follower to return DeadlineExceeded, got %v", err)
	}

	close(br.release)
	wg.Wait()

	if got := br.calls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 Reader.Get under single-flight, got %d", got)
	}
	for i := range workers {
		if errs[i] != nil || results[i] == nil || results[i].NamespacePrefix != "sf-" {
			t.Fatalf("worker %d: cfg=%v err=%v", i, results[i], errs[i])
		}
		if results[i] != results[0] {
			t.Fatalf("worker %d got distinct *Config pointer", i)
		}
	}
}

func TestLoaderInvalidateDuringInFlightRefresh(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: platform.ConfigMapName},
		Data:       map[string]string{platform.ConfigKey: "namespacePrefix: stale-\n"},
	}
	base := fake.NewClientBuilder().WithObjects(cm).Build()
	br := &blockingReader{
		Reader:  base,
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	l := &Loader{Reader: br, Namespace: "workspace-system"}

	type result struct {
		cfg *platform.Config
		err error
	}
	done := make(chan result, 2)
	for range 2 {
		go func() {
			cfg, err := l.Get(context.Background())
			done <- result{cfg: cfg, err: err}
		}()
	}
	<-br.entered
	time.Sleep(10 * time.Millisecond)

	// Update ConfigMap and invalidate while first fetch is still blocked.
	update(t, base, "namespacePrefix: fresh-\n")
	l.Invalidate()
	close(br.release)

	for i := range 2 {
		r := <-done
		if r.err != nil {
			t.Fatalf("caller %d failed: %v", i, r.err)
		}
		if r.cfg.NamespacePrefix != "fresh-" {
			t.Fatalf("caller %d got stale prefix %q after concurrent Invalidate, want fresh-", i, r.cfg.NamespacePrefix)
		}
	}
}

func TestLoaderLastKnownGoodFallbackAndValidityCallback(t *testing.T) {
	ctx := context.Background()

	badCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: platform.ConfigMapName},
		Data:       map[string]string{platform.ConfigKey: "ingress:\n  port: 99999\n"},
	}
	var valid atomic.Bool
	valid.Store(true)
	coldLoader := &Loader{
		Reader:           fake.NewClientBuilder().WithObjects(badCM).Build(),
		Namespace:        "workspace-system",
		OnValidityChange: func(v bool) { valid.Store(v) },
	}
	if _, err := coldLoader.Get(ctx); err == nil {
		t.Fatal("expected cold-start invalid config to return error")
	}
	if valid.Load() {
		t.Fatal("expected OnValidityChange(false) on invalid cold start")
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: platform.ConfigMapName},
		Data:       map[string]string{platform.ConfigKey: "namespacePrefix: lkg-\n"},
	}
	c := fake.NewClientBuilder().WithObjects(cm).Build()
	l := &Loader{
		Reader:           c,
		Namespace:        "workspace-system",
		TTL:              time.Millisecond,
		OnValidityChange: func(v bool) { valid.Store(v) },
	}

	good, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("initial Get: %v", err)
	}
	if !valid.Load() {
		t.Fatal("expected valid=true after initial valid Get")
	}

	update(t, c, "ingress:\n  port: 99999\n")
	time.Sleep(5 * time.Millisecond)

	fallback, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("expected LKG fallback without error on reload, got %v", err)
	}
	if fallback != good || fallback.NamespacePrefix != "lkg-" {
		t.Fatalf("expected LKG config pointer, got %+v", fallback)
	}
	if valid.Load() {
		t.Fatal("expected valid=false on LKG fallback")
	}

	update(t, c, "namespacePrefix: recovered-\n")
	l.Invalidate()
	recovered, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("recovered Get: %v", err)
	}
	if recovered.NamespacePrefix != "recovered-" || !valid.Load() {
		t.Fatalf("recovered = %+v valid=%v, want recovered- and true", recovered, valid.Load())
	}
}

func update(t *testing.T, c client.Client, data string) {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "workspace-system", Name: platform.ConfigMapName}, cm); err != nil {
		t.Fatal(err)
	}
	cm.Data[platform.ConfigKey] = data
	if err := c.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
}
