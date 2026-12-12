package platform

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
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: ConfigMapName},
		Data:       map[string]string{ConfigKey: "namespacePrefix: old-\n"},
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

	// The cache holds the old config until it is invalidated.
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
			Name:            ConfigMapName,
			ResourceVersion: "100",
		},
		Data: map[string]string{ConfigKey: "namespacePrefix: rv-\n"},
	}
	c := fake.NewClientBuilder().WithObjects(cm).Build()
	l := &Loader{Reader: c, Namespace: "workspace-system", TTL: time.Millisecond}

	first, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("first Get: %v", err)
	}
	time.Sleep(5 * time.Millisecond)

	// TTL expired, but ResourceVersion is unchanged -> returns identical *Config pointer without re-parsing.
	second, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("second Get: %v", err)
	}
	if first != second {
		t.Fatalf("expected ResourceVersion short-circuit to reuse *Config pointer")
	}

	// Updating the ConfigMap bumps ResourceVersion -> parses new Config.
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
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: ConfigMapName},
		Data:       map[string]string{ConfigKey: "namespacePrefix: sf-\n"},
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
	results := make([]*Config, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = l.Get(context.Background())
		}(i)
	}

	// Wait until leader enters Reader.Get.
	<-br.entered

	// A follower with a short timeout must unblock on its own ctx cancellation.
	cancelCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := l.Get(cancelCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected cancelled follower to return DeadlineExceeded, got %v", err)
	}

	// Release single-flight leader: all 32 workers share ONE API server Get call.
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
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: ConfigMapName},
		Data:       map[string]string{ConfigKey: "namespacePrefix: stale-\n"},
	}
	base := fake.NewClientBuilder().WithObjects(cm).Build()
	br := &blockingReader{
		Reader:  base,
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	l := &Loader{Reader: br, Namespace: "workspace-system"}

	done := make(chan error, 1)
	go func() {
		_, err := l.Get(context.Background())
		done <- err
	}()
	<-br.entered

	// Update ConfigMap and invalidate while first fetch is still blocked.
	update(t, base, "namespacePrefix: fresh-\n")
	l.Invalidate()
	close(br.release)
	if err := <-done; err != nil {
		t.Fatalf("first Get failed: %v", err)
	}

	// Next Get must NOT see stale cached value from pre-invalidation flight.
	cfg, err := l.Get(context.Background())
	if err != nil {
		t.Fatalf("post-invalidation Get: %v", err)
	}
	if cfg.NamespacePrefix != "fresh-" {
		t.Fatalf("got prefix %q after concurrent Invalidate, want fresh-", cfg.NamespacePrefix)
	}
}

func TestLoaderLastKnownGoodFallback(t *testing.T) {
	ctx := context.Background()

	// Cold start with invalid YAML must return an error (no prior LKG).
	badCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: ConfigMapName},
		Data:       map[string]string{ConfigKey: "ingress:\n  port: 99999\n"},
	}
	coldLoader := &Loader{Reader: fake.NewClientBuilder().WithObjects(badCM).Build(), Namespace: "workspace-system"}
	if _, err := coldLoader.Get(ctx); err == nil {
		t.Fatal("expected cold-start invalid config to return error")
	}

	// Warm loader with valid config, then corrupt the ConfigMap and reload.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: ConfigMapName},
		Data:       map[string]string{ConfigKey: "namespacePrefix: lkg-\n"},
	}
	c := fake.NewClientBuilder().WithObjects(cm).Build()
	l := &Loader{Reader: c, Namespace: "workspace-system", TTL: time.Millisecond}

	good, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("initial Get: %v", err)
	}
	if good.NamespacePrefix != "lkg-" {
		t.Fatalf("initial prefix = %q, want lkg-", good.NamespacePrefix)
	}

	// Corrupt the ConfigMap and force reload via TTL expiry.
	update(t, c, "ingress:\n  port: 99999\n")
	time.Sleep(5 * time.Millisecond)

	fallback, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("expected LKG fallback without error on reload, got %v", err)
	}
	if fallback != good || fallback.NamespacePrefix != "lkg-" {
		t.Fatalf("expected LKG config pointer, got %+v", fallback)
	}

	// Even after Invalidate, LKG fallback still protects against invalid YAML.
	l.Invalidate()
	fallbackAfterInv, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("expected LKG fallback after Invalidate, got %v", err)
	}
	if fallbackAfterInv != good {
		t.Fatalf("expected LKG config after Invalidate")
	}

	// Once fixed, the next reload picks up the new valid config.
	update(t, c, "namespacePrefix: recovered-\n")
	l.Invalidate()
	recovered, err := l.Get(ctx)
	if err != nil {
		t.Fatalf("recovered Get: %v", err)
	}
	if recovered.NamespacePrefix != "recovered-" {
		t.Fatalf("recovered prefix = %q, want recovered-", recovered.NamespacePrefix)
	}
}

func BenchmarkLoaderGetParallel(b *testing.B) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workspace-system", Name: ConfigMapName},
		Data:       map[string]string{ConfigKey: "namespacePrefix: ws-\n"},
	}
	c := fake.NewClientBuilder().WithObjects(cm).Build()
	l := &Loader{Reader: c, Namespace: "workspace-system"}
	ctx := context.Background()
	if _, err := l.Get(ctx); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			cfg, err := l.Get(ctx)
			if err != nil || cfg == nil {
				b.Fatalf("unexpected Get result: %v %v", cfg, err)
			}
		}
	})
}

func update(t *testing.T, c client.Client, data string) {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "workspace-system", Name: ConfigMapName}, cm); err != nil {
		t.Fatal(err)
	}
	cm.Data[ConfigKey] = data
	if err := c.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
}
