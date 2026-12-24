package platformloader

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/scclabs/workspace/pkg/platform"
)

const defaultCacheTTL = 15 * time.Second

// Load reads the platform ConfigMap via a controller-runtime Reader, returning
// default Parse(nil) config if the ConfigMap is absent.
func Load(ctx context.Context, c client.Reader, namespace string) (*platform.Config, error) {
	if c == nil {
		return nil, errors.New("platform config reader is nil")
	}
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: platform.ConfigMapName}, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return platform.Parse(nil)
		}
		return nil, fmt.Errorf("get platform config %s/%s: %w", namespace, platform.ConfigMapName, err)
	}
	return platform.Parse([]byte(cm.Data[platform.ConfigKey]))
}

type cachedConfig struct {
	cfg             *platform.Config
	resourceVersion string
	notFound        bool
	fetchedAt       time.Time
}

type refreshCall struct {
	done chan struct{}
	gen  uint64
	cfg  *platform.Config
	err  error
}

// Loader caches the platform config using a lock-free atomic fast path,
// ResourceVersion short-circuiting, epoch-safe invalidation, and single-flight refresh.
type Loader struct {
	Reader    client.Reader
	Namespace string
	// TTL optionally overrides the default 15s cache lifetime when positive.
	TTL time.Duration
	// OnValidityChange is invoked whenever ConfigMap parsing succeeds (true) or falls
	// back to last-known-good config (false), enabling Prometheus health alerting.
	OnValidityChange func(valid bool)

	cache     atomic.Pointer[cachedConfig]
	lkg       atomic.Pointer[platform.Config]
	refreshMu sync.Mutex
	inFlight  *refreshCall
	gen       uint64
}

func (l *Loader) ttl() time.Duration {
	if l.TTL > 0 {
		return l.TTL
	}
	return defaultCacheTTL
}

func (l *Loader) notifyValidity(valid bool) {
	if l.OnValidityChange != nil {
		l.OnValidityChange(valid)
	}
}

// Get returns the cached config via a lock-free atomic fast path, reloading it
// at most once per TTL (default 15 seconds) via single-flight refresh.
func (l *Loader) Get(ctx context.Context) (*platform.Config, error) {
	if snap := l.cache.Load(); snap != nil && snap.cfg != nil && time.Since(snap.fetchedAt) < l.ttl() {
		return snap.cfg, nil
	}
	return l.refresh(ctx)
}

func (l *Loader) refresh(ctx context.Context) (*platform.Config, error) {
	for {
		l.refreshMu.Lock()
		if snap := l.cache.Load(); snap != nil && snap.cfg != nil && time.Since(snap.fetchedAt) < l.ttl() {
			l.refreshMu.Unlock()
			return snap.cfg, nil
		}
		if call := l.inFlight; call != nil {
			l.refreshMu.Unlock()
			select {
			case <-call.done:
				l.refreshMu.Lock()
				curGen := l.gen
				l.refreshMu.Unlock()
				// If Invalidate() fired while this single-flight call was running, discard its
				// stale result and loop to perform a fresh load.
				if call.gen != curGen {
					continue
				}
				if call.err == nil {
					return call.cfg, nil
				}
				if ctx.Err() == nil && (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) {
					continue
				}
				return nil, call.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		startGen := l.gen
		prevSnap := l.cache.Load()
		call := &refreshCall{done: make(chan struct{}), gen: startGen}
		l.inFlight = call
		l.refreshMu.Unlock()

		res, err := func() (r fetchResult, fetchErr error) {
			defer func() {
				l.refreshMu.Lock()
				stale := l.gen != startGen
				if !stale && r.snap != nil && fetchErr == nil {
					l.cache.Store(r.snap)
				}
				if !stale && r.lkgCfg != nil {
					l.lkg.Store(r.lkgCfg)
				}
				if !stale && r.hasValidity {
					l.notifyValidity(r.valid)
				}
				if l.inFlight == call {
					l.inFlight = nil
				}
				close(call.done)
				l.refreshMu.Unlock()
			}()
			r, fetchErr = l.fetch(ctx, prevSnap)
			if fetchErr == nil && r.snap != nil {
				call.cfg = r.snap.cfg
			} else {
				call.err = fetchErr
			}
			return r, fetchErr
		}()

		l.refreshMu.Lock()
		stale := l.gen != startGen
		l.refreshMu.Unlock()

		if stale {
			continue
		}
		if err != nil {
			return nil, err
		}
		return res.snap.cfg, nil
	}
}

type fetchResult struct {
	snap        *cachedConfig
	lkgCfg      *platform.Config
	hasValidity bool
	valid       bool
}

func (l *Loader) fetch(ctx context.Context, prev *cachedConfig) (fetchResult, error) {
	if l.Reader == nil {
		return fetchResult{}, errors.New("platformloader.Loader.Reader is nil")
	}
	cm := &corev1.ConfigMap{}
	err := l.Reader.Get(ctx, types.NamespacedName{Namespace: l.Namespace, Name: platform.ConfigMapName}, cm)
	if err != nil {
		if apierrors.IsNotFound(err) {
			if prev != nil && prev.notFound && prev.cfg != nil {
				return fetchResult{
					snap:        &cachedConfig{cfg: prev.cfg, notFound: true, fetchedAt: time.Now()},
					lkgCfg:      prev.cfg,
					hasValidity: true,
					valid:       true,
				}, nil
			}
			cfg, parseErr := platform.Parse(nil)
			if parseErr != nil {
				return fetchResult{}, parseErr
			}
			return fetchResult{
				snap:        &cachedConfig{cfg: cfg, notFound: true, fetchedAt: time.Now()},
				lkgCfg:      cfg,
				hasValidity: true,
				valid:       true,
			}, nil
		}
		return fetchResult{}, fmt.Errorf("get platform config %s/%s: %w", l.Namespace, platform.ConfigMapName, err)
	}
	if prev != nil && !prev.notFound && prev.cfg != nil &&
		cm.ResourceVersion != "" && cm.ResourceVersion == prev.resourceVersion {
		return fetchResult{
			snap: &cachedConfig{
				cfg:             prev.cfg,
				resourceVersion: cm.ResourceVersion,
				fetchedAt:       time.Now(),
			},
		}, nil
	}
	cfg, err := platform.Parse([]byte(cm.Data[platform.ConfigKey]))
	if err != nil {
		var fallback *platform.Config
		if prev != nil && prev.cfg != nil {
			fallback = prev.cfg
		} else {
			fallback = l.lkg.Load()
		}
		if fallback != nil {
			log.FromContext(ctx).Error(
				err,
				"Failed to parse platform ConfigMap; falling back to last-known-good config",
				"namespace", l.Namespace,
				"configMap", platform.ConfigMapName,
			)
			return fetchResult{
				snap: &cachedConfig{
					cfg:       fallback,
					fetchedAt: time.Now(),
				},
				hasValidity: true,
				valid:       false,
			}, nil
		}
		return fetchResult{hasValidity: true, valid: false}, err
	}
	return fetchResult{
		snap: &cachedConfig{
			cfg:             cfg,
			resourceVersion: cm.ResourceVersion,
			fetchedAt:       time.Now(),
		},
		lkgCfg:      cfg,
		hasValidity: true,
		valid:       true,
	}, nil
}

// Invalidate drops the cached config so that the next Get (and any concurrent waiters
// on a stale in-flight load) reads the ConfigMap again immediately.
func (l *Loader) Invalidate() {
	if l == nil {
		return
	}
	l.refreshMu.Lock()
	l.gen++
	l.inFlight = nil
	l.cache.Store(nil)
	l.refreshMu.Unlock()
}
