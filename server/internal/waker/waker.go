// Package waker holds murmel's only real logic: scale a Deployment up when
// the plugin reports a request for it, and back to zero once no request has
// been reported for its idle timeout.
//
// Which Deployments murmel may touch is decided on the Deployment itself, by
// a label, not by the plugin configuration. Anyone who can create a Traefik
// Middleware can point it at any namespace/name; only Deployments their
// owners have labelled can actually be scaled.
package waker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aeondera/traefik-murmel/server/internal/kube"
)

const (
	// LabelEnabled must be "true" on a Deployment for murmel to scale it.
	LabelEnabled = "traefik-murmel.aeondera.io/enabled"
	// AnnotationIdleTimeout overrides the server's default idle timeout for
	// one Deployment, as a Go duration ("15m").
	AnnotationIdleTimeout = "traefik-murmel.aeondera.io/idle-timeout"
	// AnnotationReplicas is the replica count to wake up to. Default 1.
	AnnotationReplicas = "traefik-murmel.aeondera.io/replicas"
)

// Status is what Wake reports back to the plugin.
type Status string

const (
	// Ready means at least one replica is ready to serve.
	Ready Status = "ready"
	// Starting means the Deployment has been (or is being) scaled up.
	Starting Status = "starting"
)

var (
	// ErrNotFound means the Deployment does not exist.
	ErrNotFound = errors.New("deployment not found")
	// ErrNotEnabled means the Deployment lacks LabelEnabled=true.
	ErrNotEnabled = errors.New("deployment is not enabled for murmel (label " + LabelEnabled + "=true)")
)

// Kube is the subset of the Kubernetes API murmel uses.
type Kube interface {
	GetDeployment(ctx context.Context, namespace, name string) (kube.Deployment, error)
	ListDeployments(ctx context.Context, labelSelector string) ([]kube.Deployment, error)
	Scale(ctx context.Context, namespace, name string, replicas int32) error
}

// Waker tracks when each enabled Deployment was last used.
type Waker struct {
	kube        Kube
	defaultIdle time.Duration
	log         *slog.Logger
	now         func() time.Time

	mu       sync.Mutex
	lastSeen map[string]time.Time // "namespace/name" -> last reported request

	wakeups    atomic.Int64
	scaleDowns atomic.Int64
	errors     atomic.Int64
}

// New returns a Waker. defaultIdle applies to Deployments without
// AnnotationIdleTimeout.
func New(k Kube, defaultIdle time.Duration, log *slog.Logger) *Waker {
	return &Waker{
		kube:        k,
		defaultIdle: defaultIdle,
		log:         log,
		now:         time.Now,
		lastSeen:    map[string]time.Time{},
	}
}

func key(namespace, name string) string { return namespace + "/" + name }

// Wake records a request for namespace/name and scales it up if it is at
// zero.
func (w *Waker) Wake(ctx context.Context, namespace, name string) (Status, error) {
	d, err := w.kube.GetDeployment(ctx, namespace, name)
	if errors.Is(err, kube.ErrNotFound) {
		return "", ErrNotFound
	}
	if err != nil {
		w.errors.Add(1)
		return "", err
	}
	if d.Labels[LabelEnabled] != "true" {
		return "", ErrNotEnabled
	}

	w.mu.Lock()
	w.lastSeen[key(namespace, name)] = w.now()
	w.mu.Unlock()

	if d.Replicas == 0 {
		replicas := w.wakeReplicas(d)
		if err := w.kube.Scale(ctx, namespace, name, replicas); err != nil {
			w.errors.Add(1)
			return "", fmt.Errorf("scaling %s/%s to %d: %w", namespace, name, replicas, err)
		}
		w.wakeups.Add(1)
		w.log.Info("woke deployment", "namespace", namespace, "name", name, "replicas", replicas)
		return Starting, nil
	}
	if d.ReadyReplicas > 0 {
		return Ready, nil
	}
	return Starting, nil
}

// Reap scales every enabled Deployment that has been idle for its timeout
// down to zero.
//
// A running Deployment murmel has not seen a request for yet — after a
// server restart, or after someone scaled it up by hand — starts its idle
// clock at the first Reap that sees it, rather than being put to sleep at
// once.
func (w *Waker) Reap(ctx context.Context) error {
	deployments, err := w.kube.ListDeployments(ctx, LabelEnabled+"=true")
	if err != nil {
		w.errors.Add(1)
		return fmt.Errorf("listing deployments: %w", err)
	}

	now := w.now()
	present := make(map[string]bool, len(deployments))
	var idle []kube.Deployment

	w.mu.Lock()
	for _, d := range deployments {
		k := key(d.Namespace, d.Name)
		if d.Replicas == 0 {
			delete(w.lastSeen, k)
			continue
		}
		present[k] = true
		last, ok := w.lastSeen[k]
		if !ok {
			w.lastSeen[k] = now
			continue
		}
		if now.Sub(last) >= w.idleTimeout(d) {
			idle = append(idle, d)
		}
	}
	// Forget Deployments that were deleted or lost the label.
	for k := range w.lastSeen {
		if !present[k] {
			delete(w.lastSeen, k)
		}
	}
	w.mu.Unlock()

	var errs []error
	for _, d := range idle {
		k := key(d.Namespace, d.Name)

		// Re-check under the lock: a request may have come in while the
		// list was being processed.
		w.mu.Lock()
		last := w.lastSeen[k]
		stillIdle := w.now().Sub(last) >= w.idleTimeout(d)
		w.mu.Unlock()
		if !stillIdle {
			continue
		}

		if err := w.kube.Scale(ctx, d.Namespace, d.Name, 0); err != nil {
			w.errors.Add(1)
			errs = append(errs, fmt.Errorf("scaling %s to 0: %w", k, err))
			continue
		}
		w.mu.Lock()
		delete(w.lastSeen, k)
		w.mu.Unlock()
		w.scaleDowns.Add(1)
		w.log.Info("put deployment to sleep", "namespace", d.Namespace, "name", d.Name,
			"idle", w.now().Sub(last).Round(time.Second).String())
	}
	return errors.Join(errs...)
}

// Run calls Reap every interval until ctx is done.
func (w *Waker) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := w.Reap(ctx); err != nil && ctx.Err() == nil {
			w.log.Error("reap", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Waker) idleTimeout(d kube.Deployment) time.Duration {
	v, ok := d.Annotations[AnnotationIdleTimeout]
	if !ok {
		return w.defaultIdle
	}
	idle, err := time.ParseDuration(v)
	if err != nil || idle <= 0 {
		w.log.Warn("ignoring invalid idle timeout", "namespace", d.Namespace, "name", d.Name,
			"annotation", AnnotationIdleTimeout, "value", v)
		return w.defaultIdle
	}
	return idle
}

func (w *Waker) wakeReplicas(d kube.Deployment) int32 {
	v, ok := d.Annotations[AnnotationReplicas]
	if !ok {
		return 1
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil || n < 1 {
		w.log.Warn("ignoring invalid replica count", "namespace", d.Namespace, "name", d.Name,
			"annotation", AnnotationReplicas, "value", v)
		return 1
	}
	return int32(n)
}

// Stats is a snapshot for the metrics endpoint.
type Stats struct {
	Wakeups    int64
	ScaleDowns int64
	Errors     int64
	Tracked    int
}

// Stats returns the counters since start.
func (w *Waker) Stats() Stats {
	w.mu.Lock()
	tracked := len(w.lastSeen)
	w.mu.Unlock()
	return Stats{
		Wakeups:    w.wakeups.Load(),
		ScaleDowns: w.scaleDowns.Load(),
		Errors:     w.errors.Load(),
		Tracked:    tracked,
	}
}
