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

const (
	// MinIdleTimeout is the shortest idle timeout murmel accepts. The plugin
	// reports a Deployment in use only every reportInterval (10s by
	// default) and trusts a "ready" for as long; an idle timeout near that
	// would put a Deployment to sleep while it is being used.
	MinIdleTimeout = time.Minute

	// cacheFor is how long the answer of one GetDeployment is reused for
	// further Wake calls. /v1/wake is unauthenticated and every held request
	// polls it; this keeps the load on the API server independent of the
	// number of callers, and is short enough not to hide "ready" for long.
	cacheFor = 500 * time.Millisecond

	// callTimeout bounds one check of a Deployment. The check runs on its
	// own, not on the caller's context: a caller that gives up must neither
	// abort a scale-up that others are waiting for nor count as an API
	// error.
	callTimeout = 10 * time.Second

	// answerWithin is how long a Wake waits for a check before it answers
	// with what was last known about the Deployment. The plugin gives up on
	// a call after 5s and would then pass requests on unchecked, so an
	// answer has to be on its way well before that even when the API is
	// slow.
	answerWithin = 3 * time.Second
)

// Waker tracks when each enabled Deployment was last used.
type Waker struct {
	kube        Kube
	defaultIdle time.Duration
	log         *slog.Logger
	now         func() time.Time
	// answerWithin is the constant of that name, a field so tests can
	// shorten it.
	answerWithin time.Duration

	// mu guards entries and everything in them. It is never held across a
	// Kubernetes API call; calls for one Deployment are serialized through
	// entry.call and entry.scaling instead.
	mu      sync.Mutex
	entries map[string]*entry // "namespace/name"

	wakeups    atomic.Int64
	scaleDowns atomic.Int64
	errors     atomic.Int64
}

// entry is what the Waker knows about one Deployment.
type entry struct {
	lastSeen time.Time // last reported request, or when Reap first saw it running
	// known is set once the Deployment has been seen to exist with the
	// label. Until then the entry belongs to a Wake still checking, and is
	// dropped again if the check fails: the endpoint is unauthenticated,
	// and names that do not exist must not pile up.
	known bool

	call    *call         // the check in progress, shared by concurrent Wakes
	scaling chan struct{} // closed when the scale-down in progress has finished

	status    Status    // answer of the last successful check
	checkedAt time.Time // zero when there is no answer to reuse
}

// call is one check of a Deployment that several Wakes wait for.
type call struct {
	done   chan struct{}
	after  chan struct{} // a scale-down to wait for first, or nil
	status Status
	err    error
}

// New returns a Waker. defaultIdle applies to Deployments without
// AnnotationIdleTimeout; it is raised to MinIdleTimeout if shorter.
func New(k Kube, defaultIdle time.Duration, log *slog.Logger) *Waker {
	if defaultIdle < MinIdleTimeout {
		log.Warn("idle timeout below the minimum, using the minimum",
			"idleTimeout", defaultIdle.String(), "minimum", MinIdleTimeout.String())
		defaultIdle = MinIdleTimeout
	}
	return &Waker{
		kube:         k,
		defaultIdle:  defaultIdle,
		log:          log,
		now:          time.Now,
		answerWithin: answerWithin,
		entries:      map[string]*entry{},
	}
}

func key(namespace, name string) string { return namespace + "/" + name }

// Wake records a request for namespace/name and scales it up if it is at
// zero.
//
// The request is recorded before the Kubernetes API is asked, so a Reap that
// re-checks the idle clock meanwhile sees it. Concurrent Wakes for the same
// Deployment share one check, and its answer is reused for cacheFor. A check
// never overlaps a scale-down of the same Deployment: it waits for it to
// finish, then sees zero replicas and scales back up.
//
// The caller is not made to wait for all of that. During a scale-down the
// answer is "starting" at once, since that is what the check will find, and
// a check that takes longer than answerWithin is answered with the last
// known state while it carries on.
func (w *Waker) Wake(ctx context.Context, namespace, name string) (Status, error) {
	k := key(namespace, name)

	w.mu.Lock()
	now := w.now()
	e := w.entries[k]
	if e == nil {
		e = &entry{}
		w.entries[k] = e
	}
	e.lastSeen = now
	if e.call == nil && e.scaling == nil && !e.checkedAt.IsZero() && now.Sub(e.checkedAt) < cacheFor {
		status := e.status
		w.mu.Unlock()
		return status, nil
	}
	c := e.call
	if c == nil {
		c = &call{done: make(chan struct{}), after: e.scaling}
		e.call = c
		go w.check(k, namespace, name, e, c) //nolint:gosec // G118: detached from the caller on purpose, see callTimeout.
	}
	scalingDown := e.scaling != nil
	last := e.status // "" until a check has succeeded
	w.mu.Unlock()

	if scalingDown {
		return Starting, nil
	}

	timer := time.NewTimer(w.answerWithin)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-c.done:
		return c.status, c.err
	case <-timer.C:
	}
	if last != "" {
		return last, nil
	}
	// Nothing known yet, not even whether the Deployment exists and is
	// enabled: there is no honest answer before the check has one.
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-c.done:
		return c.status, c.err
	}
}

// check asks the API about one Deployment, scales it up if needed and
// publishes the answer to everyone waiting on c.
func (w *Waker) check(k, namespace, name string, e *entry, c *call) {
	if c.after != nil {
		<-c.after
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()

	status, err := w.checkOnce(ctx, namespace, name)

	w.mu.Lock()
	e.call = nil
	switch {
	case err == nil:
		e.known = true
		e.status, e.checkedAt = status, w.now()
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrNotEnabled):
		// Deleted or never enabled: nothing to track. No scale-down can
		// be running, Reap only scales Deployments it lists as enabled.
		delete(w.entries, k)
	case !e.known:
		delete(w.entries, k)
	}
	c.status, c.err = status, err
	w.mu.Unlock()
	close(c.done)
}

func (w *Waker) checkOnce(ctx context.Context, namespace, name string) (Status, error) {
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
	listedAt := w.now()
	deployments, err := w.kube.ListDeployments(ctx, LabelEnabled+"=true")
	if err != nil {
		if ctx.Err() == nil {
			w.errors.Add(1)
		}
		return fmt.Errorf("listing deployments: %w", err)
	}

	type candidate struct {
		d    kube.Deployment
		idle time.Duration
	}
	now := w.now()
	present := make(map[string]bool, len(deployments))
	var idle []candidate

	w.mu.Lock()
	for _, d := range deployments {
		k := key(d.Namespace, d.Name)
		e := w.entries[k]
		if d.Replicas == 0 {
			// Asleep: no clock to keep. Unless a Wake has come in since
			// the list was taken, which is scaling it up right now.
			if e != nil && e.forgettable(listedAt) {
				delete(w.entries, k)
			}
			continue
		}
		present[k] = true
		if e == nil {
			w.entries[k] = &entry{lastSeen: now, known: true}
			continue
		}
		e.known = true
		timeout := w.idleTimeout(d)
		if now.Sub(e.lastSeen) >= timeout {
			idle = append(idle, candidate{d: d, idle: timeout})
		}
	}
	// Forget Deployments that were deleted or lost the label.
	for k, e := range w.entries {
		if !present[k] && e.forgettable(listedAt) {
			delete(w.entries, k)
		}
	}
	w.mu.Unlock()

	var errs []error
	for _, c := range idle {
		if err := w.scaleDown(ctx, c.d, c.idle); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// forgettable says whether nothing about the entry has changed since t and
// nothing is in progress for it. w.mu must be held.
func (e *entry) forgettable(t time.Time) bool {
	return e.call == nil && e.scaling == nil && e.lastSeen.Before(t)
}

// scaleDown puts one idle Deployment to sleep, unless a request has come in
// since Reap looked. While it runs, Wakes for the Deployment wait for it, and
// it does not start while a Wake is checking.
func (w *Waker) scaleDown(ctx context.Context, d kube.Deployment, timeout time.Duration) error {
	k := key(d.Namespace, d.Name)

	w.mu.Lock()
	e := w.entries[k]
	if e == nil || e.call != nil || e.scaling != nil || w.now().Sub(e.lastSeen) < timeout {
		w.mu.Unlock()
		return nil
	}
	seen := e.lastSeen
	done := make(chan struct{})
	e.scaling = done
	// A cached "ready" is about to be wrong.
	e.status, e.checkedAt = Starting, time.Time{}
	w.mu.Unlock()

	err := w.kube.Scale(ctx, d.Namespace, d.Name, 0)

	w.mu.Lock()
	e.scaling = nil
	// If a Wake came in meanwhile, it is waiting on done and will scale the
	// Deployment back up; keep its entry.
	if err == nil && e.call == nil && e.lastSeen.Equal(seen) {
		delete(w.entries, k)
	}
	w.mu.Unlock()
	close(done)

	if err != nil {
		if ctx.Err() == nil {
			w.errors.Add(1)
		}
		return fmt.Errorf("scaling %s to 0: %w", k, err)
	}
	w.scaleDowns.Add(1)
	w.log.Info("put deployment to sleep", "namespace", d.Namespace, "name", d.Name,
		"idle", w.now().Sub(seen).Round(time.Second).String())
	return nil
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
	if idle < MinIdleTimeout {
		w.log.Warn("idle timeout below the minimum, using the minimum", "namespace", d.Namespace, "name", d.Name,
			"annotation", AnnotationIdleTimeout, "value", v, "minimum", MinIdleTimeout.String())
		return MinIdleTimeout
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
	tracked := 0
	for _, e := range w.entries {
		if e.known {
			tracked++
		}
	}
	w.mu.Unlock()
	return Stats{
		Wakeups:    w.wakeups.Load(),
		ScaleDowns: w.scaleDowns.Load(),
		Errors:     w.errors.Load(),
		Tracked:    tracked,
	}
}
