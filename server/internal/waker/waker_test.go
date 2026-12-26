package waker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aeondera/traefik-murmel/server/internal/kube"
)

type fakeKube struct {
	mu      sync.Mutex
	deps    map[string]*kube.Deployment
	scales  []string
	gets    int
	failGet bool

	// Called, without the lock, at the start of GetDeployment and of
	// Scale, so tests can hold a call in flight.
	getHook   func()
	scaleHook func(replicas int32)
}

func newFakeKube(deps ...kube.Deployment) *fakeKube {
	f := &fakeKube{deps: map[string]*kube.Deployment{}}
	for i := range deps {
		d := deps[i]
		f.deps[key(d.Namespace, d.Name)] = &d
	}
	return f
}

func (f *fakeKube) GetDeployment(ctx context.Context, ns, name string) (kube.Deployment, error) {
	if f.getHook != nil {
		f.getHook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gets++
	if err := ctx.Err(); err != nil {
		return kube.Deployment{}, err
	}
	if f.failGet {
		return kube.Deployment{}, errors.New("api down")
	}
	d, ok := f.deps[key(ns, name)]
	if !ok {
		return kube.Deployment{}, kube.ErrNotFound
	}
	return *d, nil
}

func (f *fakeKube) ListDeployments(_ context.Context, selector string) ([]kube.Deployment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if selector != LabelEnabled+"=true" {
		return nil, errors.New("unexpected selector " + selector)
	}
	var out []kube.Deployment
	for _, d := range f.deps {
		if d.Labels[LabelEnabled] == "true" {
			out = append(out, *d)
		}
	}
	return out, nil
}

func (f *fakeKube) Scale(_ context.Context, ns, name string, replicas int32) error {
	if f.scaleHook != nil {
		f.scaleHook(replicas)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.deps[key(ns, name)]
	d.Replicas = replicas
	if replicas == 0 {
		d.ReadyReplicas = 0
	}
	f.scales = append(f.scales, key(ns, name)+"="+strconv.Itoa(int(replicas)))
	return nil
}

func (f *fakeKube) snapshot() (gets int, scales []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gets, append([]string(nil), f.scales...)
}

func (f *fakeKube) setReady(ns, name string, n int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deps[key(ns, name)].ReadyReplicas = n
}

func enabled(ns, name string, replicas, ready int32, annotations map[string]string) kube.Deployment {
	return kube.Deployment{
		Namespace: ns, Name: name,
		Labels:      map[string]string{LabelEnabled: "true"},
		Annotations: annotations,
		Replicas:    replicas, ReadyReplicas: ready,
	}
}

// testClock is w.now for tests. Locked, because checks run on their own
// goroutines and read it.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func newTestWaker(k Kube) (*Waker, *testClock) {
	w := New(k, 15*time.Minute, slog.New(slog.NewTextHandler(io.Discard, nil)))
	clock := &testClock{t: time.Unix(1_000_000, 0)}
	w.now = clock.now
	return w, clock
}

func TestWakeScalesUpFromZero(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 0, 0, nil))
	w, now := newTestWaker(k)

	st, err := w.Wake(context.Background(), "monitoring", "grafana")
	if err != nil || st != Starting {
		t.Fatalf("got %q, %v; want starting", st, err)
	}
	if len(k.scales) != 1 || k.scales[0] != "monitoring/grafana=1" {
		t.Fatalf("scales = %v", k.scales)
	}

	// Still starting: no second scale call.
	now.add(cacheFor)
	st, _ = w.Wake(context.Background(), "monitoring", "grafana")
	if st != Starting || len(k.scales) != 1 {
		t.Fatalf("got %q with scales %v", st, k.scales)
	}

	k.setReady("monitoring", "grafana", 1)
	now.add(cacheFor)
	st, _ = w.Wake(context.Background(), "monitoring", "grafana")
	if st != Ready {
		t.Fatalf("got %q, want ready", st)
	}
	if w.Stats().Wakeups != 1 {
		t.Fatalf("wakeups = %d", w.Stats().Wakeups)
	}
}

func TestWakeReplicasAnnotation(t *testing.T) {
	k := newFakeKube(enabled("web", "site", 0, 0, map[string]string{AnnotationReplicas: "3"}))
	w, _ := newTestWaker(k)
	_, _ = w.Wake(context.Background(), "web", "site")
	if k.scales[0] != "web/site=3" {
		t.Fatalf("scales = %v", k.scales)
	}
}

func TestWakeRefusesUnlabelled(t *testing.T) {
	d := enabled("kube-system", "coredns", 1, 1, nil)
	d.Labels = nil
	w, _ := newTestWaker(newFakeKube(d))
	if _, err := w.Wake(context.Background(), "kube-system", "coredns"); !errors.Is(err, ErrNotEnabled) {
		t.Fatalf("err = %v, want ErrNotEnabled", err)
	}
	if _, err := w.Wake(context.Background(), "nope", "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestReapAfterIdleTimeout(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, nil))
	w, now := newTestWaker(k)
	ctx := context.Background()

	_, _ = w.Wake(ctx, "monitoring", "grafana")

	now.add(14 * time.Minute)
	if err := w.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	if len(k.scales) != 0 {
		t.Fatalf("scaled down before the idle timeout: %v", k.scales)
	}

	now.add(time.Minute)
	if err := w.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	if len(k.scales) != 1 || k.scales[0] != "monitoring/grafana=0" {
		t.Fatalf("scales = %v", k.scales)
	}
	if w.Stats().ScaleDowns != 1 || w.Stats().Tracked != 0 {
		t.Fatalf("stats = %+v", w.Stats())
	}
}

func TestReapStartsClockForUnseenDeployments(t *testing.T) {
	// A running Deployment the server has never seen a request for, as after
	// a restart. It must get a full idle timeout, not be put to sleep at once.
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, map[string]string{AnnotationIdleTimeout: "5m"}))
	w, now := newTestWaker(k)
	ctx := context.Background()

	_ = w.Reap(ctx)
	if len(k.scales) != 0 {
		t.Fatalf("scaled down on first sight: %v", k.scales)
	}
	now.add(5 * time.Minute)
	_ = w.Reap(ctx)
	if len(k.scales) != 1 {
		t.Fatalf("not scaled down after its annotated idle timeout: %v", k.scales)
	}
}

func TestReapIgnoresInvalidAnnotation(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, map[string]string{AnnotationIdleTimeout: "soon"}))
	w, now := newTestWaker(k)
	ctx := context.Background()

	_ = w.Reap(ctx)
	now.add(10 * time.Minute)
	_ = w.Reap(ctx)
	if len(k.scales) != 0 {
		t.Fatalf("invalid annotation must fall back to the 15m default: %v", k.scales)
	}
}

func TestWakeAPIError(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 0, 0, nil))
	k.failGet = true
	w, _ := newTestWaker(k)
	if _, err := w.Wake(context.Background(), "monitoring", "grafana"); err == nil {
		t.Fatal("expected an error")
	}
	if w.Stats().Errors != 1 {
		t.Fatalf("errors = %d", w.Stats().Errors)
	}
}

func TestWakeDuringScaleDownScalesBackUp(t *testing.T) {
	// A request at the idle boundary arrives while Reap is scaling the
	// Deployment to zero. Its Wake must not answer from the state before
	// the scale-down, and must not keep the plugin waiting for it either:
	// it answers "starting" at once, and the Deployment is scaled back up
	// as soon as the scale-down has finished.
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, nil))
	w, now := newTestWaker(k)
	ctx := context.Background()
	_, _ = w.Wake(ctx, "monitoring", "grafana")
	now.add(15 * time.Minute)

	inScale, release := make(chan struct{}), make(chan struct{})
	scaledUp := make(chan struct{})
	k.scaleHook = func(replicas int32) {
		if replicas == 0 {
			close(inScale)
			<-release
		} else {
			defer close(scaledUp)
		}
	}
	reaped := make(chan error, 1)
	go func() { reaped <- w.Reap(ctx) }()
	<-inScale

	// The scale-down is still held in flight.
	st, err := w.Wake(ctx, "monitoring", "grafana")
	if err != nil || st != Starting {
		t.Fatalf("during the scale-down: got %q, %v; want starting", st, err)
	}
	if _, scales := k.snapshot(); len(scales) != 0 {
		t.Fatalf("scaled up before the scale-down had finished: %v", scales)
	}
	close(release)

	if err := <-reaped; err != nil {
		t.Fatal(err)
	}
	<-scaledUp
	// The next poll waits for that check and gets its answer.
	if st, err := w.Wake(ctx, "monitoring", "grafana"); err != nil || st != Starting {
		t.Fatalf("after the scale-down: got %q, %v; want starting", st, err)
	}
	_, scales := k.snapshot()
	if len(scales) != 2 || scales[0] != "monitoring/grafana=0" || scales[1] != "monitoring/grafana=1" {
		t.Fatalf("scales = %v, want the scale-down followed by a scale-up", scales)
	}
	if w.Stats().Tracked != 1 {
		t.Fatalf("the woken Deployment must keep its idle clock: %+v", w.Stats())
	}
}

func TestWakeAnswersFromLastKnownStateWhenAPIIsSlow(t *testing.T) {
	// The plugin gives up on a call after 5s and then passes requests on
	// unchecked. A slow API must not get it there: once something is known
	// about the Deployment, Wake answers with that after answerWithin.
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, nil))
	w, now := newTestWaker(k)
	w.answerWithin = 20 * time.Millisecond
	ctx := context.Background()
	if st, err := w.Wake(ctx, "monitoring", "grafana"); err != nil || st != Ready {
		t.Fatalf("got %q, %v; want ready", st, err)
	}
	now.add(cacheFor)

	release := make(chan struct{})
	k.getHook = func() { <-release }
	st, err := w.Wake(ctx, "monitoring", "grafana")
	close(release)
	if err != nil || st != Ready {
		t.Fatalf("with the API hanging: got %q, %v; want the last known state, ready", st, err)
	}
}

func TestWakeWaitsForFirstAnswer(t *testing.T) {
	// Nothing is known about the Deployment yet, not even that it is
	// enabled. Wake must wait for the check rather than make an answer up.
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, nil))
	w, _ := newTestWaker(k)
	w.answerWithin = 10 * time.Millisecond
	release := make(chan struct{})
	k.getHook = func() { <-release }

	done := make(chan Status, 1)
	go func() {
		st, _ := w.Wake(context.Background(), "monitoring", "grafana")
		done <- st
	}()
	select {
	case st := <-done:
		t.Fatalf("answered %q before anything was known", st)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if st := <-done; st != Ready {
		t.Fatalf("got %q, want ready", st)
	}
}

func TestReapSkipsDeploymentBeingWoken(t *testing.T) {
	// The request is recorded before the API answers, so a Reap in the
	// meantime does not see the Deployment as idle.
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, nil))
	w, now := newTestWaker(k)
	ctx := context.Background()
	_ = w.Reap(ctx) // starts the idle clock
	now.add(15 * time.Minute)

	inGet, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	k.getHook = func() {
		once.Do(func() { close(inGet) })
		<-release
	}
	woke := make(chan Status, 1)
	go func() {
		st, _ := w.Wake(ctx, "monitoring", "grafana")
		woke <- st
	}()
	<-inGet
	if err := w.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	close(release)
	if st := <-woke; st != Ready {
		t.Fatalf("got %q, want ready", st)
	}
	if _, scales := k.snapshot(); len(scales) != 0 {
		t.Fatalf("scaled down a Deployment that was just requested: %v", scales)
	}
}

func TestConcurrentWakesShareOneGet(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, nil))
	w, _ := newTestWaker(k)
	inGet, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	k.getHook = func() {
		once.Do(func() { close(inGet) })
		<-release
	}

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if st, err := w.Wake(context.Background(), "monitoring", "grafana"); err != nil || st != Ready {
				t.Errorf("got %q, %v; want ready", st, err)
			}
		}()
	}
	<-inGet
	time.Sleep(20 * time.Millisecond) // let the others queue up behind it
	close(release)
	wg.Wait()

	// Callers that came after the answer got it from the cache.
	if gets, _ := k.snapshot(); gets != 1 {
		t.Fatalf("%d GETs for 20 concurrent wakes, want 1", gets)
	}
}

func TestWakeCacheExpires(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 1, 0, nil))
	w, now := newTestWaker(k)
	ctx := context.Background()

	_, _ = w.Wake(ctx, "monitoring", "grafana")
	_, _ = w.Wake(ctx, "monitoring", "grafana")
	if gets, _ := k.snapshot(); gets != 1 {
		t.Fatalf("%d GETs within the cache time, want 1", gets)
	}

	k.setReady("monitoring", "grafana", 1)
	now.add(cacheFor)
	if st, _ := w.Wake(ctx, "monitoring", "grafana"); st != Ready {
		t.Fatalf("got %q after the cache expired, want ready", st)
	}
	if gets, _ := k.snapshot(); gets != 2 {
		t.Fatalf("%d GETs, want 2", gets)
	}
}

func TestUnknownDeploymentsAreNotTracked(t *testing.T) {
	// /v1/wake is unauthenticated: names that do not exist or are not
	// enabled must not leave anything behind.
	d := enabled("kube-system", "coredns", 1, 1, nil)
	d.Labels = nil
	k := newFakeKube(d)
	w, _ := newTestWaker(k)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		_, _ = w.Wake(ctx, "nope", "nope"+strconv.Itoa(i))
		_, _ = w.Wake(ctx, "kube-system", "coredns")
	}
	k.failGet = true
	_, _ = w.Wake(ctx, "nope", "api-down")

	w.mu.Lock()
	n := len(w.entries)
	w.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d entries left for Deployments that cannot be woken", n)
	}
}

func TestCallerCancelIsNotAnAPIError(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 0, 0, nil))
	w, _ := newTestWaker(k)
	release := make(chan struct{})
	k.getHook = func() { <-release }

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := w.Wake(ctx, "monitoring", "grafana"); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	close(release)

	// The check goes on without the caller: the wakeup still happens.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, scales := k.snapshot(); len(scales) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the wakeup was abandoned with its caller")
		}
		time.Sleep(time.Millisecond)
	}
	if got := w.Stats().Errors; got != 0 {
		t.Fatalf("errors = %d, want 0", got)
	}
}

func TestIdleTimeoutMinimum(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 1, 1, map[string]string{AnnotationIdleTimeout: "10s"}))
	w, now := newTestWaker(k)
	ctx := context.Background()

	_ = w.Reap(ctx)
	now.add(30 * time.Second)
	_ = w.Reap(ctx)
	if _, scales := k.snapshot(); len(scales) != 0 {
		t.Fatalf("scaled down before the minimum idle timeout: %v", scales)
	}
	now.add(30 * time.Second)
	_ = w.Reap(ctx)
	if _, scales := k.snapshot(); len(scales) != 1 {
		t.Fatalf("not scaled down after the minimum idle timeout: %v", scales)
	}

	if w := New(k, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil))); w.defaultIdle != MinIdleTimeout {
		t.Fatalf("default idle timeout %s, want it raised to %s", w.defaultIdle, MinIdleTimeout)
	}
}
