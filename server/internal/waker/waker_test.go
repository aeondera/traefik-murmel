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
	failGet bool
}

func newFakeKube(deps ...kube.Deployment) *fakeKube {
	f := &fakeKube{deps: map[string]*kube.Deployment{}}
	for i := range deps {
		d := deps[i]
		f.deps[key(d.Namespace, d.Name)] = &d
	}
	return f
}

func (f *fakeKube) GetDeployment(_ context.Context, ns, name string) (kube.Deployment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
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

func newTestWaker(k Kube) (*Waker, *time.Time) {
	w := New(k, 15*time.Minute, slog.New(slog.NewTextHandler(io.Discard, nil)))
	now := time.Unix(1_000_000, 0)
	w.now = func() time.Time { return now }
	return w, &now
}

func TestWakeScalesUpFromZero(t *testing.T) {
	k := newFakeKube(enabled("monitoring", "grafana", 0, 0, nil))
	w, _ := newTestWaker(k)

	st, err := w.Wake(context.Background(), "monitoring", "grafana")
	if err != nil || st != Starting {
		t.Fatalf("got %q, %v; want starting", st, err)
	}
	if len(k.scales) != 1 || k.scales[0] != "monitoring/grafana=1" {
		t.Fatalf("scales = %v", k.scales)
	}

	// Still starting: no second scale call.
	st, _ = w.Wake(context.Background(), "monitoring", "grafana")
	if st != Starting || len(k.scales) != 1 {
		t.Fatalf("got %q with scales %v", st, k.scales)
	}

	k.setReady("monitoring", "grafana", 1)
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

	*now = now.Add(14 * time.Minute)
	if err := w.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	if len(k.scales) != 0 {
		t.Fatalf("scaled down before the idle timeout: %v", k.scales)
	}

	*now = now.Add(time.Minute)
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
	*now = now.Add(5 * time.Minute)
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
	*now = now.Add(10 * time.Minute)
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
