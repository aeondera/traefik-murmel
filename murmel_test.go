package traefik_murmel //nolint:revive,stylecheck

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeServer stands in for the murmel server. It answers "starting" for the
// first startingFor calls and "ready" afterwards.
type fakeServer struct {
	mu          sync.Mutex
	calls       int
	startingFor int
	lastBody    wakeRequest
	fail        bool
}

func (f *fakeServer) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.fail {
		http.Error(rw, "boom", http.StatusInternalServerError)
		return
	}
	if req.Method != http.MethodPost || req.URL.Path != "/v1/wake" {
		http.Error(rw, "unexpected "+req.Method+" "+req.URL.Path, http.StatusBadRequest)
		return
	}
	_ = json.NewDecoder(req.Body).Decode(&f.lastBody)
	status := statusReady
	if f.calls <= f.startingFor {
		status = statusStarting
	}
	_ = json.NewEncoder(rw).Encode(wakeResponse{Status: status})
}

func (f *fakeServer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

var nextOK = http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
	_, _ = rw.Write([]byte("upstream"))
})

func newTestMurmel(t *testing.T, srv *httptest.Server, mutate func(*Config)) *Murmel {
	t.Helper()
	cfg := CreateConfig()
	cfg.ServerURL = srv.URL
	cfg.Namespace = "monitoring"
	cfg.Deployment = "grafana"
	if mutate != nil {
		mutate(cfg)
	}
	h, err := New(context.Background(), nextOK, cfg, "test")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	m := h.(*Murmel)
	m.pollEvery = 5 * time.Millisecond
	m.settleDelay = time.Millisecond
	return m
}

func TestReadyPassesThrough(t *testing.T) {
	fake := &fakeServer{}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" {
		t.Fatalf("got %d %q, want 200 upstream", rec.Code, rec.Body.String())
	}
	if fake.lastBody != (wakeRequest{Namespace: "monitoring", Name: "grafana"}) {
		t.Fatalf("server got %+v", fake.lastBody)
	}
}

func TestReportIntervalSkipsServer(t *testing.T) {
	fake := &fakeServer{}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)

	now := time.Unix(1000, 0)
	m.now = func() time.Time { return now }

	for i := 0; i < 5; i++ {
		m.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}
	if got := fake.callCount(); got != 1 {
		t.Fatalf("server called %d times within the report interval, want 1", got)
	}

	now = now.Add(11 * time.Second)
	m.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if got := fake.callCount(); got != 2 {
		t.Fatalf("server called %d times after the interval, want 2", got)
	}
}

func TestBrowserGetsWaitingPage(t *testing.T) {
	fake := &fakeServer{startingFor: 1}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, func(c *Config) { c.DisplayName = "Grafana <3" })

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept", "text/html,application/xhtml+xml")
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `http-equiv="refresh" content="3"`) {
		t.Fatalf("no refresh meta tag in page:\n%s", body)
	}
	if !strings.Contains(body, "Grafana &lt;3") || strings.Contains(body, "Grafana <3") {
		t.Fatalf("display name not escaped:\n%s", body)
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("waiting page must not be cached")
	}
}

func TestAPIRequestIsHeldUntilReady(t *testing.T) {
	fake := &fakeServer{startingFor: 3}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)

	req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	req.Header.Set("Accept", "application/json")
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" {
		t.Fatalf("got %d %q, want 200 upstream", rec.Code, rec.Body.String())
	}
	if got := fake.callCount(); got != 4 {
		t.Fatalf("server called %d times, want 4 (1 wake + 3 polls)", got)
	}
}

func TestBlockTimeout(t *testing.T) {
	fake := &fakeServer{startingFor: 1 << 30}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, func(c *Config) {
		c.Mode = ModeBlock
		c.BlockTimeout = "50ms"
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept", "text/html")
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("503 without Retry-After")
	}
}

func TestServerDownFailsOpen(t *testing.T) {
	fake := &fakeServer{fail: true}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("got %d, want the request passed through", rec.Code)
	}
}

func TestWebSocketIsNotGivenAPage(t *testing.T) {
	m := &Murmel{mode: ModeAuto}
	req := httptest.NewRequest(http.MethodGet, "/api/live/ws", nil)
	req.Header.Set("Accept", "text/html")
	req.Header.Set("Upgrade", "websocket")
	if m.wantsPage(req) {
		t.Fatalf("a websocket upgrade must not get the waiting page")
	}
}

func TestConfigValidation(t *testing.T) {
	cases := map[string]func(*Config){
		"no server":     func(c *Config) { c.ServerURL = "" },
		"no namespace":  func(c *Config) { c.Namespace = "" },
		"no deployment": func(c *Config) { c.Deployment = "" },
		"bad mode":      func(c *Config) { c.Mode = "nap" },
		"bad duration":  func(c *Config) { c.BlockTimeout = "soon" },
		"zero duration": func(c *Config) { c.ReportInterval = "0s" },
		"bad settle":    func(c *Config) { c.SettleDelay = "-1s" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := CreateConfig()
			cfg.ServerURL = "http://murmel"
			cfg.Namespace = "ns"
			cfg.Deployment = "d"
			mutate(cfg)
			if _, err := New(context.Background(), nextOK, cfg, "t"); err == nil {
				t.Fatalf("expected an error")
			}
		})
	}
}

func TestSettleAfterWakeup(t *testing.T) {
	// The page was served while starting; the browser's reload then sees the
	// first "ready" and must wait settleDelay before reaching upstream.
	fake := &fakeServer{startingFor: 1}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)
	m.settleDelay = 30 * time.Millisecond

	page := httptest.NewRequest(http.MethodGet, "/", nil)
	page.Header.Set("Accept", "text/html")
	m.ServeHTTP(httptest.NewRecorder(), page)

	start := time.Now()
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, page)
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", rec.Code)
	}
	if waited := time.Since(start); waited < 30*time.Millisecond {
		t.Fatalf("passed through after %s, want at least the settle delay", waited)
	}

	// Steady state: no delay any more.
	m.now = func() time.Time { return time.Now().Add(time.Hour) }
	start = time.Now()
	m.ServeHTTP(httptest.NewRecorder(), page)
	if waited := time.Since(start); waited >= 30*time.Millisecond {
		t.Fatalf("delayed a request in steady state by %s", waited)
	}
}
