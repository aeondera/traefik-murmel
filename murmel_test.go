package traefik_murmel //nolint:revive,stylecheck

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeServer stands in for the murmel server. It answers "starting" for the
// first startingFor calls, or while starting is set, and "ready" otherwise.
// With hold set, every call waits for it to be closed before answering.
type fakeServer struct {
	mu          sync.Mutex
	calls       int
	startingFor int
	starting    bool
	lastBody    wakeRequest
	fail        bool
	hold        chan struct{}
}

func (f *fakeServer) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	f.calls++
	n := f.calls
	hold := f.hold
	f.mu.Unlock()
	if hold != nil {
		<-hold
	}

	f.mu.Lock()
	defer f.mu.Unlock()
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
	if n <= f.startingFor || f.starting {
		status = statusStarting
	}
	_ = json.NewEncoder(rw).Encode(wakeResponse{Status: status})
}

func (f *fakeServer) setStarting(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starting = v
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
	m.jitter = func(int) int { return 0 } // Retry-After without the random part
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

	clock := newFakeClock()
	m.now = clock.fn()

	for i := 0; i < 5; i++ {
		m.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}
	if got := fake.callCount(); got != 1 {
		t.Fatalf("server called %d times within the report interval, want 1", got)
	}

	clock.add(11 * time.Second)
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
		"negative held": func(c *Config) { c.MaxHeld = -1 },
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

// fakeClock is an injectable m.now. Yaegi handles closures over it more
// reliably than method values, hence the func returned by fn.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1000, 0)} }

func (c *fakeClock) fn() func() time.Time {
	return func() time.Time {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.t
	}
}

func (c *fakeClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// recordSleeps replaces m.sleep: it records each requested wait and returns
// at once, so settle can be tested without real delays.
func recordSleeps(m *Murmel) func() []time.Duration {
	var mu sync.Mutex
	var slept []time.Duration
	m.sleep = func(_ context.Context, d time.Duration) bool {
		mu.Lock()
		defer mu.Unlock()
		slept = append(slept, d)
		return true
	}
	return func() []time.Duration {
		mu.Lock()
		defer mu.Unlock()
		out := make([]time.Duration, len(slept))
		copy(out, slept)
		return out
	}
}

func TestSettleAfterWakeup(t *testing.T) {
	// The page was served while starting. Every request in the settle
	// window must wait out the rest of it: the one that sees the first
	// "ready", and the ones right after it that skip the server because the
	// target is now known to be ready.
	fake := &fakeServer{startingFor: 1}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)
	m.settleDelay = 500 * time.Millisecond
	clock := newFakeClock()
	m.now = clock.fn()
	slept := recordSleeps(m)

	page := httptest.NewRequest(http.MethodGet, "/", nil)
	page.Header.Set("Accept", "text/html")
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, page)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("first request: got %d, want the waiting page", rec.Code)
	}

	clock.add(3 * time.Second) // the page reloads
	rec = httptest.NewRecorder()
	m.ServeHTTP(rec, page)
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", rec.Code)
	}

	clock.add(200 * time.Millisecond) // another request, still inside the window
	rec = httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", rec.Code)
	}

	want := []time.Duration{500 * time.Millisecond, 300 * time.Millisecond}
	if got := slept(); len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("settle waits = %v, want %v", got, want)
	}
	if got := fake.callCount(); got != 2 {
		t.Fatalf("server called %d times, want 2 (the third request is within the report interval)", got)
	}

	// Steady state: no delay any more, also not after the next report.
	clock.add(time.Hour)
	m.ServeHTTP(httptest.NewRecorder(), page)
	m.ServeHTTP(httptest.NewRecorder(), page)
	if got := slept(); len(got) != 2 {
		t.Fatalf("delayed a request in steady state: waits = %v", got)
	}
}

func TestSettleWithoutWakeupDoesNotWait(t *testing.T) {
	// An instance that never saw "starting" cannot know when the target
	// turned ready, and must not delay the steady state.
	fake := &fakeServer{}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)
	slept := recordSleeps(m)

	m.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if got := slept(); len(got) != 0 {
		t.Fatalf("waits = %v, want none", got)
	}
}

func TestSettleGivesUpWhenClientLeaves(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepCtx(ctx, time.Hour) {
		t.Fatalf("sleepCtx waited out a cancelled context")
	}
	if !sleepCtx(context.Background(), time.Millisecond) {
		t.Fatalf("sleepCtx did not report a full wait")
	}
}

func TestLongRequestKeepsReporting(t *testing.T) {
	// A WebSocket or stream that stays open sends no new requests. The
	// plugin must keep telling the server while it runs, or the target is
	// put to sleep under it.
	fake := &fakeServer{}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	var m *Murmel
	stream := http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		deadline := time.Now().Add(5 * time.Second)
		for fake.callCount() < 3 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		_, _ = rw.Write([]byte("done"))
	})
	m = newTestMurmel(t, srv, nil)
	m.reportInterval = 20 * time.Millisecond // below what New accepts, to keep the test short
	m.next = stream

	m.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/ws", nil))
	if got := fake.callCount(); got < 3 {
		t.Fatalf("server called %d times during a long request, want at least 3", got)
	}

	// The reporter must be gone once the last request has ended.
	m.reporters.Wait()
	m.mu.Lock()
	inflight, running := m.inflight, m.stopReport != nil
	m.mu.Unlock()
	if inflight != 0 || running {
		t.Fatalf("after the request: inflight=%d, reporter registered=%v", inflight, running)
	}
	before := fake.callCount()
	time.Sleep(60 * time.Millisecond)
	if got := fake.callCount(); got != before {
		t.Fatalf("server called %d more times after the request ended", got-before)
	}
}

func TestReporterSurvivesOverlappingRequests(t *testing.T) {
	// The reporter keeps running while at least one request is in flight
	// and is restarted for the next one after it stopped.
	fake := &fakeServer{}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)

	m.begin()
	m.begin()
	m.end()
	m.mu.Lock()
	running := m.stopReport != nil
	m.mu.Unlock()
	if !running {
		t.Fatalf("reporter stopped while a request was still in flight")
	}
	m.end()
	m.reporters.Wait()

	m.begin()
	m.mu.Lock()
	running = m.stopReport != nil
	m.mu.Unlock()
	m.end()
	m.reporters.Wait()
	if !running {
		t.Fatalf("reporter not restarted for a new request")
	}
}

func TestConcurrentWakeIsOneCall(t *testing.T) {
	fake := &fakeServer{hold: make(chan struct{})}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)
	m.now = newFakeClock().fn()

	var wg sync.WaitGroup
	codes := make([]int, 10)
	for i := range codes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec := httptest.NewRecorder()
			m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			codes[i] = rec.Code
		}(i)
	}
	for fake.callCount() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // let the others queue up behind it
	close(fake.hold)
	wg.Wait()

	for i, c := range codes {
		if c != http.StatusOK {
			t.Fatalf("request %d: got %d, want 200", i, c)
		}
	}
	if got := fake.callCount(); got != 1 {
		t.Fatalf("server called %d times for concurrent requests, want 1", got)
	}
}

func TestHeldRequestsSharePolls(t *testing.T) {
	fake := &fakeServer{starting: true}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, func(c *Config) { c.Mode = ModeBlock })
	m.pollEvery = 10 * time.Millisecond

	const held = 10
	var wg sync.WaitGroup
	codes := make([]int, held)
	for i := range codes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec := httptest.NewRecorder()
			m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			codes[i] = rec.Code
		}(i)
	}
	time.Sleep(100 * time.Millisecond)
	fake.setStarting(false)
	wg.Wait()

	for i, c := range codes {
		if c != http.StatusOK {
			t.Fatalf("request %d: got %d, want 200", i, c)
		}
	}
	// Polling on their own, ten requests would make about 100 calls in
	// 100ms. Shared, it is at most one call per half poll interval.
	if got := fake.callCount(); got > 40 {
		t.Fatalf("server called %d times, want the held requests to share polls", got)
	}
}

func TestAbandonedCallIsRetried(t *testing.T) {
	// The request that made the shared call goes away. Its cancellation is
	// not a server failure: whoever else waited asks again, and there is
	// no back-off.
	fake := &fakeServer{hold: make(chan struct{})}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)

	ctx, cancel := context.WithCancel(context.Background())
	first := httptest.NewRecorder()
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		m.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx))
	}()
	for fake.callCount() == 0 {
		time.Sleep(time.Millisecond)
	}

	second := httptest.NewRecorder()
	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		m.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	<-firstDone
	close(fake.hold)
	<-secondDone

	if first.Body.Len() != 0 {
		t.Fatalf("cancelled request got a response: %q", first.Body.String())
	}
	if second.Code != http.StatusOK || second.Body.String() != "upstream" {
		t.Fatalf("second request: got %d %q, want 200 upstream", second.Code, second.Body.String())
	}
	m.mu.Lock()
	backoff := m.backoffUntil
	m.mu.Unlock()
	if !backoff.IsZero() {
		t.Fatalf("a cancelled request started the back-off")
	}
}

func TestFailureBacksOffAndLogsRarely(t *testing.T) {
	fake := &fakeServer{fail: true}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)
	clock := newFakeClock()
	m.now = clock.fn()
	logs := &lockedBuffer{}
	m.logger = log.New(logs, "", 0)
	logLines := func() []string {
		return strings.Split(strings.TrimSpace(logs.String()), "\n")
	}

	serve := func() {
		t.Helper()
		rec := httptest.NewRecorder()
		m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("got %d, want the request passed through", rec.Code)
		}
	}

	for i := 0; i < 5; i++ {
		serve()
	}
	if got := fake.callCount(); got != 1 {
		t.Fatalf("server called %d times during the back-off, want 1", got)
	}

	clock.add(failBackoff)
	serve()
	if got := fake.callCount(); got != 2 {
		t.Fatalf("server called %d times after the back-off, want 2", got)
	}
	if got := logLines(); len(got) != 1 {
		t.Fatalf("logged %d lines, want 1:\n%s", len(got), strings.Join(got, "\n"))
	}

	clock.add(failLogEvery)
	serve()
	got := logLines()
	if len(got) != 2 || !strings.Contains(got[1], "1 more failures") {
		t.Fatalf("second log line should count the silent failure:\n%s", strings.Join(got, "\n"))
	}
}

func TestHangingServerBacksOff(t *testing.T) {
	fake := &fakeServer{hold: make(chan struct{})}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	defer close(fake.hold) // before srv.Close, which waits for the handlers
	m := newTestMurmel(t, srv, nil)
	m.client.Timeout = 20 * time.Millisecond
	m.logger = log.New(io.Discard, "", 0)

	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("got %d, want the request passed through", rec.Code)
		}
	}
	if got := fake.callCount(); got != 1 {
		t.Fatalf("server called %d times, want 1: requests after a timeout must not wait again", got)
	}
}

func TestRetryAfterAtLeastOneSecond(t *testing.T) {
	fake := &fakeServer{starting: true}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, func(c *Config) {
		c.Mode = ModeBlock
		c.BlockTimeout = "20ms"
		c.RefreshInterval = "100ms"
	})

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("got %d with Retry-After %q, want 503 with 1", rec.Code, rec.Header().Get("Retry-After"))
	}
}

// lockedBuffer is an io.Writer for the logger that tests can read while
// the plugin writes.
type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// traefik stands in for the next handler right after a wakeup: Traefik's own
// 503 for the first failFor requests, because it does not know the new
// endpoint yet, and the target's answer afterwards.
type traefik struct {
	mu      sync.Mutex
	failFor int
	methods []string // of every request, in order
	bodies  []string // of the requests that reached the target
	writer  http.ResponseWriter
}

func (f *traefik) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	f.methods = append(f.methods, req.Method)
	n := len(f.methods)
	f.mu.Unlock()
	if n <= f.failFor {
		http.Error(rw, "no available server", http.StatusServiceUnavailable)
		return
	}
	body, _ := io.ReadAll(req.Body)
	f.mu.Lock()
	f.bodies = append(f.bodies, string(body))
	if req.Method != http.MethodHead {
		f.writer = rw
	}
	f.mu.Unlock()
	if req.Header.Get("Upgrade") != "" {
		rw.WriteHeader(http.StatusSwitchingProtocols)
		return
	}
	_, _ = rw.Write([]byte("upstream"))
}

func (f *traefik) seen() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.methods, " ")
}

// newWarmingMurmel returns an instance that has just seen "starting" turn
// into "ready", on a fake clock that m.sleep moves forward.
func newWarmingMurmel(t *testing.T, next http.Handler, mutate func(*Config)) (*Murmel, *fakeClock) {
	t.Helper()
	return newWarmingMurmelAfter(t, next, mutate, nil)
}

// newWarmingMurmelAfter is newWarmingMurmel with a hook between building the
// instance and its first request.
func newWarmingMurmelAfter(t *testing.T, next http.Handler, mutate func(*Config), built func(m *Murmel)) (*Murmel, *fakeClock) {
	t.Helper()
	fake := &fakeServer{startingFor: 1}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	m := newTestMurmel(t, srv, mutate)
	m.next = next
	m.logger = log.New(io.Discard, "", 0)
	if built != nil {
		built(m)
	}
	clock := newFakeClock()
	m.now = clock.fn()
	m.sleep = func(_ context.Context, d time.Duration) bool {
		clock.add(d)
		return true
	}

	page := httptest.NewRequest(http.MethodGet, "/", nil)
	page.Header.Set("Accept", "text/html")
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, page)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("while starting: got %d, want the waiting page", rec.Code)
	}
	clock.add(m.pollEvery) // past the shared answer, so the next request asks again
	return m, clock
}

func apiRequest(method string, body string) *http.Request {
	req := httptest.NewRequest(method, "/api/health", strings.NewReader(body))
	req.Header.Set("Accept", "application/json")
	return req
}

func TestTraefik503AfterWakeupIsHeld(t *testing.T) {
	// The pod is ready, the server says so, but Traefik answers 503 for the
	// first requests because its provider has not delivered the endpoint.
	// The client must see none of them.
	next := &traefik{failFor: 3}
	m, _ := newWarmingMurmel(t, next, nil)

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))

	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" {
		t.Fatalf("got %d %q, want 200 upstream", rec.Code, rec.Body.String())
	}
	if got := next.seen(); got != "HEAD HEAD HEAD HEAD GET" {
		t.Fatalf("next handler saw %q, want three probes answered 503, one that got through, then the request", got)
	}
	if next.writer != http.ResponseWriter(rec) {
		t.Fatalf("the request did not get the client's own ResponseWriter")
	}
	if m.warming() {
		t.Fatalf("still warming up after a probe got through")
	}

	// Warm-up over: no more probes.
	m.ServeHTTP(httptest.NewRecorder(), apiRequest(http.MethodGet, ""))
	if got := next.seen(); got != "HEAD HEAD HEAD HEAD GET GET" {
		t.Fatalf("next handler saw %q, want no probe after the warm-up", got)
	}
}

func TestTraefik503AfterWakeupBrowserGetsPage(t *testing.T) {
	next := &traefik{failFor: 1}
	m, _ := newWarmingMurmel(t, next, nil)

	page := httptest.NewRequest(http.MethodGet, "/", nil)
	page.Header.Set("Accept", "text/html")
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, page)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `http-equiv="refresh"`) {
		t.Fatalf("got %d %q, want the waiting page instead of Traefik's 503", rec.Code, rec.Body.String())
	}
	if got := next.seen(); got != "HEAD" {
		t.Fatalf("next handler saw %q, want one probe: the page reloads by itself", got)
	}

	rec = httptest.NewRecorder()
	m.ServeHTTP(rec, page)
	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" {
		t.Fatalf("reload: got %d %q, want 200 upstream", rec.Code, rec.Body.String())
	}
}

func TestTraefik503AfterWakeupGivesUp(t *testing.T) {
	// Traefik never gets the endpoint. The request is held for blockTimeout
	// in all and then told to try again by the plugin itself: passing it on
	// would only get it Traefik's 503, and lose a request that cannot be
	// repeated.
	next := &traefik{failFor: 1 << 30}
	m, clock := newWarmingMurmel(t, next, func(c *Config) { c.BlockTimeout = "2s" })
	start := clock.fn()()

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodPost, "payload"))

	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" || strings.Contains(rec.Body.String(), "no available server") {
		t.Fatalf("got %d %q with Retry-After %q, want the plugin's own 503 with Retry-After 1", rec.Code, rec.Body.String(), rec.Header().Get("Retry-After"))
	}
	if held := clock.fn()().Sub(start); held < 2*time.Second || held > 3*time.Second {
		t.Fatalf("held for %s, want about the block timeout of 2s", held)
	}
	if strings.Contains(next.seen(), "POST") {
		t.Fatalf("next handler saw %q: the request must not be passed on", next.seen())
	}

	// The warm-up has run out: the next request is not held at all.
	clock.add(time.Second)
	before := len(strings.Fields(next.seen()))
	m.ServeHTTP(httptest.NewRecorder(), apiRequest(http.MethodGet, ""))
	if got := len(strings.Fields(next.seen())) - before; got != 1 {
		t.Fatalf("next handler called %d times after the warm-up, want 1", got)
	}
}

func TestHeldRequestIsNotKeptBeyondPatience(t *testing.T) {
	// The net under the rebuild signal: without it, and with blockTimeout
	// far away, a held request is still sent away soon after the target is
	// up instead of sitting in a dead chain.
	next := &traefik{failFor: 1 << 30}
	m, clock := newWarmingMurmel(t, next, nil) // blockTimeout 60s
	start := clock.fn()()

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("got %d with Retry-After %q, want 503 with Retry-After 1", rec.Code, rec.Header().Get("Retry-After"))
	}
	if held := clock.fn()().Sub(start); held < warmupPatience || held > warmupPatience+time.Second {
		t.Fatalf("held for %s, want about %s", held, warmupPatience)
	}
}

func TestTraefik503AfterWakeupPostIsHeldAndSentOnce(t *testing.T) {
	// A POST cannot be tried twice, but it can wait: the probes are HEAD
	// requests without the body, and the POST follows once with it.
	next := &traefik{failFor: 2}
	m, _ := newWarmingMurmel(t, next, nil)

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodPost, `{"a":1}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", rec.Code)
	}
	if got := next.seen(); got != "HEAD HEAD HEAD POST" {
		t.Fatalf("next handler saw %q", got)
	}
	if got := strings.Join(next.bodies, "|"); got != `|{"a":1}` {
		t.Fatalf("bodies that reached the target: %q, want none for the probe and the POST's own once", got)
	}
}

func TestTraefik503AfterWakeupWebSocketIsHeld(t *testing.T) {
	// The upgrade itself must reach the next handler untouched, on the
	// client's ResponseWriter, and the probe must not ask for one.
	var probeUpgrade string
	inner := &traefik{failFor: 1}
	next := http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead {
			probeUpgrade += req.Header.Get("Upgrade") + req.Header.Get("Connection")
		}
		inner.ServeHTTP(rw, req)
	})
	m, _ := newWarmingMurmel(t, next, nil)

	req := httptest.NewRequest(http.MethodGet, "/api/live/ws", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, req)

	if rec.Code != http.StatusSwitchingProtocols {
		t.Fatalf("got %d, want the upgrade to go through", rec.Code)
	}
	if got := inner.seen(); got != "HEAD HEAD GET" {
		t.Fatalf("next handler saw %q", got)
	}
	if probeUpgrade != "" {
		t.Fatalf("the probe carried upgrade headers: %q", probeUpgrade)
	}
	if inner.writer != http.ResponseWriter(rec) || req.Header.Get("Upgrade") != "websocket" {
		t.Fatalf("the upgrade request was not passed on as it came")
	}
}

func TestNoProbeOutsideWarmup(t *testing.T) {
	// In steady state a 503 from the target is the target's business, and
	// nothing is sent that the client did not send.
	fake := &fakeServer{}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)
	next := &traefik{failFor: 1 << 30}
	m.next = next

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))
	if rec.Code != http.StatusServiceUnavailable || next.seen() != "GET" {
		t.Fatalf("got %d after %q, want the 503 after the one GET", rec.Code, next.seen())
	}
}

func TestProbeSurvivesAbortingHandler(t *testing.T) {
	calls := 0
	next := http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		calls++
		if req.Method == http.MethodHead {
			panic(http.ErrAbortHandler)
		}
		_, _ = rw.Write([]byte("upstream"))
	})
	m, _ := newWarmingMurmel(t, next, nil)

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))
	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" || calls != 2 {
		t.Fatalf("got %d %q after %d calls, want the request passed on after the aborted probe", rec.Code, rec.Body.String(), calls)
	}
}

func TestFailureWhileStartingKeepsWaiting(t *testing.T) {
	// The target is known to be starting and one call to the server fails
	// (a timeout, a 5xx). New requests must still get the waiting page, not
	// be passed through into Traefik's 503 for the length of the back-off.
	fake := &fakeServer{startingFor: 1}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, nil)
	m.logger = log.New(io.Discard, "", 0)
	clock := newFakeClock()
	m.now = clock.fn()
	passed := 0
	m.next = http.HandlerFunc(func(http.ResponseWriter, *http.Request) { passed++ })

	page := httptest.NewRequest(http.MethodGet, "/", nil)
	page.Header.Set("Accept", "text/html")
	m.ServeHTTP(httptest.NewRecorder(), page)

	fake.mu.Lock()
	fake.fail = true
	fake.mu.Unlock()
	for i := 0; i < 3; i++ {
		clock.add(m.pollEvery)
		rec := httptest.NewRecorder()
		m.ServeHTTP(rec, page)
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `http-equiv="refresh"`) {
			t.Fatalf("request %d: got %d, want the waiting page", i, rec.Code)
		}
	}
	if passed != 0 {
		t.Fatalf("%d requests were passed through while the target was starting", passed)
	}
	if got := fake.callCount(); got != 4 {
		t.Fatalf("server called %d times, want 4: no back-off while starting", got)
	}

	// Without any answer for blockTimeout the plugin stops assuming.
	clock.add(m.blockTimeout)
	m.ServeHTTP(httptest.NewRecorder(), page)
	if passed != 1 {
		t.Fatalf("after blockTimeout without an answer the request should fail open")
	}
}

func TestReportIntervalIsLimited(t *testing.T) {
	for given, want := range map[string]time.Duration{
		"10ms": minReportInterval,
		"10s":  10 * time.Second,
		"2m":   maxReportInterval,
	} {
		fake := &fakeServer{}
		srv := httptest.NewServer(fake)
		m := newTestMurmel(t, srv, func(c *Config) { c.ReportInterval = given })
		srv.Close()
		if m.reportInterval != want {
			t.Fatalf("reportInterval %s: got %s, want %s", given, m.reportInterval, want)
		}
	}
}

func TestBadGatewayAfterWakeupIsHeld(t *testing.T) {
	// With the Service routed by ClusterIP, Traefik answers 502 while
	// kube-proxy has not put the new pod behind it: connection refused.
	calls := 0
	next := http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		calls++
		if calls <= 2 {
			http.Error(rw, "Bad Gateway", http.StatusBadGateway)
			return
		}
		_, _ = rw.Write([]byte("upstream"))
	})
	m, _ := newWarmingMurmel(t, next, nil)

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))
	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" || calls != 4 {
		t.Fatalf("got %d %q after %d calls, want 200 after two probes answered 502, one through, and the request", rec.Code, rec.Body.String(), calls)
	}
}

func TestSupersededInstanceAsksClientToRetry(t *testing.T) {
	// Traefik balances over pod IPs by default and builds a new handler
	// chain when the endpoint arrives. A request held in the old one can
	// never get through: its Service stays empty. It must be told to try
	// again at once rather than wait out blockTimeout for Traefik's 503.
	next := &traefik{failFor: 1 << 30}
	m, clock := newWarmingMurmel(t, next, nil)
	start := clock.fn()()

	reloaded := false
	wait := m.sleep
	m.sleep = func(ctx context.Context, d time.Duration) bool {
		if !reloaded {
			reloaded = true
			// What Traefik does on a configuration change.
			cfg := CreateConfig()
			cfg.ServerURL, cfg.Namespace, cfg.Deployment = "http://murmel", "monitoring", "grafana"
			if _, err := New(context.Background(), nextOK, cfg, m.name); err != nil {
				t.Errorf("New: %v", err)
			}
		}
		return wait(ctx, d)
	}

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodPost, "payload"))

	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("got %d with Retry-After %q, want 503 with Retry-After 1", rec.Code, rec.Header().Get("Retry-After"))
	}
	if held := clock.fn()().Sub(start); held > 5*time.Second {
		t.Fatalf("held for %s after the reload, want an answer at once", held)
	}
	if strings.Contains(next.seen(), "POST") {
		t.Fatalf("next handler saw %q: the request must not be sent down the old chain", next.seen())
	}
}

func TestSiblingInstanceDoesNotSupersede(t *testing.T) {
	// Traefik builds several instances with one name in one pass, before
	// any request. They say nothing about a new chain: the request keeps
	// waiting for Traefik rather than being sent away.
	next := &traefik{failFor: 3}
	m, _ := newWarmingMurmelAfter(t, next, nil, buildAgain(t))

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))
	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" {
		t.Fatalf("got %d %q, want the request held and then served", rec.Code, rec.Body.String())
	}
}

func TestRebuildBeforeReadyIsSeen(t *testing.T) {
	// Seen on a cluster: Traefik gets the new endpoint from the same event
	// as the server and rebuilds its chain before this instance has asked
	// the server again. The held request must still notice.
	next := &traefik{failFor: 1 << 30}
	m, clock := newWarmingMurmel(t, next, nil)
	start := clock.fn()()
	buildAgain(t)(m) // after "starting", before this instance sees "ready"

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("got %d with Retry-After %q, want 503 with Retry-After 1", rec.Code, rec.Header().Get("Retry-After"))
	}
	if held := clock.fn()().Sub(start); held > 2*time.Second {
		t.Fatalf("held for %s, want an answer as soon as the target is ready", held)
	}
}

// buildAgain builds another instance with m's name, as Traefik does for a
// sibling router or on a configuration change.
func buildAgain(t *testing.T) func(m *Murmel) {
	return func(m *Murmel) {
		t.Helper()
		cfg := CreateConfig()
		cfg.ServerURL, cfg.Namespace, cfg.Deployment = "http://murmel", "monitoring", "grafana"
		if _, err := New(context.Background(), nextOK, cfg, m.name); err != nil {
			t.Fatalf("New: %v", err)
		}
	}
}

func TestHangingProbeCountsAsNotThereYet(t *testing.T) {
	// A probe whose connection attempt goes unanswered must not hold the
	// request for Traefik's dial timeout. It is cut off and sent again.
	calls := 0
	next := http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		calls++
		if calls == 1 {
			<-req.Context().Done() // hangs until the probe gives up
			rw.WriteHeader(http.StatusGatewayTimeout)
			return
		}
		_, _ = rw.Write([]byte("upstream"))
	})
	m, _ := newWarmingMurmel(t, next, nil)

	start := time.Now()
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))
	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" || calls != 3 {
		t.Fatalf("got %d %q after %d calls, want 200 after the hung probe, a second probe and the request", rec.Code, rec.Body.String(), calls)
	}
	if took := time.Since(start); took > probeTimeout+3*time.Second {
		t.Fatalf("took %s, want the hung probe cut off after %s", took, probeTimeout)
	}
}

func TestMaxHeldSendsTheRestAway(t *testing.T) {
	// Each held request keeps a connection in Traefik. Beyond maxHeld, a
	// request for a starting target is answered at once and asked to come
	// back, instead of being kept as well.
	fake := &fakeServer{starting: true}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	m := newTestMurmel(t, srv, func(c *Config) {
		c.Mode = ModeBlock
		c.MaxHeld = 2
	})
	m.logger = log.New(io.Discard, "", 0)

	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i := range codes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec := httptest.NewRecorder()
			m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			codes[i] = rec.Code
		}(i)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		m.mu.Lock()
		held := m.held
		m.mu.Unlock()
		if held == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d requests held, want 2", held)
		}
		time.Sleep(time.Millisecond)
	}

	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
			t.Fatalf("request %d over the limit: got %d with Retry-After %q, want 503 at once", i, rec.Code, rec.Header().Get("Retry-After"))
		}
	}

	fake.setStarting(false)
	wg.Wait()
	for i, c := range codes {
		if c != http.StatusOK {
			t.Fatalf("held request %d: got %d, want 200", i, c)
		}
	}
	m.mu.Lock()
	held := m.held
	m.mu.Unlock()
	if held != 0 {
		t.Fatalf("%d requests still counted as held after all have ended", held)
	}
}

func TestRetryAfterIsSpread(t *testing.T) {
	// Everything held is sent away in the same moment. Retry-After differs
	// between clients so they do not all return in the same moment.
	next := &traefik{failFor: 1 << 30}
	m, _ := newWarmingMurmel(t, next, func(c *Config) { c.BlockTimeout = "2s" })
	m.jitter = func(n int) int { return n - 1 }

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, apiRequest(http.MethodGet, ""))
	if got := rec.Header().Get("Retry-After"); got != "3" {
		t.Fatalf("Retry-After %q, want 3: one second plus the largest spread", got)
	}
}
