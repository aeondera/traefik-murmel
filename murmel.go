// Package traefik_murmel is a Traefik middleware that wakes a Kubernetes
// Deployment scaled to zero on the first request.
//
// The plugin itself never talks to the Kubernetes API. It asks the murmel
// server (see ./server) to wake the target and only decides what the client
// sees in the meantime: a waiting page for browsers, a held request for
// everything else. Keeping the API access in a separate process means the
// Traefik pod, which accepts every incoming request, holds no right to scale
// anything.
//
// The package runs inside Traefik's Yaegi interpreter: standard library only,
// no embed, and no goroutine that outlives the requests it serves. Traefik
// builds new middleware instances on every configuration reload and never
// tears the old ones down, so a background goroutine per instance would leak.
package traefik_murmel //nolint:revive,stylecheck // Traefik derives the package name from the import path.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// Modes for Config.Mode.
const (
	// ModeAuto serves the waiting page to browsers (GET with Accept:
	// text/html) and holds every other request until the target is ready.
	ModeAuto = "auto"
	// ModePage always answers with the waiting page while the target starts.
	ModePage = "page"
	// ModeBlock always holds the request until the target is ready or
	// BlockTimeout passes.
	ModeBlock = "block"
)

// Config is the middleware configuration, as given in the Middleware
// resource's spec.plugin.<name> block.
type Config struct {
	// ServerURL is the base URL of the murmel server,
	// e.g. http://traefik-murmel.traefik-murmel.svc.cluster.local:8080.
	ServerURL string `json:"serverUrl,omitempty"`
	// Namespace and Deployment name the workload to wake.
	Namespace  string `json:"namespace,omitempty"`
	Deployment string `json:"deployment,omitempty"`

	// Mode is one of auto (default), page, block.
	Mode string `json:"mode,omitempty"`
	// BlockTimeout is how long a held request waits for the target before
	// it gets a 503. Keep it below the timeout of whatever sits in front of
	// Traefik (Cloudflare: 100s).
	BlockTimeout string `json:"blockTimeout,omitempty"`
	// RefreshInterval is how often the waiting page reloads itself.
	RefreshInterval string `json:"refreshInterval,omitempty"`
	// ReportInterval is the longest the plugin goes without telling the
	// server that the target is in use, also while long-running requests
	// (WebSockets, streams) are open. While the target is known to be
	// ready, requests within this interval pass straight through. Kept
	// between 1s and 30s: the server's shortest idle timeout is one minute
	// and assumes it hears about a target in use well within that.
	ReportInterval string `json:"reportInterval,omitempty"`
	// SettleDelay is the least the plugin holds requests after the target
	// turned ready from a wakeup. The pod is ready before Traefik has picked
	// up its endpoint. How long that takes is not known here, so after the
	// delay the plugin also asks Traefik itself, with a HEAD request, and
	// holds requests while that still gets Traefik's own 503; see forward.
	SettleDelay string `json:"settleDelay,omitempty"`
	// DisplayName is shown on the waiting page. Defaults to Deployment.
	DisplayName string `json:"displayName,omitempty"`
	// MaxHeld is how many requests one middleware instance holds at a time
	// while the target starts. Each takes a connection in Traefik for up to
	// BlockTimeout; further ones are sent away at once with a 503 and
	// Retry-After. The waiting page is not held and does not count.
	MaxHeld int `json:"maxHeld,omitempty"`
}

// CreateConfig returns the defaults. Traefik calls it before decoding the
// user's configuration over it.
func CreateConfig() *Config {
	return &Config{
		Mode:            ModeAuto,
		BlockTimeout:    "60s",
		RefreshInterval: "3s",
		ReportInterval:  "10s",
		SettleDelay:     "1s",
		MaxHeld:         defaultMaxHeld,
	}
}

// Murmel is one middleware instance. Traefik builds a new one for every
// router that uses the middleware and on every configuration reload, so the
// only state kept here is a cache that is safe to lose.
type Murmel struct {
	next   http.Handler
	name   string
	client *http.Client
	logger *log.Logger

	wakeURL         string
	namespace       string
	deployment      string
	displayName     string
	mode            string
	blockTimeout    time.Duration
	refreshInterval time.Duration
	reportInterval  time.Duration
	settleDelay     time.Duration
	maxHeld         int

	pollEvery   time.Duration
	retryEvery  time.Duration // pause between probes while Traefik still answers 503 after a wakeup
	now         func() time.Time
	sleep       func(ctx context.Context, d time.Duration) bool // the settle wait and the pause between probes
	wakePayload []byte
	jitter      func(n int) int // a number in [0, n), to spread clients that are told to come back

	mu         sync.Mutex
	ready      bool      // the server's last answer was "ready"
	starting   bool      // the server has answered "starting" since the last "ready"
	readySince time.Time // when "ready" followed "starting"; zero if this instance never saw a wakeup
	// warmUntil is set at readySince and cleared by the first probe of the
	// next handler that is not answered 503. Until then, or until this time,
	// requests are held back: Traefik may not know the new endpoint yet.
	warmUntil time.Time
	// startGen is how many instances had been built for this middleware
	// name when the target was first seen starting, see superseded.
	startGen int
	// retryLogged is the readySince for which a "try again" answer has been
	// logged, to log it once per wakeup and not once per held request.
	retryLogged time.Time
	lastReport  time.Time // last time the server answered about a request
	call        *wakeCall // the call to the server in progress, shared by everyone who needs an answer

	// After a failed call the server is left alone for failBackoff, and the
	// failure is logged at most once per failLogEvery.
	backoffUntil time.Time
	lastFailLog  time.Time
	failsSilent  int // failures since lastFailLog that were not logged

	// Requests currently handed to the next handler, and the cancel func of
	// the goroutine that keeps reporting them. The goroutine only exists
	// while inflight > 0, so nothing outlives the requests it reports for.
	// held counts the requests waiting for the target, up to maxHeld.
	held        int
	lastHeldLog time.Time

	inflight   int
	stopReport context.CancelFunc
	reporters  sync.WaitGroup // lets tests wait for the reporter to exit
}

// wakeCall is one call to the server that several requests wait for.
type wakeCall struct {
	done   context.Context // done when the call has its answer; a context so it can be waited for without a select
	finish context.CancelFunc
	status string
	err    error
	// abandoned means the request that made the call went away before it
	// finished. Its error says nothing about the server; whoever else
	// waited asks again.
	abandoned bool
}

const (
	// failBackoff is how long requests pass straight through after the
	// server could not be asked. With the server hanging, every request
	// would otherwise wait for the client timeout first. It does not apply
	// while the target is known to be starting; see knownStarting.
	failBackoff = 5 * time.Second
	// failLogEvery limits the log line for failures, which would otherwise
	// repeat for every request of a misconfigured middleware (403, 404).
	failLogEvery = time.Minute

	// The limits for ReportInterval. Below half the poll interval a report
	// would be answered from the cached answer without reaching the server.
	// Above the maximum the server, whose shortest idle timeout is a minute,
	// could put a target to sleep between two reports.
	minReportInterval = time.Second
	maxReportInterval = 30 * time.Second

	// warmupPatience is how long after the target turned ready a held
	// request keeps probing before it is told to try again. It is the net
	// under superseded: if that signal does not arrive, the request must
	// still not sit in a dead chain for the rest of blockTimeout. With the
	// Service routed by its ClusterIP the probes get through well within
	// it.
	warmupPatience = 5 * time.Second

	// probeTimeout bounds one probe after a wakeup, see probe.
	probeTimeout = 2 * time.Second

	defaultMaxHeld = 100

	// retrySpread is over how many seconds clients that are sent away are
	// spread by their Retry-After. Everything held is released in the same
	// moment, and without it all of it would come back in the same moment
	// too, onto a pod that has only just started.
	retrySpread = 3
)

// generations counts, per middleware name, the instances built so far. The
// one thing instances share: it tells an old one that Traefik has built a
// new handler chain since, see superseded. Lock order: m.mu, then
// generationsMu.
var (
	generationsMu sync.Mutex
	generations   = map[string]int{}
)

// errBackingOff is returned while the server is left alone after a failure.
var errBackingOff = errors.New("murmel server failed recently, not asking again yet")

// New is called by Traefik for every router using the middleware.
func New(_ context.Context, next http.Handler, cfg *Config, name string) (http.Handler, error) {
	if cfg.ServerURL == "" {
		return nil, errors.New("murmel: serverUrl is required")
	}
	if cfg.Namespace == "" || cfg.Deployment == "" {
		return nil, errors.New("murmel: namespace and deployment are required")
	}

	mode := cfg.Mode
	if mode == "" {
		mode = ModeAuto
	}
	if mode != ModeAuto && mode != ModePage && mode != ModeBlock {
		return nil, fmt.Errorf("murmel: mode %q is not one of auto, page, block", mode)
	}

	blockTimeout, err := parseDuration("blockTimeout", cfg.BlockTimeout, 60*time.Second)
	if err != nil {
		return nil, err
	}
	refreshInterval, err := parseDuration("refreshInterval", cfg.RefreshInterval, 3*time.Second)
	if err != nil {
		return nil, err
	}
	reportInterval, err := parseDuration("reportInterval", cfg.ReportInterval, 10*time.Second)
	if err != nil {
		return nil, err
	}
	settleDelay, err := parseDuration("settleDelay", cfg.SettleDelay, time.Second)
	if err != nil {
		return nil, err
	}

	maxHeld := cfg.MaxHeld
	if maxHeld < 0 {
		return nil, fmt.Errorf("murmel: maxHeld must not be negative, got %d", maxHeld)
	}
	if maxHeld == 0 {
		maxHeld = defaultMaxHeld
	}

	payload, err := json.Marshal(wakeRequest{Namespace: cfg.Namespace, Name: cfg.Deployment})
	if err != nil {
		return nil, err
	}

	displayName := cfg.DisplayName
	if displayName == "" {
		displayName = cfg.Deployment
	}

	logger := log.New(os.Stdout, "murmel["+name+"] ", log.LstdFlags)
	if limited := clampDuration(reportInterval, minReportInterval, maxReportInterval); limited != reportInterval {
		logger.Printf("reportInterval %s is outside %s to %s, using %s", reportInterval, minReportInterval, maxReportInterval, limited)
		reportInterval = limited
	}

	generationsMu.Lock()
	generations[name]++
	generationsMu.Unlock()

	return &Murmel{
		next:            next,
		name:            name,
		client:          &http.Client{Timeout: 5 * time.Second},
		logger:          logger,
		wakeURL:         strings.TrimRight(cfg.ServerURL, "/") + "/v1/wake",
		namespace:       cfg.Namespace,
		deployment:      cfg.Deployment,
		displayName:     displayName,
		mode:            mode,
		blockTimeout:    blockTimeout,
		refreshInterval: refreshInterval,
		reportInterval:  reportInterval,
		settleDelay:     settleDelay,
		maxHeld:         maxHeld,
		jitter:          rand.Intn,
		pollEvery:       time.Second,
		retryEvery:      250 * time.Millisecond,
		now:             time.Now,
		sleep:           sleepCtx,
		wakePayload:     payload,
	}, nil
}

func parseDuration(field, value string, fallback time.Duration) (time.Duration, error) {
	if value == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("murmel: %s: %w", field, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("murmel: %s must be positive, got %s", field, value)
	}
	return d, nil
}

func clampDuration(d, lowest, highest time.Duration) time.Duration {
	if d < lowest {
		return lowest
	}
	if d > highest {
		return highest
	}
	return d
}

// wakeRequest and wakeResponse are the wire format of POST /v1/wake. They are
// duplicated in the server on purpose: the plugin must not import anything
// outside the standard library.
type wakeRequest struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type wakeResponse struct {
	Status string `json:"status"` // "ready" or "starting"
}

const (
	statusReady    = "ready"
	statusStarting = "starting"
)

func (m *Murmel) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	ctx := req.Context()
	// One budget for everything this request may be held for: the target
	// starting, and Traefik learning about its endpoint afterwards.
	giveUp := m.now().Add(m.blockTimeout)
	if m.skipServer() {
		m.forward(rw, req, giveUp)
		return
	}

	status, err := m.poll(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return // the client is gone
		}
		// Fail open. With the server unreachable we cannot wake anything,
		// but if the target happens to be running the request should still
		// get through; if it is not, Traefik answers 503 for the empty
		// service on its own. poll has logged the failure.
		m.forward(rw, req, giveUp)
		return
	}

	if status == statusReady {
		m.forward(rw, req, giveUp)
		return
	}

	if m.wantsPage(req) {
		m.servePage(rw)
		return
	}

	if !m.hold() {
		m.comeBack(rw, m.retryAfter(), "service is starting and many requests are waiting already, try again shortly")
		return
	}
	ready := m.waitReady(ctx)
	cleared := ready && m.cleared(rw, req, giveUp)
	m.release()
	if cleared {
		m.pass(rw, req)
		return
	}
	if ready || ctx.Err() != nil {
		return // answered by cleared, or the client is gone
	}
	m.comeBack(rw, m.retryAfter(), "service is starting, try again shortly")
}

// hold counts a request in as held, or refuses if maxHeld are waiting
// already. Every held request keeps a connection in Traefik for up to
// blockTimeout, and without a limit a flood of requests for a sleeping
// target would be kept, all of it, until the target is up.
func (m *Murmel) hold() bool {
	m.mu.Lock()
	if m.held < m.maxHeld {
		m.held++
		m.mu.Unlock()
		return true
	}
	now := m.now()
	logIt := m.lastHeldLog.IsZero() || now.Sub(m.lastHeldLog) >= failLogEvery
	if logIt {
		m.lastHeldLog = now
	}
	m.mu.Unlock()
	if logIt {
		m.logger.Printf("%s/%s is starting and %d requests are held already (maxHeld): sending further ones away with Retry-After",
			m.namespace, m.deployment, m.maxHeld)
	}
	return false
}

func (m *Murmel) release() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.held--
}

// comeBack answers 503 with a Retry-After of at least seconds, spread over
// retrySpread so that the clients sent away together do not return together.
func (m *Murmel) comeBack(rw http.ResponseWriter, seconds int, message string) {
	rw.Header().Set("Retry-After", fmt.Sprintf("%d", seconds+m.jitter(retrySpread)))
	http.Error(rw, message, http.StatusServiceUnavailable)
}

// skipServer says whether a request may go on without asking the server:
// the target was ready at the last report and that report is younger than
// reportInterval, or the server failed a moment ago and is left alone.
func (m *Murmel) skipServer() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if now.Before(m.backoffUntil) {
		return true
	}
	return m.ready && now.Sub(m.lastReport) < m.reportInterval
}

// forward hands the request to the next handler once the target has
// settled, and keeps the server informed while the request runs.
//
// Right after a wakeup the pod is ready but the way to it may not be: kube-
// proxy has to put it behind the ClusterIP, or, where Traefik balances over
// pod IPs itself, its Kubernetes provider has to deliver the endpoint. How
// long that takes differs per cluster. Rather than guess, the plugin asks.
// While the instance is warming up (see warmUntil) it sends a HEAD request of
// its own down the chain before each request, and as long as that is
// answered 502 or 503 the request is held: a browser gets the waiting page
// again, everything else waits and probes again every retryEvery until
// giveUp. The first probe answered with anything else ends the warm-up for
// the instance.
//
// The request itself always goes to the next handler untouched, with the
// client's own ResponseWriter. Catching the real response instead would mean
// wrapping that writer, and one built here loses Flush on its way back into
// Traefik under Yaegi, which would stall streamed responses.
//
// What probing cannot fix: when Traefik balances over pod IPs, which is its
// default, a new endpoint makes it build a new handler chain. m.next is the
// old one, whose Service never gets a server, so a request held since before
// the wakeup cannot be answered from here whatever is done. The plugin
// notices that it has been superseded, or at the latest after
// warmupPatience, and answers 503 with Retry-After itself: the client's next
// attempt runs through the new chain. Only a Service
// routed by its ClusterIP (nativeLB, see README) lets a held request through,
// because its one server is there from the start and nothing is rebuilt.
//
// A middleware between this one and the service that answers the probe
// itself hides Traefik's answer from it. Put murmel last in the chain.
func (m *Murmel) forward(rw http.ResponseWriter, req *http.Request, giveUp time.Time) {
	if m.cleared(rw, req, giveUp) {
		m.pass(rw, req)
	}
}

// cleared is the part of forward before the next handler: it reports whether
// the request may go on. If not, it has been answered or the client is gone.
func (m *Murmel) cleared(rw http.ResponseWriter, req *http.Request, giveUp time.Time) bool {
	ctx := req.Context()
	if !m.settle(ctx) {
		return false // the client is gone
	}

	// Whether to probe is decided once. A request that has started probing
	// leaves the loop with an answer to its own probe or is sent away; it
	// does not fall through to the next handler because time ran out.
	for probing := m.warming(); probing; {
		if !notThereYet(m.probe(req)) {
			m.warmedUp()
			break
		}
		if ctx.Err() != nil {
			return false // the client is gone
		}
		if m.wantsPage(req) {
			m.servePage(rw)
			return false
		}
		if why := m.hopeless(giveUp); why != "" {
			m.retryNow(rw, why)
			return false
		}
		if !m.sleep(ctx, m.retryEvery) {
			return false // the client is gone
		}
	}

	return true
}

// pass runs the next handler and counts the request as in flight meanwhile.
func (m *Murmel) pass(rw http.ResponseWriter, req *http.Request) {
	m.begin()
	defer m.end()
	m.next.ServeHTTP(rw, req)
}

// hopeless says why a request whose probe just failed should stop waiting
// in this instance, or "" if it should probe again.
func (m *Murmel) hopeless(giveUp time.Time) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	switch {
	case m.superseded():
		return "Traefik has built a new handler chain"
	case now.Sub(m.readySince) >= warmupPatience:
		return fmt.Sprintf("Traefik cannot reach it %s after it turned ready", warmupPatience)
	case !now.Before(giveUp):
		return "blockTimeout has passed"
	}
	return ""
}

// superseded says whether Traefik has built another instance of this
// middleware since the target was seen starting, which it does together with
// a whole new handler chain on every configuration change, such as the one
// that brings the new endpoint. Requests still in this instance are then on
// a chain that no longer follows the Service's endpoints. m.mu must be held.
//
// Counted from "starting", not from this instance's own birth: Traefik
// builds several instances with one name in a single pass (one per router
// and entry point), and those siblings supersede nothing. And not from
// "ready" either: Traefik learns about the new endpoint from the same event
// as the server and often rebuilds before this instance has asked again.
func (m *Murmel) superseded() bool {
	generationsMu.Lock()
	defer generationsMu.Unlock()
	return generations[m.name] != m.startGen
}

// retryNow tells a held client to send the request again, rather than pass
// it down a chain that would only get it Traefik's own 503. Unlike the 503
// after blockTimeout while starting this one is good news: the target is up,
// and a new request runs through Traefik's current chain.
func (m *Murmel) retryNow(rw http.ResponseWriter, why string) {
	m.mu.Lock()
	logIt := !m.retryLogged.Equal(m.readySince)
	m.retryLogged = m.readySince
	m.mu.Unlock()
	if logIt {
		m.logger.Printf("%s/%s is up, but %s: asking held clients to send the request again (503 with Retry-After). "+
			"Route the Service by its ClusterIP (nativeLB) to have held requests served",
			m.namespace, m.deployment, why)
	}
	m.comeBack(rw, 1, "service has just started, send the request again")
}

// notThereYet says whether a probe was answered the way Traefik answers for
// a target it cannot reach yet: 503 while it knows no server for the
// Service, 502 while the ClusterIP refuses the connection because kube-proxy
// has not put the new pod behind it.
func notThereYet(status int) bool {
	return status == http.StatusServiceUnavailable || status == http.StatusBadGateway
}

// warming says whether the target turned ready a moment ago and no probe has
// got through this instance yet.
func (m *Murmel) warming() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.warmUntil.IsZero() && m.now().Before(m.warmUntil)
}

func (m *Murmel) warmedUp() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.warmUntil = time.Time{}
}

// probe sends a HEAD request for the same URL to the next handler and
// returns the status it was answered with. The answer goes nowhere.
//
// A probe gets probeTimeout. Seen with a Service routed by its ClusterIP: a
// connection attempt made in the moment kube-proxy swaps its rules for the
// new pod can go unanswered, and Traefik waits 30 seconds for it. A probe
// that takes that long counts as "not there yet" and is sent again.
func (m *Murmel) probe(req *http.Request) (status int) {
	ctx, cancel := context.WithTimeout(req.Context(), probeTimeout)
	defer cancel()
	p := req.Clone(ctx)
	p.Method = http.MethodHead
	p.Body = http.NoBody
	p.ContentLength = 0
	p.TransferEncoding = nil
	// Nothing that announces a body or asks to take over the connection.
	for _, h := range []string{"Content-Length", "Content-Type", "Transfer-Encoding", "Expect", "Upgrade", "Connection"} {
		p.Header.Del(h)
	}

	w := &probeWriter{header: http.Header{}}
	defer func() {
		// A handler that aborts is no reason to drop the client's request.
		// Whatever it was, it was not Traefik's 503.
		if recover() != nil {
			status = http.StatusOK
		}
	}()
	m.next.ServeHTTP(w, p)
	if ctx.Err() != nil && req.Context().Err() == nil {
		return http.StatusServiceUnavailable // timed out
	}
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

// probeWriter keeps the status of a response and drops the rest.
type probeWriter struct {
	header http.Header
	status int
}

func (w *probeWriter) Header() http.Header { return w.header }

func (w *probeWriter) WriteHeader(code int) {
	if w.status == 0 && code >= 200 {
		w.status = code
	}
}

func (w *probeWriter) Write(b []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return len(b), nil
}

// settle holds a request until settleDelay has passed since the target
// turned ready. That applies to every request in that window, not only to
// the one that saw "ready" first: wake has already marked the target ready
// for all the others.
//
// Only an instance that saw "starting" knows when the target turned ready.
// Another router or Traefik replica that first asks once it is ready has no
// readySince and does not wait.
func (m *Murmel) settle(ctx context.Context) bool {
	m.mu.Lock()
	var wait time.Duration
	if !m.readySince.IsZero() {
		wait = m.readySince.Add(m.settleDelay).Sub(m.now())
	}
	m.mu.Unlock()
	if wait <= 0 {
		return true
	}
	return m.sleep(ctx, wait)
}

// sleepCtx waits d, or less if ctx is done first. It reports whether the
// full time passed.
//
// A timeout context and a plain receive, here and wherever else the plugin
// waits for one of two things, instead of a select: Yaegi v0 keeps the
// channels of a select statement in one place for all goroutines running
// it, so concurrent requests end up waiting on each other's channels. One
// then returns when another's context ends, or hangs on a timer that has
// already fired.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	<-t.Done()
	return ctx.Err() == nil
}

// waitFor blocks until done is done or ctx is, and reports whether done is.
// No select, see sleepCtx.
func waitFor(ctx context.Context, done context.Context) bool {
	either, stop := context.WithCancel(ctx)
	unhook := context.AfterFunc(done, stop)
	<-either.Done()
	unhook()
	stop()
	return done.Err() != nil
}

// begin and end count the requests in the next handler. The first one
// starts a goroutine that reports activity to the server once per
// reportInterval; the last one stops it. Without it a WebSocket, a stream or
// a long download that outlives the idle timeout, with no new requests
// around it, would look idle and the target would be scaled to zero under
// it.
func (m *Murmel) begin() {
	m.mu.Lock()
	m.inflight++
	var ctx context.Context
	if m.stopReport == nil {
		c, cancel := context.WithCancel(context.Background())
		m.stopReport = cancel
		ctx = c
		m.reporters.Add(1)
	}
	m.mu.Unlock()
	if ctx != nil {
		go m.report(ctx)
	}
}

func (m *Murmel) end() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inflight--
	if m.inflight == 0 && m.stopReport != nil {
		m.stopReport()
		m.stopReport = nil
	}
}

// report tells the server about the requests in flight whenever
// reportInterval has passed since the last answer, until ctx is cancelled.
func (m *Murmel) report(ctx context.Context) {
	defer m.reporters.Done()
	for {
		m.mu.Lock()
		due := m.lastReport.Add(m.reportInterval).Sub(m.now())
		m.mu.Unlock()
		if due <= 0 {
			_, _ = m.poll(ctx) // failures are handled and logged in poll
			due = m.reportInterval
		}
		// A real timer, not m.sleep: that one is the settle wait, which
		// tests replace.
		if !sleepCtx(ctx, due) {
			return
		}
	}
}

// poll asks the server for the target's state. All requests of this
// instance share one call: whoever comes while a call is in progress waits
// for its answer, and an answer younger than half the poll interval is
// reused, so a hundred held requests do not mean a hundred calls per second.
// It runs on the requests' own goroutines; there is none of its own.
func (m *Murmel) poll(ctx context.Context) (string, error) {
	for {
		m.mu.Lock()
		now := m.now()
		if now.Before(m.backoffUntil) {
			m.mu.Unlock()
			return "", errBackingOff
		}
		if m.call == nil && !m.lastReport.IsZero() && now.Sub(m.lastReport) < m.pollEvery/2 {
			status := statusStarting
			if m.ready {
				status = statusReady
			}
			m.mu.Unlock()
			return status, nil
		}
		if c := m.call; c != nil {
			m.mu.Unlock()
			if !waitFor(ctx, c.done) {
				return "", ctx.Err()
			}
			if c.abandoned {
				continue
			}
			return c.status, c.err
		}
		c := &wakeCall{}
		c.done, c.finish = context.WithCancel(context.Background())
		m.call = c
		m.mu.Unlock()

		status, err := m.wake(ctx)

		m.mu.Lock()
		m.call = nil
		var logLine string
		c.status, c.err = status, err
		if err != nil {
			switch {
			case ctx.Err() != nil:
				c.abandoned = true
			case m.knownStarting():
				// One slow or failed answer does not change what is known:
				// the target is starting. Passing requests on now would only
				// send them into Traefik's 503.
				logLine = m.failed(err, false)
				c.status = statusStarting
				c.err = nil
			default:
				logLine = m.failed(err, true)
			}
		}
		m.mu.Unlock()
		c.finish()
		if logLine != "" {
			m.logger.Print(logLine)
		}
		return c.status, c.err
	}
}

// knownStarting says whether the server's last answer was "starting" and is
// recent enough to go by when it cannot be asked. After blockTimeout without
// an answer the plugin stops assuming and fails open again. m.mu must be
// held.
func (m *Murmel) knownStarting() bool {
	return m.starting && !m.lastReport.IsZero() && m.now().Sub(m.lastReport) < m.blockTimeout
}

// failed notes a failed call and returns the line to log, or "" if one was
// logged recently. With backoff it also leaves the server alone for
// failBackoff. m.mu must be held.
func (m *Murmel) failed(err error, backoff bool) string {
	now := m.now()
	what := "target is starting, asking again"
	if backoff {
		m.backoffUntil = now.Add(failBackoff)
		what = fmt.Sprintf("passing requests through for %s", failBackoff)
	}
	if !m.lastFailLog.IsZero() && now.Sub(m.lastFailLog) < failLogEvery {
		m.failsSilent++
		return ""
	}
	line := fmt.Sprintf("wake %s/%s: %v (%s)", m.namespace, m.deployment, err, what)
	if m.failsSilent > 0 {
		line += fmt.Sprintf(", %d more failures since the last message", m.failsSilent)
	}
	m.lastFailLog = now
	m.failsSilent = 0
	return line
}

// wake makes one call to the server and records its answer.
func (m *Murmel) wake(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.wakeURL, bytes.NewReader(m.wakePayload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := m.client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("server answered %s", resp.Status)
	}

	var body wakeResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return "", fmt.Errorf("decoding server response: %w", err)
	}
	if body.Status != statusReady && body.Status != statusStarting {
		return "", fmt.Errorf("unknown status %q", body.Status)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.lastReport = now
	if body.Status == statusReady {
		m.ready = true
		if m.starting {
			m.starting = false
			m.readySince = now
			m.warmUntil = now.Add(m.blockTimeout)
			m.logger.Printf("%s/%s is ready, checking that Traefik can reach it", m.namespace, m.deployment)
		}
	} else {
		m.ready = false
		if !m.starting {
			generationsMu.Lock()
			m.startGen = generations[m.name]
			generationsMu.Unlock()
		}
		m.starting = true
	}
	return body.Status, nil
}

// waitReady polls the server until the target is ready, the request is
// cancelled or blockTimeout passes.
func (m *Murmel) waitReady(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, m.blockTimeout)
	defer cancel()

	for {
		if !sleepCtx(ctx, m.pollEvery) {
			return false
		}
		// Errors are logged in poll. Keep waiting: the target may well be
		// starting, and passing the request on now would only get it
		// Traefik's 503.
		status, err := m.poll(ctx)
		if err == nil && status == statusReady {
			return true
		}
	}
}

func (m *Murmel) wantsPage(req *http.Request) bool {
	switch m.mode {
	case ModePage:
		return true
	case ModeBlock:
		return false
	}
	if req.Method != http.MethodGet {
		return false
	}
	if strings.EqualFold(req.Header.Get("Upgrade"), "websocket") {
		return false
	}
	return strings.Contains(req.Header.Get("Accept"), "text/html")
}

// retryAfter is refreshInterval in whole seconds, at least 1: Retry-After
// and the refresh meta tag take seconds, and 0 would mean "right now".
func (m *Murmel) retryAfter() int {
	s := int(m.refreshInterval.Seconds() + 0.5)
	if s < 1 {
		s = 1
	}
	return s
}

func (m *Murmel) servePage(rw http.ResponseWriter) {
	refresh := m.retryAfter()
	h := rw.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Retry-After", fmt.Sprintf("%d", refresh))
	rw.WriteHeader(http.StatusServiceUnavailable)
	_, _ = fmt.Fprintf(rw, waitingPage, refresh, html.EscapeString(m.displayName), html.EscapeString(m.displayName))
}

// waitingPage takes: refresh seconds, title, heading. A string constant and
// not an embedded file, because Yaegi does not support embed.
const waitingPage = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="refresh" content="%d">
<title>Starting %s…</title>
<style>
  :root { color-scheme: light dark; }
  body { margin: 0; min-height: 100vh; display: grid; place-items: center;
         font: 16px/1.5 system-ui, sans-serif; background: Canvas; color: CanvasText; }
  main { text-align: center; padding: 2rem; }
  .dot { display: inline-block; width: .6rem; height: .6rem; margin: 0 .2rem;
         border-radius: 50%%; background: currentColor; opacity: .25;
         animation: pulse 1.2s infinite ease-in-out; }
  .dot:nth-child(2) { animation-delay: .2s; }
  .dot:nth-child(3) { animation-delay: .4s; }
  @keyframes pulse { 50%% { opacity: 1; } }
  p { opacity: .7; }
</style>
</head>
<body>
<main>
  <h1>%s is waking up</h1>
  <div aria-hidden="true"><span class="dot"></span><span class="dot"></span><span class="dot"></span></div>
  <p>It was asleep to save resources. This page reloads by itself.</p>
</main>
</body>
</html>
`
