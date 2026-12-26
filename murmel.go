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
// no goroutines that outlive a request, no embed.
package traefik_murmel //nolint:revive,stylecheck // Traefik derives the package name from the import path.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log"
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
	// server that the target is in use. While the target is known to be
	// ready, requests within this interval pass straight through.
	ReportInterval string `json:"reportInterval,omitempty"`
	// SettleDelay is how long the plugin waits after the target turned
	// ready before passing the first request on. The pod is ready before
	// Traefik has picked up its endpoint; without the delay that first
	// request gets Traefik's own "no available server".
	SettleDelay string `json:"settleDelay,omitempty"`
	// DisplayName is shown on the waiting page. Defaults to Deployment.
	DisplayName string `json:"displayName,omitempty"`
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

	mu          sync.Mutex
	ready       bool      // the server's last answer was "ready"
	starting    bool      // the server has answered "starting" since the last "ready"
	lastReport  time.Time // last time the server was told about a request
	pollEvery   time.Duration
	now         func() time.Time
	wakePayload []byte
}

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

	payload, err := json.Marshal(wakeRequest{Namespace: cfg.Namespace, Name: cfg.Deployment})
	if err != nil {
		return nil, err
	}

	displayName := cfg.DisplayName
	if displayName == "" {
		displayName = cfg.Deployment
	}

	return &Murmel{
		next:            next,
		name:            name,
		client:          &http.Client{Timeout: 5 * time.Second},
		logger:          log.New(os.Stdout, "murmel["+name+"] ", log.LstdFlags),
		wakeURL:         strings.TrimRight(cfg.ServerURL, "/") + "/v1/wake",
		namespace:       cfg.Namespace,
		deployment:      cfg.Deployment,
		displayName:     displayName,
		mode:            mode,
		blockTimeout:    blockTimeout,
		refreshInterval: refreshInterval,
		reportInterval:  reportInterval,
		settleDelay:     settleDelay,
		pollEvery:       time.Second,
		now:             time.Now,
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
	// statusSettling is not on the wire. wake returns it for the first
	// "ready" after a "starting", so the caller waits settleDelay first.
	statusSettling = "settling"
)

func (m *Murmel) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	if m.recentlyReported() {
		m.next.ServeHTTP(rw, req)
		return
	}

	status, err := m.wake(req.Context())
	if err != nil {
		// Fail open. With the server unreachable we cannot wake anything,
		// but if the target happens to be running the request should still
		// get through; if it is not, Traefik answers 503 for the empty
		// service on its own.
		m.logger.Printf("wake %s/%s: %v (passing the request through)", m.namespace, m.deployment, err)
		m.next.ServeHTTP(rw, req)
		return
	}

	if status == statusReady {
		m.next.ServeHTTP(rw, req)
		return
	}
	if status == statusSettling {
		if !m.settle(req.Context()) {
			return
		}
		m.next.ServeHTTP(rw, req)
		return
	}

	if m.wantsPage(req) {
		m.servePage(rw)
		return
	}

	if m.waitReady(req.Context()) && m.settle(req.Context()) {
		m.next.ServeHTTP(rw, req)
		return
	}
	if req.Context().Err() != nil {
		return // the client is gone
	}

	rw.Header().Set("Retry-After", fmt.Sprintf("%d", int(m.refreshInterval.Seconds()+0.5)))
	http.Error(rw, "service is starting, try again shortly", http.StatusServiceUnavailable)
}

// recentlyReported says whether the target was ready at the last report and
// that report is younger than reportInterval. Requests within that window
// skip the server entirely.
func (m *Murmel) recentlyReported() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ready && m.now().Sub(m.lastReport) < m.reportInterval
}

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

	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastReport = m.now()
	switch body.Status {
	case statusReady:
		m.ready = true
		if m.starting {
			m.starting = false
			return statusSettling, nil
		}
	case statusStarting:
		m.ready = false
		m.starting = true
	default:
		return "", fmt.Errorf("unknown status %q", body.Status)
	}
	return body.Status, nil
}

// settle waits settleDelay, or less if the request is cancelled.
func (m *Murmel) settle(ctx context.Context) bool {
	timer := time.NewTimer(m.settleDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// waitReady polls the server until the target is ready, the request is
// cancelled or blockTimeout passes.
func (m *Murmel) waitReady(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, m.blockTimeout)
	defer cancel()

	ticker := time.NewTicker(m.pollEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
			status, err := m.wake(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return false
				}
				m.logger.Printf("polling %s/%s: %v", m.namespace, m.deployment, err)
				continue
			}
			if status == statusReady || status == statusSettling {
				return true
			}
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

func (m *Murmel) servePage(rw http.ResponseWriter) {
	refresh := int(m.refreshInterval.Seconds() + 0.5)
	if refresh < 1 {
		refresh = 1
	}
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
