// Command murmel-server scales Kubernetes Deployments between zero and their
// wake replica count, on behalf of the traefik-murmel plugin.
//
// API:
//
//	POST /v1/wake   {"namespace": "...", "name": "..."} -> {"status": "ready"|"starting"}
//	GET  /healthz   liveness/readiness
//	GET  /metrics   Prometheus text format
//
// Configuration, all optional, as environment variables:
//
//	MURMEL_LISTEN_ADDR     default :8080
//	MURMEL_IDLE_TIMEOUT    default 15m  (per Deployment: annotation traefik-murmel.aeondera.io/idle-timeout)
//	MURMEL_REAP_INTERVAL   default 30s
//	MURMEL_LOG_LEVEL       debug, info (default), warn, error
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aeondera/traefik-murmel/server/internal/kube"
	"github.com/aeondera/traefik-murmel/server/internal/waker"
)

// version is set at build time (-ldflags "-X main.version=...").
var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("murmel-server stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	logLevel := new(slog.LevelVar)
	if err := logLevel.UnmarshalText([]byte(env("MURMEL_LOG_LEVEL", "info"))); err != nil {
		return fmt.Errorf("MURMEL_LOG_LEVEL: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))
	slog.SetDefault(log)

	addr := env("MURMEL_LISTEN_ADDR", ":8080")
	idle, err := durationEnv("MURMEL_IDLE_TIMEOUT", 15*time.Minute)
	if err != nil {
		return err
	}
	reapInterval, err := durationEnv("MURMEL_REAP_INTERVAL", 30*time.Second)
	if err != nil {
		return err
	}

	k, err := kube.InCluster()
	if err != nil {
		return err
	}
	w := waker.New(k, idle, log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go w.Run(ctx, reapInterval)

	srv := &http.Server{
		Addr:              addr,
		Handler:           newHandler(w, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("murmel-server listening", "version", version, "addr", addr, "idleTimeout", idle.String(), "reapInterval", reapInterval.String())

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Waker is what the HTTP layer needs from waker.Waker.
type Waker interface {
	Wake(ctx context.Context, namespace, name string) (waker.Status, error)
	Stats() waker.Stats
}

type wakeRequest struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type wakeResponse struct {
	Status waker.Status `json:"status"`
}

func newHandler(w Waker, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /v1/wake", func(rw http.ResponseWriter, req *http.Request) {
		var body wakeRequest
		dec := json.NewDecoder(http.MaxBytesReader(rw, req.Body, 4096))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil || body.Namespace == "" || body.Name == "" {
			http.Error(rw, `body must be {"namespace": "...", "name": "..."}`, http.StatusBadRequest)
			return
		}

		status, err := w.Wake(req.Context(), body.Namespace, body.Name)
		switch {
		case errors.Is(err, waker.ErrNotFound):
			http.Error(rw, err.Error(), http.StatusNotFound)
			return
		case errors.Is(err, waker.ErrNotEnabled):
			http.Error(rw, err.Error(), http.StatusForbidden)
			return
		case err != nil:
			log.Error("wake", "namespace", body.Namespace, "name", body.Name, "error", err)
			http.Error(rw, "could not reach the Kubernetes API", http.StatusBadGateway)
			return
		}

		log.Debug("wake", "namespace", body.Namespace, "name", body.Name, "status", status)
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(wakeResponse{Status: status})
	})

	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) {
		_, _ = rw.Write([]byte("ok\n"))
	})

	mux.HandleFunc("GET /metrics", func(rw http.ResponseWriter, _ *http.Request) {
		s := w.Stats()
		rw.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = fmt.Fprintf(rw, `# HELP murmel_wakeups_total Deployments scaled up from zero.
# TYPE murmel_wakeups_total counter
murmel_wakeups_total %d
# HELP murmel_scale_downs_total Deployments scaled to zero after their idle timeout.
# TYPE murmel_scale_downs_total counter
murmel_scale_downs_total %d
# HELP murmel_kube_errors_total Failed calls to the Kubernetes API.
# TYPE murmel_kube_errors_total counter
murmel_kube_errors_total %d
# HELP murmel_tracked_deployments Running Deployments whose idle clock is ticking.
# TYPE murmel_tracked_deployments gauge
murmel_tracked_deployments %d
`, s.Wakeups, s.ScaleDowns, s.Errors, s.Tracked)
	})

	return mux
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func durationEnv(name string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %s", name, v)
	}
	return d, nil
}
