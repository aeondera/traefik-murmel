package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aeondera/traefik-murmel/server/internal/waker"
)

type stubWaker struct {
	status waker.Status
	err    error
}

func (s stubWaker) Wake(context.Context, string, string) (waker.Status, error) {
	return s.status, s.err
}
func (s stubWaker) Stats() waker.Stats { return waker.Stats{Wakeups: 3} }

func TestWakeHandler(t *testing.T) {
	cases := []struct {
		name     string
		waker    stubWaker
		body     string
		wantCode int
		wantBody string
	}{
		{"ready", stubWaker{status: waker.Ready}, `{"namespace":"n","name":"d"}`, 200, `{"status":"ready"}`},
		{"starting", stubWaker{status: waker.Starting}, `{"namespace":"n","name":"d"}`, 200, `{"status":"starting"}`},
		{"not enabled", stubWaker{err: waker.ErrNotEnabled}, `{"namespace":"n","name":"d"}`, 403, "not enabled"},
		{"not found", stubWaker{err: waker.ErrNotFound}, `{"namespace":"n","name":"d"}`, 404, "not found"},
		{"api down", stubWaker{err: errors.New("x")}, `{"namespace":"n","name":"d"}`, 502, "Kubernetes API"},
		{"missing name", stubWaker{}, `{"namespace":"n"}`, 400, "body must be"},
		{"unknown field", stubWaker{}, `{"namespace":"n","name":"d","replicas":9}`, 400, "body must be"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHandler(tc.waker, slog.New(slog.NewTextHandler(io.Discard, nil)))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/wake", strings.NewReader(tc.body)))
			if rec.Code != tc.wantCode || !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Fatalf("got %d %q, want %d containing %q", rec.Code, rec.Body.String(), tc.wantCode, tc.wantBody)
			}
		})
	}
}

func TestWakeRejectsGet(t *testing.T) {
	h := newHandler(stubWaker{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/wake", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("got %d, want 405", rec.Code)
	}
}

func TestMetrics(t *testing.T) {
	h := newHandler(stubWaker{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "murmel_wakeups_total 3\n") {
		t.Fatalf("metrics:\n%s", rec.Body.String())
	}
}
