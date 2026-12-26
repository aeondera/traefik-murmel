// Command yaegi is a smoke test that loads the plugin the way Traefik does:
// interpreted by Yaegi, imported by path from a GOPATH, with the import
// restrictions Traefik applies to plugins. Run it with scripts/yaegi-smoke.sh.
//
// It exercises the plugin through its public API only (CreateConfig, New,
// ServeHTTP) against a fake murmel server, and panics on any mismatch.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	murmel "github.com/aeondera/traefik-murmel"
)

func main() {
	var calls atomic.Int32
	fake := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		status := "ready"
		if calls.Add(1) == 1 {
			status = "starting"
		}
		_ = json.NewEncoder(rw).Encode(map[string]string{"status": status})
	}))
	defer fake.Close()

	cfg := murmel.CreateConfig()
	cfg.ServerURL = fake.URL
	cfg.Namespace = "default"
	cfg.Deployment = "whoami"
	cfg.SettleDelay = "1ms"

	next := http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		_, _ = rw.Write([]byte("upstream"))
	})
	h, err := murmel.New(context.Background(), next, cfg, "smoke")
	if err != nil {
		panic(err)
	}

	page := httptest.NewRequest(http.MethodGet, "/", nil)
	page.Header.Set("Accept", "text/html")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, page)
	expect(rec.Code == http.StatusServiceUnavailable, "first request: want the waiting page (503), got %d", rec.Code)

	// Like the page's reload, a moment later: an answer younger than half
	// the poll interval (500ms) is shared rather than asked for again.
	time.Sleep(600 * time.Millisecond)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, page)
	expect(rec.Code == http.StatusOK && rec.Body.String() == "upstream", "second request: want upstream, got %d %q", rec.Code, rec.Body.String())

	// A long request keeps reporting from its own goroutine, which must
	// work under the interpreter too. 1s is the shortest interval New
	// accepts.
	cfg.ReportInterval = "1s"
	before := calls.Load()
	slow := http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		deadline := time.Now().Add(10 * time.Second)
		for calls.Load() < before+3 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		_, _ = rw.Write([]byte("streamed"))
	})
	h, err = murmel.New(context.Background(), slow, cfg, "smoke-stream")
	if err != nil {
		panic(err)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ws", nil))
	expect(rec.Body.String() == "streamed", "long request: got %d %q", rec.Code, rec.Body.String())
	expect(calls.Load() >= before+3, "long request: want at least 3 reports, got %d", calls.Load()-before)

	// Right after a wakeup Traefik answers 503 itself until it knows the new
	// endpoint. The plugin probes with HEAD requests through a ResponseWriter
	// of its own, the part most likely to behave differently interpreted,
	// and passes the request on once a probe gets through.
	calls.Store(0) // the fake server starts over: "starting", then "ready"
	cfg.ReportInterval = "10s"
	var seen []string
	flaky := http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		seen = append(seen, req.Method)
		if len(seen) <= 2 {
			http.Error(rw, "no available server", http.StatusServiceUnavailable)
			return
		}
		_, _ = rw.Write([]byte("upstream"))
		if req.Method == http.MethodGet {
			// The request, unlike a probe, has the client's own writer.
			rw.(http.Flusher).Flush()
		}
	})
	h, err = murmel.New(context.Background(), flaky, cfg, "smoke-warmup")
	if err != nil {
		panic(err)
	}
	api := httptest.NewRequest(http.MethodGet, "/api", nil)
	api.Header.Set("Accept", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, api) // held while "starting", then until a probe gets through
	expect(rec.Code == http.StatusOK && rec.Body.String() == "upstream" && rec.Flushed,
		"after wakeup: want the upstream answer, got %d %q flushed=%v", rec.Code, rec.Body.String(), rec.Flushed)
	expect(fmt.Sprint(seen) == "[HEAD HEAD HEAD GET]", "after wakeup: want two probes answered 503, one through, then the request; got %v", seen)

	fmt.Println("yaegi smoke test: ok")
}

func expect(ok bool, format string, args ...any) {
	if !ok {
		panic(fmt.Sprintf(format, args...))
	}
}
