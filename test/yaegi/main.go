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

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, page)
	expect(rec.Code == http.StatusOK && rec.Body.String() == "upstream", "second request: want upstream, got %d %q", rec.Code, rec.Body.String())

	fmt.Println("yaegi smoke test: ok")
}

func expect(ok bool, format string, args ...any) {
	if !ok {
		panic(fmt.Sprintf(format, args...))
	}
}
