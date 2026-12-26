package kube

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientAgainstFakeAPIServer(t *testing.T) {
	var patched string
	mux := http.NewServeMux()
	mux.HandleFunc("GET /apis/apps/v1/namespaces/monitoring/deployments/grafana", func(rw http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer t0ken" {
			http.Error(rw, "unauthorized", http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(rw, `{"metadata":{"namespace":"monitoring","name":"grafana",
			"labels":{"traefik-murmel.aeondera.io/enabled":"true"},"annotations":{"a":"b"}},
			"spec":{"replicas":0},"status":{}}`)
	})
	mux.HandleFunc("GET /apis/apps/v1/deployments", func(rw http.ResponseWriter, req *http.Request) {
		if got := req.URL.Query().Get("labelSelector"); got != "traefik-murmel.aeondera.io/enabled=true" {
			http.Error(rw, "selector "+got, http.StatusBadRequest)
			return
		}
		// One without spec.replicas: the API default is 1, not 0.
		_, _ = io.WriteString(rw, `{"items":[
			{"metadata":{"namespace":"a","name":"x"},"spec":{"replicas":2},"status":{"readyReplicas":2}},
			{"metadata":{"namespace":"b","name":"y"},"spec":{},"status":{}}]}`)
	})
	mux.HandleFunc("PATCH /apis/apps/v1/namespaces/monitoring/deployments/grafana/scale", func(rw http.ResponseWriter, req *http.Request) {
		if ct := req.Header.Get("Content-Type"); ct != "application/merge-patch+json" {
			http.Error(rw, "content type "+ct, http.StatusUnsupportedMediaType)
			return
		}
		b, _ := io.ReadAll(req.Body)
		patched = string(b)
		_, _ = io.WriteString(rw, `{}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New(srv.URL, srv.Client(), func() (string, error) { return "t0ken", nil })
	ctx := context.Background()

	d, err := c.GetDeployment(ctx, "monitoring", "grafana")
	if err != nil {
		t.Fatal(err)
	}
	if d.Replicas != 0 || d.Labels["traefik-murmel.aeondera.io/enabled"] != "true" || d.Annotations["a"] != "b" {
		t.Fatalf("got %+v", d)
	}

	list, err := c.ListDeployments(ctx, "traefik-murmel.aeondera.io/enabled=true")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Replicas != 2 || list[0].ReadyReplicas != 2 || list[1].Replicas != 1 {
		t.Fatalf("got %+v", list)
	}

	if err := c.Scale(ctx, "monitoring", "grafana", 1); err != nil {
		t.Fatal(err)
	}
	if patched != `{"spec":{"replicas":1}}` {
		t.Fatalf("patch body = %s", patched)
	}

	if _, err := c.GetDeployment(ctx, "monitoring", "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}
