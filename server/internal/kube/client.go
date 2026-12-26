// Package kube is the smallest Kubernetes client murmel can get away with:
// get and list Deployments, and set their replica count through the scale
// subresource. Standard library only, so the server stays a few megabytes
// and a few mebibytes of memory instead of pulling in client-go.
package kube

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// ErrNotFound is returned when the Deployment does not exist.
var ErrNotFound = errors.New("not found")

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// Deployment is the part of apps/v1 Deployment murmel looks at.
type Deployment struct {
	Namespace     string
	Name          string
	Labels        map[string]string
	Annotations   map[string]string
	Replicas      int32 // spec.replicas
	ReadyReplicas int32 // status.readyReplicas
}

// Client talks to one API server.
type Client struct {
	baseURL string
	http    *http.Client
	token   func() (string, error)
}

// New builds a client for an API server at baseURL. token is called for
// every request and may return "" for no authentication.
func New(baseURL string, httpClient *http.Client, token func() (string, error)) *Client {
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), http: httpClient, token: token}
}

// InCluster builds a client from the pod's service account, the way
// client-go's rest.InClusterConfig does.
func InCluster() (*Client, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("KUBERNETES_SERVICE_HOST/PORT not set: not running in a cluster")
	}

	ca, err := os.ReadFile(serviceAccountDir + "/ca.crt")
	if err != nil {
		return nil, fmt.Errorf("reading service account CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("service account CA contains no certificate")
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}

	return New(
		"https://"+net.JoinHostPort(host, port),
		&http.Client{Transport: transport, Timeout: 10 * time.Second},
		fileToken(serviceAccountDir+"/token", time.Minute),
	), nil
}

// fileToken re-reads the projected service account token, which the kubelet
// rotates, at most once per maxAge.
func fileToken(path string, maxAge time.Duration) func() (string, error) {
	var (
		mu     sync.Mutex
		token  string
		readAt time.Time
	)
	return func() (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if token != "" && time.Since(readAt) < maxAge {
			return token, nil
		}
		b, err := os.ReadFile(path) //nolint:gosec // G304: the path is the service account token, fixed at start.
		if err != nil {
			if token != "" {
				return token, nil // keep using the old one until it fails upstream
			}
			return "", err
		}
		token, readAt = strings.TrimSpace(string(b)), time.Now()
		return token, nil
	}
}

// GetDeployment fetches one Deployment.
func (c *Client) GetDeployment(ctx context.Context, namespace, name string) (Deployment, error) {
	var d deploymentJSON
	path := fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s", url.PathEscape(namespace), url.PathEscape(name))
	if err := c.do(ctx, http.MethodGet, path, "", nil, &d); err != nil {
		return Deployment{}, err
	}
	return d.toDeployment(), nil
}

// ListDeployments lists Deployments in all namespaces matching labelSelector.
func (c *Client) ListDeployments(ctx context.Context, labelSelector string) ([]Deployment, error) {
	var list struct {
		Items []deploymentJSON `json:"items"`
	}
	path := "/apis/apps/v1/deployments?labelSelector=" + url.QueryEscape(labelSelector)
	if err := c.do(ctx, http.MethodGet, path, "", nil, &list); err != nil {
		return nil, err
	}
	out := make([]Deployment, 0, len(list.Items))
	for _, item := range list.Items {
		out = append(out, item.toDeployment())
	}
	return out, nil
}

// Scale sets spec.replicas through the scale subresource. Only that
// subresource needs RBAC, not patch on the Deployment itself.
func (c *Client) Scale(ctx context.Context, namespace, name string, replicas int32) error {
	body, err := json.Marshal(map[string]any{"spec": map[string]any{"replicas": replicas}})
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s/scale", url.PathEscape(namespace), url.PathEscape(name))
	return c.do(ctx, http.MethodPatch, path, "application/merge-patch+json", body, nil)
}

func (c *Client) do(ctx context.Context, method, path, contentType string, body []byte, out any) error {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if c.token != nil {
		token, err := c.token()
		if err != nil {
			return fmt.Errorf("service account token: %w", err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("%s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(msg)))
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

type deploymentJSON struct {
	Metadata struct {
		Namespace   string            `json:"namespace"`
		Name        string            `json:"name"`
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
	} `json:"metadata"`
	Spec struct {
		// A pointer: an absent spec.replicas means 1, not 0.
		Replicas *int32 `json:"replicas"`
	} `json:"spec"`
	Status struct {
		ReadyReplicas int32 `json:"readyReplicas"`
	} `json:"status"`
}

func (d deploymentJSON) toDeployment() Deployment {
	replicas := int32(1)
	if d.Spec.Replicas != nil {
		replicas = *d.Spec.Replicas
	}
	return Deployment{
		Namespace:     d.Metadata.Namespace,
		Name:          d.Metadata.Name,
		Labels:        d.Metadata.Labels,
		Annotations:   d.Metadata.Annotations,
		Replicas:      replicas,
		ReadyReplicas: d.Status.ReadyReplicas,
	}
}
