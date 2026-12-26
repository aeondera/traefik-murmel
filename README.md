# traefik-murmel

<p align="center"><img src=".assets/logo.png" alt="A comic marmot reaching for glass marbles" width="280"></p>

Scale-to-zero for Traefik on Kubernetes (built for k3s): a Deployment sleeps
at zero replicas, wakes on the first request, and goes back to sleep after it
has been idle for a while.

*Murmel* is German for marmot, an animal that is very good at sleeping
through long quiet stretches.

```
client ─► Traefik ──[murmel plugin]──► Service ─► Deployment (0 ⇄ 1)
                          │                           ▲
                          └─ POST /v1/wake ─► murmel server ─ scale ─┘
```

## Two parts, on purpose

| | What it does | Where it runs |
| --- | --- | --- |
| **Plugin** (repo root) | Asks the server to wake the target. Shows a waiting page to browsers, holds other requests until the target is ready | inside Traefik, interpreted by Yaegi |
| **Server** (`server/`) | Scales Deployments up on request, and to zero once idle | its own pod, with its own ServiceAccount |

The plugin has no Kubernetes access at all. Traefik takes every incoming
request; giving that pod the right to scale workloads would make it a much
more interesting target than it needs to be. The server can scale only
Deployments that opt in with a label, and through the `scale` subresource
only.

Both are standard library only. The server image is a single ~7 MB static
binary on distroless, with a 48 Mi memory limit.

## How it behaves

- **First request while asleep**: the server scales the Deployment to its
  wake replica count (default 1).
  - Browsers (`GET` with `Accept: text/html`) get a small waiting page with
    status 503 that reloads itself every few seconds.
  - Everything else (API calls, `curl`, WebSockets) is held until the target
    is ready, up to `blockTimeout`, then gets a 503 with `Retry-After`.
- **While running**: requests pass straight through. The plugin reports
  activity to the server at most once per `reportInterval`, so the extra
  hop is not on the path of every request.
- **Idle**: once no request has been reported for the idle timeout, the
  server scales the Deployment to zero.
- **Server unreachable**: the plugin fails open and passes the request on. If
  the target is running, it is served. If not, Traefik answers 503 as it
  would without murmel.

## Install

### 1. The server

```sh
kubectl apply -k "github.com/aeondera/traefik-murmel//deploy?ref=v0.1.0"
```

That creates the namespace `traefik-murmel` with the server, its Service, and
a ClusterRole for `get`/`list` on Deployments and `patch` on
`deployments/scale`. Server settings are environment variables:

| Variable | Default | |
| --- | --- | --- |
| `MURMEL_IDLE_TIMEOUT` | `15m` | default idle timeout |
| `MURMEL_REAP_INTERVAL` | `30s` | how often idle Deployments are checked |
| `MURMEL_LISTEN_ADDR` | `:8080` | |
| `MURMEL_LOG_LEVEL` | `info` | `debug` logs every wake call |

Run **one** replica. Idle clocks live in memory, and two servers would each
see half the traffic. After a restart, running Deployments simply get a
fresh idle timeout.

### 2. The plugin in Traefik

Add it to Traefik's static configuration. On k3s that is a
`HelmChartConfig` (see [`examples/k3s-helmchartconfig.yaml`](examples/k3s-helmchartconfig.yaml)):

```yaml
experimental:
  plugins:
    murmel:
      moduleName: github.com/aeondera/traefik-murmel
      version: v0.1.0
```

Traefik downloads remote plugins from GitHub when it starts. If it must not
reach the internet then, use `localPlugins` and ship the source in the image
or a volume (see [`examples/traefik-static.yaml`](examples/traefik-static.yaml)).

`allowEmptyServices` has to be `true` for the Kubernetes providers. That is
the chart default. Without it, a Service with no endpoints has no router, and
Traefik answers 404 before the middleware ever runs.

### 3. Opt a Deployment in

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: grafana
  namespace: monitoring
  labels:
    traefik-murmel.aeondera.io/enabled: "true"          # required
  annotations:
    traefik-murmel.aeondera.io/idle-timeout: 30m        # optional, overrides the server default
    traefik-murmel.aeondera.io/replicas: "1"            # optional, replicas to wake up to
```

⚠️ If a GitOps tool or `kubectl apply` keeps writing `spec.replicas: 1`, every
sync wakes the workload. Leave `replicas` out of the manifest, or remove it
with a patch.

### 4. The middleware

```yaml
apiVersion: traefik.io/v1alpha1
kind: Middleware
metadata:
  name: murmel
  namespace: monitoring
spec:
  plugin:
    murmel:
      serverUrl: http://traefik-murmel.traefik-murmel.svc.cluster.local:8080
      namespace: monitoring
      deployment: grafana
```

Attach it to an Ingress with
`traefik.ingress.kubernetes.io/router.middlewares: monitoring-murmel@kubernetescrd`,
or list it under `middlewares` in an IngressRoute. A complete example with
`traefik/whoami` is in [`examples/whoami.yaml`](examples/whoami.yaml).

| Option | Default | |
| --- | --- | --- |
| `serverUrl` | — | required |
| `namespace`, `deployment` | — | required, the target |
| `mode` | `auto` | `auto`: page for browsers, hold everything else. `page`: always the page. `block`: always hold |
| `blockTimeout` | `60s` | keep it below the timeout of whatever sits in front of Traefik (Cloudflare: 100s) |
| `refreshInterval` | `3s` | reload interval of the waiting page |
| `reportInterval` | `10s` | longest gap between activity reports to the server |
| `settleDelay` | `1s` | pause after the target turns ready, so Traefik has picked up the new endpoint |
| `displayName` | `deployment` | shown on the waiting page |

## Security notes

- The label decides what may be scaled, not the plugin configuration.
  Anyone who can create a Middleware can name any Deployment, but the server
  refuses (403) unless that Deployment carries `traefik-murmel.aeondera.io/enabled=true`.
- `POST /v1/wake` has no authentication. It can only wake labelled
  Deployments, never scale anything down, and is meant to be reachable from
  inside the cluster only. Add a NetworkPolicy that lets only Traefik in if
  that matters in your cluster.
- To narrow RBAC, swap the ClusterRole for per-namespace Roles. The reaper
  still needs cluster-wide `list` on Deployments.

## Metrics

`GET /metrics` on the server, in Prometheus text format:
`murmel_wakeups_total`, `murmel_scale_downs_total`,
`murmel_kube_errors_total`, `murmel_tracked_deployments`.

## Development

```sh
go test -race ./...                                              # plugin
go run github.com/traefik/yaegi/cmd/yaegi@v0.16.3 test -v .      # plugin, interpreted (Yaegi v0)
scripts/yaegi-smoke.sh                                           # plugin, loaded like Traefik does (Yaegi v2, restricted)
(cd server && go test -race ./...)                               # server
docker build -t traefik-murmel .                                 # server image
```

The plugin runs in Traefik's Yaegi interpreter, not as compiled Go: standard
library only, no `embed`, no `unsafe`, no goroutines that outlive a request.
Code that compiles is not proof that it works. The Yaegi runs in CI are the
check that counts.

## Prior art

[Sablier](https://github.com/sablierapp/sablier) solves the same problem with
broader scope: Docker, Swarm and Kubernetes, and several reverse proxies.
murmel is smaller and Kubernetes-only. Opt-in happens with a label on the
workload, idle timeouts are annotations next to it, and both parts use the
standard library only.

## License

[Apache License 2.0](LICENSE)
