# traefik-murmel

<p align="center"><img src=".assets/logo.png" alt="A comic marmot reaching for glass marbles" width="280"></p>

<p align="center">
  <a href="https://github.com/aeondera/traefik-murmel/actions/workflows/ci.yml"><img src="https://github.com/aeondera/traefik-murmel/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/aeondera/traefik-murmel/tags"><img src="https://img.shields.io/github/v/tag/aeondera/traefik-murmel?sort=semver&label=version" alt="Version"></a>
  <a href="server/go.mod"><img src="https://img.shields.io/github/go-mod/go-version/aeondera/traefik-murmel?filename=server%2Fgo.mod&label=server%20Go" alt="Go version of the server"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/aeondera/traefik-murmel" alt="License"></a>
</p>

Scale-to-zero for Traefik on Kubernetes (built for k3s): a Deployment sleeps
at zero replicas, wakes on the first request, and goes back to sleep after it
has been idle for a while.

*Murmeltier* is German for marmot, an animal that is very good at sleeping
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

Both are standard library only. The server image is a single ~8 MB static
binary on `scratch`, with a 48 Mi memory limit.

## How it behaves

- **First request while asleep**: the server scales the Deployment to its
  wake replica count (default 1).
  - Browsers (`GET` with `Accept: text/html`) get a small waiting page with
    status 503 that reloads itself every few seconds.
  - Everything else (API calls, `curl`, WebSockets) is held until the target
    is ready, up to `blockTimeout`. What it gets then depends on how Traefik
    routes to the Service, see [Held requests](#held-requests): by default
    a 503 with a short `Retry-After` as soon as the target is up, and the
    target's own answer on the next attempt.
- **Just woken**: the pod is ready before requests can reach it, and how
  long that takes differs per cluster. So after `settleDelay` the plugin
  does not guess but asks: it sends a `HEAD` request of its own for the same
  URL down the chain, and while Traefik answers that with 502 or 503,
  requests are held. Browsers get the waiting page again, everything else
  waits, within the same `blockTimeout` as before. The first probe answered
  with anything else ends this, and from then on nothing extra is sent. The
  client's request itself is always passed on untouched, never buffered.
  - Put murmel **last** in the middleware chain. A middleware between it
    and the service that answers the probe itself (an auth check, say)
    hides Traefik's answer from it.
  - A middleware instance that never saw the target starting (another
    router, another Traefik replica) cannot know that it was just woken
    and neither waits nor probes.
- **While running**: requests pass straight through. The plugin reports
  activity to the server at most once per `reportInterval`, so the extra
  hop is not on the path of every request. Requests that stay open
  (WebSockets, streams, long downloads) are reported every `reportInterval`
  for as long as they run, so they keep the target awake.
- **Idle**: once no request has been reported for the idle timeout, the
  server scales the Deployment to zero. A request that comes in while that
  happens scales it straight back up.
- **Server unreachable or refusing**: the plugin fails open and passes the
  request on. If the target is running, it is served. If not, Traefik
  answers 503 as it would without murmel. For the next 5 seconds requests
  pass straight through without asking the server again, so a hanging
  server does not cost every request a timeout, and the failure is logged
  at most once a minute. The exception is a target the server has just
  reported as starting: then a failed or slow answer changes nothing,
  browsers keep getting the waiting page and held requests keep waiting.
- **Load on the server**: requests of one middleware instance that wait at
  the same time share one call to the server. The server in turn shares one
  Kubernetes API call among concurrent callers for the same Deployment, and
  reuses its answer for 500ms. If the Kubernetes API takes more than 3
  seconds, the server answers with what it last knew, so the plugin's
  5-second timeout is not what decides.

## Install

### 1. The server

```sh
kubectl apply -k "github.com/aeondera/traefik-murmel//server/deploy?ref=v0.2.3"
```

That creates the namespace `traefik-murmel` with the server, its Service, and
a ClusterRole for `get`/`list` on Deployments and `patch` on
`deployments/scale`. Server settings are environment variables:

| Variable | Default | |
| --- | --- | --- |
| `MURMEL_IDLE_TIMEOUT` | `15m` | default idle timeout, at least `1m` |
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
      version: v0.2.3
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
    traefik-murmel.aeondera.io/idle-timeout: 30m        # optional, overrides the server default, at least 1m
    traefik-murmel.aeondera.io/replicas: "1"            # optional, replicas to wake up to
```

Idle timeouts below one minute are raised to one minute, with a warning in
the server log. The plugin reports activity only every `reportInterval` and
trusts a "ready" for as long, so a shorter timeout could put a Deployment to
sleep while it is in use. For the same reason the plugin keeps
`reportInterval` between 1s and 30s, whatever is configured.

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
| `refreshInterval` | `3s` | reload interval of the waiting page, and `Retry-After` (at least 1s) |
| `reportInterval` | `10s` | longest gap between activity reports to the server, also for requests that stay open. Limited to 1s–30s |
| `settleDelay` | `1s` | the least requests are held after the target turns ready. After that the plugin probes until Traefik has the new endpoint |
| `maxHeld` | `100` | requests held at a time while the target starts. Further ones get a 503 with `Retry-After` at once |
| `displayName` | `deployment` | shown on the waiting page |

## Held requests

A request that is held while the target starts cannot, by default, be
answered by the target. Traefik balances over pod IPs itself and builds a
new handler chain whenever the endpoints of a Service change. The held
request still sits in the old chain, whose Service has no server and never
gets one.

murmel notices when Traefik has built the new chain and answers the held
request right then with `503` and a `Retry-After` of 1 to 3 seconds, as a rule the moment
the pod is ready and at the latest five seconds after. The client's next
attempt goes through the new chain and is served. Browsers never see this:
every reload of the waiting page is a new request. murmel never passes a
held request down the old chain, so a request that cannot be repeated, a
`POST` say, is not lost to Traefik's own 503. The plugin logs one line per
wakeup when it sends clients away like this.

Everything that was held is released in the same moment, onto a pod that
has only just started. So that the retries do not arrive in the same moment
too, `Retry-After` differs from client to client. And no more than
`maxHeld` requests (default 100) are held per middleware at a time, since
each keeps a connection in Traefik for up to `blockTimeout`: further ones
get a `503` with `Retry-After` at once. The waiting page is not held and
does not count.

For clients that do not retry, or to spare them the round trip, let Traefik
route to the Service's ClusterIP instead:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: grafana
  namespace: monitoring
  annotations:
    traefik.ingress.kubernetes.io/service.nativelb: "true"
```

With an IngressRoute, set `nativeLB: true` on the service reference. The
ClusterIP is there from the start, so nothing is rebuilt when the pod comes
up, and the held request is passed on and answered by the target. What you
give up for that Service is what Traefik does per pod: its own
load-balancing strategy, sticky sessions and health checks.

| | first request while asleep | |
| --- | --- | --- |
| Browser | waiting page, then the target | either way |
| Other clients, default routing | held, then `503` with `Retry-After` | the retry is served |
| Other clients, `nativelb` | held, then the target's answer | |

## Backend services

murmel works for APIs and other backends too. Even in `auto` mode, API
clients rarely see the waiting page: it only goes to `GET` requests that
accept `text/html`. All other requests (`POST`, `Accept: application/json`
or `*/*`, gRPC, WebSockets) are held until the target is ready.

For a backend that never serves HTML to people, set `mode: block`:

```yaml
spec:
  plugin:
    murmel:
      serverUrl: http://traefik-murmel.traefik-murmel.svc.cluster.local:8080
      namespace: backend
      deployment: orders-api
      mode: block
```

Things to check:

- **Clients that accept `text/html`.** Some HTTP libraries, webhook senders
  and crawlers send `Accept: text/html,…` with `GET`. In `auto` mode they get
  the waiting page and a 503 instead of the real response. `block` rules this
  out.
- **Retries.** Unless the Service is routed by its ClusterIP, the first
  request to a sleeping backend ends in a 503 with `Retry-After`, see
  [Held requests](#held-requests). Clients have to retry on 503, or the
  Service needs the `nativelb` annotation.
- **Timeouts.** A held request waits up to `blockTimeout`, then gets a 503
  with `Retry-After` and a plain-text body. Clients should time out later
  than `blockTimeout`, or they give up first.
- **The backend's own 502 or 503.** Right after a wakeup, the plugin sends
  `HEAD` probes to the request's URL and holds requests while the probes get
  a 502 or 503 (see [How it behaves](#how-it-behaves)). A backend that
  answers so itself while it initialises looks the same as Traefik, so
  requests are held
  until it stops, at most until `blockTimeout`. Other statuses on `HEAD`,
  like 404 or 405, are fine.
- **`HEAD` reaches the backend.** The probe is a real request to the same
  path. It must not have side effects.

## Security notes

- The label decides what may be scaled, not the plugin configuration.
  Anyone who can create a Middleware can name any Deployment, but the server
  refuses (403) unless that Deployment carries `traefik-murmel.aeondera.io/enabled=true`.
- `POST /v1/wake` has no authentication. It can only wake labelled
  Deployments, never scale anything down, and is meant to be reachable from
  inside the cluster only. [`examples/networkpolicy.yaml`](examples/networkpolicy.yaml)
  lets only Traefik in; adapt its selectors if Traefik does not run in
  `kube-system`. Requests with a namespace or name that is not a valid
  Kubernetes name are refused (400).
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
docker build -t traefik-murmel server                            # server image
scripts/e2e.sh                                                   # end to end, in a throwaway k3d cluster
```

`make check` runs all of these except the image build and the end-to-end
test, plus formatting and lint with [golangci-lint](https://golangci-lint.run)
v2 (`make lint`). `make hooks` runs the lint before every commit, and
`make help` lists the rest.

`scripts/e2e.sh` needs a running Docker daemon, `kubectl` and `curl`; it
fetches a pinned k3d itself. It builds the server image, deploys `server/deploy/`,
loads the plugin from the checkout into the Traefik that k3s ships, runs
cold starts, idle and opt-in scenarios, and deletes the cluster again
(about 3 to 5 minutes). Traefik is published on port 28080, `E2E_HTTP_PORT`
changes it; `E2E_KEEP=1` keeps the cluster for debugging.

### Repository layout

```
.traefik.yml  go.mod  murmel.go  murmel_test.go   the plugin
server/                                           the server: Go sources, Dockerfile, deploy/ manifests
examples/                                         manifests for users to copy
test/  scripts/  Makefile                         Yaegi smoke test, end-to-end test, tooling
```

The plugin sits in the repository root because Traefik requires it: a
plugin loaded by module name and version must have its `go.mod`,
`.traefik.yml` and sources there. Everything that belongs to the server
alone is under `server/`.

The plugin runs in Traefik's Yaegi interpreter, not as compiled Go: standard
library only, no `embed`, no `unsafe`, no goroutines that outlive the requests
they serve (the activity reporter runs only while a request is in flight).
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
