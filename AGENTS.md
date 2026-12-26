# Working on traefik-murmel

Scale-to-zero for Traefik on Kubernetes. What it does and how it behaves is
in [README.md](README.md); this file is what you need to know before
changing it.

## Two Go modules

| Path | What | Runs as |
| --- | --- | --- |
| `/` (`murmel.go`) | Traefik middleware plugin | source, interpreted by Yaegi inside Traefik |
| `/server` | murmel server, the only part with Kubernetes access | compiled, `scratch` image |

The plugin has to stay in the repository root: Traefik loads a plugin by
module name and version and expects `go.mod`, `.traefik.yml` and the
sources there. What belongs to the server alone, including its `Dockerfile`
and the manifests in `server/deploy/`, lives under `server/`.

They share no code. The wire format of `POST /v1/wake`
(`{"namespace","name"}` → `{"status":"ready"|"starting"}`) is declared in
both on purpose. Keep it backward compatible, or change plugin, server and
both test suites together and say so: users update the two separately.

## The plugin runs under Yaegi

Code that compiles is not proof that it works. Rules:

- Standard library only, no `embed`, no `unsafe`, no `syscall`.
- `go 1.22` in the root `go.mod` is deliberate. No newer language features.
- No goroutine may outlive the requests it serves. Traefik builds new
  middleware instances on every configuration reload and never tears the old
  ones down. The activity reporter exists only while a request is in flight.
- Never hand the next handler a `ResponseWriter` built in the plugin for a
  real response. Under Yaegi v0 it loses `Flush` (and everything but
  `Header`/`Write`/`WriteHeader`) on its way back into Traefik, which stalls
  streams. That is why the plugin probes with its own `HEAD` request after a
  wakeup instead of catching the response.
- `m.next` is fixed when the instance is built. With Traefik's default
  routing a change of a Service's endpoints builds a whole new chain, so a
  request held since before a wakeup cannot reach the target from the old
  instance. Do not try to hand it to a newer instance: several routers may
  share one middleware name, and the request could end up at another
  Service. The plugin tells the client to retry instead (`superseded`).
- No `select` in the plugin. Yaegi v0 keeps the channels of a `select`
  statement in one place for all goroutines running it, so concurrent
  requests wait on each other's channels: one gets another's cancellation,
  or hangs. It shows up about once in eighty runs with ten requests in
  parallel. Wait with `sleepCtx` and `waitFor` (a context and a plain
  receive) instead.
- Keep the Go simple. Known to break under Yaegi v0 although it compiles:
  `a, err = x, nil` on existing variables (panics), and a `func` type used
  as an `io.Writer`.

## The server

- Standard library only, no client-go. Do not add dependencies to either
  module.
- One replica, state in memory, safe to lose on restart.
- `w.mu` in the waker is never held across a Kubernetes API call.
- `/v1/wake` is unauthenticated. Anything it triggers must stay bounded
  whatever the number of callers, and must not let unknown names pile up.
- A wake call has to answer well within the plugin's 5s client timeout.

## Checks before calling something done

`make check` runs everything below except the end-to-end test; `make lint`
is the formatting and lint part alone (golangci-lint v2, `.golangci.yml`),
and `make hooks` makes it run before every commit. A `//nolint` needs the
linter's name and the reason.

```sh
# plugin
gofmt -l *.go test/ && go vet ./... && go test -race -count=1 ./...
go run github.com/traefik/yaegi/cmd/yaegi@v0.16.3 test -v .   # interpreted, Yaegi v0
scripts/yaegi-smoke.sh                                        # Yaegi v2, restricted, like Traefik loads it

# server
(cd server && gofmt -l . && go vet ./... && go test -race -count=1 ./...)

# both, in a real Traefik (needs a Docker daemon, kubectl, curl; ~5 min)
scripts/e2e.sh
```

Run `scripts/e2e.sh` when the plugin's request handling, the server's
scaling, or anything in `server/deploy/` or `test/e2e/` changes. Without a Docker
daemon, say so; CI runs it on every pull request.

All of them, every time the plugin changes. The two Yaegi runs are the ones
that count for the plugin; report it plainly if one could not be run.

Tests use injected clocks (`m.now`, `m.sleep`, `w.now`). Do not assert on
wall-clock durations.

## Conventions

- Everything in the repository is in English: code, comments, documentation
  and commit messages.
- Comments say why, not what.
- One commit per topic, with a subject that says what changed and a body
  that says why when it is not obvious. Do not commit, push or tag without
  being asked.
- A change in behaviour or in an option goes into the README in the same
  change.

## Releasing

Plugin and server are released together under one tag. Traefik fetches the
plugin source at that tag; CI builds the server image from it. The version
also appears in `server/deploy/kustomization.yaml`, `README.md`,
`examples/k3s-helmchartconfig.yaml` and `examples/traefik-static.yaml`.

Tag with an annotated tag whose message is the release notes: first line
the version, then a blank line, then what changed and what users have to
do. CI turns it into the GitHub release once the image is built.

The Yaegi versions in `ci.yml`, `scripts/yaegi-smoke.sh` and the README
follow the Traefik version the plugin supports, not the latest release.
