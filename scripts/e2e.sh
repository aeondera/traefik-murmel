#!/usr/bin/env bash
# End-to-end test: the plugin from this checkout inside a real Traefik (the
# one k3s ships), the server built from this checkout's server/Dockerfile, the
# manifests from server/deploy/, all in a throwaway k3d cluster.
#
# Needs: docker (a running daemon), kubectl, curl. k3d is downloaded at the
# pinned version below and checked against its checksum unless that version
# is already on PATH. The cluster is deleted on exit, whatever happened.
#
# Usage: scripts/e2e.sh
#
# Environment:
#   E2E_HTTP_PORT    host port Traefik is published on (default 28080)
#   E2E_KEEP=1       keep the cluster for debugging; delete it later with
#                    k3d cluster delete <name> (the name is printed)
#   E2E_PLUGIN_DIR   load the plugin from another directory (default: this
#                    checkout), for example an old revision exported with
#                    git worktree, to check that a scenario catches a bug
set -euo pipefail

# Pinned versions. k3s decides the Traefik chart and image (Traefik 3.8.1,
# chart 42.4.1 for v1.37.4+k3s1, see manifests/traefik.yaml in k3s). The
# Traefik version must match what the Yaegi versions in ci.yml stand for
# (Traefik 3.8); test/e2e/traefik-helmchartconfig.yaml states the image.
K3D_VERSION=v5.9.0
K3S_IMAGE=rancher/k3s:v1.37.4-k3s1
WHOAMI_IMAGE=docker.io/traefik/whoami:v1.11

repo="$(cd "$(dirname "$0")/.." && pwd)"
plugin_dir="${E2E_PLUGIN_DIR:-${repo}}"
port="${E2E_HTTP_PORT:-28080}"
base="http://127.0.0.1:${port}"
cluster="murmel-e2e-$$"
# A registry name that does not exist: never pulled, and spelled the same by
# Docker, Podman and containerd. test/e2e/kustomization.yaml uses it too.
server_image=murmel-e2e.invalid/traefik-murmel:e2e
work="$(mktemp -d)"
export KUBECONFIG="${work}/kubeconfig"
cluster_created=

log() { printf '\n==> %s\n' "$*" >&2; }
fail() {
  printf '\nFAIL: %s\n' "$*" >&2
  exit 1
}

# --- tools -----------------------------------------------------------------

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

# Puts k3d at K3D_VERSION into $k3d. Checksums from the release's
# checksums.txt.
ensure_k3d() {
  if command -v k3d >/dev/null 2>&1 && grep -q "k3d version ${K3D_VERSION}\$" <<<"$(k3d version 2>/dev/null)"; then
    k3d="$(command -v k3d)"
    return
  fi
  local os arch want
  os="$(uname -s | tr '[:upper:]' '[:lower:]')"
  case "$(uname -m)" in
    x86_64 | amd64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) fail "no pinned k3d for $(uname -m)" ;;
  esac
  case "${os}-${arch}" in
    linux-amd64) want=06d8f25bc3a971c4eb29e0ff08429b180402db0f4dec838c9eac427e296800a0 ;;
    linux-arm64) want=03cde5cf23e6e8e67de5a039ecf26e5b85aca82fba3e5d13dadf904cd218a250 ;;
    darwin-amd64) want=b4aabc37534f95b9c764e7823f2df923f50d57600837aa60a06266cce47db732 ;;
    darwin-arm64) want=fe106541d5d0a3f18debcd4d432a16f8c0ce3e6ddc06f8fbb6f696a122313e00 ;;
    *) fail "no pinned k3d for ${os}-${arch}" ;;
  esac
  local dir="${XDG_CACHE_HOME:-${HOME}/.cache}/traefik-murmel"
  k3d="${dir}/k3d-${K3D_VERSION}-${os}-${arch}"
  if [ ! -x "${k3d}" ] || [ "$(sha256 "${k3d}")" != "${want}" ]; then
    log "downloading k3d ${K3D_VERSION}"
    mkdir -p "${dir}"
    curl -fsSL -o "${k3d}.tmp" \
      "https://github.com/k3d-io/k3d/releases/download/${K3D_VERSION}/k3d-${os}-${arch}"
    [ "$(sha256 "${k3d}.tmp")" = "${want}" ] || {
      rm -f "${k3d}.tmp"
      fail "checksum mismatch for k3d ${K3D_VERSION}"
    }
    chmod +x "${k3d}.tmp"
    mv "${k3d}.tmp" "${k3d}"
  fi
}

# --- teardown and diagnostics ----------------------------------------------

diagnostics() {
  printf '\n==================== diagnostics ====================\n' >&2
  set +e
  kubectl get deployments,pods,endpointslices -A -o wide >&2
  printf '\n--- deployments in namespace whoami ---\n' >&2
  kubectl -n whoami describe deployments >&2
  printf '\n--- murmel server logs ---\n' >&2
  kubectl -n traefik-murmel logs deploy/traefik-murmel --tail=300 >&2
  printf '\n--- Traefik logs ---\n' >&2
  kubectl -n kube-system logs -l app.kubernetes.io/name=traefik --tail=400 --all-containers --prefix >&2
  printf '\n--- Traefik install job ---\n' >&2
  kubectl -n kube-system logs -l job-name=helm-install-traefik --tail=50 >&2
  printf '\n--- recent events ---\n' >&2
  kubectl get events -A --sort-by=.lastTimestamp 2>/dev/null | tail -n 60 >&2
  set -e
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [ -n "${cluster_created}" ]; then
    [ "${status}" -eq 0 ] || diagnostics
    if [ "${E2E_KEEP:-}" = 1 ]; then
      log "keeping cluster ${cluster} (KUBECONFIG=${KUBECONFIG})"
    else
      log "deleting cluster ${cluster}"
      "${k3d}" cluster delete "${cluster}" >/dev/null 2>&1 || true
    fi
  fi
  [ "${E2E_KEEP:-}" = 1 ] || rm -rf "${work}"
  if [ "${status}" -eq 0 ]; then
    log "PASS ($((SECONDS))s)"
  else
    log "FAILED after $((SECONDS))s"
  fi
  exit "${status}"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# --- helpers ---------------------------------------------------------------

# wait_for <seconds> <what> <command...>: polls the command once a second
# until it succeeds, fails the run after the timeout.
wait_for() {
  local timeout=$1 what=$2
  shift 2
  local deadline=$((SECONDS + timeout))
  until "$@" >/dev/null 2>&1; do
    [ "${SECONDS}" -lt "${deadline}" ] || fail "timed out after ${timeout}s waiting for ${what}"
    sleep 1
  done
}

# request <file> <curl args...>: one request through Traefik; the body goes
# to <file>, the status code to stdout ("000" if there was no response).
request() {
  local out=$1
  shift
  curl -sS -o "${out}" -w '%{http_code}' --max-time 90 "$@" || true
}

replicas() {
  kubectl -n whoami get deployment "$1" -o 'jsonpath={.spec.replicas}'
}

ready_replicas() {
  local n
  n="$(kubectl -n whoami get deployment "$1" -o 'jsonpath={.status.readyReplicas}')"
  echo "${n:-0}"
}

is_asleep() { [ "$(replicas "$1")" = 0 ] && [ "$(ready_replicas "$1")" = 0 ]; }

assert_asleep() {
  is_asleep "$1" || fail "$1 should be at 0 replicas before the scenario, has spec.replicas=$(replicas "$1"), ready=$(ready_replicas "$1")"
}

snippet() { head -c 300 "$1" 2>/dev/null || true; }
scaled_to_zero() { [ "$(replicas "$1")" = 0 ]; }

is_waiting_page() { grep -q '<meta http-equiv="refresh"' "$1"; }
is_whoami() { grep -q '^Hostname: ' "$1"; }

# A workload like examples/whoami.yaml: Deployment at 0 replicas, Service,
# murmel Middleware, Ingress on <name>.example.com. Labelled for murmel
# unless the second argument is "unlabelled". With "nativelb" Traefik routes
# to the Service's ClusterIP instead of the pod IPs, see "Held requests" in
# the README.
app_manifest() {
  local name=$1 label='traefik-murmel.aeondera.io/enabled: "true"' nativelb=false
  [ "${2:-}" != unlabelled ] || label='app.kubernetes.io/part-of: murmel-e2e'
  [ "${2:-}" != nativelb ] || nativelb=true
  cat <<EOF
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ${name}
  namespace: whoami
  labels:
    ${label}
  annotations:
    traefik-murmel.aeondera.io/replicas: "1"
spec:
  replicas: 0
  selector:
    matchLabels:
      app: ${name}
  template:
    metadata:
      labels:
        app: ${name}
    spec:
      containers:
        - name: whoami
          image: ${WHOAMI_IMAGE}
          imagePullPolicy: IfNotPresent
          ports:
            - name: http
              containerPort: 80
          readinessProbe:
            httpGet:
              path: /health
              port: http
            periodSeconds: 2
          resources:
            limits:
              memory: 32Mi
---
apiVersion: v1
kind: Service
metadata:
  name: ${name}
  namespace: whoami
  annotations:
    traefik.ingress.kubernetes.io/service.nativelb: "${nativelb}"
spec:
  selector:
    app: ${name}
  ports:
    - name: http
      port: 80
      targetPort: http
---
apiVersion: traefik.io/v1alpha1
kind: Middleware
metadata:
  name: ${name}
  namespace: whoami
spec:
  plugin:
    murmel:
      serverUrl: http://traefik-murmel.traefik-murmel.svc.cluster.local:8080
      namespace: whoami
      deployment: ${name}
      displayName: ${name}
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: ${name}
  namespace: whoami
  annotations:
    traefik.ingress.kubernetes.io/router.middlewares: whoami-${name}@kubernetescrd
spec:
  rules:
    - host: ${name}.example.com
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: ${name}
                port:
                  name: http
EOF
}

# --- setup -----------------------------------------------------------------

setup() {
  for tool in docker kubectl curl; do
    command -v "${tool}" >/dev/null 2>&1 || fail "${tool} is required"
  done
  docker info >/dev/null 2>&1 || fail "docker daemon is not reachable (docker info)"
  [ -f "${plugin_dir}/.traefik.yml" ] || fail "no .traefik.yml in ${plugin_dir}"
  # Something else on the port would answer instead of Traefik, and the
  # docker publish may not even fail (Podman's gvproxy binds next to it).
  if curl -s -o /dev/null --max-time 2 "${base}/"; then
    fail "something already answers on ${base}; set E2E_HTTP_PORT to a free port"
  fi
  ensure_k3d

  log "building ${server_image} from server/Dockerfile"
  # --load: with a buildx builder of the docker-container driver the image
  # would otherwise stay in the build cache.
  docker build -q --load -t "${server_image}" --build-arg VERSION=e2e "${repo}/server" >/dev/null
  docker pull -q "${WHOAMI_IMAGE}" >/dev/null
  # Through a tarball rather than by name: k3d looks images up by their
  # exact name, which Podman's docker API reports differently.
  docker save -o "${work}/images.tar" "${server_image}" "${WHOAMI_IMAGE}"

  log "creating cluster ${cluster} (${K3S_IMAGE}, Traefik on ${base})"
  cluster_created=1
  "${k3d}" cluster create "${cluster}" \
    --image "${K3S_IMAGE}" \
    --servers 1 --agents 0 \
    --port "${port}:80@loadbalancer" \
    --k3s-arg '--disable=metrics-server@server:0' \
    --kubeconfig-update-default=false --kubeconfig-switch-context=false \
    --wait --timeout 180s
  "${k3d}" kubeconfig get "${cluster}" >"${KUBECONFIG}"
  # Imported, not pulled: the server image exists only here, and whoami
  # should not spend a cold start on an image pull.
  #
  # With ctr in the node rather than `k3d image import`: that one imports
  # all platforms, and a tarball saved by a Docker with the containerd image
  # store (GitHub's runners) names blobs of other platforms and of build
  # attestations that it does not contain. It then fails with "content
  # digest not found" and still reports success. Without --all-platforms
  # ctr takes the node's platform and ignores the rest.
  local node="k3d-${cluster}-server-0" image
  docker exec -i "${node}" ctr -n k8s.io images import - <"${work}/images.tar" >/dev/null
  local present
  present="$(docker exec "${node}" ctr -n k8s.io images ls -q)"
  for image in "${server_image}" "${WHOAMI_IMAGE}"; do
    grep -q "${image}\$" <<<"${present}" ||
      fail "image ${image} is not in the cluster after the import; in the node: ${present//$'\n'/ }"
  done

  log "deploying the server (test/e2e over server/deploy/)"
  kubectl apply -k "${repo}/test/e2e" >/dev/null
  kubectl -n traefik-murmel rollout status deployment/traefik-murmel --timeout=120s

  log "loading the plugin from ${plugin_dir} into Traefik"
  # What Traefik reads of a plugin: the manifest, go.mod, and the package's
  # non-test sources. The plugin is a single package at the module root.
  local files=(--from-file="${plugin_dir}/.traefik.yml" --from-file="${plugin_dir}/go.mod")
  local f
  for f in "${plugin_dir}"/*.go; do
    case "${f}" in *_test.go) continue ;; esac
    files+=(--from-file="${f}")
  done
  kubectl -n kube-system create configmap murmel-plugin-src "${files[@]}" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl apply -f "${repo}/test/e2e/traefik-helmchartconfig.yaml" >/dev/null
  # k3s installs Traefik with a helm job and upgrades it once it sees the
  # HelmChartConfig. Wait for the Deployment that carries the plugin volume.
  wait_for 180 "the Traefik Deployment with the plugin volume" \
    sh -c "kubectl -n kube-system get deployment traefik -o 'jsonpath={.spec.template.spec.volumes[*].name}' | grep -qw murmel-src"
  kubectl -n kube-system rollout status deployment/traefik --timeout=180s

  log "applying the workloads"
  {
    printf 'apiVersion: v1\nkind: Namespace\nmetadata:\n  name: whoami\n'
    app_manifest whoami-api
    app_manifest whoami-native nativelb
    app_manifest whoami-browser
    app_manifest whoami-post nativelb
    app_manifest unlabelled unlabelled
  } >"${work}/workloads.yaml"
  kubectl apply -f "${work}/workloads.yaml" >/dev/null

  # Traefik must have the routers and the middlewares before the first
  # request, or the scenarios would measure Traefik's startup. The labelled
  # workloads cannot be asked without waking them, so ask the unlabelled
  # one: it goes through the same providers and the same plugin, and
  # answers Traefik's 503 for an empty service once routed (404 before).
  # It was applied last, so the others are known by then.
  wait_for 120 "Traefik to route unlabelled.example.com through the plugin" \
    sh -c "[ \"\$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 -H 'Host: unlabelled.example.com' '${base}/')\" = 503 ]"
}

# --- scenarios -------------------------------------------------------------

# Default routing, where Traefik balances over pod IPs. A request held since
# before the wakeup sits in a handler chain whose Service never gets a
# server, so it cannot be answered by whoami. It must not hang until
# blockTimeout (60s) and end in Traefik's own "no available server" either,
# which is the live bug this test was written for: the plugin answers 503
# with Retry-After as soon as Traefik has built the new chain, and the
# client's next attempt is served.
scenario_cold_start_api() {
  local name=whoami-api body="${work}/api.body" headers="${work}/api.headers" code start held
  log "cold start, API client, default routing (${name})"
  assert_asleep "${name}"
  start=${SECONDS}
  code="$(request "${body}" -D "${headers}" -H "Host: ${name}.example.com" -H 'Accept: application/json' "${base}/")"
  held=$((SECONDS - start))
  if [ "${code}" = 200 ] && is_whoami "${body}"; then
    echo "200 on the first request after ${held}s" >&2 # Traefik knew the endpoint in time
    return
  fi
  [ "${code}" = 503 ] ||
    fail "cold start, API client: the first request got ${code} after ${held}s, expected 200 or a 503 to retry; body: $(snippet "${body}")"
  grep -qi '^retry-after: *[1-3][[:space:]]*$' "${headers}" ||
    fail "cold start, API client: 503 after ${held}s without a Retry-After of 1 to 3 seconds; headers: $(snippet "${headers}") body: $(snippet "${body}")"
  ! grep -q 'no available server' "${body}" ||
    fail "cold start, API client: Traefik's own 503 reached the client after ${held}s"
  [ "${held}" -lt 30 ] ||
    fail "cold start, API client: held for ${held}s before the 503, expected it as soon as the target was up"
  sleep 3 # the longest Retry-After
  code="$(request "${body}" -H "Host: ${name}.example.com" -H 'Accept: application/json' "${base}/")"
  { [ "${code}" = 200 ] && is_whoami "${body}"; } ||
    fail "cold start, API client: the retry got ${code}, expected 200 from whoami; body: $(snippet "${body}")"
  echo "503 with Retry-After after ${held}s, then 200 on the retry" >&2
}

# With the Service routed by its ClusterIP nothing is rebuilt when the pod
# comes up: the held request is passed on and answered by whoami. One
# request, no retry.
scenario_cold_start_api_clusterip() {
  local name=whoami-native body="${work}/native.body" code start
  log "cold start, API client, ClusterIP routing (${name})"
  assert_asleep "${name}"
  start=${SECONDS}
  code="$(request "${body}" -H "Host: ${name}.example.com" -H 'Accept: application/json' "${base}/")"
  { [ "${code}" = 200 ] && is_whoami "${body}"; } ||
    fail "cold start, ClusterIP routing: the first request got ${code} after $((SECONDS - start))s, expected 200 from whoami; body: $(snippet "${body}")"
  echo "200 on the first request after $((SECONDS - start))s" >&2
}

# A browser gets the waiting page, reloads it, and ends up at whoami. Every
# answer on the way is the waiting page or whoami, never Traefik's own
# "no available server".
scenario_cold_start_browser() {
  local name=whoami-browser body="${work}/browser.body" code start pages=0
  log "cold start, browser (${name})"
  assert_asleep "${name}"
  start=${SECONDS}
  code="$(request "${body}" -H "Host: ${name}.example.com" -H 'Accept: text/html' "${base}/")"
  { [ "${code}" = 503 ] && is_waiting_page "${body}"; } ||
    fail "cold start, browser: the first request got ${code}, expected 503 with the waiting page; body: $(snippet "${body}")"
  while :; do
    [ $((SECONDS - start)) -lt 120 ] || fail "cold start, browser: still the waiting page after 120s (${pages} pages)"
    sleep 1 # the reload; the page itself asks for one every 3s
    code="$(request "${body}" -H "Host: ${name}.example.com" -H 'Accept: text/html' "${base}/")"
    if [ "${code}" = 200 ] && is_whoami "${body}"; then
      break
    fi
    { [ "${code}" = 503 ] && is_waiting_page "${body}"; } ||
      fail "cold start, browser: reload ${pages} got ${code} and not the waiting page or whoami; body: $(snippet "${body}")"
    pages=$((pages + 1))
  done
  echo "whoami after $((SECONDS - start))s and ${pages} more waiting pages" >&2
}

# A request with a body is held through the cold start like any non-page
# request, and reaches whoami intact. ClusterIP routing: a POST is the case
# where a client is least likely to retry.
scenario_cold_start_post() {
  local name=whoami-post body="${work}/post.body" code start
  log "cold start, POST (${name})"
  assert_asleep "${name}"
  start=${SECONDS}
  code="$(request "${body}" -X POST -H "Host: ${name}.example.com" -H 'Content-Type: text/plain' \
    --data-binary 'murmel-e2e-payload' "${base}/")"
  { [ "${code}" = 200 ] && is_whoami "${body}" && grep -q '^POST / ' "${body}"; } ||
    fail "cold start, POST: got ${code} after $((SECONDS - start))s, expected 200 from whoami for the POST; body: $(snippet "${body}")"
  echo "200 after $((SECONDS - start))s" >&2
}

# Right after the API cold start, while whoami-api is surely awake: with a
# one-minute idle timeout, later would race the reaper.
scenario_steady_state() {
  local name=whoami-api body="${work}/steady.body" code i start=${SECONDS}
  log "steady state (${name})"
  for i in 1 2 3 4 5 6 7 8 9 10; do
    code="$(request "${body}" -H "Host: ${name}.example.com" "${base}/")"
    { [ "${code}" = 200 ] && is_whoami "${body}"; } ||
      fail "steady state: request ${i} to ${name} got ${code}, expected 200 from whoami; body: $(snippet "${body}")"
  done
  code="$(request "${body}" -H "Host: ${name}.example.com" -H 'Accept: text/html' "${base}/")"
  { [ "${code}" = 200 ] && is_whoami "${body}"; } ||
    fail "steady state: a browser request to ${name} got ${code} once awake, expected 200 from whoami"
  echo "11 requests answered 200 in $((SECONDS - start))s" >&2
}

# A Deployment without the label is never scaled, however often it is
# requested. Asked here, checked again at the end of the run.
scenario_opt_in_request() {
  local body="${work}/unlabelled.body" code i
  log "opt-in: requesting the unlabelled Deployment"
  assert_asleep unlabelled
  for i in 1 2 3; do
    code="$(request "${body}" -H 'Host: unlabelled.example.com' -H 'Accept: application/json' "${base}/")"
    [ "${code}" != 200 ] || fail "opt-in: request ${i} to the unlabelled Deployment got 200, it must not have been woken"
  done
}

scenario_opt_in_check() {
  log "opt-in: the unlabelled Deployment is still at 0 replicas"
  is_asleep unlabelled ||
    fail "opt-in: the unlabelled Deployment was scaled: spec.replicas=$(replicas unlabelled), ready=$(ready_replicas unlabelled)"
}

# MURMEL_IDLE_TIMEOUT=1m, MURMEL_REAP_INTERVAL=5s, and the plugin reports up
# to reportInterval (10s) late: all woken Deployments are back at 0 well
# within three minutes of their last request.
scenario_idle() {
  local name start=${SECONDS}
  log "idle: waiting for the woken Deployments to go back to 0 replicas"
  for name in whoami-api whoami-native whoami-browser whoami-post; do
    wait_for $((180 - (SECONDS - start))) "${name} to be scaled to 0 after the idle timeout" \
      scaled_to_zero "${name}"
  done
  echo "all at 0 replicas after $((SECONDS - start))s" >&2
}

# Each scenario runs in a subshell, so that a failing one ends only itself:
# the workloads are independent, and one run should report every scenario
# that breaks, not only the first.
failed=()
run() {
  local rc
  set +e
  (
    set -e
    "$@"
  )
  rc=$?
  set -e
  [ "${rc}" -eq 0 ] || failed+=("$1")
}

setup
run scenario_opt_in_request
run scenario_cold_start_api
run scenario_steady_state
run scenario_cold_start_api_clusterip
run scenario_cold_start_browser
run scenario_cold_start_post
run scenario_idle
run scenario_opt_in_check
[ "${#failed[@]}" -eq 0 ] || fail "${#failed[@]} scenario(s) failed: ${failed[*]}"
