#!/usr/bin/env bash
# Installs the chart's standalone mode inside an Istio mesh on a LOCAL kind cluster (outbound
# traffic REGISTRY_ONLY, as on the target cluster) with every Istio object the chart has, and
# checks what the mesh allows: Swagger UI and openapi.json for everyone through the gateway,
# the API only with a valid token carrying the required claim, the CLI with `--token`, a DAG
# run on Postgres through the sidecar (migrated on start), and a drain whose task finishes
# after SIGTERM with its result still reaching the database. Every kubectl, helm and istioctl
# call names the kind cluster's context explicitly: it never touches another cluster. The
# context's server has to be loopback. Shared pieces live in scripts/kind-lib.sh.
#
# Usage: scripts/kind-mesh.sh     (the base image `make image` built must exist, and a schedr
#                                  binary for the CLI on this machine)
#   CLUSTER=schedr-mesh  the kind cluster (created if missing, kept afterwards; delete it with
#                        `kind delete cluster --name schedr-mesh`)
#   IMAGE=schedr:<version>   the base image;  CONTAINER=podman  the container tool
#   SCHEDR_BIN=target/debug/schedr  the CLI;  ISTIO=1.31.1  istioctl, kept in target/tools
#   ISTIO_SHA256=...  the istioctl archive's SHA-256, needed with another ISTIO (Istio
#                     publishes it beside the archive, `.sha256`); the download is checked
#   SIDECARS=native  Istio's default here; classic: the sidecar as a plain container (as older
#                    Istio and OpenShift Service Mesh 2 run it), started after init containers
#                    and stopped with the pod: what migration onStart and the chart's proxy
#                    settings are for
#   ISTIO_MODE=sidecar  the chart's istio.mode; ambient: Istio's ambient profile (ztunnel), the
#                    Gateway API's CRDs, and the chart's waypoint checking the tokens (decision
#                    545); use another CLUSTER than a sidecar one (e.g. schedr-ambient)
set -euo pipefail
CLUSTER=${CLUSTER:-schedr-mesh}
CONTEXT=kind-$CLUSTER
NAMESPACE=schedr
# Unqualified, so this stays schedr:<version>. kind-lib.sh would add podman's localhost/ prefix.
version=$(sed -n 's/^version = "\(.*\)"/\1/p' "$(dirname "${BASH_SOURCE[0]}")/../Cargo.toml" | head -1)
IMAGE=${IMAGE:-schedr:$version}
ISTIO=${ISTIO:-1.31.1}
# The archive's digest for the default version, checked before istioctl runs (B218).
if [ "$ISTIO" = 1.31.1 ]; then
    ISTIO_SHA256=${ISTIO_SHA256:-a44563904f22f2a8bf6ac4fff1b0bad9f718587c2be6aa807b83fe9049910639}
fi
SIDECARS=${SIDECARS:-native}
# oauth2-proxy's image, as the chart's values pin it: pulled by its digest, loaded by its tag.
OAUTH2_PROXY_IMAGE=${OAUTH2_PROXY_IMAGE:-quay.io/oauth2-proxy/oauth2-proxy:v7.15.6@sha256:01da265f8e371e6d3043b97829e171f3e4d53f9dc3817be15fb4fc29c92fe2a6}
ISTIO_MODE=${ISTIO_MODE:-sidecar}
case $ISTIO_MODE in sidecar | ambient) ;; *) echo "ISTIO_MODE: sidecar or ambient"; exit 2 ;; esac
# The Gateway API's CRDs for ambient mode's waypoint, checked as istioctl is.
GATEWAY_API=v1.3.0
GATEWAY_API_SHA256=78796d5c51450fc55d8dc8092ba8137f8c807982d7508d7875d5c537a24082b9
case $SIDECARS in native) NATIVE=true ;; classic) NATIVE=false ;; *) echo "SIDECARS: native or classic"; exit 2 ;; esac
TEST_IMAGE=localhost/schedr-kind-mesh:1
ROOT=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck source-path=SCRIPTDIR
# shellcheck source=kind-lib.sh
source "$ROOT/scripts/kind-lib.sh"
SCHEDR_BIN=${SCHEDR_BIN:-$ROOT/target/debug/schedr}
ISTIOCTL=$ROOT/target/tools/istioctl-$ISTIO
GATEWAY_PORT=18080
# Served under a path prefix, rewritten away by the VirtualService, as on the target cluster.
PREFIX=/service/schedr
WORK=$(mktemp -d)
FORWARD=
ISSUER_FORWARD=
# A forward already stopped isn't an error: the script's own result stays its exit status.
trap '[ -n "$FORWARD" ] && { kill "$FORWARD" 2>/dev/null || true; }; [ -n "$ISSUER_FORWARD" ] && { kill "$ISSUER_FORWARD" 2>/dev/null || true; }; rm -rf "$WORK"' EXIT

# Not fail(): that dumps pods, and this runs before the context is known to be local.
[ -x "$SCHEDR_BIN" ] || { echo "FAILED: no schedr binary at $SCHEDR_BIN (cargo build, or set SCHEDR_BIN)"; exit 1; }

say "istioctl $ISTIO"
if [ ! -x "$ISTIOCTL" ]; then
    mkdir -p "$ROOT/target/tools"
    [ -n "${ISTIO_SHA256:-}" ] || { echo "FAILED: ISTIO=$ISTIO needs ISTIO_SHA256 (the archive's SHA-256)"; exit 1; }
    curl -sSfL -o "$WORK/istioctl.tar.gz" \
        "https://github.com/istio/istio/releases/download/$ISTIO/istioctl-$ISTIO-linux-amd64.tar.gz"
    echo "$ISTIO_SHA256  $WORK/istioctl.tar.gz" | sha256sum -c --quiet - \
        || { echo "FAILED: the istioctl $ISTIO archive doesn't match ISTIO_SHA256"; exit 1; }
    tar -xzf "$WORK/istioctl.tar.gz" -C "$WORK"
    mv "$WORK/istioctl" "$ISTIOCTL"
fi

if [ "$ISTIO_MODE" = ambient ]; then
    say "kind cluster $CLUSTER (context $CONTEXT) with Istio in ambient mode, outbound REGISTRY_ONLY"
else
    say "kind cluster $CLUSTER (context $CONTEXT) with Istio, outbound REGISTRY_ONLY, $SIDECARS sidecars"
fi
kind get clusters 2>/dev/null | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER"
require_local_context
start_kind_node
if [ "$ISTIO_MODE" = ambient ]; then
    curl -sSfL -o "$WORK/gateway-api.yaml" \
        "https://github.com/kubernetes-sigs/gateway-api/releases/download/$GATEWAY_API/standard-install.yaml"
    echo "$GATEWAY_API_SHA256  $WORK/gateway-api.yaml" | sha256sum -c --quiet - \
        || { echo "FAILED: the Gateway API $GATEWAY_API CRDs don't match GATEWAY_API_SHA256"; exit 1; }
    kubectl --context "$CONTEXT" apply -f "$WORK/gateway-api.yaml" >/dev/null
    # The ambient profile has no ingress gateway: the classic one, as on the target cluster.
    "$ISTIOCTL" install --context "$CONTEXT" -y --set profile=ambient \
        --set meshConfig.outboundTrafficPolicy.mode=REGISTRY_ONLY \
        --set 'components.ingressGateways[0].name=istio-ingressgateway' \
        --set 'components.ingressGateways[0].enabled=true'
else
    "$ISTIOCTL" install --context "$CONTEXT" -y --set profile=default \
        --set meshConfig.outboundTrafficPolicy.mode=REGISTRY_ONLY \
        --set values.pilot.env.ENABLE_NATIVE_SIDECARS=$NATIVE
fi
kubectl --context "$CONTEXT" get namespace "$NAMESPACE" >/dev/null 2>&1 \
    || kubectl --context "$CONTEXT" create namespace "$NAMESPACE"

say "a test image: $IMAGE with the example DAG and a slow one baked in"
cp "$ROOT/examples/daily_report.py" "$WORK/"
cat > "$WORK/slow.py" <<'PYTHON'
import time

from schedr import Dag, task

with Dag("slow"):

    @task
    def nap() -> str:
        time.sleep(20)
        return "rested"

    nap()
PYTHON
cat > "$WORK/Dockerfile" <<DOCKERFILE
FROM $IMAGE
COPY daily_report.py slow.py /dags/current/
DOCKERFILE
"$TOOL" build -q -t "$TEST_IMAGE" "$WORK" >/dev/null
load_images "$TEST_IMAGE"

say "Postgres in the namespace (outside the mesh), an existing ServiceAccount, a Gateway"
apply_postgres
k apply -f - <<'MANIFEST'
apiVersion: v1
kind: ServiceAccount
metadata: {name: mesh-workload}
---
apiVersion: networking.istio.io/v1
kind: Gateway
metadata: {name: main}
spec:
  selector: {istio: ingressgateway}
  servers:
    - port: {number: 80, name: http, protocol: HTTP}
      hosts: ["*"]
MANIFEST

say "a test issuer: an RSA key, its JWKS, and tokens"
openssl genrsa -out "$WORK/issuer.pem" 2048 2>/dev/null
openssl genrsa -out "$WORK/other.pem" 2048 2>/dev/null
# The test issuer's address in the cluster: Istio takes its keys inline (jwks), and the sign-in
# through oauth2-proxy below talks to it there (an OIDC server of a few lines, in the test image).
ISSUER=http://issuer.$NAMESPACE.svc.cluster.local:8000
JWKS=$(openssl rsa -in "$WORK/issuer.pem" -noout -modulus | cut -d= -f2 | python3 -c '
import base64, json, sys
n = bytes.fromhex(sys.stdin.read().strip())
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
print(json.dumps({"keys": [{"kty": "RSA", "alg": "RS256", "use": "sig", "kid": "test",
                            "n": b64(n), "e": b64((65537).to_bytes(3, "big"))}]}))')
# token <key file> <groups as JSON>: an RS256 token from ISSUER, valid for an hour.
token() {
    local b64='import base64, sys; print(base64.urlsafe_b64encode(sys.stdin.buffer.read()).rstrip(b"=").decode())'
    local now; now=$(date +%s)
    local header payload signature
    header=$(printf '{"alg":"RS256","kid":"test","typ":"JWT"}' | python3 -c "$b64")
    payload=$(printf '{"iss":"%s","sub":"tester","aud":"schedr-ui","iat":%s,"exp":%s,"groups":%s,"email":"tester@example.com","email_verified":true,"preferred_username":"tester"}' \
        "$ISSUER" "$now" "$((now + 3600))" "$2" | python3 -c "$b64")
    signature=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha256 -sign "$1" | python3 -c "$b64")
    printf '%s.%s.%s' "$header" "$payload" "$signature"
}
GOOD=$(token "$WORK/issuer.pem" '["schedr-users"]')
NO_GROUP=$(token "$WORK/issuer.pem" '["others"]')
FORGED=$(token "$WORK/other.pem" '["schedr-users"]')

say "the chart: standalone on Postgres, every Istio object, migrated on start"
# terminationGracePeriodSeconds stays 60: fit does not set it, and the scripts disagree.
# Sizes (persistence, resources) come from fit: its --set wins over the values below.
h upgrade --install schedr "$ROOT/charts/schedr" --wait --timeout 6m "${fit[@]}" -f - <<VALUES
image: {repository: "${TEST_IMAGE%:*}", tag: "${TEST_IMAGE##*:}", pullPolicy: Never}
database: {postgres: {host: postgres, name: postgres, existingSecret: schedr-pg}}
migration: onStart
serviceAccount: {create: false, name: mesh-workload}
terminationGracePeriodSeconds: 60
istio:
  enabled: true
  mode: $ISTIO_MODE
  virtualService: {enabled: true, gateways: [$NAMESPACE/main], hosts: ["*"], prefix: $PREFIX/}
  requestAuthentication: {enabled: true, issuer: $ISSUER, jwks: '$JWKS'}
  authorizationPolicy:
    enabled: true
    api: {claims: {groups: [schedr-users]}}
  peerAuthentication: {enabled: true}
VALUES
# Injected as the mesh does it now (the cluster may have run with the other kind of sidecar).
k rollout restart statefulset/schedr
k rollout status statefulset/schedr --timeout=180s
# Ambient: no proxy in the pod, the pod labelled, the chart's waypoint running. Sidecars: a
# classic one among the containers, a native one among the init containers.
if [ "$ISTIO_MODE" = ambient ]; then
    k get pod schedr-0 -o jsonpath='{.spec.initContainers[*].name} {.spec.containers[*].name}' \
        | grep -qw istio-proxy && fail "schedr's pod has a sidecar in ambient mode"
    [ "$(k get pod schedr-0 -o jsonpath='{.metadata.labels.istio\.io/dataplane-mode}')" = ambient ] \
        || fail "schedr's pod isn't labelled for ambient mode"
    k rollout status deployment/schedr-waypoint --timeout=180s
elif [ "$SIDECARS" = classic ]; then
    k get pod schedr-0 -o jsonpath='{.spec.containers[*].name}' | grep -qw istio-proxy \
        || fail "schedr's pod has no classic sidecar"
else
    k get pod schedr-0 -o jsonpath='{.spec.initContainers[*].name}' | grep -qw istio-proxy \
        || fail "schedr's pod has no native sidecar"
fi

say "the gateway on 127.0.0.1:$GATEWAY_PORT"
kubectl --context "$CONTEXT" -n istio-system port-forward svc/istio-ingressgateway \
    "$GATEWAY_PORT:80" >/dev/null 2>&1 &
FORWARD=$!
GATEWAY=http://127.0.0.1:$GATEWAY_PORT$PREFIX
# status <path> [token]: the HTTP status through the gateway.
status() {
    curl -s -o /dev/null -w '%{http_code}' ${2:+-H "Authorization: Bearer $2"} "$GATEWAY$1"
}
for _ in $(seq 1 30); do [ "$(status /api/v1/openapi.json)" = 200 ] && break; sleep 2; done
expect() {
    local got; got=$(status "$2" "${3:-}")
    [ "$got" = "$1" ] || fail "$2 ${4:-}: $got, expected $1"
    echo "ok: $2 ${4:-} -> $got"
}
expect 200 /api/v1/openapi.json "" "without a token"
expect 200 /api/v1/docs/ "" "without a token"
expect 303 /api/v1/docs "" "without a token"
expect 403 /api/v1/dags "" "without a token"
expect 401 /api/v1/dags "$FORGED" "with a forged token"
expect 403 /api/v1/dags "$NO_GROUP" "without the group"
expect 200 /api/v1/dags "$GOOD" "with a valid token"
curl -sf "$GATEWAY/api/v1/openapi.json" | python3 -c '
import json, sys
servers = json.load(sys.stdin).get("servers")
assert servers == [{"url": sys.argv[1]}], servers
print("ok: the description names the prefix as its server")' "$PREFIX"

if [ "$ISTIO_MODE" = ambient ]; then
    say "around the waypoint: a mesh pod of another namespace calling schedr's pod by its address"
    pod_ip=$(k get pod schedr-0 -o jsonpath='{.status.podIP}')
    kubectl --context "$CONTEXT" get namespace outsider >/dev/null 2>&1 \
        || kubectl --context "$CONTEXT" create namespace outsider >/dev/null
    kubectl --context "$CONTEXT" label namespace outsider istio.io/dataplane-mode=ambient --overwrite >/dev/null
    # One pod, two calls: the docs through the Service (the waypoint lets anyone read them),
    # proving the caller runs and reaches schedr; then the pod's address, around the waypoint.
    codes=$(kubectl --context "$CONTEXT" -n outsider run around --rm -i --restart=Never --quiet \
        --image=curlimages/curl:8.11.1 --command -- sh -c "
            curl -s -o /dev/null -w '%{http_code} ' -m 10 http://schedr.$NAMESPACE:8080/api/v1/openapi.json
            curl -s -o /dev/null -w '%{http_code}' -m 10 http://$pod_ip:8080/api/v1/openapi.json" \
        2>/dev/null || true)
    # Both answers seen (curl prints 000 for a refused or dropped connection): a probe cut off
    # before its second call proves nothing (Codex's review of M5.4i).
    [[ $codes =~ ^200\ [0-9]{3}$ ]] \
        || fail "the probe didn't answer twice (the Service's docs first, 200): '$codes'"
    case ${codes##* } in 2*) fail "schedr's pod answered ${codes##* } around the waypoint" ;; esac
    echo "ok: through the Service ${codes%% *}, around the waypoint refused (${codes##* })"
fi

# The CLI on this machine, through the gateway with its token.
cli() { "$SCHEDR_BIN" "$@" --server "$GATEWAY" --token "$GOOD"; }
api() { curl -sf -H "Authorization: Bearer $GOOD" "$GATEWAY$1"; }

say "a DAG through the CLI with --token"
for _ in $(seq 1 60); do
    api /api/v1/dags | grep -q '"slow"' && api /api/v1/dags | grep -q daily_report && break
    sleep 2
done
cli dags unpause daily_report
cli runs trigger daily_report
for _ in $(seq 1 90); do
    cli runs list daily_report 2>/dev/null | grep -q success && break
    sleep 2
done
cli runs list daily_report | grep -q success || { k logs schedr-0 -c schedr --tail=50; fail "the run didn't succeed"; }
cli runs list daily_report

say "a drain under the mesh: SIGTERM while a task runs; its result still reaches Postgres"
RUN=$("$SCHEDR_BIN" runs trigger slow --server "$GATEWAY" --token "$GOOD" --json \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["result"]["run_id"])')
attempts() { api "/api/v1/runs/$RUN/tasks/nap/attempts"; }
for _ in $(seq 1 60); do attempts 2>/dev/null | grep -q '"try_number"' && break; sleep 1; done
sleep 3
k delete pod schedr-0 --wait=true
k rollout status statefulset/schedr --timeout=180s
for _ in $(seq 1 60); do
    api "/api/v1/runs/$RUN" 2>/dev/null \
        | python3 -c 'import json, sys; sys.exit(json.load(sys.stdin)["run"]["state"] != "success")' \
            2>/dev/null && break
    sleep 2
done
attempts | python3 -c '
import json, sys
attempts = json.load(sys.stdin)["attempts"]
print(attempts)
assert [a["status"] for a in attempts] == ["success"], "expected one successful attempt"'

say "signing in through oauth2-proxy (plan step M5.4k), under the prefix"
# The issuer: discovery, an authorization endpoint approving at once, a token endpoint giving
# the script's signed ID token, the keys. Outside the mesh, as Keycloak often is.
k create configmap issuer --from-literal=token="$GOOD" --from-literal=jwks="$JWKS" \
    --from-literal=issuer="$ISSUER" --from-file=server.py=/dev/stdin --dry-run=client -o yaml <<'PYTHON' | k apply -f - >/dev/null
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlparse

read = lambda name: open(f"/issuer/{name}").read().strip()
ISSUER, TOKEN, JWKS = read("issuer"), read("token"), read("jwks")


class Issuer(BaseHTTPRequestHandler):
    # HTTP/1.1: after an HTTP/1.0 answer curl asks the gateway in 1.0 too, which Envoy refuses.
    protocol_version = "HTTP/1.1"

    def answer(self, code, body=b"", headers=()):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def json(self, value):
        self.answer(200, json.dumps(value).encode(), [("Content-Type", "application/json")])

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/.well-known/openid-configuration":
            self.json({"issuer": ISSUER, "authorization_endpoint": ISSUER + "/auth",
                       "token_endpoint": ISSUER + "/token", "jwks_uri": ISSUER + "/jwks",
                       "userinfo_endpoint": ISSUER + "/userinfo",
                       "response_types_supported": ["code"],
                       "subject_types_supported": ["public"],
                       "id_token_signing_alg_values_supported": ["RS256"]})
        elif url.path == "/jwks":
            self.answer(200, JWKS.encode(), [("Content-Type", "application/json")])
        elif url.path == "/auth":
            query = parse_qs(url.query)
            back = query["redirect_uri"][0] + "?" + urlencode(
                {"code": "test", "state": query["state"][0]})
            self.answer(302, headers=[("Location", back)])
        elif url.path == "/userinfo":
            self.json({"sub": "tester", "email": "tester@example.com", "email_verified": True})
        else:
            self.answer(404)

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.json({"access_token": TOKEN, "id_token": TOKEN, "token_type": "Bearer",
                   "expires_in": 3600})


# Threads: a browser keeps its connection open (HTTP/1.1) while the proxy asks for the token.
ThreadingHTTPServer(("0.0.0.0", 8000), Issuer).serve_forever()
PYTHON
k apply -f - >/dev/null <<MANIFEST
apiVersion: apps/v1
kind: Deployment
metadata: {name: issuer}
spec:
  selector: {matchLabels: {app: issuer}}
  template:
    metadata: {labels: {app: issuer}}
    spec:
      containers:
        - name: issuer
          image: $TEST_IMAGE
          imagePullPolicy: Never
          command: [python3, /issuer/server.py]
          ports: [{containerPort: 8000}]
          volumeMounts: [{name: issuer, mountPath: /issuer}]
      volumes: [{name: issuer, configMap: {name: issuer}}]
---
apiVersion: v1
kind: Service
metadata: {name: issuer}
spec:
  selector: {app: issuer}
  ports: [{name: http, port: 8000}]
MANIFEST
# Its code read at start: restarted, so a changed ConfigMap (a rerun) takes effect.
k rollout restart deployment/issuer >/dev/null
k rollout status deployment/issuer --timeout=120s
"$TOOL" pull -q "$OAUTH2_PROXY_IMAGE" >/dev/null
load_images "${OAUTH2_PROXY_IMAGE%@*}"
k create secret generic schedr-oauth2-proxy --from-literal=client-id=schedr-ui \
    --from-literal=client-secret=test --from-literal=cookie-secret="$(python3 -c \
    'import os, base64; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')" \
    --dry-run=client -o yaml | k apply -f - >/dev/null
# The kind cluster's gateway serves plain HTTP: the cookie can't be secure here.
h upgrade schedr "$ROOT/charts/schedr" --reuse-values --wait --timeout 6m \
    --set oauth2Proxy.enabled=true --set oauth2Proxy.provider=oidc \
    --set istio.authorizationPolicy.sameNamespace=false \
    --set oauth2Proxy.issuer="$ISSUER" --set oauth2Proxy.existingSecret=schedr-oauth2-proxy \
    --set oauth2Proxy.redirectUrl="$GATEWAY/oauth2/callback" \
    --set oauth2Proxy.image.pullPolicy=Never --set oauth2Proxy.image.digest= \
    --set 'oauth2Proxy.gatewayNamespaces[0]=istio-system' \
    --set 'oauth2Proxy.extraArgs[0]=--cookie-secure=false'
k rollout status deployment/schedr-oauth2-proxy --timeout=180s
# The issuer's address as the proxy has it, reached from this machine by a forward of its own.
issuer_port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
# kubectl itself, not the k function: $! must be the forward, or killing it leaves it running.
kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward svc/issuer "$issuer_port:8000" \
    >/dev/null 2>&1 &
ISSUER_FORWARD=$!
sleep 3
jar=$WORK/cookies
signed_in=$(curl -s -L --max-redirs 10 -c "$jar" -b "$jar" -o "$WORK/page.html" \
    -w '%{http_code} %{url_effective}' \
    --connect-to "issuer.$NAMESPACE.svc.cluster.local:8000:127.0.0.1:$issuer_port" \
    "$GATEWAY/runs" || true)
kill "$ISSUER_FORWARD" 2>/dev/null || true
[ "$signed_in" = "200 $GATEWAY/runs" ] \
    || fail "signing in from $PREFIX/runs ended at '$signed_in', not back on the page asked for"
grep -q daily_report "$WORK/page.html" || fail "the UI's page through the proxy has no DAG"
echo "ok: signed in through oauth2-proxy, back on $PREFIX/runs, the UI's page shown"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$GATEWAY/runs")" = 302 ] \
    || fail "the UI without a sign-in isn't sent to the issuer"
echo "ok: without a sign-in, the proxy sends a person to the issuer"
expect 200 /api/v1/dags "$GOOD" "the API beside the proxy, with a token"

say "done: schedr in the mesh, its API behind the tokens, the docs open, a drain recorded, a sign-in through oauth2-proxy"
