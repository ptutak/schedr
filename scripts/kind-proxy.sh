#!/usr/bin/env bash
# Signs in through oauth2-proxy without a mesh (decision 548, plan step M5.5b) on a LOCAL kind
# cluster: a standalone with the proxy in its pod, schedr on 127.0.0.1 behind it, and Dex as the
# OIDC issuer (a user in its own password database). A person signs in through Dex's form and
# lands back on the UI; the CLI calls the API with Dex's token (its password grant), and the run
# it triggers names that user; a header naming someone else is the proxy's to replace; nothing
# reaches schedr's port around the proxy. Every kubectl and helm call names the kind cluster's
# context explicitly: it never touches another cluster. Shared pieces live in scripts/kind-lib.sh.
#
# Usage: scripts/kind-proxy.sh            (the base image `make image` built must exist)
#   CLUSTER=schedr-test  the kind cluster (created if missing, kept afterwards)
#   IMAGE=schedr:<version>   the base image;  CONTAINER=podman  the container tool
set -euo pipefail
CLUSTER=${CLUSTER:-schedr-test}
CONTEXT=kind-$CLUSTER
NAMESPACE=schedr-proxy
version=$(sed -n 's/^version = "\(.*\)"/\1/p' "$(dirname "${BASH_SOURCE[0]}")/../Cargo.toml" | head -1)
IMAGE=${IMAGE:-schedr:$version}
TEST_IMAGE=localhost/schedr-kind-test:1
ROOT=$(cd "$(dirname "$0")/.." && pwd)
# oauth2-proxy's image, as the chart's values pin it: pulled by its digest, loaded by its tag.
OAUTH2_PROXY_IMAGE=${OAUTH2_PROXY_IMAGE:-quay.io/oauth2-proxy/oauth2-proxy:v7.15.6@sha256:01da265f8e371e6d3043b97829e171f3e4d53f9dc3817be15fb4fc29c92fe2a6}
# Dex, the tests' OIDC issuer (the user, 2026-12-10).
DEX_IMAGE=${DEX_IMAGE:-ghcr.io/dexidp/dex:v2.46.1@sha256:65b72ca0f4b0bf6d4ada84ec21da8851782563404ac7b8f926923d27ceced9ab}
# shellcheck source-path=SCRIPTDIR
# shellcheck source=kind-lib.sh
source "$ROOT/scripts/kind-lib.sh"
WORK=$(mktemp -d)
FORWARDS=()
cleanup() {
    for pid in "${FORWARDS[@]}"; do kill "$pid" 2>/dev/null || true; done
    rm -rf "$WORK"
}
trap cleanup EXIT

free_port() {
    python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}
# forward <service> <local port> <its port>: kubectl itself, so $! is the forward.
forward() {
    kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward "svc/$1" "$2:$3" >/dev/null 2>&1 &
    FORWARDS+=("$!")
}

say "kind cluster $CLUSTER (context $CONTEXT)"
kind get clusters 2>/dev/null | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER"
require_local_context
start_kind_node
kubectl --context "$CONTEXT" get namespace "$NAMESPACE" >/dev/null 2>&1 \
    || kubectl --context "$CONTEXT" create namespace "$NAMESPACE"

say "a test image: $IMAGE with the example DAG baked in; oauth2-proxy's and Dex's images"
cp "$ROOT/examples/daily_report.py" "$WORK/"
cat > "$WORK/Dockerfile" <<DOCKERFILE
FROM $IMAGE
COPY daily_report.py /dags/current/daily_report.py
DOCKERFILE
"$TOOL" build -q -t "$TEST_IMAGE" "$WORK" >/dev/null
# Pulled by digest, tagged as loaded: podman gives an image pulled by digest no tag.
for image in "$OAUTH2_PROXY_IMAGE" "$DEX_IMAGE"; do
    "$TOOL" pull -q "$image" >/dev/null
    "$TOOL" tag "$image" "${image%@*}"
done
load_images "$TEST_IMAGE" "${OAUTH2_PROXY_IMAGE%@*}" "${DEX_IMAGE%@*}"

UI_PORT=$(free_port)
DEX_PORT=$(free_port)
UI=http://127.0.0.1:$UI_PORT
ISSUER=http://dex.$NAMESPACE.svc.cluster.local:5556/dex
EMAIL=tester@example.com
# Dex's own example user's password ("password"), as its bcrypt hash.
# shellcheck disable=SC2016 # the hash's dollars are its own, not expansions.
HASH='$2a$10$2b2cU8CPhOTaGrs1HRQuAueS7JTT5ZHsHSzYiFPm1leZck7Mc8T4W'

say "Dex at $ISSUER: one user, one client (schedr-ui), its password grant on"
k create configmap dex --dry-run=client -o yaml --from-file=config.yaml=/dev/stdin <<YAML | k apply -f - >/dev/null
issuer: $ISSUER
storage: {type: memory}
web: {http: 0.0.0.0:5556}
oauth2:
  skipApprovalScreen: true
  grantTypes: [authorization_code, refresh_token, password]
  passwordConnector: local
enablePasswordDB: true
staticPasswords:
  - {email: $EMAIL, hash: "$HASH", username: tester, userID: 08a8684b-db88-4b73-90a9-3cd1661f5466}
staticClients:
  - {id: schedr-ui, secret: test, name: schedr, redirectURIs: ["$UI/oauth2/callback"]}
YAML
k apply -f - >/dev/null <<MANIFEST
apiVersion: apps/v1
kind: Deployment
metadata: {name: dex}
spec:
  selector: {matchLabels: {app: dex}}
  template:
    metadata: {labels: {app: dex}}
    spec:
      containers:
        - name: dex
          image: ${DEX_IMAGE%@*}
          imagePullPolicy: Never
          args: [dex, serve, /etc/dex/config.yaml]
          ports: [{containerPort: 5556}]
          readinessProbe: {httpGet: {path: /dex/.well-known/openid-configuration, port: 5556}}
          volumeMounts: [{name: config, mountPath: /etc/dex}]
      volumes: [{name: config, configMap: {name: dex}}]
---
apiVersion: v1
kind: Service
metadata: {name: dex}
spec:
  selector: {app: dex}
  ports: [{name: http, port: 5556}]
MANIFEST
# Its configuration read at start: restarted, so a rerun's ports take effect.
k rollout restart deployment/dex >/dev/null
k rollout status deployment/dex --timeout=120s

say "a standalone, oauth2-proxy in its pod, schedr on 127.0.0.1 behind it"
k create secret generic schedr-oauth2-proxy --from-literal=client-id=schedr-ui \
    --from-literal=client-secret=test --from-literal=cookie-secret="$(python3 -c \
    'import os, base64; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')" \
    --dry-run=client -o yaml | k apply -f - >/dev/null
h upgrade --install schedr "$ROOT/charts/schedr" --wait --timeout 6m \
    --set image.repository="${TEST_IMAGE%:*}" --set image.tag="${TEST_IMAGE##*:}" \
    --set image.pullPolicy=Never --set terminationGracePeriodSeconds=30 "${fit[@]}" \
    --set oauth2Proxy.enabled=true --set oauth2Proxy.provider=oidc \
    --set oauth2Proxy.issuer="$ISSUER" --set oauth2Proxy.existingSecret=schedr-oauth2-proxy \
    --set oauth2Proxy.redirectUrl="$UI/oauth2/callback" \
    --set oauth2Proxy.image.pullPolicy=Never --set oauth2Proxy.image.digest= \
    --set oauth2Proxy.cookieSecure=false
k rollout restart statefulset/schedr >/dev/null
k rollout status statefulset/schedr --timeout=240s
forward schedr "$UI_PORT" 8080
forward dex "$DEX_PORT" 5556
sleep 3
# Dex's address as the proxy has it, reached from this machine through its forward.
to_dex=(--connect-to "dex.$NAMESPACE.svc.cluster.local:5556:127.0.0.1:$DEX_PORT")

say "a person signs in through Dex's form and lands back on the UI"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$UI/")" = 302 ] \
    || fail "the UI without a sign-in isn't sent to the issuer"
jar=$WORK/cookies
form=$(curl -s -L --max-redirs 10 -c "$jar" -b "$jar" -o "$WORK/form.html" "${to_dex[@]}" \
    -w '%{url_effective}' "$UI/")
case $form in "$ISSUER"/auth/local*) ;; *) fail "the sign-in ended at $form, not Dex's form" ;; esac
signed_in=$(curl -s -L --max-redirs 10 -c "$jar" -b "$jar" -o "$WORK/page.html" "${to_dex[@]}" \
    -w '%{http_code} %{url_effective}' --data-urlencode "login=$EMAIL" \
    --data-urlencode password=password "$form")
# Dex's approval page where it asks (v2.46 does, skipApprovalScreen or not): approved, as a
# person would.
case $signed_in in
    "200 $ISSUER/approval?"*)
        approval=${signed_in#200 }
        req=$(python3 -c 'import sys, urllib.parse as u; print(u.parse_qs(u.urlparse(sys.argv[1]).query)["req"][0])' "$approval")
        signed_in=$(curl -s -L --max-redirs 10 -c "$jar" -b "$jar" -o "$WORK/page.html" "${to_dex[@]}" \
            -w '%{http_code} %{url_effective}' --data-urlencode "req=$req" \
            --data-urlencode approval=approve "$approval")
        ;;
esac
[ "$signed_in" = "200 $UI/" ] || fail "signing in ended at '$signed_in', not back on the UI"
grep -q daily_report "$WORK/page.html" || fail "the UI's page through the proxy has no DAG"
echo "ok: signed in as $EMAIL, back on the UI"

say "the CLI with Dex's token (its password grant) through the proxy"
token=$(curl -s "${to_dex[@]}" "$ISSUER/token" -u schedr-ui:test \
    --data-urlencode grant_type=password --data-urlencode "username=$EMAIL" \
    --data-urlencode password=password --data-urlencode 'scope=openid email profile' \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["id_token"])')
[ -n "$token" ] || fail "no ID token from Dex's password grant"
# The CLI from another pod, through the Service: the proxy's port.
cli_pod() {
    k run "cli-$RANDOM" --rm -i --restart=Never --image="$TEST_IMAGE" --image-pull-policy=Never \
        --env="SCHEDR_TOKEN=$token" --command -- schedr "$@" --server http://schedr:8080
}
for _ in $(seq 1 60); do cli_pod dags list 2>/dev/null | grep -q daily_report && break; sleep 2; done
run=$(cli_pod runs trigger daily_report | awk '/^triggered run/ {print $3}')
[ -n "$run" ] || fail "no run triggered with the token"
by=$(curl -s -H "Authorization: Bearer $token" "$UI/api/v1/runs/$run" \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["run"]["triggered_by"])')
[ "$by" = "$EMAIL" ] || fail "the run the token triggered names '$by', not $EMAIL"
echo "ok: the CLI's token let through, its run triggered by $EMAIL"
[ "$(curl -s -o /dev/null -w '%{http_code}' -H 'Authorization: Bearer not-a-token' \
    -H 'Accept: application/json' "$UI/api/v1/dags")" != 200 ] \
    || fail "a token Dex never signed was let through"
echo "ok: a token Dex never signed isn't let through"

say "a header naming someone else is replaced by the proxy's"
# Who asked, as the trigger's command records it.
by=$(curl -s -X POST -H "Authorization: Bearer $token" -H 'X-Forwarded-User: mallory' \
    -H 'Content-Type: application/json' -d '{}' "$UI/api/v1/dags/daily_report/runs" \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["requested_by"])')
[ "$by" = "$EMAIL" ] || fail "a forged X-Forwarded-User named who asked: '$by'"
echo "ok: X-Forwarded-User from outside replaced by the signed-in user"

say "nothing reaches schedr's port around the proxy"
pod_ip=$(k get pod schedr-0 -o jsonpath='{.status.podIP}')
if k run "around-$RANDOM" --rm -i --restart=Never --image="$TEST_IMAGE" --image-pull-policy=Never \
    --command -- python3 -c "import socket; socket.create_connection(('$pod_ip', 8080), 5)" \
    >/dev/null 2>&1; then
    fail "schedr's port 8080 answered at the pod's address, around the proxy"
fi
echo "ok: schedr's port isn't reachable at the pod's address, only the proxy's"

say "done: a sign-in through Dex, the CLI's token, no way around the proxy"
