#!/usr/bin/env bash
# Tests the chart's oauth2-proxy without a mesh (decision 548; make chart-check): a container in
# each reached role's pod on the port its Service targets, schedr on 127.0.0.1 behind it in
# proxy_header mode; what is refused.
set -euo pipefail
CHART=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
fail() { echo "test-oauth2-meshless.sh: $*" >&2; exit 1; }
render() { helm template t "$CHART" --namespace ns "$@" > "$WORK/out.yaml"; }
has() { grep -q -- "$1" "$WORK/out.yaml" || fail "$2: no \`$1\`"; }
lacks() { ! grep -q -- "$1" "$WORK/out.yaml" || fail "$2: \`$1\` there"; }
count() { grep -c -- "$1" "$WORK/out.yaml" || true; }
refused() {
    local why=$1; shift
    if helm template t "$CHART" "$@" >"$WORK/err" 2>&1; then fail "not refused: $*"; fi
    grep -q -- "$why" "$WORK/err" || fail "refused without \`$why\`: $(cat "$WORK/err")"
}
PROXY=(--set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=http://dex.ns:5556/dex
    --set oauth2Proxy.redirectUrl=http://schedr.example/oauth2/callback --set oauth2Proxy.existingSecret=op)
DIST=(--set mode=distributed --set database.postgres.host=pg --set database.postgres.existingSecret=pg)

# A standalone: the proxy in its pod holds http-api; the API on 127.0.0.1 behind it.
render "${PROXY[@]}"
[ "$(count '^        - name: oauth2-proxy$')" = 1 ] || fail "standalone: not one proxy container"
has "--upstream=http://127.0.0.1:8080/" "standalone"
has "--skip-jwt-bearer-tokens=true" "standalone"
has "--cookie-secure=true" "standalone"
has 'SCHEDR_CONFIG__WEBSERVER__API_BIND' "standalone"
has 'value: "proxy_header"' "standalone"
python3 - "$WORK/out.yaml" <<'PY' || fail "standalone: http-api isn't the proxy's port"
import sys, yaml
pods = [d for d in yaml.safe_load_all(open(sys.argv[1])) if d and d["kind"] == "StatefulSet"]
containers = {c["name"]: c for c in pods[0]["spec"]["template"]["spec"]["containers"]}
names = {c: [p["name"] for p in containers[c].get("ports", [])] for c in containers}
assert names["oauth2-proxy"] == ["http-api"], names
assert "http-api" not in names["schedr"], names
PY
lacks "kind: AuthorizationPolicy" "standalone"
echo "ok: standalone"

# Distributed: the UI's pod and the webserver's each with a proxy; the UI and mailbox ports
# where they were.
render "${PROXY[@]}" "${DIST[@]}" --set oauth2Proxy.cookieSecure=false
[ "$(count '^        - name: oauth2-proxy$')" = 2 ] || fail "distributed: not two proxy containers"
has "--upstream=http://127.0.0.1:8082/" "distributed: the UI"
has "--upstream=http://127.0.0.1:8080/" "distributed: the webserver"
has 'SCHEDR_CONFIG__UI__BIND' "distributed"
has "--cookie-secure=false" "distributed"
lacks "t-schedr-oauth2-proxy" "distributed: no Deployment of its own"
echo "ok: distributed"

# A sign-in of schedr's own beside the proxy's is refused; a header the proxy sets is kept, any
# other refused: a person could send it themselves (Codex's review of M5.5b).
refused "the proxy signs people in" "${PROXY[@]}" --set webserver.auth.mode=basic --set webserver.auth.usersSecret.name=u
render "${PROXY[@]}" --set webserver.auth.identityHeader=X-Forwarded-Email
has 'value: "X-Forwarded-Email"' "a header the proxy sets"
refused "a person could send X-Actor themselves" "${PROXY[@]}" --set webserver.auth.identityHeader=X-Actor
refused "a person could send X-Actor themselves" "${PROXY[@]}" "${DIST[@]}" --set ui.auth.mode=proxy_header --set ui.auth.identityHeader=X-Actor
# A UI calling the API port with its token: refused, the proxy would send it to sign-in.
refused "set tls.mode app" "${PROXY[@]}" "${DIST[@]}" --set tls.mode=mesh
refused "webserver.uiTokenSecret" "${PROXY[@]}" --set webserver.uiTokenSecret.name=ut
# A port of schedr's on the proxy's own.
refused "service.apiPort is 4180" "${PROXY[@]}" --set service.apiPort=4180
refused "service.uiPort is 4180" "${PROXY[@]}" "${DIST[@]}" --set service.uiPort=4180
refused "oauth2Proxy.issuer" --set oauth2Proxy.enabled=true --set oauth2Proxy.redirectUrl=http://h/oauth2/callback --set oauth2Proxy.existingSecret=op
refused "oauth2Proxy.existingSecret" --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=http://i --set oauth2Proxy.redirectUrl=http://h/oauth2/callback
# What the proxy sets, set again in config or env: refused (Grok's review of M5.5b).
refused "leave config.UI__BIND out" "${PROXY[@]}" "${DIST[@]}" --set-string config.UI__BIND=0.0.0.0
refused "leave config.WEBSERVER__AUTH__MODE out" "${PROXY[@]}" --set-string config.WEBSERVER__AUTH__MODE=none
refused "leave env SCHEDR_CONFIG__WEBSERVER__API_BIND out" "${PROXY[@]}" --set 'env[0].name=SCHEDR_CONFIG__WEBSERVER__API_BIND' --set 'env[0].value=0.0.0.0'
# However spelled: lower case, dots, a section above the setting (Codex's third round).
refused "leave config.webserver__api_bind out" "${PROXY[@]}" --set-string config.webserver__api_bind=0.0.0.0
refused "leave env schedr_config__webserver__auth__allow_remote out" "${PROXY[@]}" --set 'env[0].name=schedr_config__webserver__auth__allow_remote' --set 'env[0].value=true'
refused "leave config.WEBSERVER__AUTH out" "${PROXY[@]}" --set-string 'config.WEBSERVER__AUTH={identity_header="X-Actor"}'
refused "leave config.UI out" "${PROXY[@]}" "${DIST[@]}" --set-string 'config.UI={bind="0.0.0.0"}'
# Others of the same sections stay the operator's.
render "${PROXY[@]}" --set-string config.WEBSERVER__CONNECTION_TEST_TIMEOUT=2m
has 'SCHEDR_CONFIG__WEBSERVER__CONNECTION_TEST_TIMEOUT' "another webserver setting"
echo "ok: refusals"

# The user named by e-mail; a gateway's routes to the Services the proxy is behind, not to a
# proxy Service of its own (Grok's review of M5.5b).
render "${PROXY[@]}"
has "--prefer-email-to-user=true" "the e-mail as the user"
render "${PROXY[@]}" "${DIST[@]}" --set istio.virtualService.enabled=true --set 'istio.virtualService.hosts[0]=h' --set 'istio.virtualService.gateways[0]=g'
lacks "t-schedr-oauth2-proxy" "a gateway's routes"
has "host: t-schedr-ui.ns.svc" "a gateway's routes to the UI"
# Behind a prefix, every route tells the proxy the address as asked (X-Forwarded-Uri).
render "${PROXY[@]}" "${DIST[@]}" --set istio.virtualService.enabled=true --set 'istio.virtualService.hosts[0]=h' --set 'istio.virtualService.gateways[0]=g' --set istio.virtualService.prefix=/service/schedr/
[ "$(count 'X-Forwarded-Uri')" = 2 ] || fail "behind a prefix: X-Forwarded-Uri not on both routes"
echo "ok: the user's e-mail, a gateway's routes"
