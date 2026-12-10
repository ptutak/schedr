#!/usr/bin/env bash
# Runs examples/oauth2-proxy/compose.yaml (decision 548, plan step M5.5b) and signs in through
# it: a person through Dex's form back to the UI; the CLI with Dex's token (its password grant),
# the run it triggers naming that user; a header naming someone else replaced by the proxy's.
# Then stops it (KEEP=1 leaves it up). The Kind workflow runs it on the commit's image.
#
# Usage: scripts/proxy-compose.sh   (the image `make image` built must exist)
#   IMAGE=localhost/schedr:<version>  the image;  CONTAINER=podman|docker  the container tool
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
TOOL=${CONTAINER:-podman}
version=$(sed -n 's/^version = "\(.*\)"/\1/p' "$ROOT/Cargo.toml" | head -1)
prefix=
[ "$TOOL" = podman ] && prefix=localhost/
export SCHEDR_IMAGE=${IMAGE:-${prefix}schedr:$version}
FILE=$ROOT/examples/oauth2-proxy/compose.yaml
if [ "$TOOL" = podman ]; then compose=(podman-compose -f "$FILE"); else compose=(docker compose -f "$FILE"); fi
UI=http://127.0.0.1:8080
DEX=http://127.0.0.1:5556/dex
EMAIL=tester@example.com
WORK=$(mktemp -d)

stop() {
    if [ "${KEEP:-}" != 1 ]; then "${compose[@]}" down >/dev/null 2>&1 || true; fi
    rm -rf "$WORK"
}
trap stop EXIT
say() { printf '\n== %s\n' "$*"; }
fail() {
    echo "FAILED: $*"
    "${compose[@]}" logs --tail=30 2>&1 | tail -60 || true
    exit 1
}
# Until `what` succeeds, at most `seconds`.
until_ok() {
    local seconds=$1 what=$2
    shift 2
    local deadline=$((SECONDS + seconds))
    until "$@" >/dev/null 2>&1; do
        ((SECONDS <= deadline)) || fail "$what not after $seconds s"
        sleep 2
    done
}
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

say "the example up: schedr on 127.0.0.1, oauth2-proxy and Dex in its namespace ($SCHEDR_IMAGE)"
"${compose[@]}" up -d
until_ok 120 "the proxy sending to the issuer" test "$(code "$UI/")" = 302
until_ok 120 "Dex" curl -sf "$DEX/.well-known/openid-configuration"

say "a person signs in through Dex's form and lands back on the UI"
jar=$WORK/cookies
form=$(curl -s -L --max-redirs 10 -c "$jar" -b "$jar" -o /dev/null -w '%{url_effective}' "$UI/")
case $form in "$DEX"/auth/local*) ;; *) fail "the sign-in ended at $form, not Dex's form" ;; esac
signed_in=$(curl -s -L --max-redirs 10 -c "$jar" -b "$jar" -o "$WORK/page.html" \
    -w '%{http_code} %{url_effective}' --data-urlencode "login=$EMAIL" \
    --data-urlencode password=password "$form")
# Dex's approval page where it asks (v2.46 does, skipApprovalScreen or not): approved, as a
# person would.
case $signed_in in
    "200 $DEX/approval?"*)
        approval=${signed_in#200 }
        req=$(python3 -c 'import sys, urllib.parse as u; print(u.parse_qs(u.urlparse(sys.argv[1]).query)["req"][0])' "$approval")
        signed_in=$(curl -s -L --max-redirs 10 -c "$jar" -b "$jar" -o "$WORK/page.html" \
            -w '%{http_code} %{url_effective}' --data-urlencode "req=$req" \
            --data-urlencode approval=approve "$approval")
        ;;
esac
[ "$signed_in" = "200 $UI/" ] || fail "signing in ended at '$signed_in', not back on the UI"
echo "ok: signed in as $EMAIL, back on the UI"

say "the CLI with Dex's token (its password grant) through the proxy"
token=$(curl -s "$DEX/token" -u schedr-ui:example-secret --data-urlencode grant_type=password \
    --data-urlencode "username=$EMAIL" --data-urlencode password=password \
    --data-urlencode 'scope=openid email profile' \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["id_token"])')
[ -n "$token" ] || fail "no ID token from Dex's password grant"
# The CLI in schedr's container, through the proxy's port in the namespace.
cli() { "${compose[@]}" exec -T schedr schedr "$@" --server http://127.0.0.1:4180 --token "$token"; }
for _ in $(seq 1 60); do cli dags list 2>/dev/null | grep -q daily_report && break; sleep 2; done
run=$(cli runs trigger daily_report | awk '/^triggered run/ {print $3}')
[ -n "$run" ] || fail "no run triggered with the token"
by=$(curl -s -H "Authorization: Bearer $token" "$UI/api/v1/runs/$run" \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["run"]["triggered_by"])')
[ "$by" = "$EMAIL" ] || fail "the run the token triggered names '$by', not $EMAIL"
echo "ok: the CLI's token let through, its run triggered by $EMAIL"
[ "$(code -H 'Authorization: Bearer not-a-token' -H 'Accept: application/json' "$UI/api/v1/dags")" != 200 ] \
    || fail "a token Dex never signed was let through"
echo "ok: a token Dex never signed isn't let through"

say "a header naming someone else is replaced by the proxy's"
by=$(curl -s -X POST -H "Authorization: Bearer $token" -H 'X-Forwarded-User: mallory' \
    -H 'Content-Type: application/json' -d '{}' "$UI/api/v1/dags/daily_report/runs" \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["requested_by"])')
[ "$by" = "$EMAIL" ] || fail "a forged X-Forwarded-User named who asked: '$by'"
echo "ok: X-Forwarded-User from outside replaced by the signed-in user"

say "done: the Compose example signs in through oauth2-proxy"
