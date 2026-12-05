#!/usr/bin/env bash
# Installs two standalone releases without a UI, eu and us, each with its mailbox port
# (mailbox.enabled, a token), and a third release in mode postman serving both (decision note
# 85), on a LOCAL kind cluster; then a message sent on eu starts a run on us, and one sent on us
# starts a run on us too (its own) and on eu. Every kubectl and helm call names the kind
# cluster's context explicitly: it never touches another cluster. The context's server has to
# be loopback. Shared pieces live in scripts/kind-lib.sh.
#
# Usage: scripts/kind-postman.sh   (`make image` and `make server-image` built the images)
#   CLUSTER=schedr-test  the kind cluster (created if missing, kept afterwards)
#   IMAGE=schedr:<version> the base image; SERVER_IMAGE=schedr-server:<version> the postman's
#   CONTAINER=podman  the container tool
set -euo pipefail
CLUSTER=${CLUSTER:-schedr-test}
CONTEXT=kind-$CLUSTER
NAMESPACE=schedr
ROOT=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck source-path=SCRIPTDIR
# shellcheck source=kind-lib.sh
source "$ROOT/scripts/kind-lib.sh"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

say "kind cluster $CLUSTER (context $CONTEXT)"
kind get clusters 2>/dev/null | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER"
require_local_context
start_kind_node
k get namespace "$NAMESPACE" >/dev/null 2>&1 || kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
load_images "$IMAGE" "$SERVER_IMAGE"

say "a clean start: no releases or data volumes left from an earlier run (agy's review of M5.4d2)"
for release in acme eu us; do h uninstall "$release" --wait >/dev/null 2>&1 || true; done
k delete pvc data-eu-schedr-0 data-us-schedr-0 --ignore-not-found --wait >/dev/null

say "the mailbox tokens: one Secret, read by each standalone and by the postman"
k delete secret mailbox-tokens --ignore-not-found >/dev/null
# Each token from a file of the script's own directory, never on a command line other users
# could read (Grok's security review of M5.4h).
for at in eu us; do (umask 077; head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$WORK/token-$at"); done
k create secret generic mailbox-tokens \
    --from-file=eu="$WORK/token-eu" --from-file=us="$WORK/token-us" >/dev/null

# The DAGs on both: `ship` for orders.paid, `invoice` for orders.packed, any sender of the
# federation (their default, trusted).
cat > "$WORK/orders.py" <<'PY'
from schedr import Dag, EventNamed, dag_ctx, task

@task
def ship(key: str, sender: str | None, own: bool) -> None:
    print("shipped", key, "from", sender, "own", own)

with Dag("ship", trigger=EventNamed("orders.paid")):
    ship(dag_ctx.event.key, dag_ctx.event.sender, dag_ctx.event.own)

@task
def invoice(key: str, sender: str | None) -> None:
    print("invoiced", key, "from", sender)

with Dag("invoice", trigger=EventNamed("orders.packed")):
    invoice(dag_ctx.event.key, dag_ctx.event.sender)
PY
"$ROOT/charts/schedr/dags-values.sh" "$WORK" > "$WORK/dags-values.yaml"

image_values=(
    --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}"
    --set image.pullPolicy=Never --set terminationGracePeriodSeconds=30 "${fit[@]}"
)
for name in eu us; do
    say "standalone $name: no UI, its mailbox port proven by its token"
    h upgrade --install "$name" "$ROOT/charts/schedr" "${image_values[@]}" \
        -f "$WORK/dags-values.yaml" --set dagsPath= \
        --set standalone.ui=false --set mailbox.enabled=true \
        --set mailbox.tokenSecret.name=mailbox-tokens --set mailbox.tokenSecret.key="$name" \
        --set config.MESSAGES__SENDER="$name" --wait --timeout 5m >/dev/null
done

say "the postman: mode postman over both"
h upgrade --install acme "$ROOT/charts/schedr" --set mode=postman --set tls.mode=mesh \
    --set postman.image.repository="${SERVER_IMAGE%:*}" --set postman.image.tag="${SERVER_IMAGE##*:}" \
    --set postman.image.pullPolicy=Never \
    --set postman.id=acme-postman --set postman.federation=acme \
    --set "postman.deployments[0].name=eu" \
    --set "postman.deployments[0].url=http://eu-schedr.$NAMESPACE.svc.cluster.local:8084" \
    --set "postman.deployments[0].tokenSecret.name=mailbox-tokens" \
    --set "postman.deployments[0].tokenSecret.key=eu" \
    --set "postman.deployments[1].name=us" \
    --set "postman.deployments[1].url=http://us-schedr.$NAMESPACE.svc.cluster.local:8084" \
    --set "postman.deployments[1].tokenSecret.name=mailbox-tokens" \
    --set "postman.deployments[1].tokenSecret.key=us" \
    --wait --timeout 3m >/dev/null || fail "the postman didn't start: $(k logs deploy/acme-schedr-postman --tail=30 2>&1)"

# The CLI in a standalone's pod, against its own API.
cli() { local at=$1; shift; k exec "$at-schedr-0" -c schedr -- schedr "$@" --server http://127.0.0.1:8080; }
# succeeded <release> <dag>: its successful runs.
succeeded() { cli "$1" runs list "$2" 2>/dev/null | grep -c success || true; }

for name in eu us; do
    for _ in $(seq 1 60); do
        cli "$name" dags list 2>/dev/null | grep -q invoice && break
        sleep 2
    done
    # A paused trigger takes no events (decision 459).
    cli "$name" dags unpause ship >/dev/null
    cli "$name" dags unpause invoice >/dev/null
done

say "a message from eu starts a run on us and on eu (its own); one from us, on eu and us"
cli eu messages send orders.paid --key o-1 >/dev/null
cli us messages send orders.packed --key o-1 >/dev/null
for _ in $(seq 1 90); do
    if [ "$(succeeded us ship)" -ge 1 ] && [ "$(succeeded eu ship)" -ge 1 ] \
        && [ "$(succeeded eu invoice)" -ge 1 ] && [ "$(succeeded us invoice)" -ge 1 ]; then
        break
    fi
    sleep 2
done
for at in "us ship" "eu ship" "eu invoice" "us invoice"; do
    # shellcheck disable=SC2086 # two words: the release and the DAG.
    [ "$(succeeded $at)" = 1 ] || {
        k logs deploy/acme-schedr-postman --tail=40 || true
        fail "$at: $(succeeded $at) runs, not 1"
    }
done
metrics=$(api "$(k get pod -l app.kubernetes.io/component=postman -o name | head -1 | cut -d/ -f2)" /metrics 8090)
grep -q '^schedr_postman_delivered_total{deployment="us"} [1-9]' <<<"$metrics" \
    || fail "the postman's metrics show no delivery to us: $metrics"
echo "kind-postman: ok, two standalones without a UI exchange messages through a mode postman release"
