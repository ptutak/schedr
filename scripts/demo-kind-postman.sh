#!/usr/bin/env bash
# `make demo-kind-postman` (M5.4h; the user, 2026-12-03): messages between federations on a
# LOCAL kind cluster. Four standalone releases without a UI of their own: federation acme,
# standalones s1 and s2 with postman-a, both sending; federation globex, s3 with postman-b,
# sending; federation initech, s4 with postman-c, the fan-in, taking both federations' messages
# over a bus, verifying acme's and globex's signatures: Kafka (one pod, a small manifest,
# scripts/demo-kind-kafka.yaml) or, with BUS=rabbitmq, RabbitMQ (scripts/demo-kind-rabbitmq.yaml;
# M5.5e). A `mode: ui` release over the four standalones, and one over the
# three postmen: the federated postman UI, drawing the three federations, the broker and the
# trust between them. s1, s2 and s3 each send `demo.order` every minute; s4's `take` runs for
# each. The script waits until s4 took a message from each of s1, s2 and s3, then forwards the
# two UIs' ports until Ctrl-C. Every kubectl and helm call names the kind cluster's context; its
# server has to be loopback. Shared pieces live in scripts/kind-lib.sh.
#
# Usage: scripts/demo-kind-postman.sh [up|down]   (`make image` and `make server-image` built
#        this commit's images; the release images before 1.4.0 have no view port)
#   up (default)           bring it up, kept between runs
#   down                   remove its releases, the broker and Secrets; the cluster is kept
#   BUS=kafka              the postmen's bus: kafka or rabbitmq
#   DELETE_CLUSTER=1       with down, delete the cluster too
#   CLUSTER=schedr-demo    the kind cluster
#   UI_PORT=8082           the UI over the standalones, on 127.0.0.1
#   POSTMAN_UI_PORT=8083   the federated postman UI, on 127.0.0.1
#   IMAGE, SERVER_IMAGE    the images (see scripts/kind-lib.sh); CONTAINER=podman the tool
#   EXTRA_SENDERS, EXTRA_TAKER  folders of more DAG files for s1 to s3, and for s4
#                          (`make chaos-kind`'s)
#   NO_FORWARD=1           stop once s4 took the messages: no port forwards (`make chaos-kind`)
set -euo pipefail
CLUSTER=${CLUSTER:-schedr-demo}
CONTEXT=kind-$CLUSTER
NAMESPACE=schedr-messages
BUS=${BUS:-kafka}
UI_PORT=${UI_PORT:-8082}
POSTMAN_UI_PORT=${POSTMAN_UI_PORT:-8083}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck source-path=SCRIPTDIR
# shellcheck source=kind-lib.sh
source "$ROOT/scripts/kind-lib.sh"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
case $BUS in
    kafka | rabbitmq) ;;
    *) fail "BUS is kafka or rabbitmq, got $BUS" ;;
esac

STANDALONES=(s1 s2 s3 s4)
# Each postman: its release, its federation and the standalones it serves.
POSTMEN=("postman-a acme s1,s2" "postman-b globex s3" "postman-c initech s4")
RELEASES=(ui postman-ui postman-a postman-b postman-c s1 s2 s3 s4)

down() {
    # No cluster, nothing of the demo's to remove (a first run, or one deleted since).
    if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
        say "no kind cluster $CLUSTER: nothing to remove"
        return 0
    fi
    require_local_context
    say "removing the demo's releases, its broker and Secrets from $NAMESPACE"
    for release in "${RELEASES[@]}"; do h uninstall "$release" --wait >/dev/null 2>&1 || true; done
    # Either bus's, whichever the last run used.
    k delete -f "$ROOT/scripts/demo-kind-kafka.yaml" --ignore-not-found >/dev/null
    k delete -f "$ROOT/scripts/demo-kind-rabbitmq.yaml" --ignore-not-found >/dev/null
    for s in "${STANDALONES[@]}"; do
        k delete pvc "data-$s-schedr-0" --ignore-not-found >/dev/null
    done
    k delete secret mailbox-tokens ui-tokens postman-view postman-key-a postman-key-b \
        postman-key-c rabbitmq-schedr --ignore-not-found >/dev/null
    if [ "${DELETE_CLUSTER:-}" = 1 ]; then kind delete cluster --name "$CLUSTER"; fi
}

if [ "${1:-up}" = down ]; then
    down
    exit 0
fi

# A random token, 48 hex digits.
token() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
# Secret $1's `--from-file` options, a random token for each of the keys after it, one a line:
# each token in a file of the script's own directory, never on a command line other users could
# read (Grok's security review of M5.4h).
token_files() {
    local name=$1 key; shift
    for key in "$@"; do
        (umask 077; token > "$WORK/token-$name-$key")
        printf -- '--from-file=%s=%s\n' "$key" "$WORK/token-$name-$key"
    done
}
# The options giving role $1 (postman or ui) this commit's server image, one a line.
server_image() {
    printf '%s\n' --set-string "$1.image.repository=${SERVER_IMAGE%:*}" \
        --set-string "$1.image.tag=${SERVER_IMAGE##*:}" --set-string "$1.image.pullPolicy=Never"
}

say "kind cluster $CLUSTER (context $CONTEXT)"
kind get clusters 2>/dev/null | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER"
require_local_context
start_kind_node
k get namespace "$NAMESPACE" >/dev/null 2>&1 || kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
load_images "$IMAGE" "$SERVER_IMAGE"

if [ "$BUS" = kafka ]; then
    say "Kafka: one pod in KRaft mode"
else
    say "RabbitMQ: one pod, its user's password in the Secret rabbitmq-schedr"
    k get secret rabbitmq-schedr >/dev/null 2>&1 \
        || k create secret generic rabbitmq-schedr --from-literal=password=schedr >/dev/null
fi
k apply -f "$ROOT/scripts/demo-kind-$BUS.yaml" >/dev/null
k rollout status "deploy/$BUS" --timeout 5m >/dev/null

say "the Secrets: mailbox and UI tokens per standalone, view tokens per postman, the postmen's keys"
# Each Secret made where missing, one by one: a run stopped between two makes the rest next time
# (Codex's review of M5.4h).
token_secret() {
    local name=$1; shift
    k get secret "$name" >/dev/null 2>&1 && return
    local values
    mapfile -t values < <(token_files "$name" "$@")
    k create secret generic "$name" "${values[@]}" >/dev/null
}
token_secret mailbox-tokens "${STANDALONES[@]}"
token_secret ui-tokens "${STANDALONES[@]}"
token_secret postman-view a b c
# Each postman's key pair, made by the server image's `schedr-postman keys new`: the private key
# into a Secret, the public key kept for its peers.
declare -A PUBLIC
for x in a b c; do
    if ! k get secret "postman-key-$x" >/dev/null 2>&1; then
        "$TOOL" run --rm --entrypoint sh "$SERVER_IMAGE" -c \
            'schedr-postman keys new /tmp/k >/tmp/public && cat /tmp/public && echo ----- && cat /tmp/k' \
            > "$WORK/key-$x"
        sed '1,/^-----$/d' "$WORK/key-$x" > "$WORK/postman-$x.key"
        k create secret generic "postman-key-$x" --from-file=postman.key="$WORK/postman-$x.key" \
            --from-literal=public="$(head -1 "$WORK/key-$x")" >/dev/null
    fi
    PUBLIC[$x]=$(k get secret "postman-key-$x" -o jsonpath='{.data.public}' | base64 -d)
done

say "the DAGs: s1 to s3 send demo.order every minute, s4 takes it"
mkdir -p "$WORK/senders" "$WORK/taker"
cat > "$WORK/senders/emit.py" <<'PY'
from datetime import timedelta

import schedr
from schedr import Dag, Every, dag_ctx, task


@task
def emit() -> None:
    sent = schedr.send("demo.order", {"run": dag_ctx.run.id}, key=dag_ctx.run.id)
    print("sent", sent.id)


with Dag("emit", trigger=Every(timedelta(minutes=1), start="2026-01-01")):
    emit()
PY
cat > "$WORK/taker/take.py" <<'PY'
from schedr import Dag, EventNamed, dag_ctx, task


@task
def take(key: str, federation: str | None, sender: str | None, verified: bool) -> None:
    print("took", key, "from", federation, sender, "verified", verified)


with Dag("take", trigger=EventNamed("demo.order")):
    take(dag_ctx.event.key, dag_ctx.event.federation, dag_ctx.event.sender, dag_ctx.event.verified)
PY
if [ -n "${EXTRA_SENDERS:-}" ]; then cp "$EXTRA_SENDERS"/*.py "$WORK/senders/"; fi
if [ -n "${EXTRA_TAKER:-}" ]; then cp "$EXTRA_TAKER"/*.py "$WORK/taker/"; fi
"$ROOT/charts/schedr/dags-values.sh" "$WORK/senders" > "$WORK/senders.yaml"
"$ROOT/charts/schedr/dags-values.sh" "$WORK/taker" > "$WORK/taker.yaml"

image=(--set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" --set image.pullPolicy=Never
    --set terminationGracePeriodSeconds=30 "${fit[@]}")

for s in "${STANDALONES[@]}"; do
    say "standalone $s: no UI, its mailbox port and the UI's token"
    dags="$WORK/senders.yaml"
    [ "$s" = s4 ] && dags="$WORK/taker.yaml"
    h upgrade --install "$s" "$ROOT/charts/schedr" "${image[@]}" -f "$dags" --set dagsPath= \
        --set standalone.ui=false --set mailbox.enabled=true \
        --set mailbox.tokenSecret.name=mailbox-tokens --set mailbox.tokenSecret.key="$s" \
        --set webserver.uiTokenSecret.name=ui-tokens --set webserver.uiTokenSecret.key="$s" \
        --set config.MESSAGES__SENDER="$s" --wait --timeout 5m >/dev/null
done

for entry in "${POSTMEN[@]}"; do
    read -r release federation served <<<"$entry"
    x=${release#postman-}
    say "$release: federation $federation, serving $served, on $BUS"
    values=(--set mode=postman --set tls.mode=mesh
        --set postman.id="$federation-postman" --set postman.federation="$federation"
        --set postman.keySecret.name="postman-key-$x" --set postman.keySecret.key=postman.key
        --set postman.view.tokenSecret.name=postman-view --set postman.view.tokenSecret.key="$x"
        --set 'postman.buses[0].name=main' --set "postman.buses[0].kind=$BUS")
    if [ "$BUS" = kafka ]; then
        values+=(--set-string 'postman.buses[0].kafka.bootstrap\.servers=kafka:9092'
            --set-string 'postman.buses[0].kafka.auto\.offset\.reset=earliest')
    else
        values+=(--set-string 'postman.buses[0].rabbitmq.url=amqp://schedr@rabbitmq:5672/%2f'
            --set 'postman.buses[0].passwordSecret.name=rabbitmq-schedr'
            --set 'postman.buses[0].passwordSecret.key=password')
    fi
    i=0
    for s in ${served//,/ }; do
        values+=(--set "postman.deployments[$i].name=$s"
            --set "postman.deployments[$i].url=http://$s-schedr.$NAMESPACE.svc.cluster.local:8084"
            --set "postman.deployments[$i].tokenSecret.name=mailbox-tokens"
            --set "postman.deployments[$i].tokenSecret.key=$s")
        i=$((i + 1))
    done
    # Every federation trusts the two others, by their postmen's public keys.
    j=0
    for other in "${POSTMEN[@]}"; do
        read -r peer_release peer_federation _ <<<"$other"
        [ "$peer_release" = "$release" ] && continue
        values+=(--set "postman.peers[$j].name=$peer_federation"
            --set-string "postman.peers[$j].keys[0]=${PUBLIC[${peer_release#postman-}]}")
        j=$((j + 1))
    done
    mapfile -t images < <(server_image postman)
    h upgrade --install "$release" "$ROOT/charts/schedr" "${values[@]}" "${images[@]}" \
        --wait --timeout 3m >/dev/null \
        || fail "$release didn't start: $(k logs "deploy/$release-schedr-postman" --tail=30 2>&1)"
done

say "the UI over the four standalones, and the federated postman UI over the three postmen"
mapfile -t images < <(server_image ui)
ui=(--set mode=ui --set tls.mode=mesh)
for i in 0 1 2 3; do
    s=${STANDALONES[$i]}
    ui+=(--set "ui.deployments[$i].name=$s"
        --set "ui.deployments[$i].url=http://$s-schedr.$NAMESPACE.svc.cluster.local:8080"
        --set "ui.deployments[$i].tokenSecret.name=ui-tokens" --set "ui.deployments[$i].tokenSecret.key=$s")
done
h upgrade --install ui "$ROOT/charts/schedr" "${ui[@]}" "${images[@]}" --wait --timeout 3m >/dev/null
postman_ui=(--set mode=ui --set tls.mode=mesh)
for i in 0 1 2; do
    read -r release federation _ <<<"${POSTMEN[$i]}"
    postman_ui+=(--set "ui.postmen[$i].name=$federation"
        --set "ui.postmen[$i].url=http://$release-schedr-postman.$NAMESPACE.svc.cluster.local:8085"
        --set "ui.postmen[$i].tokenSecret.name=postman-view"
        --set "ui.postmen[$i].tokenSecret.key=${release#postman-}")
done
h upgrade --install postman-ui "$ROOT/charts/schedr" "${postman_ui[@]}" "${images[@]}" \
    --wait --timeout 3m >/dev/null

# The CLI in a standalone's pod, against its own API.
cli() { local at=$1; shift; k exec "$at-schedr-0" -c schedr -- schedr "$@" --server http://127.0.0.1:8080; }
for s in "${STANDALONES[@]}"; do
    dag=emit
    [ "$s" = s4 ] && dag=take
    for _ in $(seq 1 60); do
        cli "$s" dags list 2>/dev/null | grep -q "$dag" && break
        sleep 2
    done
    # A paused trigger takes no events and fires nothing (decision 459).
    cli "$s" dags unpause "$dag" >/dev/null
done

# Whether s4's events listed in $events hold a message from standalone $1 (its stamp's sender).
took() { grep -Eq "\"sender\": *\"$1\"" <<<"$events"; }
say "waiting for s4 to take a message from each of s1, s2 and s3 (each sends every minute)"
events=""
for _ in $(seq 1 120); do
    events=$(cli s4 events list --name demo.order --limit 200 --json 2>/dev/null || true)
    if took s1 && took s2 && took s3; then
        break
    fi
    sleep 5
done
for s in s1 s2 s3; do
    took "$s" || fail "s4 took nothing from $s: $(k logs deploy/postman-c-schedr-postman --tail=30 2>&1)"
done
echo "s4 took messages from s1 and s2 (acme) and s3 (globex), verified by their signatures"
if [ "${NO_FORWARD:-}" = 1 ]; then exit 0; fi

say "the UIs: http://127.0.0.1:$UI_PORT (the four standalones), http://127.0.0.1:$POSTMAN_UI_PORT (the federated postman UI); Ctrl-C stops"
k port-forward svc/ui-schedr-ui "$UI_PORT:8082" >/dev/null &
forward_ui=$!
k port-forward svc/postman-ui-schedr-ui "$POSTMAN_UI_PORT:8082" >/dev/null &
forward_postmen=$!
trap 'kill "$forward_ui" "$forward_postmen" 2>/dev/null; rm -rf "$WORK"' EXIT
wait
