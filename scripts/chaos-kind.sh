#!/usr/bin/env bash
# `make chaos-kind` (M5.5d5, the user, 2026-12-08): events and Parcels between federations under
# failures, on demo-kind-postman's LOCAL kind cluster (scripts/demo-kind-postman.sh, brought up
# here with DAGs of its own, no new tools). s1 (federation acme) sends a burst of COUNT messages,
# then a burst of COUNT Parcels, to s4 (initech) over a bus; s4 starts a run for each. While each
# burst flows the script kills pods and cuts a postman off with a NetworkPolicy, then counts on
# both sides: every message stored once and starting one run, every Parcel told `delivered` to
# its sender and starting one run, every run successful.
#
# Each bus in BUSES in turn (M5.5e, the user, 2026-12-10): Kafka, then RabbitMQ, the demo brought
# up anew on each. Events are sent and forgotten (UDP): once a postman published one to the bus,
# the bus keeps it. The demo's brokers keep nothing on disk, so each is killed during the
# Parcels' burst only: Parcels are repeated until their receipt, and must survive it.
#
# Usage: scripts/chaos-kind.sh            (`make image` and `make server-image` built this
#        commit's images)
#   COUNT=100              messages and Parcels each burst (at most 200: a run's page lists 200)
#   BUSES="kafka rabbitmq" the buses to run it over, in turn
#   CLUSTER, IMAGE, SERVER_IMAGE, CONTAINER   as scripts/demo-kind-postman.sh takes them
#   KEEP=1                 leave the demo's releases in place at the end
set -euo pipefail
CLUSTER=${CLUSTER:-schedr-demo}
CONTEXT=kind-$CLUSTER
NAMESPACE=schedr-messages
COUNT=${COUNT:-100}
BUSES=${BUSES:-kafka rabbitmq}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck source-path=SCRIPTDIR
# shellcheck source=kind-lib.sh
source "$ROOT/scripts/kind-lib.sh"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
[[ $COUNT =~ ^[0-9]+$ ]] && [ "$COUNT" -ge 1 ] && [ "$COUNT" -le 200 ] \
    || fail "COUNT is a number from 1 to 200, got $COUNT"
[ -n "${BUSES// /}" ] || fail "BUSES names at least one bus (kafka, rabbitmq), got none"
for bus in $BUSES; do
    case $bus in
        kafka | rabbitmq) ;;
        *) fail "BUSES holds kafka and rabbitmq, got $bus" ;;
    esac
done

mkdir -p "$WORK/senders" "$WORK/taker"
cat > "$WORK/senders/chaos_send.py" <<PY
import time

import schedr
from schedr import Dag, task

COUNT = $COUNT
# Between two sends: a burst lasts through its first faults however fast the bus is (RabbitMQ on
# CI delivered 100 sent at once within 2 s, before any fault).
PAUSE = 0.2


@task
def send_events() -> int:
    for i in range(COUNT):
        schedr.send("chaos.event", {"i": i}, key=f"e{i:04}")
        time.sleep(PAUSE)
    return COUNT


@task
def send_parcels() -> int:
    for i in range(COUNT):
        schedr.parcel("initech/s4", "chaos", {"i": i}, key=f"p{i:04}")
        time.sleep(PAUSE)
    return COUNT


with Dag("chaos_events_send"):
    send_events()

with Dag("chaos_parcels_send"):
    send_parcels()
PY
cat > "$WORK/taker/chaos_take.py" <<'PY'
from schedr import Dag, Depot, EventNamed, ReceivedParcel, dag_ctx, task
from schedr.types import Json

chaos = Depot("chaos")


@task
def took_event(key: str) -> str:
    return key


@task
def took_parcel(parcel: ReceivedParcel[Json]) -> str:
    return str(parcel.key)


with Dag("chaos_events", trigger=EventNamed("chaos.event")):
    took_event(dag_ctx.event.key)

with Dag("chaos_parcels", trigger=chaos.parcels("acme/*")):
    took_parcel(dag_ctx.event.data)  # pyright: ignore[reportAny]
PY

# The CLI in a standalone's pod, against its own API; a GET of its API, through its Python.
cli() { local at=$1; shift; k exec "$at-schedr-0" -c schedr -- schedr "$@" --server http://127.0.0.1:8080; }
api() {
    k exec "$1-schedr-0" -c schedr -- python3 -c \
        'import sys, urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8080" + sys.argv[1]).read().decode())' "$2"
}
# How many runs a `runs list --json` on stdin has; how many distinct keys an `events list --json`'s
# events have.
count() { python3 -c 'import json, sys; print(len(json.load(sys.stdin)["runs"]))'; }
distinct_keys() { python3 -c 'import json, sys; print(len({e["key"] for e in json.load(sys.stdin)["events"]}))'; }


# Each step that breaks something, with its time, for the logs.
broke() { printf '%s  %s\n' "$(date -u +%H:%M:%S)" "$*"; }
# The pod of a release (its first).
pod_of() { k get pods -l "app.kubernetes.io/instance=$1" -o name | head -1; }
kill_pod() { broke "pod of $1 killed"; k delete "$(pod_of "$1")" --wait=false >/dev/null; }
kill_broker() { broke "$BUS's pod killed"; k delete pod -l "app=$BUS" --wait=false >/dev/null; }
# A release's pods cut off from everything (egress and ingress) for $2 seconds.
cut_off() {
    broke "$1 cut off for $2 s"
    k apply -f - >/dev/null <<YAML
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: chaos-cut-$1
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/instance: $1
  policyTypes: [Ingress, Egress]
YAML
    sleep "$2"
    k delete networkpolicy "chaos-cut-$1" >/dev/null
    broke "$1 back"
}
# Waits until every pod of the namespace is ready again.
settle() { k wait pods --all --for=condition=Ready --timeout=5m >/dev/null; }
# Waits up to $3 minutes until `$1` (a command printing a number) prints $2.
wait_for() {
    local what=$1 want=$2 minutes=$3 got=""
    for _ in $(seq 1 $((minutes * 12))); do
        got=$(eval "$what" 2>/dev/null || true)
        [ "$got" = "$want" ] && return 0
        sleep 5
    done
    fail "$what: $got, not $want, after $minutes minutes"
}
runs_of() { cli s4 runs list "$1" --limit 500 --json | count; }
# Waits until a burst flows, its first arrived (`$1`: a command printing how many have), up to
# 2 minutes; fails unless part of it ($2 in all) is still to come as its first fault strikes. A
# burst delivered before it tests no recovery (B346).
in_flight() {
    local arrived=0
    for _ in $(seq 1 120); do
        arrived=$(eval "$1" 2>/dev/null || echo 0)
        [ "$arrived" -gt 0 ] && break
        sleep 1
    done
    [ "$arrived" -gt 0 ] || fail "none of the burst of $2 arrived within 2 minutes"
    [ "$arrived" -lt "$2" ] \
        || fail "the burst was all delivered ($arrived of $2) before its first fault: nothing tested; raise COUNT"
    echo "in flight as the first fault strikes: $arrived of $2 arrived"
}
successful_runs_of() {
    cli s4 runs list "$1" --limit 500 --json \
        | python3 -c 'import json, sys; print(sum(r["state"] == "success" for r in json.load(sys.stdin)["runs"]))'
}

# One bus's run ($1): the demo brought up over it from a clean start, both bursts, the counts.
chaos_on() {
    BUS=$1
    say "the demo's cluster over $BUS, with the chaos DAGs, from a clean start (its databases gone)"
    "$ROOT/scripts/demo-kind-postman.sh" down
    BUS=$BUS EXTRA_SENDERS="$WORK/senders" EXTRA_TAKER="$WORK/taker" NO_FORWARD=1 \
        "$ROOT/scripts/demo-kind-postman.sh" up
    require_local_context

    for dag in chaos_events chaos_parcels; do cli s4 dags unpause "$dag" >/dev/null; done
    # The sending DAGs have no trigger: started by hand below, nothing to unpause.

    say "messages over $BUS: a burst of $COUNT from s1 to s4, while the taking postman, s4 and the sending postman fail"
    cli s1 runs trigger chaos_events_send >/dev/null
    in_flight "runs_of chaos_events" "$COUNT"
    kill_pod postman-c
    sleep 10
    cut_off postman-a 30
    kill_pod s4
    settle
    wait_for "cli s4 events list --name chaos.event --limit 500 --json | distinct_keys" "$COUNT" 15
    wait_for "runs_of chaos_events" "$COUNT" 15
    wait_for "successful_runs_of chaos_events" "$COUNT" 15
    echo "over $BUS: each of $COUNT messages stored once on s4 and started one successful run"

    say "Parcels over $BUS: a burst of $COUNT from s1 to s4's depot, while $BUS, the sending postman and s4 fail and the taking postman is cut off"
    cli s1 runs trigger chaos_parcels_send >/dev/null
    in_flight "runs_of chaos_parcels" "$COUNT"
    kill_broker
    sleep 10
    kill_pod postman-a
    sleep 10
    kill_pod s4
    cut_off postman-c 30
    settle
    wait_for "runs_of chaos_parcels" "$COUNT" 20
    wait_for "successful_runs_of chaos_parcels" "$COUNT" 15
    sending=$(cli s1 runs list chaos_parcels_send --limit 1 --json \
        | python3 -c 'import json, sys; print(json.load(sys.stdin)["runs"][0]["run_id"])')
    told() {
        api s1 "/api/v1/runs/$sending/parcels" \
            | python3 -c 'import json, sys; print(sum(p["state"] not in ("sending", "expired") for p in json.load(sys.stdin)))'
    }
    wait_for told "$COUNT" 15
    echo "over $BUS: each of $COUNT Parcels told delivered to s1, and started one successful run on s4"

    if [ "${KEEP:-}" != 1 ]; then
        "$ROOT/scripts/demo-kind-postman.sh" down
    fi
}

for bus in $BUSES; do
    chaos_on "$bus"
done
say "chaos-kind passed over $BUSES"
