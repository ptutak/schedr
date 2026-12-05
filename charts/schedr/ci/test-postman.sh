#!/usr/bin/env bash
# Tests the chart's mode postman and mailbox.enabled (decision note 85; make chart-check): what
# each combination of values renders, and the combinations refused.
set -euo pipefail
CHART=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
fail() { echo "test-postman.sh: $*" >&2; exit 1; }
render() { helm template t "$CHART" --namespace ns "$@" > "$WORK/out.yaml"; }
has() { grep -q -- "$1" "$WORK/out.yaml" || fail "$2: no \`$1\`"; }
lacks() { ! grep -q -- "$1" "$WORK/out.yaml" || fail "$2: \`$1\` there"; }
count() { grep -c -- "$1" "$WORK/out.yaml" || true; }
refused() {
    local why=$1; shift
    if helm template t "$CHART" "$@" >"$WORK/err" 2>&1; then fail "not refused: $*"; fi
    grep -q -- "$why" "$WORK/err" || fail "refused without \`$why\`: $(cat "$WORK/err")"
}
POSTMAN=(--set mode=postman --set postman.id=acme-postman --set postman.federation=acme)
EU=(--set 'postman.deployments[0].name=eu')
DIST=(--set mode=distributed --set database.postgres.host=pg --set database.postgres.existingSecret=pg)
ISTIO=(--set istio.enabled=true --set istio.authorizationPolicy.enabled=true)
PRINCIPAL=cluster.local/ns/msg/sa/acme-postman

# Off by default: no mailbox port, no postman.
render
lacks "8084" "the default"
lacks "schedr-postman" "the default"
echo "ok: off by default"

# mode postman over tokens (tls.mode mesh): only the postman's objects, its configuration, a
# token file per deployment from its own Secret, its ops port.
render "${POSTMAN[@]}" --set tls.mode=mesh "${EU[@]}" \
    --set 'postman.deployments[0].url=http://schedr.eu.svc.cluster.local:8084' \
    --set 'postman.deployments[0].tokenSecret.name=postman-tokens' \
    --set 'postman.deployments[0].tokenSecret.key=eu' \
    --set 'postman.deployments[1].name=us' \
    --set 'postman.deployments[1].url=http://schedr.us.svc.cluster.local:8084'
[ "$(count '^kind: Deployment')" = 1 ] || fail "mode postman: one Deployment"
for kind in StatefulSet Certificate; do lacks "^kind: $kind" "mode postman"; done
has 'command: \["schedr-postman"\]' "the postman's command"
has 'args: \["--config", "/etc/schedr/postman/config.toml"\]' "the postman's configuration"
has 'id = "acme-postman"' "[postman] id"
has 'federation = "acme"' "[postman] federation"
has 'refusals_before_out = 3' "[postman] refusals_before_out"
has 'token_file = "/etc/schedr/postman-tokens/0/eu"' "eu's token file"
[ "$(count 'token_file')" = 1 ] || fail "a token file only where one is given"
has 'secretName: "postman-tokens"' "eu's token Secret"
has 'name: t-schedr-postman' "the postman's Service"
has 'value: "mesh"' "tls.mode mesh"
lacks 'SCHEDR_CONFIG__TLS__CERT' "no certificate in mesh mode"
lacks 'port: 8080' "no API in mode postman"
echo "ok: mode postman over tokens"

# mode postman in tls.mode app: its certificate from the deployments' CA, never generated here.
refused "the CA the deployments it serves trust" "${POSTMAN[@]}" "${EU[@]}" \
    --set 'postman.deployments[0].url=https://eu:8084'
render "${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=https://eu:8084' \
    --set tls.existingSecrets.postman=acme-postman-tls
has 'secretName: acme-postman-tls' "the postman's own certificate"
has 'SCHEDR_CONFIG__TLS__POSTMAN_NAME' "[tls] postman_name"
lacks '^kind: Certificate' "an existing certificate"
lacks 'kind: Secret$' "no generated certificate"
render "${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=https://eu:8084' \
    --set tls.certManager.issuerRef.name=shared-ca --set tls.certManager.issuerRef.kind=ClusterIssuer
has '^kind: Certificate' "cert-manager's certificate"
has 'commonName: "schedr-postman"' "naming tls.postmanName"
has 'secretName: t-schedr-postman-tls' "its Secret"
echo "ok: mode postman's certificate"

# What mode postman refuses.
refused "postman.id" "${POSTMAN[@]}" --set postman.id= "${EU[@]}" \
    --set 'postman.deployments[0].url=http://eu:8084' --set tls.mode=mesh
refused "needs postman.deployments" "${POSTMAN[@]}" --set tls.mode=mesh
refused "listed twice" "${POSTMAN[@]}" --set tls.mode=mesh "${EU[@]}" \
    --set 'postman.deployments[0].url=http://eu:8084' --set 'postman.deployments[1].name=eu' \
    --set 'postman.deployments[1].url=http://eu2:8084'
refused "needs tls.mode app" "${POSTMAN[@]}" --set tls.mode=mesh "${EU[@]}" \
    --set 'postman.deployments[0].url=https://eu:8084'
refused "over https://" "${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=http://eu:8084' \
    --set tls.existingSecrets.postman=p
refused "https://... or http://" "${POSTMAN[@]}" --set tls.mode=mesh "${EU[@]}" \
    --set 'postman.deployments[0].url=eu:8084'
refused "mode postman serves nobody" "${POSTMAN[@]}" --set tls.mode=mesh "${EU[@]}" \
    --set 'postman.deployments[0].url=http://eu:8084' --set istio.virtualService.enabled=true \
    --set istio.virtualService.hosts[0]=x --set istio.virtualService.gateways[0]=g
echo "ok: what mode postman refuses"

# A standalone's mailbox port: always a token, on the release's Service, on --listen's address.
refused "a standalone has no mTLS" --set mailbox.enabled=true
render --set mailbox.enabled=true --set mailbox.tokenSecret.name=mailbox-token
has 'name: http-mailbox' "the standalone's mailbox port"
has 'SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE' "its token file"
has 'value: /etc/schedr/mailbox-token/token' "its token's path"
has 'secretName: "mailbox-token"' "its token's Secret"
has '"--listen","0.0.0.0"' "on --listen's address"
echo "ok: a standalone's mailbox port"

# A webserver's mailbox port: its certificate in tls.mode app; the mesh with Istio's policy and
# the postmen's accounts; else a token. Never over generated certificates: their CA's key isn't
# kept, so no postman could get one this release trusts (Grok's review of M5.4d2).
refused "generated" "${DIST[@]}" --set mailbox.enabled=true
render "${DIST[@]}" --set mailbox.enabled=true --set tls.certManager.issuerRef.name=shared-ca
has 'name: tls-mailbox' "the webserver's mailbox port over mTLS"
lacks 'MAILBOX_TOKEN_FILE' "no token with mTLS"
lacks 'MAILBOX_PORT_IN_MESH' "no mesh in app mode"
refused "without Istio's policy" "${DIST[@]}" --set tls.mode=mesh --set mailbox.enabled=true
render "${DIST[@]}" --set tls.mode=mesh --set mailbox.enabled=true \
    --set mailbox.tokenSecret.name=mailbox-token
has 'name: http-mailbox' "the webserver's mailbox port over a token"
has 'MAILBOX_TOKEN_FILE' "its token"
render "${DIST[@]}" "${ISTIO[@]}" --set tls.mode=mesh --set mailbox.enabled=true \
    --set "istio.authorizationPolicy.mailbox.principals[0]=$PRINCIPAL"
has 'MAILBOX_PORT_IN_MESH' "the mailbox port trusting the mesh"
lacks 'MAILBOX_TOKEN_FILE' "no token in the mesh"
has 'name: t-schedr-webserver-mailbox$' "the DENY for everyone else"
grep -A20 'name: t-schedr-webserver-mailbox$' "$WORK/out.yaml" | grep -q 'action: DENY' \
    || fail "the mailbox port's policy denies"
grep -A20 'name: t-schedr-webserver-mailbox$' "$WORK/out.yaml" | grep -q "$PRINCIPAL" \
    || fail "the DENY spares the postman"
echo "ok: a webserver's mailbox port"

# Istio: a token-proven mailbox port reachable through the API's policy; the postman's pods
# their own policy and PeerAuthentication.
render "${ISTIO[@]}" --set mailbox.enabled=true --set mailbox.tokenSecret.name=mailbox-token
has 'ports: \["8084"\]' "the standalone's mailbox port in its policy"
render "${POSTMAN[@]}" "${ISTIO[@]}" --set istio.peerAuthentication.enabled=true --set tls.mode=mesh \
    "${EU[@]}" --set 'postman.deployments[0].url=http://eu:8084'
has 'name: t-schedr-postman$' "the postman's policy"
has 'kind: PeerAuthentication' "the postman's PeerAuthentication"
grep -A20 'kind: PeerAuthentication' "$WORK/out.yaml" | grep -q 'app.kubernetes.io/component: postman' \
    || fail "the PeerAuthentication selects the postman's pods"
echo "ok: Istio"

# agy's review of M5.4d2: a token Secret holding several deployments' tokens gives each pod its
# own key alone; an empty key is `token`.
render --set mailbox.enabled=true --set mailbox.tokenSecret.name=mailbox-tokens \
    --set mailbox.tokenSecret.key=eu
grep -A6 'name: mailbox-token$' "$WORK/out.yaml" | grep -q 'key: "eu"' \
    || fail "the standalone mounts only its own key"
render "${DIST[@]}" --set tls.mode=mesh --set mailbox.enabled=true \
    --set mailbox.tokenSecret.name=mailbox-tokens --set mailbox.tokenSecret.key=
has 'value: /etc/schedr/mailbox-token/token' "an empty key is token"
grep -A6 'name: mailbox-token$' "$WORK/out.yaml" | grep -q 'key: "token"' \
    || fail "the webserver mounts only its own key"
render --set webserver.uiTokenSecret.name=ui-tokens --set webserver.uiTokenSecret.key=eu
grep -A6 'name: ui-token$' "$WORK/out.yaml" | grep -q 'key: "eu"' \
    || fail "the UI token mounts only its own key"
echo "ok: each pod its own token alone"

# agy's review of M5.4d2: the mesh's callers are the postmen's own accounts, never the
# release's nor a wildcard (D40); a port takes one proof.
MESH=("${DIST[@]}" "${ISTIO[@]}" --set tls.mode=mesh --set mailbox.enabled=true)
refused "this release's own account" "${MESH[@]}" --set serviceAccount.create=false \
    --set serviceAccount.name=mesh-sa \
    --set 'istio.authorizationPolicy.mailbox.principals[0]=cluster.local/ns/ns/sa/mesh-sa' \
    --namespace ns
refused "this release's own account" "${MESH[@]}" \
    --set 'istio.authorizationPolicy.mailbox.principals[0]=cluster.local/ns/ns/sa/t-schedr-worker' \
    --namespace ns
refused "isn't one postman's account" "${MESH[@]}" --set 'istio.authorizationPolicy.mailbox.principals[0]=*'
refused "isn't one postman's account" "${MESH[@]}" \
    --set 'istio.authorizationPolicy.mailbox.principals[0]=cluster.local/ns/*/sa/x'
refused "isn't one postman's account" "${MESH[@]}" --set 'istio.authorizationPolicy.mailbox.principals[0]='
refused "is a list" "${MESH[@]}" --set istio.authorizationPolicy.mailbox.principals=x
render "${MESH[@]}" --set "istio.authorizationPolicy.mailbox.principals[0]=*/ns/msg/sa/acme-postman"
has 'MAILBOX_PORT_IN_MESH' "a postman's account in any trust domain"
refused "a port takes one proof" "${MESH[@]}" --set "istio.authorizationPolicy.mailbox.principals[0]=$PRINCIPAL" \
    --set mailbox.tokenSecret.name=t
refused "a port takes one proof" "${DIST[@]}" --set mailbox.enabled=true --set mailbox.tokenSecret.name=t
echo "ok: the mesh's callers, one proof"

# agy's review of M5.4d2: the postman's own account; scaling rolls no pod; names within 63.
WORK_P=("${POSTMAN[@]}" --set tls.mode=mesh "${EU[@]}" --set 'postman.deployments[0].url=http://eu:8084')
render "${WORK_P[@]}" --set serviceAccount.create=false --set postman.serviceAccountName=acme-postman
has 'serviceAccountName: acme-postman' "the postman's own account"
render "${WORK_P[@]}" --set postman.serviceAccountName=acme-postman
lacks '^kind: ServiceAccount' "no unused account made"
one=$(helm template t "$CHART" "${WORK_P[@]}" | grep 'checksum/config')
two=$(helm template t "$CHART" "${WORK_P[@]}" --set postman.replicas=2 | grep 'checksum/config')
[ "$one" = "$two" ] || fail "scaling the postman changes its checksum: $one, $two"
long=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
helm template "$long" "$CHART" "${MESH[@]}" --set "istio.authorizationPolicy.mailbox.principals[0]=$PRINCIPAL" \
    > "$WORK/out.yaml"
helm template "${long}abcdef" "$CHART" "${POSTMAN[@]}" "${EU[@]}" \
    --set 'postman.deployments[0].url=https://eu:8084' --set tls.certManager.issuerRef.name=ca \
    >> "$WORK/out.yaml"
too_long=$(grep -E '^\s*(name|secretName): ' "$WORK/out.yaml" | sed 's/.*: //; s/"//g' \
    | awk 'length > 63')
[ -z "$too_long" ] || fail "names over 63 characters: $too_long"
# A release named with schedr is the full name itself: 52 characters are one too many here.
if helm template "schedr${long}aaaaaaaa" "$CHART" "${WORK_P[@]}" >/dev/null 2>"$WORK/err"; then
    fail "mode postman takes a 52-character full name"
fi
grep -q "install it under a shorter release name" "$WORK/err" || fail "refused without why: $(cat "$WORK/err")"
echo "ok: the postman's account, its checksum, names within 63"

# agy's review of M5.4d2: Vault restarts what mode postman deploys.
render "${WORK_P[@]}" --set vault.enabled=true --set vault.auth.role=r \
    --set 'vault.staticSecrets[0].name=tokens' --set 'vault.staticSecrets[0].path=p'
grep -A3 'rolloutRestartTargets' "$WORK/out.yaml" | grep -q 'name: t-schedr-postman' \
    || fail "Vault restarts the postman's Deployment"
echo "ok: Vault restarts the postman"

# agy's second review of M5.4d2: Vault as the postman's own account; the principals checked
# with roles' own accounts and whatever the proof; every token key through one default; one
# proof on the postman's side too; refusalsBeforeOut a whole number.
render "${WORK_P[@]}" --set postman.serviceAccountName=acme-postman --set vault.enabled=true \
    --set vault.auth.role=r --set 'vault.staticSecrets[0].name=tokens' --set 'vault.staticSecrets[0].path=p'
grep -A20 '^kind: VaultAuth' "$WORK/out.yaml" | grep -q 'serviceAccount: acme-postman' \
    || fail "Vault as the postman's own account"
render "${MESH[@]}" --set serviceAccount.create=false --set master.serviceAccountName=m \
    --set webserver.serviceAccountName=w --set worker.serviceAccountName=k --set ui.serviceAccountName=u \
    --set "istio.authorizationPolicy.mailbox.principals[0]=$PRINCIPAL"
has 'MAILBOX_PORT_IN_MESH' "roles' own accounts and the principals"
refused "is a list" --set mailbox.enabled=true --set mailbox.tokenSecret.name=t "${ISTIO[@]}" \
    --set istio.authorizationPolicy.mailbox.principals=x
refused "isn't one postman's account" "${MESH[@]}" \
    --set "istio.authorizationPolicy.mailbox.principals[0]=$PRINCIPAL "
refused "isn't one postman's account" "${MESH[@]}" \
    --set "istio.authorizationPolicy.mailbox.principals[0].a=b/ns/msg/sa/p"
render "${DIST[@]}" --set tls.mode=mesh --set webserver.uiTokenSecret.key=
has '"token": ' "the generated UI token under token"
refused "leave its tokenSecret out" "${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=https://eu:8084' \
    --set tls.existingSecrets.postman=p --set 'postman.deployments[0].tokenSecret.name=t'
refused "is a whole number" "${WORK_P[@]}" --set postman.refusalsBeforeOut=abc
refused "is a whole number" "${WORK_P[@]}" --set postman.refusalsBeforeOut=-2
render "${WORK_P[@]}" --set postman.refusalsBeforeOut=-1
has 'refusals_before_out = -1' "-1, never left out"
echo "ok: agy's second review"

# Grok's second review of M5.4d2: a mailbox URL an origin; the postman's name no other
# certificate's.
refused "a scheme, a host and a port only" "${WORK_P[@]}" --set 'postman.deployments[0].url=http://u:p@eu:8084'
refused "a scheme, a host and a port only" "${WORK_P[@]}" --set 'postman.deployments[0].url=http://eu:8084/outbox'
refused "a scheme, a host and a port only" "${WORK_P[@]}" --set 'postman.deployments[0].url=http://eu:8084?x=1'
render "${WORK_P[@]}" --set 'postman.deployments[0].url=http://eu:8084/'
has 'url = "http://eu:8084/"' "a trailing slash is fine"
CERT=("${DIST[@]}" --set mailbox.enabled=true --set tls.certManager.issuerRef.name=shared-ca)
refused "certificate carries" "${CERT[@]}" --set tls.postmanName=schedr-worker
refused "certificate carries" "${CERT[@]}" --set tls.postmanName=t-schedr
if helm template schedr-postman "$CHART" "${CERT[@]}" >/dev/null 2>"$WORK/err"; then
    fail "a release named schedr-postman: its webserver's certificate names the postman"
fi
grep -q "certificate carries" "$WORK/err" || fail "refused without why: $(cat "$WORK/err")"
echo "ok: Grok's second review"

# agy's third review of M5.4d2: the postman's name against every certificate name, as TLS
# matches (case aside), with or without mailbox.enabled; a worker's own name; the principals
# with the UI off; the postman's TLS without worker identity; a values file's numbers.
CERTS=("${DIST[@]}" --set tls.certManager.issuerRef.name=shared-ca)
refused "certificate carries" "${CERTS[@]}" --set tls.postmanName=Schedr-Worker
refused "certificate carries" "${CERTS[@]}" --namespace ns --set tls.postmanName=t-schedr.ns.svc
refused "certificate carries" "${CERTS[@]}" --set tls.postmanName=t-schedr
refused "a worker's own certificate name" "${CERTS[@]}" --set tls.postmanName=w-0.schedr-worker
render "${CERTS[@]}" --set tls.postmanName=schedr
has 'value: "schedr"' "a name only a prefix of others' is the postman's own"
render "${MESH[@]}" --set ui.enabled=false --set serviceAccount.create=false \
    --set master.serviceAccountName=m --set webserver.serviceAccountName=w \
    --set worker.serviceAccountName=k --set "istio.authorizationPolicy.mailbox.principals[0]=$PRINCIPAL"
has 'MAILBOX_PORT_IN_MESH' "the UI off, the roles' own accounts"
render "${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=https://eu:8084' \
    --set tls.existingSecrets.postman=p --set tls.workerIdentity=certificate
lacks 'WORKER_IDENTITY' "the postman runs no workers"
# In a file: --set reads a backslash as an escape.
printf 'postman:\n  deployments:\n    - {name: eu, url: "http://eu:8084\\\\outbox"}\n' > "$WORK/values.yaml"
grep -q 'eu:8084\\\\outbox' "$WORK/values.yaml" || fail "the values file holds no backslash"
refused "a scheme, a host and a port only" "${POSTMAN[@]}" --set tls.mode=mesh -f "$WORK/values.yaml"
printf 'postman:\n  refusalsBeforeOut: 1000000\n' > "$WORK/values.yaml"
render "${WORK_P[@]}" -f "$WORK/values.yaml"
has 'refusals_before_out = 1000000' "a values file's whole number"
printf 'postman:\n  refusalsBeforeOut: 1.5\n' > "$WORK/values.yaml"
refused "is a whole number" "${WORK_P[@]}" -f "$WORK/values.yaml"
echo "ok: agy's third review"

# Grok's third review of M5.4d2: a mailbox URL's exact form; refusals within nine digits; a key
# 0 is the key "0".
for url in http://:8084 http://eu:port 'http://u:p%40eu:8084' http://eu:123456; do
    refused "a scheme, a host and a port only" "${WORK_P[@]}" --set "postman.deployments[0].url=$url"
done
render "${WORK_P[@]}" --set 'postman.deployments[0].url=http://[fd00::1]:8084'
has 'url = "http://\[fd00::1\]:8084"' "an IPv6 mailbox"
refused "is a whole number" "${WORK_P[@]}" --set postman.refusalsBeforeOut=9223372036854775808
printf 'mailbox:\n  enabled: true\n  tokenSecret: {name: tok, key: 0}\n' > "$WORK/values.yaml"
render -f "$WORK/values.yaml"
has 'value: /etc/schedr/mailbox-token/0' "the key 0"
echo "ok: Grok's third review"

# agy's fourth review of M5.4d2.
render "${DIST[@]}" "${ISTIO[@]}" --set tls.mode=mesh --set ui.enabled=false \
    --set 'istio.authorizationPolicy.ui.principals[0]=cluster.local/ns/central/sa/ui'
has 'UI_PORT_IN_MESH' "another release's UI, none deployed here"
for value in 010 09 -09; do
    refused "is a whole number" "${WORK_P[@]}" --set-string "postman.refusalsBeforeOut=$value"
done
for url in http://eu:80844 http://eu:0 http://eu:99999; do
    refused "a scheme, a host and a port only" "${WORK_P[@]}" --set "postman.deployments[0].url=$url"
done
render "${WORK_P[@]}" --set 'postman.deployments[0].url=http://eu:65535'
has 'url = "http://eu:65535"' "the highest port"
render "${WORK_P[@]}" --set 'postman.deployments[0].url=http://[fd00::1]:8084'
has 'url = "http://\[fd00::1\]:8084"' "an IPv6 mailbox with its port"
printf 'mailbox:\n  enabled: true\n  tokenSecret: {name: tok, key: 1000000}\n' > "$WORK/values.yaml"
render -f "$WORK/values.yaml"
has 'mailbox-token/1000000' "a large whole key written out"
APP_P=("${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=https://eu:8084' --set tls.existingSecrets.postman=p)
refused "is a DNS name" "${APP_P[@]}" --set tls.postmanName=-bad-
refused "another role's name" "${APP_P[@]}" --set tls.postmanName=Schedr-Worker
echo "ok: agy's fourth review"

# Grok's fourth review of M5.4d2: the generated certificates' names fingerprinted as before
# this step (the UI's only when it is issued); postman.replicas whole.
fingerprint() { helm template t "$CHART" "${DIST[@]}" "$@" | grep -m1 'schedr.io/certificate-names' | awk '{print $2}'; }
[ "$(fingerprint --set ui.enabled=false)" = "$(fingerprint --set ui.enabled=false --set tls.uiName=other)" ] \
    || fail "the UI's name changes the fingerprint though no UI certificate is issued"
[ "$(fingerprint)" != "$(fingerprint --set tls.uiName=other)" ] || fail "the issued UI's name changes nothing"
printf 'postman:\n  replicas: 1.5\n' > "$WORK/values.yaml"
refused "is a whole number" "${WORK_P[@]}" -f "$WORK/values.yaml"
echo "ok: Grok's fourth review"
# M5.4e: the postman's key, peers and buses (decision notes 86, 87): the key copied to memory
# for its owner alone, each bus's password from its own Secret, its settings as given.
cat > "$WORK/buses.yaml" <<'VALUES'
mode: postman
tls: {mode: mesh}
postman:
  id: acme-postman
  federation: acme
  deployments:
    - {name: eu, url: "http://eu:8084"}
  keySecret: {name: acme-key}
  peers:
    - {name: globex, keys: ["AVzQdLeO/ueErQ/SrgRjG815yrtHqwGzoCqeamqOtqI="]}
  buses:
    - name: main
      kind: kafka
      kafka: {bootstrap.servers: "kafka:9092", sasl.username: schedr, ssl.ca.location: /etc/kafka-ca/ca.crt}
      passwordSecret: {name: kafka-pw, key: password}
    - name: backup
      kind: rabbitmq
      prefix: acme-
      rabbitmq: {url: "amqp://schedr@rabbit:5672/%2f"}
      passwordSecret: {name: rabbit-pw}
  extraVolumes:
    - {name: kafka-ca, secret: {secretName: kafka-ca}}
  extraVolumeMounts:
    - {name: kafka-ca, mountPath: /etc/kafka-ca, readOnly: true}
VALUES
render -f "$WORK/buses.yaml"
has 'key_file = "/run/schedr/postman-key/postman.key"' "[postman] key_file"
has 'command: \["install", "-m", "0400"' "the key copied for its owner alone"
has 'secretName: "acme-key"' "the key's Secret"
has 'medium: Memory' "the key kept in memory"
has 'keys = \["AVzQdLeO/ueErQ/SrgRjG815yrtHqwGzoCqeamqOtqI="\]' "a peer's keys"
has '"bootstrap.servers" = "kafka:9092"' "Kafka's settings as given"
has '"sasl.password_file" = "/etc/schedr/postman-buses/0/password"' "Kafka's password file"
has 'password_file = "/etc/schedr/postman-buses/1/token"' "RabbitMQ's password file"
has 'prefix = "acme-"' "a bus's prefix"
has 'secretName: "kafka-pw"' "Kafka's password Secret"
has 'mountPath: /etc/kafka-ca' "an extra mount"
[ "$(count '^    prefix = ')" = 1 ] || fail "a prefix only where given"
refused "signs what it publishes" -f "$WORK/buses.yaml" --set postman.keySecret.name=
refused "kafka needs bootstrap.servers" "${POSTMAN[@]}" --set tls.mode=mesh "${EU[@]}" \
    --set 'postman.deployments[0].url=http://eu:8084' --set postman.keySecret.name=k \
    --set 'postman.buses[0].name=main' --set 'postman.buses[0].kind=kafka'
refused "is a secret" -f "$WORK/buses.yaml" --set 'postman.buses[0].kafka.sasl\.password=x'
refused "kind is kafka or rabbitmq" -f "$WORK/buses.yaml" --set 'postman.buses[0].kind=nats'
refused "rabbitmq needs its url" -f "$WORK/buses.yaml" --set 'postman.buses[1].rabbitmq.url='
refused "listed twice" -f "$WORK/buses.yaml" --set 'postman.buses[1].name=main'
refused "prefix" -f "$WORK/buses.yaml" --set 'postman.buses[1].prefix=a/b'
refused "needs a name and keys" -f "$WORK/buses.yaml" --set 'postman.peers[0].keys=null'
refused "is a secret" -f "$WORK/buses.yaml" --set 'postman.buses[0].kafka.ssl\.key\.pem=KEY'
refused "is a secret" -f "$WORK/buses.yaml" --set 'postman.buses[0].kafka.sasl\.jaas\.config=x'
refused "is a secret" -f "$WORK/buses.yaml" --set 'postman.buses[0].kafka.sasl\.oauthbearer\.config=x'
refused "holds a password" -f "$WORK/buses.yaml" --set 'postman.buses[1].rabbitmq.url=amqp://u:pw@rabbit/%2f'
refused "holds a password" -f "$WORK/buses.yaml" --set 'postman.buses[1].rabbitmq.url=amqp://alice@acme.com:pw@rabbit/%2f'
render -f "$WORK/buses.yaml" --set 'postman.buses[1].rabbitmq.url=amqp://alice@rabbit:5672/%2f'
has 'url = "amqp://alice@rabbit:5672/%2f"' "a user and a port, no password"
refused "is amqp://" -f "$WORK/buses.yaml" --set 'postman.buses[1].rabbitmq.url=http://rabbit'
refused "leave kafka's own sasl.password_file out" -f "$WORK/buses.yaml" \
    --set 'postman.buses[0].kafka.sasl\.password_file=/f'
printf 'postman:\n  buses:\n    - name: main\n      kind: kafka\n      kafka: {bootstrap.servers: "k:9092", message.max.bytes: 10000000, linger.ms: 0.5}\n' > "$WORK/numbers.yaml"
render -f "$WORK/buses.yaml" -f "$WORK/numbers.yaml"
has '"message.max.bytes" = "10000000"' "a large whole number written out"
has '"linger.ms" = "0.5"' "a fraction as given"
echo "ok: the key, peers and buses"

# Its view for the federated postman UI (decision note 97), proven as the mailbox port is: in a
# mesh by a token from its Secret, on a port of its own; in app mode by the UI's certificate,
# the postman's own also a server's naming its Service; a token there refused; neither: none.
MESH_EU=("${POSTMAN[@]}" --set tls.mode=mesh "${EU[@]}" --set 'postman.deployments[0].url=http://eu:8084')
render "${MESH_EU[@]}"
lacks "http-view" "a mesh postman without a view token"
has "view_port = 8085" "the view port configured"
render "${MESH_EU[@]}" --set postman.view.tokenSecret.name=view --set postman.view.tokenSecret.key=ui
has 'view_token_file = "/etc/schedr/postman-view/ui"' "the view token's file"
has "mountPath: /etc/schedr/postman-view" "the view token mounted"
[ "$(count "name: http-view")" = 2 ] || fail "the view port on the container and the Service"
refused "leave tokenSecret out" "${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=https://eu:8084' \
    --set tls.certManager.issuerRef.name=shared-ca --set postman.view.tokenSecret.name=view
refused "postman.view.port" "${MESH_EU[@]}" --set postman.view.port=70000
render "${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=https://eu:8084' \
    --set tls.certManager.issuerRef.name=shared-ca --set tls.certManager.issuerRef.kind=ClusterIssuer
[ "$(count "name: tls-view")" = 2 ] || fail "app mode: the view port over mTLS"
has '"server auth"' "the postman's certificate a server's too"
has '"t-schedr-postman.ns.svc"' "the postman's certificate naming its Service"
lacks "view_token_file" "app mode: no token"
echo "ok: the view port"

# Codex's review of M5.4h: every name the postman's certificate carries, its Service's too, is
# no other role's, as TLS matches names (case aside): it would pass as the UI on its own view
# port, or as a worker; its Service's full name under clusterDomain; the view port let through
# Istio's policy wherever it is served.
APP_EU=("${POSTMAN[@]}" "${EU[@]}" --set 'postman.deployments[0].url=https://eu:8084'
    --set tls.certManager.issuerRef.name=shared-ca)
refused "the UI's" "${APP_EU[@]}" --namespace ns --set tls.uiName=T-schedr-postman.ns.svc
refused "a worker's own" "${APP_EU[@]}" --namespace ns --set tls.workerName=ns.svc
render "${APP_EU[@]}" --set clusterDomain=corp.internal
has '"t-schedr-postman.ns.svc.corp.internal"' "the Service's full name under clusterDomain"
lacks "svc.cluster.local" "no other cluster domain"
render "${MESH_EU[@]}" "${ISTIO[@]}" --set postman.view.tokenSecret.name=view
has 'ports: \["8085"\]' "the view port through Istio in a mesh"
render "${APP_EU[@]}" "${ISTIO[@]}"
has 'ports: \["8085"\]' "the view port through Istio in app mode"
render "${MESH_EU[@]}" "${ISTIO[@]}"
lacks 'ports: \["8085"\]' "no view port, none let through"
echo "ok: Codex's review of M5.4h"

# A mode ui release over postmen: the federated postman UI, never with deployments.
UI=(--set mode=ui --set tls.mode=mesh)
render "${UI[@]}" --set 'ui.postmen[0].name=acme' --set 'ui.postmen[0].url=http://p.acme:8085' \
    --set 'ui.postmen[0].tokenSecret.name=acme-view' --set 'ui.postmen[0].tokenSecret.key=token'
has "\[\[ui.postmen\]\]" "the postmen in its configuration"
has 'token_file = "/etc/schedr/ui-postman-tokens/0/token"' "a postman's token file"
lacks "\[\[ui.deployments\]\]" "no deployments with postmen"
refused "run one release for each" "${UI[@]}" --set 'ui.postmen[0].name=a' --set 'ui.postmen[0].url=http://p:8085' \
    --set 'ui.deployments[0].name=d' --set 'ui.deployments[0].url=http://d:8080'
refused "listed twice" "${UI[@]}" --set 'ui.postmen[0].name=a' --set 'ui.postmen[0].url=http://p:8085' \
    --set 'ui.postmen[1].name=a' --set 'ui.postmen[1].url=http://q:8085'
refused "needs tls.mode app" "${UI[@]}" --set 'ui.postmen[0].name=a' --set 'ui.postmen[0].url=https://p:8085'
refused "a mode ui release of its own" "${DIST[@]}" --set 'ui.postmen[0].name=a' --set 'ui.postmen[0].url=http://p:8085'
# Grok's security review of M5.4h: a UI's URLs hold no credential (a user, a password, a query,
# a fragment): it would sit in the ConfigMap and go out with every request. A path stays.
for url in 'http://reader:secret@p:8085' 'http://p:8085/?token=secret' 'http://p:8085/#secret'; do
    refused "no user, password, query or fragment" "${UI[@]}" --set 'ui.postmen[0].name=a' --set "ui.postmen[0].url=$url"
    refused "no user, password, query or fragment" "${UI[@]}" --set 'ui.deployments[0].name=d' --set "ui.deployments[0].url=$url"
done
render "${UI[@]}" --set 'ui.deployments[0].name=d' --set 'ui.deployments[0].url=http://gw:80/service/d'
has 'url = "http://gw:80/service/d"' "a gateway's path prefix kept"
echo "ok: the federated postman UI"
echo "test-postman.sh: all passed"
