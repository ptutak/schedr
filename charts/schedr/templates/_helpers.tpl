{{/* The release's name for its objects. */}}
{{- define "schedr.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* The labels every object carries. */}}
{{- define "schedr.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{/* The labels selecting the pod. */}}
{{- define "schedr.selector" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: standalone
{{- end -}}

{{/* The labels selecting one role's pods (the argument: the root context and the role). */}}
{{- define "schedr.roleSelector" -}}
{{- $ctx := index . 0 -}}
app.kubernetes.io/name: {{ $ctx.Chart.Name }}
app.kubernetes.io/instance: {{ $ctx.Release.Name }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end -}}

{{/* standalone, distributed, ui or postman; distributed needs Postgres, ui and postman their deployments. */}}
{{- define "schedr.checkMode" -}}
{{- if not (has .Values.mode (list "standalone" "distributed" "ui" "postman")) -}}
{{- fail (printf "mode %q isn't one of \"standalone\", \"distributed\", \"ui\", \"postman\"" .Values.mode) -}}
{{- end -}}
{{- if and (eq .Values.mode "ui") (not .Values.ui.deployments) (not .Values.ui.postmen) -}}
{{- fail "mode ui shows deployments: list them in ui.deployments (name, url, and tokenSecret where there is no mTLS), or postmen as the federated postman UI in ui.postmen" -}}
{{- end -}}
{{- if not (regexMatch "^[0-9]+$" (printf "%v" .Values.master.replicas)) -}}
{{- fail (printf "master.replicas is a whole number, 0 or more, not `%v`" .Values.master.replicas) -}}
{{- end -}}
{{- if and (ne .Values.mode "distributed") (ne (int .Values.master.replicas) 1) -}}
{{- fail "master.replicas belongs to mode distributed: the other modes run no master pods of their own" -}}
{{- end -}}
{{- if and (eq .Values.mode "distributed") (not (or .Values.database.postgres.host .Values.database.existingSecret)) -}}
{{- fail "mode distributed needs Postgres: set database.postgres.host (or database.existingSecret); SQLite is for one pod" -}}
{{- end -}}
{{- /*
The objects' names fit Kubernetes' 63 characters (B222): distributed's longest is the full
name and `-webserver-ui-port` or `-webserver-mailbox` (18); postman's, `-postman-tls` (12); a
StatefulSet's name leaves 11 for its pods' revision label.
*/ -}}
{{- $fullname := include "schedr.fullname" . -}}
{{- $room := 52 -}}
{{- if eq .Values.mode "distributed" }}{{ $room = 45 }}{{ else if eq .Values.mode "postman" }}{{ $room = 51 }}{{ end -}}
{{- if gt (len $fullname) $room -}}
{{- fail (printf "the release's objects are named after %q (%d characters): mode %s needs %d at most, so that every name fits Kubernetes' 63; install it under a shorter release name" $fullname (len $fullname) .Values.mode $room) -}}
{{- end -}}
{{- end -}}

{{/*
The database URL (the Secret's, else SQLite on the data volume) and the configuration, for
both the migration and schedr.
*/}}
{{- define "schedr.databaseEnv" -}}
{{- $pg := .Values.database.postgres }}
{{- if and .Values.database.existingSecret $pg.host }}
{{- fail "set database.existingSecret (a whole URL) or database.postgres.host, not both" }}
{{- end }}
{{- if and $pg.host .Values.database.notificationsUrlKey }}
{{- fail "database.notificationsUrlKey belongs to database.existingSecret: with database.postgres.host, set database.postgres.notificationsHost" }}
{{- end }}
{{- if $pg.host }}
{{- $query := $pg.params | default "" | trimPrefix "?" }}
{{- $query = ternary (printf "?%s" $query) "" (ne $query "") }}
{{- $secret := required "database.postgres.existingSecret is required with database.postgres.host (its user and password)" $pg.existingSecret }}
# The user and password for the URLs below ($(...) is filled in by Kubernetes).
- name: SCHEDR_DB_USER
  valueFrom:
    secretKeyRef:
      name: {{ $secret }}
      key: {{ $pg.userKey }}
- name: SCHEDR_DB_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $secret }}
      key: {{ $pg.passwordKey }}
- name: SCHEDR_CONFIG__DATABASE__URL
  value: {{ printf "postgres://$(SCHEDR_DB_USER):$(SCHEDR_DB_PASSWORD)@%s:%v/%s%s" $pg.host $pg.port $pg.name $query | quote }}
{{- with $pg.notificationsHost }}
- name: SCHEDR_CONFIG__DATABASE__NOTIFICATIONS_URL
  value: {{ printf "postgres://$(SCHEDR_DB_USER):$(SCHEDR_DB_PASSWORD)@%s:%v/%s%s" . $pg.notificationsPort $pg.name $query | quote }}
{{- end }}
{{- else if .Values.database.existingSecret }}
- name: SCHEDR_CONFIG__DATABASE__URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.database.existingSecret }}
      key: {{ .Values.database.secretKey }}
{{- with .Values.database.notificationsUrlKey }}
- name: SCHEDR_CONFIG__DATABASE__NOTIFICATIONS_URL
  valueFrom:
    secretKeyRef:
      name: {{ $.Values.database.existingSecret }}
      key: {{ . }}
{{- end }}
{{- else }}
- name: SCHEDR_CONFIG__DATABASE__URL
  value: sqlite:///var/lib/schedr/schedr.db
{{- end }}
- name: SCHEDR_CONFIG__DATABASE__NOTIFICATIONS
  value: {{ .Values.database.notifications | quote }}
{{ include "schedr.extraEnv" . }}
{{- end }}

{{/* The configuration of values: config, passEnv, env (every role). */}}
{{- define "schedr.extraEnv" -}}
{{- if and .Values.passEnv (hasKey .Values.config "WORKER__PASS_ENV") }}
{{- fail "set passEnv or config.WORKER__PASS_ENV, not both" }}
{{- end }}
{{- with .Values.passEnv }}
# The variables tasks get from schedr's environment (tasks get a clean one otherwise).
- name: SCHEDR_CONFIG__WORKER__PASS_ENV
  value: {{ toJson . | quote }}
{{- end }}
{{- range $key, $value := .Values.config }}
- name: SCHEDR_CONFIG__{{ $key }}
  value: {{ $value | quote }}
{{- end }}
{{- with .Values.env }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/* The ServiceAccount the pods run as: the chart's, or an existing one. */}}
{{- define "schedr.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- .Values.serviceAccount.name | default (include "schedr.fullname" .) -}}
{{- else -}}
{{- required "serviceAccount.name is required with serviceAccount.create false (an existing ServiceAccount)" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
The ServiceAccount of one role (the argument: the root context and the role) in mode
distributed: the role's own `serviceAccountName`; else, created by the chart, the one named
`serviceAccount.name` shared by every role (as in standalone, so moving keeps the account
anything is bound to), or one per role without a name; else the existing one every role shares.
*/}}
{{- define "schedr.roleServiceAccount" -}}
{{- $ctx := index . 0 -}}
{{- $role := index . 1 -}}
{{- $own := (index $ctx.Values $role).serviceAccountName -}}
{{- if $own -}}
{{- $own -}}
{{- else if and $ctx.Values.serviceAccount.create (not $ctx.Values.serviceAccount.name) -}}
{{- printf "%s-%s" (include "schedr.fullname" $ctx) $role -}}
{{- else -}}
{{- include "schedr.serviceAccountName" $ctx -}}
{{- end -}}
{{- end -}}

{{/* The account the Vault Secrets Operator authenticates as (vault.auth.serviceAccount). */}}
{{- define "schedr.vaultServiceAccount" -}}
{{- if .Values.vault.auth.serviceAccount -}}
{{- .Values.vault.auth.serviceAccount -}}
{{- else if eq .Values.mode "distributed" -}}
{{- include "schedr.roleServiceAccount" (list . "master") -}}
{{- else if and (eq .Values.mode "postman") .Values.postman.serviceAccountName -}}
{{- .Values.postman.serviceAccountName -}}
{{- else -}}
{{- include "schedr.serviceAccountName" . -}}
{{- end -}}
{{- end -}}

{{/* Whether every role runs under its own account (Istio's policies can then tell them apart). */}}
{{- define "schedr.accountsPerRole" -}}
{{- $accounts := list -}}
{{- range $role := list "master" "webserver" "worker" -}}
{{- $accounts = append $accounts (include "schedr.roleServiceAccount" (list $ $role)) -}}
{{- end -}}
{{- if eq (len (uniq $accounts)) 3 }}true{{ end -}}
{{- end -}}

{{/* The pod's security context: fsGroup 0 for the volumes unless set, except on OpenShift. */}}
{{- define "schedr.podSecurityContext" -}}
{{- $podSecurity := deepCopy (.Values.podSecurityContext | default dict) }}
{{- if not (or (hasKey $podSecurity "fsGroup") (.Capabilities.APIVersions.Has "security.openshift.io/v1")) }}
{{- $_ := set $podSecurity "fsGroup" 0 }}
{{- end }}
{{- with $podSecurity }}
securityContext:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/*
A pod's annotations: the role's (the argument: the root context and the role's
podAnnotations), and with istio.enabled in sidecar mode the sidecar's and the proxy's settings,
merged into proxy settings of the role's own (ambient mode has no proxy in the pod).
*/}}
{{- define "schedr.podAnnotations" -}}
{{- $ctx := index . 0 -}}
{{- $annotations := deepCopy (index . 1 | default dict) }}
{{- if and $ctx.Values.istio.enabled (not (include "schedr.istioAmbient" $ctx)) }}
{{- /* schedr starts once its proxy is ready (it reaches the database and the master through
it), and the proxy stays until schedr's connections close: a drain's results still reach the
master and the database (without this a classic sidecar stops 5 s after SIGTERM). */}}
{{- $_ := set $annotations "sidecar.istio.io/inject" "true" }}
{{- $proxy := fromYaml (index $annotations "proxy.istio.io/config" | default "{}") }}
{{- $_ := set $proxy "holdApplicationUntilProxyStarts" true }}
{{- $metadata := $proxy.proxyMetadata | default dict }}
{{- $_ := set $metadata "EXIT_ON_ZERO_ACTIVE_CONNECTIONS" "true" }}
{{- $_ := set $proxy "proxyMetadata" $metadata }}
{{- $_ := set $annotations "proxy.istio.io/config" (toJson $proxy) }}
{{- end }}
{{- with $annotations }}
annotations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/*
The names of the master's gRPC port and the workers' log port, for Istio's protocol detection:
in tls.mode app they carry schedr's own TLS, which a sidecar must pass through (`tls-`), not
parse as gRPC or HTTP.
*/}}
{{- define "schedr.grpcPortName" -}}
{{- ternary "tls-grpc" "grpc" (eq .Values.tls.mode "app") -}}
{{- end -}}
{{- define "schedr.logPortName" -}}
{{- ternary "tls-logs" "http-logs" (eq .Values.tls.mode "app") -}}
{{- end -}}

{{/* The TLS Secret of one role (the argument: the root context and the role). */}}
{{- define "schedr.tlsSecret" -}}
{{- $ctx := index . 0 -}}
{{- $role := index . 1 -}}
{{- (index $ctx.Values.tls.existingSecrets $role) | default (printf "%s-%s-tls" (include "schedr.fullname" $ctx) $role) -}}
{{- end -}}

{{/* The master's host names (its Service), which its certificate names. */}}
{{- define "schedr.masterHosts" -}}
{{- include "schedr.serviceHosts" (list . (printf "%s-master" (include "schedr.fullname" .))) -}}
{{- end -}}

{{/* A Service's host names (the argument: the root context and its name): the name, with its
namespace, under .svc and in full under clusterDomain. A JSON array. */}}
{{- define "schedr.serviceHosts" -}}
{{- $ctx := index . 0 -}}
{{- $name := index . 1 -}}
{{- $ns := $ctx.Release.Namespace -}}
{{- toJson (list $name (printf "%s.%s" $name $ns) (printf "%s.%s.svc" $name $ns) (printf "%s.%s.svc.%s" $name $ns $ctx.Values.clusterDomain)) -}}
{{- end -}}

{{/* The names the postman's certificate carries in tls.mode app: tls.postmanName, a client's
to the mailbox ports, and its Service's, a server's for its view port (decision note 97). A JSON
array. */}}
{{- define "schedr.postmanCertificateNames" -}}
{{- toJson (prepend (fromJsonArray (include "schedr.serviceHosts" (list . (printf "%s-postman" (include "schedr.fullname" .))))) .Values.tls.postmanName) -}}
{{- end -}}

{{/*
Each name the postman's certificate carries is no other role's (agy's fourth review of M5.4d2;
its Service's too, Codex's review of M5.4h), as TLS matches names (ASCII case aside): not the
UI's, which alone may read its view, nor the workers' or a worker's own `<pod>.<workerName>`.
*/}}
{{- define "schedr.checkPostmanCertificate" -}}
{{- $ui := lower .Values.tls.uiName -}}
{{- $worker := lower .Values.tls.workerName -}}
{{- range $name := include "schedr.postmanCertificateNames" . | fromJsonArray -}}
{{- if eq (lower $name) $ui -}}
{{- fail (printf "%q, a name the postman's certificate carries, is another role's name, the UI's (tls.uiName, case aside): it would pass as the UI on the postman's view port; give each its own" $name) -}}
{{- end -}}
{{- if eq (lower $name) $worker -}}
{{- fail (printf "%q, a name the postman's certificate carries, is another role's name, the workers' (tls.workerName, case aside): give each its own" $name) -}}
{{- end -}}
{{- if hasSuffix (printf ".%s" $worker) (lower $name) -}}
{{- fail (printf "%q, a name the postman's certificate carries, is a worker's own certificate name (<pod>.%s): give each its own" $name $.Values.tls.workerName) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Whether mode postman serves its view port (decision note 97): in tls.mode app over mTLS, in
a mesh with its token. "true" or empty. */}}
{{- define "schedr.postmanViewServed" -}}
{{- if and (eq .Values.mode "postman") (or (eq .Values.tls.mode "app") (and .Values.postman.view.tokenSecret .Values.postman.view.tokenSecret.name)) -}}true{{- end -}}
{{- end -}}

{{/* The TLS settings of one role (the argument: the root context and the role), as env. */}}
{{- define "schedr.tlsEnv" -}}
{{- $ctx := index . 0 -}}
- name: SCHEDR_CONFIG__TLS__MODE
  value: {{ $ctx.Values.tls.mode | quote }}
{{- if eq $ctx.Values.tls.mode "app" }}
- name: SCHEDR_CONFIG__TLS__CA
  value: /etc/schedr/tls/ca.crt
- name: SCHEDR_CONFIG__TLS__CERT
  value: /etc/schedr/tls/tls.crt
- name: SCHEDR_CONFIG__TLS__KEY
  value: /etc/schedr/tls/tls.key
- name: SCHEDR_CONFIG__TLS__WORKER_NAME
  value: {{ $ctx.Values.tls.workerName | quote }}
{{- /* Not the postman's: it runs no workers (agy's third review of M5.4d2). */}}
{{- if ne (index . 1) "postman" }}
- name: SCHEDR_CONFIG__TLS__WORKER_IDENTITY
  value: {{ include "schedr.workerIdentity" $ctx | quote }}
{{- end }}
- name: SCHEDR_CONFIG__TLS__UI_NAME
  value: {{ $ctx.Values.tls.uiName | quote }}
- name: SCHEDR_CONFIG__TLS__POSTMAN_NAME
  value: {{ $ctx.Values.tls.postmanName | quote }}
{{- end }}
{{- end -}}

{{/* tls.workerIdentity, checked: certificate needs cert-manager's issuer for the CSI driver. */}}
{{- define "schedr.workerIdentity" -}}
{{- $identity := .Values.tls.workerIdentity | default "role" -}}
{{- if not (has $identity (list "role" "certificate")) -}}
{{- fail (printf "tls.workerIdentity must be role or certificate, not %s" $identity) -}}
{{- end -}}
{{- if and (eq $identity "certificate") (ne .Values.tls.mode "app") -}}
{{- fail "tls.workerIdentity certificate needs tls.mode app: in mesh mode schedr sees no certificate (the workers' service account is their identity)" -}}
{{- end -}}
{{- if and (eq $identity "certificate") (not .Values.tls.certManager.issuerRef.name) -}}
{{- fail "tls.workerIdentity certificate needs tls.certManager.issuerRef: each worker's certificate comes from cert-manager's CSI driver" -}}
{{- end -}}
{{- $identity -}}
{{- end -}}

{{/* Whether `schedr ui` is deployed: mode ui, or mode distributed with ui.enabled. */}}
{{- define "schedr.uiDeployed" -}}
{{- if or (eq .Values.mode "ui") (and (eq .Values.mode "distributed") .Values.ui.enabled) -}}true{{- end -}}
{{- end -}}

{{/*
The Secret holding the token a web UI presents to the webserver (webserver.uiTokenSecret.name;
else, in mode distributed with the UI in tls.mode mesh, the one the chart makes), or nothing.
*/}}
{{- define "schedr.uiTokenSecret" -}}
{{- if .Values.webserver.uiTokenSecret.name -}}
{{- .Values.webserver.uiTokenSecret.name -}}
{{- else if and (include "schedr.uiDeployed" .) (eq .Values.mode "distributed") (eq .Values.tls.mode "mesh") (not (include "schedr.meshUiPort" .)) -}}
{{- printf "%s-ui-token" (include "schedr.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/*
A role's sign-in (the argument: the root context, the auth values, and the configuration's
section: WEBSERVER or UI), as env; the users file from usersSecret, mounted at
/etc/schedr/users (schedr.authVolume).
*/}}
{{- define "schedr.authEnv" -}}
{{- $auth := index . 1 -}}
{{- $section := index . 2 -}}
{{- if not (has $auth.mode (list "none" "proxy_header" "basic")) -}}
{{- fail (printf "%s auth.mode %q isn't one of \"none\", \"proxy_header\", \"basic\"" (lower $section) $auth.mode) -}}
{{- end -}}
{{- if and (eq $auth.mode "basic") (not $auth.usersSecret.name) -}}
{{- fail (printf "%s auth.mode basic needs auth.usersSecret.name (a Secret of `name:bcrypt-hash` lines)" (lower $section)) -}}
{{- end }}
- name: SCHEDR_CONFIG__{{ $section }}__AUTH__MODE
  value: {{ $auth.mode | quote }}
{{- with $auth.identityHeader }}
- name: SCHEDR_CONFIG__{{ $section }}__AUTH__IDENTITY_HEADER
  value: {{ . | quote }}
{{- end }}
{{- if eq $auth.mode "basic" }}
- name: SCHEDR_CONFIG__{{ $section }}__AUTH__USERS_FILE
  value: /etc/schedr/users/{{ $auth.usersSecret.key }}
{{- end }}
- name: SCHEDR_CONFIG__{{ $section }}__AUTH__BEHIND_TLS_PROXY
  value: {{ $auth.behindTlsProxy | quote }}
- name: SCHEDR_CONFIG__{{ $section }}__AUTH__ALLOW_REMOTE
  value: {{ $auth.allowRemote | quote }}
{{- end -}}

{{/* The users Secret's volume for `basic` (the argument: the auth values), or nothing. */}}
{{- define "schedr.authVolume" -}}
{{- if eq .mode "basic" }}
- name: users
  secret:
    secretName: {{ .usersSecret.name }}
{{- end }}
{{- end -}}

{{/* Its mount (the argument: the auth values), or nothing. */}}
{{- define "schedr.authMount" -}}
{{- if eq .mode "basic" }}
- name: users
  mountPath: /etc/schedr/users
  readOnly: true
{{- end }}
{{- end -}}

{{/* tls.mode app or mesh; in app mode, where the certificates come from. */}}
{{- define "schedr.checkTls" -}}
{{- $tls := .Values.tls -}}
{{- if not (has $tls.mode (list "app" "mesh")) -}}
{{- fail (printf "tls.mode %q isn't one of \"app\", \"mesh\"" $tls.mode) -}}
{{- end -}}
{{- if eq $tls.mode "app" -}}
{{- $roles := list "master" "webserver" "worker" -}}
{{- if and (eq .Values.mode "distributed") (include "schedr.uiDeployed" .) }}{{ $roles = append $roles "ui" }}{{ end -}}
{{- $given := 0 -}}
{{- range $role := $roles -}}
{{- if index $tls.existingSecrets $role }}{{ $given = add1 $given }}{{ end -}}
{{- end -}}
{{- if and (gt $given 0) (lt $given (len $roles)) -}}
{{- fail (printf "tls.existingSecrets: set all of %s, or none" (join ", " $roles)) -}}
{{- end -}}
{{- if and (eq $given 0) (not $tls.certManager.issuerRef.name) (not $tls.generate) -}}
{{- fail "tls.mode app needs certificates: tls.existingSecrets, tls.certManager.issuerRef, or tls.generate (or tls.mode mesh behind a service mesh)" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* One of initContainer, onStart. */}}
{{- define "schedr.checkMigration" -}}
{{- if not (has .Values.migration (list "initContainer" "onStart")) -}}
{{- fail (printf "migration %q isn't one of \"initContainer\", \"onStart\"" .Values.migration) -}}
{{- end -}}
{{- end -}}

{{/*
The API version of Istio's `networking` or `security` group (the argument's first item): v1
where the cluster serves it (Istio 1.22 on), else v1beta1 (older Istio, OpenShift Service Mesh
2).
*/}}
{{- define "schedr.istioApi" -}}
{{- $group := printf "%s.istio.io" (index . 0) -}}
{{- $ctx := index . 1 -}}
{{- if $ctx.Capabilities.APIVersions.Has (printf "%s/v1" $group) -}}
{{- printf "%s/v1" $group -}}
{{- else -}}
{{- printf "%s/v1beta1" $group -}}
{{- end -}}
{{- end -}}

{{/* gitSync.credentials: a known type, with its Secret. */}}
{{- define "schedr.checkGitCredentials" -}}
{{- $git := .Values.gitSync.credentials -}}
{{- if not (has $git.type (list "" "token" "ssh")) -}}
{{- fail (printf "gitSync.credentials.type %q isn't one of \"token\", \"ssh\" (or empty: a public repository)" $git.type) -}}
{{- end -}}
{{- if and $git.type (not $git.secret) -}}
{{- fail "gitSync.credentials.secret is required with gitSync.credentials.type" -}}
{{- end -}}
{{- end -}}

{{/*
The fork server for the DAG interpreter (`config.DAGS__INTERPRETER`, default `python`;
worker.forkServer): its table form through the environment, the preload list as JSON. An
interpreter configured in `config` too is refused: the chart's path would replace it.
*/}}
{{- define "schedr.forkServerEnv" -}}
{{- with .Values.worker.forkServer }}
{{- if and .enabled (ne (toString .enabled) "false") }}
{{- $interpreter := (index $.Values.config "DAGS__INTERPRETER") | default "python" }}
{{- /* An environment variable's name can't hold `-`; written `_`, the loader would read another name (B205). */}}
{{- if not (regexMatch "^[A-Za-z0-9_]+$" $interpreter) }}
{{- fail (printf "config.DAGS__INTERPRETER %q: the fork server's interpreter is named in environment variables, so use letters, digits and `_` only" $interpreter) }}
{{- end }}
{{- $name := $interpreter | upper }}
{{- range $key, $_ := $.Values.config }}
{{- if or (eq $key (printf "INTERPRETERS__%s" $name)) (hasPrefix (printf "INTERPRETERS__%s__" $name) $key) }}
{{- fail (printf "config.%s sets the DAG interpreter, which worker.forkServer sets too: set worker.forkServer.enabled=false and configure it in config (path, fork_server, preload), or drop config.%s and use worker.forkServer.path" $key $key) }}
{{- end }}
{{- end }}
- name: SCHEDR_CONFIG__INTERPRETERS__{{ $name }}__PATH
  value: {{ .path | quote }}
- name: SCHEDR_CONFIG__INTERPRETERS__{{ $name }}__FORK_SERVER
  value: "true"
- name: SCHEDR_CONFIG__INTERPRETERS__{{ $name }}__PRELOAD
  value: {{ toJson .preload | quote }}
{{- end }}
{{- end }}
{{- end }}

{{/* A list's items quoted and comma-separated ("8080", "8083"), for a YAML flow list. */}}
{{- define "schedr.quotedList" -}}
{{- $quoted := list -}}
{{- range . }}{{ $quoted = append $quoted (. | toString | quote) }}{{ end -}}
{{- join ", " $quoted -}}
{{- end -}}

{{/*
Whether the webserver's UI port trusts the mesh (decision 40A: [webserver] ui_port_in_mesh):
mode distributed in tls.mode mesh with Istio's AuthorizationPolicy, the UI's account shared with
no other role, so the policy can admit only the UI's pods there. Else, in mesh
mode, the UI proves itself by the token.
*/}}
{{- define "schedr.meshUiPort" -}}
{{- $istio := .Values.istio -}}
{{- /* No UI deployed here: the port for other releases' UIs (ui.principals), no account of
its own asked for (agy's third and fourth reviews of M5.4d2). */ -}}
{{- if not (include "schedr.uiDeployed" .) -}}
{{- if and (eq .Values.mode "distributed") (eq .Values.tls.mode "mesh") $istio.enabled $istio.authorizationPolicy.enabled $istio.authorizationPolicy.ui.principals -}}true{{- end -}}
{{- else -}}
{{- $others := list -}}
{{- range $role := list "master" "webserver" "worker" -}}
{{- $others = append $others (include "schedr.roleServiceAccount" (list $ $role)) -}}
{{- end -}}
{{- $uiAccount := include "schedr.roleServiceAccount" (list . "ui") -}}
{{- if and (eq .Values.mode "distributed") (eq .Values.tls.mode "mesh") $istio.enabled $istio.authorizationPolicy.enabled (not (has $uiAccount $others)) -}}true{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The UI's sign-in: ui.auth, or webserver.auth when ui.auth.mode is empty (one sign-in for the
release). In mode distributed with the UI, only the pairs of decision 41A: the same mode as the
webserver's, or any with the webserver's none (its API kept internal).
*/}}
{{- define "schedr.uiAuth" -}}
{{- $auth := .Values.ui.auth -}}
{{- if not $auth.mode }}{{ $auth = .Values.webserver.auth }}{{ end -}}
{{- if and (eq .Values.mode "distributed") (include "schedr.uiDeployed" .) -}}
{{- $api := .Values.webserver.auth.mode -}}
{{- if not (or (eq $api "none") (eq $api $auth.mode)) -}}
{{- fail (printf "ui.auth.mode %s with webserver.auth.mode %s: the UI must sign people in as the API does, or the API be none (kept internal; decision 41A). Leave ui.auth.mode empty for the webserver's" $auth.mode $api) -}}
{{- end -}}
{{- end -}}
{{- toJson $auth -}}
{{- end -}}

{{/* Whether the release is a deployment of its own (standalone or distributed): not mode ui or
postman, which only reach other releases. */}}
{{- define "schedr.isDeployment" -}}
{{- if has .Values.mode (list "standalone" "distributed") }}true{{ end -}}
{{- end -}}

{{/*
How the mailbox port proves a postman (decision note 85), with mailbox.enabled: certificate
(distributed, tls.mode app: naming tls.postmanName); mesh (distributed, tls.mode mesh, Istio's
policy on and the postmen's accounts in istio.authorizationPolicy.mailbox.principals: the port
trusts the mesh); token (everywhere else, a standalone always: mailbox.tokenSecret). Empty: no
mailbox port.
*/}}
{{/*
The names each role's certificate carries in mode distributed, tls.mode app (tls.yaml issues
them): the master's its Service's, the webserver's also the release's Service where the UI and
the postman reach it, the workers' tls.workerName (with tls.workerIdentity certificate each
worker's own `<pod>.<workerName>` too), the UI's tls.uiName. A JSON object, role to names.
*/}}
{{- define "schedr.certificateNames" -}}
{{- $fullname := include "schedr.fullname" . -}}
{{- $ns := .Release.Namespace -}}
{{- toJson (dict
  "master" (fromJsonArray (include "schedr.masterHosts" .))
  "webserver" (list (printf "%s-webserver" $fullname) $fullname (printf "%s.%s" $fullname $ns) (printf "%s.%s.svc" $fullname $ns) (printf "%s.%s.svc.%s" $fullname $ns .Values.clusterDomain))
  "worker" (list .Values.tls.workerName)
  "ui" (list .Values.tls.uiName)) -}}
{{- end -}}

{{/*
tls.postmanName is no name another certificate of the release carries, as TLS matches names
(ASCII case aside), nor a worker's own `<pod>.<workerName>` (Grok's second and agy's third
reviews of M5.4d2): its holder would pass as the postman on the mailbox port, which a webserver
in tls.mode app serves whether or not mailbox.enabled puts it on the Service.
*/}}
{{- define "schedr.checkPostmanName" -}}
{{- if and (eq .Values.mode "distributed") (eq .Values.tls.mode "app") -}}
{{- $postman := lower .Values.tls.postmanName -}}
{{- range $role, $names := include "schedr.certificateNames" . | fromJson -}}
{{- range $name := $names -}}
{{- if eq (lower $name) $postman -}}
{{- fail (printf "tls.postmanName %q is a name the %s's certificate carries (%s; case aside): it would pass as the postman on the mailbox port; give the postman a name of its own" $.Values.tls.postmanName $role $name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if hasSuffix (printf ".%s" (lower .Values.tls.workerName)) $postman -}}
{{- fail (printf "tls.postmanName %q is a worker's own certificate name (<pod>.%s): give the postman a name of its own" .Values.tls.postmanName .Values.tls.workerName) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "schedr.mailboxProof" -}}
{{- if and .Values.mailbox.enabled (include "schedr.isDeployment" .) -}}
{{- $istio := .Values.istio -}}
{{- /* Rendered into Istio's rules whatever the proof: checked whatever it is. */ -}}
{{- if $istio.authorizationPolicy.mailbox.principals }}{{ include "schedr.checkMailboxPrincipals" . }}{{ end -}}
{{- if and (eq .Values.mode "distributed") (eq .Values.tls.mode "app") -}}
{{- if .Values.mailbox.tokenSecret.name -}}
{{- fail "mailbox.tokenSecret.name: in tls.mode app the postman's certificate proves it on the mailbox port, and a port takes one proof: leave the token's Secret out" -}}
{{- end -}}
{{- if not (or .Values.tls.existingSecrets.master .Values.tls.certManager.issuerRef.name) -}}
{{- fail "mailbox.enabled with tls.mode app: this release's certificates are generated, under a CA whose key isn't kept, so no postman can get a certificate it trusts (Grok's review of M5.4d2). Give certificates from a CA the postman shares (tls.existingSecrets, or tls.certManager.issuerRef an issuer the releases share), or use tls.mode mesh" -}}
{{- end -}}
certificate
{{- else if and (eq .Values.mode "distributed") (eq .Values.tls.mode "mesh") $istio.enabled $istio.authorizationPolicy.enabled $istio.authorizationPolicy.mailbox.principals -}}
{{- if .Values.mailbox.tokenSecret.name -}}
{{- fail "mailbox.tokenSecret.name: the mesh proves the postman here (istio.authorizationPolicy.mailbox.principals), and a port takes one proof: leave the token's Secret out, or the principals" -}}
{{- end -}}
mesh
{{- else -}}
{{- if not .Values.mailbox.tokenSecret.name -}}
{{- fail (printf "mailbox.enabled: the mailbox port takes the postman's token here (%s): set mailbox.tokenSecret.name, a Secret holding it (the postman's release holds the same value)%s" (ternary "a standalone has no mTLS" "tls.mode mesh without Istio's policy and istio.authorizationPolicy.mailbox.principals" (eq .Values.mode "standalone")) (ternary "" ", or list the postmen's accounts in istio.authorizationPolicy.mailbox.principals with Istio's policy on" (eq .Values.mode "standalone"))) -}}
{{- end -}}
token
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The mailbox port's callers in the mesh (decision note 85, as D40 asks of the UI port): a list of
the postmen's accounts, `<trust domain>/ns/<namespace>/sa/<account>` (the trust domain may be
`*`), never `*` nor a wildcard namespace or account, and none of this release's own roles'
accounts, which would let its workers' tasks reach a port nothing in schedr guards.
*/}}
{{- define "schedr.checkMailboxPrincipals" -}}
{{- $principals := .Values.istio.authorizationPolicy.mailbox.principals -}}
{{- if not (kindIs "slice" $principals) -}}
{{- fail "istio.authorizationPolicy.mailbox.principals is a list of the postmen's accounts, e.g. [cluster.local/ns/msg/sa/acme-postman]" -}}
{{- end -}}
{{- /* The accounts its pods run as: each deployed role's (a role without one of its own falls
back to the shared), or standalone's one (agy's third review of M5.4d2). */ -}}
{{- $own := list -}}
{{- if eq .Values.mode "distributed" -}}
{{- $roles := list "master" "webserver" "worker" -}}
{{- if include "schedr.uiDeployed" . }}{{ $roles = append $roles "ui" }}{{ end -}}
{{- range $role := $roles -}}
{{- $own = append $own (include "schedr.roleServiceAccount" (list $ $role)) -}}
{{- end -}}
{{- else -}}
{{- $own = list (include "schedr.serviceAccountName" .) -}}
{{- end -}}
{{- range $p := $principals -}}
{{- if not (and (kindIs "string" $p) (regexMatch "^(\\*|[^*/\\s]+)/ns/[^*/\\s]+/sa/[^*/\\s]+$" $p)) -}}
{{- fail (printf "istio.authorizationPolicy.mailbox.principals: %q isn't one postman's account, <trust domain>/ns/<namespace>/sa/<account> (no other wildcard than the trust domain's *)" (printf "%v" $p)) -}}
{{- end -}}
{{- range $account := uniq $own -}}
{{- if hasSuffix (printf "/ns/%s/sa/%s" $.Release.Namespace $account) $p -}}
{{- fail (printf "istio.authorizationPolicy.mailbox.principals: %q is this release's own account (%s): its pods would reach the mailbox port, which nothing in schedr guards in the mesh; give the postman an account of its own" $p $account) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* A token file's key in its Secret: the key given, or `token`. */}}
{{- define "schedr.tokenKey" -}}
{{- /* Empty or missing only: a key 0 is the key "0" (Grok's third review of M5.4d2); a whole
number from a values file written out, not as 1e+06 (agy's fourth). */ -}}
{{- $key := "" -}}
{{- if kindIs "float64" . }}{{ $key = ternary (printf "%d" (int64 .)) (toString .) (eq (floor .) .) }}
{{- else if not (kindIs "invalid" .) }}{{ $key = toString . }}{{ end -}}
{{- $key | default "token" -}}
{{- end -}}

{{/*
A Secret's token as a volume (the argument: the volume's name, the Secret, the key): only that
key mounted, so a Secret holding several deployments' tokens gives each pod its own alone.
*/}}
{{- define "schedr.tokenVolume" -}}
{{- $key := include "schedr.tokenKey" (index . 2) -}}
- name: {{ index . 0 }}
  secret:
    secretName: {{ index . 1 | quote }}
    items:
      - key: {{ $key | quote }}
        path: {{ $key | quote }}
{{- end -}}
