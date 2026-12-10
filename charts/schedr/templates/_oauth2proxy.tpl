{{/*
oauth2-proxy in the pods people reach, without a mesh (decision 548): the proxy a container
beside schedr, holding the port's name the Service targets (http-api, http-ui); schedr on
127.0.0.1 behind it, in proxy_header mode, taking the name the proxy passes on.
*/}}

{{/* Whether oauth2-proxy runs in the pods people reach: on, and no mesh. */}}
{{- define "schedr.oauth2ProxyInPod" -}}
{{- if and .Values.oauth2Proxy.enabled (not .Values.istio.enabled) -}}true{{- end -}}
{{- end -}}

{{/*
A role's auth behind the proxy in its pod (the argument: the root context, the role's auth
values, its name for messages), as YAML: proxy_header from loopback only, naming the user by a
header the proxy sets and strips from what a person sends: any other a signed-in person could set
themselves, naming anyone (Codex's review of M5.5b).
*/}}
{{- define "schedr.authBehindProxy" -}}
{{- $auth := index . 1 -}}
{{- $what := index . 2 -}}
{{- if not (has $auth.mode (list "" "none" "proxy_header")) -}}
{{- fail (printf "%s.auth.mode %q with oauth2Proxy in the pod: the proxy signs people in, schedr takes the name it passes on (proxy_header); leave the mode none or proxy_header" $what $auth.mode) -}}
{{- end -}}
{{- if not (has (lower $auth.identityHeader) (list "" "x-forwarded-user" "x-forwarded-email" "x-forwarded-preferred-username")) -}}
{{- fail (printf "%s.auth.identityHeader %q with oauth2Proxy in the pod: only a header the proxy sets and strips from what a person sends names the user (X-Forwarded-User, the default; X-Forwarded-Email; X-Forwarded-Preferred-Username); a person could send %s themselves" $what $auth.identityHeader $auth.identityHeader) -}}
{{- end -}}
mode: proxy_header
identityHeader: {{ $auth.identityHeader | quote }}
usersSecret:
  name: {{ $auth.usersSecret.name | quote }}
  key: {{ $auth.usersSecret.key | quote }}
behindTlsProxy: {{ $auth.behindTlsProxy }}
allowRemote: false
{{- end -}}

{{/*
The proxy's container (the argument: the root context, the port schedr listens on in the pod,
the name of the port the Service targets).
*/}}
{{- define "schedr.oauth2ProxyContainer" -}}
{{- $root := index . 0 -}}
{{- $port := index . 1 -}}
{{- $portName := index . 2 -}}
{{- include "schedr.checkOauth2ProxyInPod" $root -}}
{{- with $root.Values.oauth2Proxy -}}
{{- $issuer := required "oauth2Proxy.issuer: the OIDC issuer, e.g. https://keycloak.example.com/realms/main" .issuer -}}
{{- $redirect := required "oauth2Proxy.redirectUrl: where the issuer sends the person back, https://<host><prefix>/oauth2/callback" .redirectUrl -}}
{{- $secret := required "oauth2Proxy.existingSecret: a Secret with client-id, client-secret and cookie-secret" .existingSecret }}
- name: oauth2-proxy
  image: "{{ .image.repository }}:{{ .image.tag }}{{ with .image.digest }}@{{ . }}{{ end }}"
  imagePullPolicy: {{ .image.pullPolicy }}
  args:
    - --http-address=0.0.0.0:4180
    - --provider={{ .provider }}
    - --oidc-issuer-url={{ $issuer }}
    - --redirect-url={{ $redirect }}
    - --code-challenge-method=S256
    # schedr in this pod, on 127.0.0.1 alone: the proxy the only way in.
    - --upstream=http://127.0.0.1:{{ $port }}/
    # The issuer's tokens as `Authorization: Bearer`, for the API and the CLI: let through
    # once the proxy verified them (its issuer, audience the client, signature, expiry).
    - --skip-jwt-bearer-tokens=true
    # Who it is, to schedr: X-Forwarded-User, the person's e-mail (the issuer's subject ID
    # where the token has none; Grok's review of M5.5b: by default the subject ID alone); a
    # client's own copies dropped.
    - --pass-user-headers=true
    - --prefer-email-to-user=true
    - --skip-auth-strip-headers=true
    - --cookie-refresh={{ .cookieRefresh }}
    - --cookie-expire={{ .cookieExpire }}
    - --cookie-secure={{ .cookieSecure }}
    - --cookie-samesite=lax
    {{- range required "oauth2Proxy.emailDomains: who may sign in, e.g. [\"*\"] or [example.com]" .emailDomains }}
    - --email-domain={{ . }}
    {{- end }}
    - --skip-provider-button=true
    - --reverse-proxy=true
    - --scope={{ .scope }}
    {{- range .extraArgs }}
    - {{ . }}
    {{- end }}
  env:
    - name: OAUTH2_PROXY_CLIENT_ID
      valueFrom: {secretKeyRef: {name: {{ $secret }}, key: client-id}}
    - name: OAUTH2_PROXY_CLIENT_SECRET
      valueFrom: {secretKeyRef: {name: {{ $secret }}, key: client-secret}}
    - name: OAUTH2_PROXY_COOKIE_SECRET
      valueFrom: {secretKeyRef: {name: {{ $secret }}, key: cookie-secret}}
  ports:
    - name: {{ $portName }}
      containerPort: 4180
  readinessProbe:
    httpGet: {path: /ping, port: {{ $portName }}}
  livenessProbe:
    httpGet: {path: /ping, port: {{ $portName }}}
  resources:
    {{- toYaml .resources | nindent 4 }}
  securityContext:
    runAsNonRoot: true
    allowPrivilegeEscalation: false
    readOnlyRootFilesystem: true
    capabilities: {drop: [ALL]}
{{- end -}}
{{- end -}}

{{/*
What the proxy in the pod can't sit beside (Codex's review of M5.5b): a UI calling the API port
with its token (distributed with the UI in tls.mode mesh; a standalone's uiTokenSecret for a UI
elsewhere): the proxy would send its calls to sign-in; and one of schedr's ports on the
proxy's own, 4180.
*/}}
{{- define "schedr.checkOauth2ProxyInPod" -}}
{{- if and (eq .Values.mode "distributed") (include "schedr.uiDeployed" .) (ne .Values.tls.mode "app") -}}
{{- fail "oauth2Proxy without a mesh, the UI deployed: set tls.mode app. In tls.mode mesh the UI calls the webserver's API port with its token, which the proxy in front of it sends to sign-in; in app mode it calls the webserver's UI port over mTLS" -}}
{{- end -}}
{{- if .Values.webserver.uiTokenSecret.name -}}
{{- fail "oauth2Proxy without a mesh: webserver.uiTokenSecret can't be used: a UI elsewhere calls the API port with that token, which the proxy in front of it sends to sign-in" -}}
{{- end -}}
{{- /* What the proxy in the pod sets for schedr, not to be set again in config or env:
appended after it in a role's environment, the operator's would win, reopening the port around
the proxy or letting a client name the user (Grok's review of M5.5b). However spelled, as the
configuration's loader takes it: any case, `.` for `__`, or a section above the setting
(`WEBSERVER__AUTH`, `UI`) holding it (Codex's third round of M5.5b). */ -}}
{{- $owned := list "ui__bind" "ui__auth__mode" "ui__auth__allow_remote" "ui__auth__identity_header" "webserver__api_bind" "webserver__auth__mode" "webserver__auth__allow_remote" "webserver__auth__identity_header" -}}
{{- $keys := list -}}
{{- range $key, $_ := .Values.config -}}
{{- $keys = append $keys (list (printf "config.%s" $key) $key) -}}
{{- end -}}
{{- range .Values.env -}}
{{- $name := .name | default "" -}}
{{- if hasPrefix "schedr_config__" (lower $name) -}}
{{- $keys = append $keys (list (printf "env %s" $name) (substr 15 (len $name) $name)) -}}
{{- end -}}
{{- end -}}
{{- range $entry := $keys -}}
{{- $key := index $entry 1 | lower | replace "." "__" -}}
{{- range $owned -}}
{{- if or (eq $key .) (hasPrefix (printf "%s__" $key) .) -}}
{{- fail (printf "oauth2Proxy without a mesh sets %s itself (schedr behind the proxy, on 127.0.0.1, in proxy_header mode): leave %s out (the identity header: webserver.auth.identityHeader, ui.auth.identityHeader)" . (index $entry 0)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $name, $port := dict "apiPort" .Values.service.apiPort "uiPort" .Values.service.uiPort "opsPort" .Values.service.opsPort "mailboxPort" .Values.service.mailboxPort "webserverUiPort" .Values.service.webserverUiPort -}}
{{- if eq (int $port) 4180 -}}
{{- fail (printf "oauth2Proxy without a mesh: service.%s is 4180, the proxy's own port in the pod; choose another" $name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
