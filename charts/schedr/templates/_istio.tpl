{{/* Pieces of the Istio objects (istio.yaml). */}}

{{/* An AuthorizationPolicy's rule: anything from the release's namespace, with sameNamespace. */}}
{{- define "schedr.istioSameNamespaceRule" -}}
{{- if .Values.istio.authorizationPolicy.sameNamespace }}
# Anything from this namespace, to any port.
- from:
    - source:
        namespaces: [{{ .Release.Namespace | quote }}]
{{- end }}
{{- end -}}

{{/* An AuthorizationPolicy's rule: the ops port, from authorizationPolicy.ops.namespaces. */}}
{{- define "schedr.istioOpsRule" -}}
{{- with .Values.istio.authorizationPolicy.ops.namespaces }}
# The ops port, from these namespaces.
- from:
    - source:
        namespaces:
          {{- toYaml . | nindent 10 }}
  to:
    - operation:
        ports: [{{ $.Values.service.opsPort | quote }}]
{{- else }}
# The ops port: for everyone.
- to:
    - operation:
        ports: [{{ .Values.service.opsPort | quote }}]
{{- end }}
{{- end -}}

{{/* Ambient mode (decision 545): istio.mode, ambient or sidecar. */}}
{{- define "schedr.istioAmbient" -}}
{{- $mode := .Values.istio.mode | default "ambient" -}}
{{- if not (has $mode (list "ambient" "sidecar")) -}}
{{- fail (printf "istio.mode: %q is neither ambient nor sidecar" $mode) -}}
{{- end -}}
{{- if eq $mode "ambient" }}true{{ end -}}
{{- end -}}

{{/* A pod's label for the mesh, with istio.enabled: ambient's, or the sidecar's (the label for
Istio; the annotation, schedr.podAnnotations, for OpenShift Service Mesh 2). */}}
{{- define "schedr.istioPodLabel" -}}
{{- if .Values.istio.enabled }}
{{- if include "schedr.istioAmbient" . }}
istio.io/dataplane-mode: ambient
{{- else }}
sidecar.istio.io/inject: "true"
{{- end }}
{{- end }}
{{- end -}}

{{/* The waypoint's name, when ambient mode's policies need one (the API's or the UI's pods
with authorizationPolicy or requestAuthentication on); empty otherwise. */}}
{{- define "schedr.istioWaypoint" -}}
{{- $istio := .Values.istio -}}
{{- if and (include "schedr.istioAmbient" .) (or $istio.authorizationPolicy.enabled $istio.requestAuthentication.enabled) (or (include "schedr.isDeployment" .) (include "schedr.uiDeployed" .)) -}}
{{- if and (not $istio.waypoint.create) (not $istio.waypoint.name) -}}
{{- fail "istio.waypoint.create is false: name the namespace's waypoint in istio.waypoint.name (its Gateway), or let the chart make one (create: true)" -}}
{{- end -}}
{{- $istio.waypoint.name | default (printf "%s-waypoint" (include "schedr.fullname" .)) -}}
{{- end -}}
{{- end -}}

{{/* A Service's labels binding it to the waypoint, where there is one: the mesh's calls, and
the ingress gateway's (which otherwise go straight to the pods, around the waypoint's checks). */}}
{{- define "schedr.istioUseWaypoint" -}}
{{- with include "schedr.istioWaypoint" . }}
istio.io/use-waypoint: {{ . }}
istio.io/ingress-use-waypoint: "true"
{{- end }}
{{- end -}}

{{/* What a policy applies to (the argument: the root context, the pods' selector, their
Service's name): with a waypoint, the Service, enforced there (targetRefs); else the pods. */}}
{{- define "schedr.istioTarget" -}}
{{- $ctx := index . 0 -}}
{{- if include "schedr.istioWaypoint" $ctx }}
targetRefs:
  - kind: Service
    group: ""
    name: {{ index . 2 }}
{{- else }}
selector:
  matchLabels:
    {{- index . 1 | nindent 4 }}
{{- end }}
{{- end -}}
