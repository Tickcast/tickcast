{{/* Name of the chart, or nameOverride. */}}
{{- define "tickcast.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Name of the release's objects. */}}
{{- define "tickcast.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "tickcast.selectorLabels" -}}
app.kubernetes.io/name: {{ include "tickcast.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "tickcast.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "tickcast.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/* The Secret that holds the sensitive settings. */}}
{{- define "tickcast.secretName" -}}
{{- default (include "tickcast.fullname" .) .Values.auth.existingSecret }}
{{- end }}

{{/* Whether the chart creates that Secret itself. */}}
{{- define "tickcast.createSecret" -}}
{{- if and (not .Values.auth.existingSecret) (or .Values.auth.jwtSecret .Values.auth.apiKey .Values.redis.url .Values.cluster.redisUrl .Values.pusher.appSecret .Values.pusher.webhook.url) }}true{{ end }}
{{- end }}

{{/*
Refuses settings that would start a server that cannot work, or one that is
open by accident, with a message saying what to change.
*/}}
{{- define "tickcast.validate" -}}
{{- if not .Values.auth.dev }}
{{- if and (not .Values.auth.existingSecret) (or (not .Values.auth.jwtSecret) (not .Values.auth.apiKey)) }}
{{- fail "set auth.jwtSecret and auth.apiKey, or auth.existingSecret; auth.dev=true runs without them, for development only" }}
{{- end }}
{{- end }}
{{- if and (gt (int .Values.replicaCount) 1) (not .Values.redis.enabled) (not .Values.cluster.enabled) }}
{{- fail "replicaCount above 1 needs cluster.enabled, so that the replicas share their channels (or redis.enabled, with every message published through Redis)" }}
{{- end }}
{{- if and .Values.cluster.enabled .Values.redis.enabled }}
{{- fail "cluster.enabled and redis.enabled cannot be combined: in a cluster, publish through the HTTP API of any replica" }}
{{- end }}
{{- if and .Values.cluster.enabled (not .Values.cluster.redisUrl) (not .Values.auth.existingSecret) }}
{{- fail "cluster.enabled needs cluster.redisUrl, or cluster-redis-url in auth.existingSecret" }}
{{- end }}
{{- if and .Values.redis.enabled (not .Values.redis.url) (not .Values.auth.existingSecret) }}
{{- fail "redis.enabled needs redis.url, or redis-url in auth.existingSecret" }}
{{- end }}
{{- if .Values.pusher.enabled }}
{{- if or (not .Values.pusher.appId) (not .Values.pusher.appKey) }}
{{- fail "pusher.enabled needs pusher.appId and pusher.appKey" }}
{{- end }}
{{- if and (not .Values.pusher.appSecret) (not .Values.auth.existingSecret) }}
{{- fail "pusher.enabled needs pusher.appSecret, or pusher-app-secret in auth.existingSecret" }}
{{- end }}
{{- /* Pusher's API publishes to the replica it reaches, and presence lists live in each replica. */}}
{{- if and (gt (int .Values.replicaCount) 1) (not .Values.cluster.enabled) }}
{{- fail "pusher.enabled with replicaCount above 1 needs cluster.enabled: without it, an event sent through Pusher's API reaches only the replica that received it" }}
{{- end }}
{{- if and .Values.pusher.webhook.enabled (not .Values.pusher.webhook.url) (not .Values.auth.existingSecret) }}
{{- fail "pusher.webhook.enabled needs pusher.webhook.url, or pusher-webhook-url in auth.existingSecret" }}
{{- end }}
{{- /* Each replica counts only its own subscribers. */}}
{{- if and .Values.cluster.enabled .Values.pusher.webhook.enabled (or (has "channel_occupied" .Values.pusher.webhook.events) (has "channel_vacated" .Values.pusher.webhook.events)) }}
{{- fail "pusher.webhook.events: channel_occupied and channel_vacated are not available with cluster.enabled yet" }}
{{- end }}
{{- end }}
{{- end }}
