{{/* Expand the chart name. */}}
{{- define "agui-harness-server.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Build a fully qualified application name. */}}
{{- define "agui-harness-server.fullname" -}}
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

{{- define "agui-harness-server.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "agui-harness-server.labels" -}}
helm.sh/chart: {{ include "agui-harness-server.chart" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: agui-harness-server
{{- end }}

{{- define "agui-harness-server.image" -}}
{{- if .registry }}{{ .registry }}/{{ .repository }}{{ else }}{{ .repository }}{{ end }}:{{ .tag }}
{{- end }}

{{- define "agui-harness-server.controlName" -}}
{{- printf "%s-control" (include "agui-harness-server.fullname" .) }}
{{- end }}

{{- define "agui-harness-server.workerName" -}}
{{- printf "%s-worker" (include "agui-harness-server.fullname" .) }}
{{- end }}

{{- define "agui-harness-server.databaseUrl" -}}
{{- if eq .Values.database.type "sqlite" }}sqlite+aiosqlite:////data/harness.db{{- end }}
{{- end }}

{{- define "agui-harness-server.temporalHost" -}}
{{- default (printf "%s-temporal-frontend:7233" .Release.Name) .Values.alwaysOn.temporalHost }}
{{- end }}
