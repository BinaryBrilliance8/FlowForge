{{- define "flow.base" -}}
{{- printf "%s-flowforge" (.Release.Name | trunc 37 | trimSuffix "-") -}}
{{- end -}}
{{- define "flow.labels" -}}
app.kubernetes.io/name: flowforge
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

