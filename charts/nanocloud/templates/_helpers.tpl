{{- define "nanocloud.name" -}}{{ .Release.Name }}-nanocloud{{- end -}}
{{- define "nanocloud.labels" -}}
app.kubernetes.io/part-of: nanocloud
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}
{{- define "nanocloud.apiSelector" -}}
app.kubernetes.io/name: nanocloud-api
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
{{- define "nanocloud.pgSelector" -}}
app.kubernetes.io/name: nanocloud-postgres
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
{{- define "nanocloud.image" -}}{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}{{- end -}}
{{- define "nanocloud.handImage" -}}{{ .Values.handImage.repository }}:{{ .Values.handImage.tag | default .Chart.AppVersion }}{{- end -}}
{{- define "nanocloud.dbSecret" -}}
{{- if .Values.postgres.enabled -}}{{ include "nanocloud.name" . }}-db{{- else -}}{{ required "externalDatabase.existingSecret is required when postgres.enabled=false" .Values.externalDatabase.existingSecret }}{{- end -}}
{{- end -}}
{{- define "nanocloud.dbKey" -}}{{ if .Values.postgres.enabled }}DATABASE_URL{{ else }}{{ .Values.externalDatabase.secretKey }}{{ end }}{{- end -}}
{{- define "nanocloud.pgPassword" -}}
{{- if .Values.postgres.password -}}
{{- .Values.postgres.password -}}
{{- else -}}
{{- $existing := lookup "v1" "Secret" .Release.Namespace (printf "%s-db" (include "nanocloud.name" .)) -}}
{{- if and $existing (index $existing.data "POSTGRES_PASSWORD") -}}
{{- index $existing.data "POSTGRES_PASSWORD" | b64dec -}}
{{- else -}}
{{- randAlphaNum 32 -}}
{{- end -}}
{{- end -}}
{{- end -}}
