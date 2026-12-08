{{- define "ytmp3.fullname" -}}
{{- default .Release.Name .Values.fullnameOverride | trunc 40 | trimSuffix "-" -}}
{{- end -}}

{{- define "ytmp3.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
app.kubernetes.io/part-of: ytmp3
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Values.image.tag | quote }}
{{- end -}}

{{- define "ytmp3.selector" -}}
app.kubernetes.io/name: {{ .component }}
app.kubernetes.io/instance: {{ include "ytmp3.fullname" .root }}
{{- end -}}

{{- define "ytmp3.componentLabels" -}}
{{ include "ytmp3.labels" .root }}
{{ include "ytmp3.selector" . }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "ytmp3.image" -}}
{{ printf "%s/%s-%s:%s" .root.Values.image.registry .root.Values.image.prefix .component .root.Values.image.tag }}
{{- end -}}

{{- define "ytmp3.kafkaBootstrap" -}}
{{ printf "%s-kafka.%s.svc.cluster.local:9092" (include "ytmp3.fullname" .) .Release.Namespace }}
{{- end -}}

{{- define "ytmp3.antiAffinity" -}}
podAntiAffinity:
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{- include "ytmp3.selector" . | nindent 12 }}
{{- end -}}

{{- define "ytmp3.podCommon" -}}
serviceAccountName: {{ include "ytmp3.fullname" .root }}-{{ .component }}
automountServiceAccountToken: false
{{- with .root.Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
securityContext:
  {{- toYaml .root.Values.podSecurityContext | nindent 2 }}
affinity:
  {{- include "ytmp3.antiAffinity" . | nindent 2 }}
nodeSelector:
  kubernetes.io/os: linux
{{- end -}}
