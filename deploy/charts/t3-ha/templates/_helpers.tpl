{{- define "t3-ha.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "t3-ha.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "t3-ha.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "t3-ha.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "t3-ha.selectorLabels" -}}
app.kubernetes.io/name: {{ include "t3-ha.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "t3-ha.writerServiceAccountName" -}}
{{- if .Values.serviceAccount.writer.create -}}
{{- default (printf "%s-writer" (include "t3-ha.fullname" .)) .Values.serviceAccount.writer.name -}}
{{- else -}}
{{- required "serviceAccount.writer.name must be set when serviceAccount.writer.create is false (never bind RBAC to default)" .Values.serviceAccount.writer.name -}}
{{- end -}}
{{- end -}}

{{- define "t3-ha.wsRelayServiceAccountName" -}}
{{- if .Values.serviceAccount.wsRelay.create -}}
{{- default (printf "%s-ws-relay" (include "t3-ha.fullname" .)) .Values.serviceAccount.wsRelay.name -}}
{{- else -}}
{{- required "serviceAccount.wsRelay.name must be set when serviceAccount.wsRelay.create is false" .Values.serviceAccount.wsRelay.name -}}
{{- end -}}
{{- end -}}

{{- define "t3-ha.snapshotServiceAccountName" -}}
{{- if .Values.serviceAccount.snapshot.create -}}
{{- default (printf "%s-snapshot" (include "t3-ha.fullname" .)) .Values.serviceAccount.snapshot.name -}}
{{- else -}}
{{- required "serviceAccount.snapshot.name must be set when serviceAccount.snapshot.create is false (never bind RBAC to default)" .Values.serviceAccount.snapshot.name -}}
{{- end -}}
{{- end -}}

{{- define "t3-ha.leaseName" -}}
{{- default (printf "%s-writer" (include "t3-ha.fullname" .)) .Values.supervisor.leaseName -}}
{{- end -}}

{{- define "t3-ha.sharedPvcName" -}}
{{- default (printf "%s-data" (include "t3-ha.fullname" .)) .Values.persistence.existingClaim -}}
{{- end -}}

{{- define "t3-ha.pvcName" -}}
{{- if .Values.snapshot.pvcName -}}
{{- .Values.snapshot.pvcName -}}
{{- else if eq .Values.persistence.mode "shared" -}}
{{- include "t3-ha.sharedPvcName" . -}}
{{- else -}}
{{- printf "data-%s-0" (include "t3-ha.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "t3-ha.writerImage" -}}
{{- $repo := default .Values.image.repository .Values.app.image.repository -}}
{{- $tag := default .Values.image.tag .Values.app.image.tag -}}
{{- printf "%s:%s" $repo $tag -}}
{{- end -}}
