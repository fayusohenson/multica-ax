{{- define "multica-substrate.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "multica-substrate.fullname" -}}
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

{{- define "multica-substrate.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "multica-substrate.labels" -}}
helm.sh/chart: {{ include "multica-substrate.chart" . }}
{{ include "multica-substrate.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "multica-substrate.selectorLabels" -}}
app.kubernetes.io/name: {{ include "multica-substrate.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "multica-substrate.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "multica-substrate.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- required "serviceAccount.name is required when serviceAccount.create=false" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "multica-substrate.image" -}}
{{- $repo := required "image.repository is required" .Values.image.repository -}}
{{- $digest := toString (default "" .Values.image.digest) -}}
{{- if $digest -}}
{{- if not (regexMatch "^sha256:[0-9a-f]{64}$" $digest) -}}
{{- fail (printf "image.digest must be an image digest of the form sha256:<64 lowercase hex>; got %q" $digest) -}}
{{- end -}}
{{- printf "%s@%s" $repo $digest -}}
{{- else -}}
{{- printf "%s:%s" $repo (toString .Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{- define "multica-substrate.envSecretName" -}}
{{- default (printf "%s-env" (include "multica-substrate.fullname" .)) .Values.env.existingSecret -}}
{{- end -}}

{{- define "multica-substrate.credentialNamespace" -}}
{{- /* substrate.credentialNamespace wins, then config.substrate.credential_namespace, then the release namespace. */ -}}
{{- if not (kindIs "map" .Values.config) -}}
{{- fail "config is required and must be a map" -}}
{{- end -}}
{{- if not (kindIs "map" .Values.config.substrate) -}}
{{- fail "config.substrate is required and must be a map" -}}
{{- end -}}
{{- default (default .Release.Namespace (.Values.config.substrate.credential_namespace | default "")) .Values.substrate.credentialNamespace -}}
{{- end -}}
