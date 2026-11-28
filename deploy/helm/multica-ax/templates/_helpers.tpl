{{- define "multica-ax.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "multica-ax.fullname" -}}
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

{{- define "multica-ax.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "multica-ax.labels" -}}
helm.sh/chart: {{ include "multica-ax.chart" . }}
{{ include "multica-ax.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "multica-ax.selectorLabels" -}}
app.kubernetes.io/name: {{ include "multica-ax.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "multica-ax.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "multica-ax.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- required "serviceAccount.name is required when serviceAccount.create=false" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "multica-ax.image" -}}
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

{{- define "multica-ax.envSecretName" -}}
{{- default (printf "%s-env" (include "multica-ax.fullname" .)) .Values.env.existingSecret -}}
{{- end -}}

{{- define "multica-ax.imagePullPolicy" -}}
{{- .Values.image.pullPolicy | default (ternary "IfNotPresent" "Always" (not (empty .Values.image.digest))) -}}
{{- end -}}

{{- /* credentials.namespace, then config.credentials.namespace, then the release namespace. */ -}}
{{- define "multica-ax.credentialNamespace" -}}
{{- if not (kindIs "map" .Values.config) -}}
{{- fail "config is required and must be a map" -}}
{{- end -}}
{{- default (default .Release.Namespace (dig "credentials" "namespace" "" .Values.config)) .Values.credentials.namespace -}}
{{- end -}}

{{- define "multica-ax.providerNamespace" -}}
{{- required "credentials.providerNamespace is required" .Values.credentials.providerNamespace -}}
{{- end -}}

{{- define "multica-ax.providerDeployment" -}}
{{- required "credentials.providerDeployment is required" .Values.credentials.providerDeployment -}}
{{- end -}}
