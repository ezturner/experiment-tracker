{{- define "trk.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "trk.isIamAuth" -}}
{{- $auth := default "secret" .Values.s3.authMode -}}
{{- if or (eq $auth "irsa") (eq $auth "podIdentity") (eq $auth "workloadIdentity") -}}
true
{{- end -}}
{{- end }}

{{- define "trk.serverAutomountToken" -}}
{{- $iam := eq (include "trk.isIamAuth" .) "true" -}}
{{- if not (kindIs "invalid" .Values.serviceAccount.automountServiceAccountToken) -}}
  {{- if and $iam (not .Values.serviceAccount.automountServiceAccountToken) -}}
    {{- fail "s3.authMode requires serviceAccount.automountServiceAccountToken to not be false" -}}
  {{- end -}}
  {{- if .Values.serviceAccount.automountServiceAccountToken -}}true{{- else -}}false{{- end -}}
{{- else -}}
  {{- if $iam -}}true{{- else -}}false{{- end -}}
{{- end -}}
{{- end }}

{{- define "trk.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
  {{- default .Release.Name .Values.serviceAccount.name -}}
{{- else -}}
  {{- if and (eq (include "trk.isIamAuth" .) "true") (eq (default "" .Values.serviceAccount.name) "") -}}
    {{- fail "s3.authMode requires serviceAccount.create=true or a non-empty serviceAccount.name" -}}
  {{- end -}}
  {{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end }}

{{- define "trk.podSecurityContext" -}}
{{- $defaults := dict "runAsNonRoot" true "seccompProfile" (dict "type" "RuntimeDefault") "runAsUser" 10001 "runAsGroup" 10001 "fsGroup" 10001 -}}
{{- $merged := mustMergeOverwrite $defaults (deepCopy (default (dict) .)) -}}
{{- range $k, $v := $merged -}}
  {{- if kindIs "invalid" $v -}}
    {{- $_ := unset $merged $k -}}
  {{- end -}}
{{- end -}}
{{- toYaml $merged -}}
{{- end }}

{{- define "trk.containerSecurityContext" -}}
{{- $defaults := dict "allowPrivilegeEscalation" false "readOnlyRootFilesystem" true "capabilities" (dict "drop" (list "ALL")) -}}
{{- $merged := mustMergeOverwrite $defaults (deepCopy (default (dict) .)) -}}
{{- range $k, $v := $merged -}}
  {{- if kindIs "invalid" $v -}}
    {{- $_ := unset $merged $k -}}
  {{- end -}}
{{- end -}}
{{- toYaml $merged -}}
{{- end }}

{{- define "trk.spread" -}}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        {{- include "trk.labels" .root | nindent 8 }}
        app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "trk.needsPg" -}}
{{- $cluster := eq .Values.mode "cluster" -}}
{{- $catalog := "" -}}
{{- if .Values.backends -}}
  {{- $catalog = default "" .Values.backends.catalog -}}
{{- end -}}
{{- if or (eq $catalog "postgres") (eq $catalog "postgres-cluster") (and (eq $catalog "") (or (eq .Values.mode "local") $cluster)) -}}
true
{{- end -}}
{{- end }}

{{- define "trk.usesS3" -}}
{{- $cluster := eq .Values.mode "cluster" -}}
{{- $blobs := "" -}}
{{- if .Values.backends -}}
  {{- $blobs = default "" .Values.backends.blobs -}}
{{- end -}}
{{- if or (eq $blobs "s3") (and (eq $blobs "") $cluster) -}}
true
{{- end -}}
{{- end }}

{{- define "trk.hasS3ConfigMap" -}}
{{- if eq (include "trk.usesS3" .) "true" -}}
  {{- $s3 := default (dict) .Values.s3 -}}
  {{- if or (ne (default "" $s3.endpoint) "") (ne (default "" $s3.bucket) "") (ne (default "" $s3.region) "") (ne (default "" $s3.prefix) "") (not (kindIs "invalid" $s3.virtualHostedStyle)) (not (kindIs "invalid" $s3.allowHttp)) (not (kindIs "invalid" $s3.createBucket)) (ne (default "" $s3.sse) "") (ne (default "" $s3.sseKmsKeyId) "") -}}
true
  {{- end -}}
{{- end -}}
{{- end }}

{{- define "trk.s3Env" -}}
{{- if eq (include "trk.usesS3" .) "true" -}}
{{- $s3 := default (dict) .Values.s3 -}}
{{- $auth := default "secret" $s3.authMode -}}
{{- $cmName := printf "%s-s3" .Release.Name -}}
{{- $secretName := default .Values.existingSecret $s3.existingSecret -}}
{{- if $s3.endpoint }}
- name: TRK_S3_ENDPOINT
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_ENDPOINT
{{- else if ne $auth "anonymous" }}
- name: TRK_S3_ENDPOINT
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: TRK_S3_ENDPOINT
{{- end }}
{{- if $s3.bucket }}
- name: TRK_S3_BUCKET
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_BUCKET
{{- else if ne $auth "anonymous" }}
- name: TRK_S3_BUCKET
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: TRK_S3_BUCKET
{{- end }}
{{- if $s3.region }}
- name: TRK_S3_REGION
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_REGION
{{- else if ne $auth "anonymous" }}
- name: TRK_S3_REGION
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: TRK_S3_REGION
{{- end }}
{{- if $s3.prefix }}
- name: TRK_S3_PREFIX
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_PREFIX
{{- end }}
{{- if not (kindIs "invalid" $s3.virtualHostedStyle) }}
- name: TRK_S3_VIRTUAL_HOSTED
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_VIRTUAL_HOSTED
{{- end }}
{{- if not (kindIs "invalid" $s3.allowHttp) }}
- name: TRK_S3_ALLOW_HTTP
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_ALLOW_HTTP
{{- end }}
{{- if not (kindIs "invalid" $s3.createBucket) }}
- name: TRK_S3_CREATE_BUCKET
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_CREATE_BUCKET
{{- end }}
{{- if $s3.sse }}
- name: TRK_S3_SSE
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_SSE
{{- end }}
{{- if $s3.sseKmsKeyId }}
- name: TRK_S3_SSE_KMS_KEY_ID
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: TRK_S3_SSE_KMS_KEY_ID
{{- end }}
{{- if eq $auth "secret" }}
- name: TRK_S3_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: TRK_S3_ACCESS_KEY
- name: TRK_S3_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: TRK_S3_SECRET_KEY
{{- end }}
{{- end -}}
{{- end }}

{{- define "trk.hasCaBundle" -}}
{{- $ca := default (dict) .Values.tls.caBundle -}}
{{- if or (ne (default "" $ca.configMapName) "") (ne (default "" $ca.secretName) "") (ne (default "" $ca.pem) "") -}}
true
{{- end -}}
{{- end }}

{{- define "trk.caBundleVolumeMount" -}}
- name: ca-bundle
  mountPath: /etc/trk/certs/ca.crt
  subPath: ca.crt
  readOnly: true
{{- end }}

{{- define "trk.caBundleVolume" -}}
{{- $ca := default (dict) .Values.tls.caBundle -}}
{{- $key := default "ca.crt" $ca.key -}}
- name: ca-bundle
  {{- if $ca.configMapName }}
  configMap:
    name: {{ $ca.configMapName | quote }}
    items:
      - key: {{ $key | quote }}
        path: ca.crt
  {{- else if $ca.secretName }}
  secret:
    secretName: {{ $ca.secretName | quote }}
    items:
      - key: {{ $key | quote }}
        path: ca.crt
  {{- else }}
  configMap:
    name: {{ printf "%s-ca-bundle" .Release.Name | quote }}
    items:
      - key: {{ $key | quote }}
        path: ca.crt
  {{- end }}
{{- end }}
