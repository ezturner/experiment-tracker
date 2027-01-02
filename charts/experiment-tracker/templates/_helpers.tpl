{{- define "trk.nameWithSuffix" -}}
{{- $base := .base | toString -}}
{{- $suffix := default "" .suffix | toString -}}
{{- $limit := int (default 63 .limit) -}}
{{- $maxBase := int (sub $limit (len $suffix)) -}}
{{- $trimmed := trunc $maxBase $base | trimSuffix "-" -}}
{{- printf "%s%s" $trimmed $suffix | trimSuffix "-" -}}
{{- end }}

{{- define "trk.fullname" -}}
{{- include "trk.nameWithSuffix" (dict "base" .Release.Name "suffix" "" "limit" 63) -}}
{{- end }}

{{- define "trk.peersName" -}}
{{- include "trk.nameWithSuffix" (dict "base" .Release.Name "suffix" "-peers" "limit" 63) -}}
{{- end }}

{{- define "trk.routerName" -}}
{{- include "trk.nameWithSuffix" (dict "base" .Release.Name "suffix" "-router" "limit" 63) -}}
{{- end }}

{{- define "trk.routerMetricsName" -}}
{{- include "trk.nameWithSuffix" (dict "base" .Release.Name "suffix" "-router-metrics" "limit" 63) -}}
{{- end }}

{{- define "trk.s3ConfigMapName" -}}
{{- include "trk.nameWithSuffix" (dict "base" .Release.Name "suffix" "-s3" "limit" 63) -}}
{{- end }}

{{- define "trk.caConfigMapName" -}}
{{- include "trk.nameWithSuffix" (dict "base" .Release.Name "suffix" "-ca-bundle" "limit" 63) -}}
{{- end }}

{{- define "trk.cronjobName" -}}
{{- include "trk.nameWithSuffix" (dict "base" .Release.Name "suffix" "-backup" "limit" 52) -}}
{{- end }}

{{- define "trk.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{- define "trk.serverSelectorLabels" -}}
{{- include "trk.labels" . }}
app.kubernetes.io/component: "server"
{{- end }}

{{- define "trk.routerSelectorLabels" -}}
{{- include "trk.labels" . }}
app.kubernetes.io/component: "router"
{{- end }}

{{- define "trk.quoteMap" -}}
{{- $m := default (dict) . -}}
{{- range $k := keys $m | sortAlpha }}
{{ $k | quote }}: {{ index $m $k | toString | quote }}
{{- end -}}
{{- end }}

{{- define "trk.podLabels" -}}
{{- $extra := deepCopy (default (dict) .extra) -}}
{{- $_ := unset $extra "app.kubernetes.io/name" -}}
{{- $_ := unset $extra "app.kubernetes.io/instance" -}}
{{- $_ := unset $extra "app.kubernetes.io/component" -}}
{{- $extraYaml := trim (include "trk.quoteMap" $extra) -}}
{{- if ne $extraYaml "" -}}
{{ $extraYaml }}
{{ end -}}
{{- include "trk.labels" .root }}
app.kubernetes.io/component: {{ .component | quote }}
{{- end }}

{{- define "trk.serviceLabels" -}}
{{- $extra := deepCopy (default (dict) .extra) -}}
{{- $_ := unset $extra "app.kubernetes.io/name" -}}
{{- $_ := unset $extra "app.kubernetes.io/instance" -}}
{{- $extraYaml := trim (include "trk.quoteMap" $extra) -}}
{{- if ne $extraYaml "" -}}
{{ $extraYaml }}
{{ end -}}
{{- include "trk.labels" .root -}}
{{- end }}

{{- define "trk.routerActive" -}}
{{- $router := default (dict) .Values.router -}}
{{- $enabled := ternary $router.enabled true (kindIs "bool" $router.enabled) -}}
{{- if and (eq .Values.mode "cluster") $enabled -}}
true
{{- end -}}
{{- end }}

{{- define "trk.serviceAccountCreate" -}}
{{- $sa := default (dict) .Values.serviceAccount -}}
{{- $create := ternary $sa.create true (kindIs "bool" $sa.create) -}}
{{- if $create -}}
true
{{- end -}}
{{- end }}

{{- define "trk.isIamAuth" -}}
{{- $s3 := default (dict) .Values.s3 -}}
{{- $auth := default "secret" $s3.authMode -}}
{{- if or (eq $auth "irsa") (eq $auth "podIdentity") (eq $auth "workloadIdentity") -}}
true
{{- end -}}
{{- end }}

{{- define "trk.serverAutomountToken" -}}
{{- $sa := default (dict) .Values.serviceAccount -}}
{{- $iam := eq (include "trk.isIamAuth" .) "true" -}}
{{- if not (kindIs "invalid" $sa.automountServiceAccountToken) -}}
  {{- if and $iam (not $sa.automountServiceAccountToken) -}}
    {{- fail "s3.authMode requires serviceAccount.automountServiceAccountToken to not be false" -}}
  {{- end -}}
  {{- if $sa.automountServiceAccountToken -}}true{{- else -}}false{{- end -}}
{{- else -}}
  {{- if $iam -}}true{{- else -}}false{{- end -}}
{{- end -}}
{{- end }}

{{- define "trk.serviceAccountName" -}}
{{- $sa := default (dict) .Values.serviceAccount -}}
{{- $create := eq (include "trk.serviceAccountCreate" .) "true" -}}
{{- $rawName := default "" $sa.name | toString -}}
{{- if $create -}}
  {{- if ne $rawName "" -}}
    {{- trunc 63 $rawName | trimSuffix "-" -}}
  {{- else -}}
    {{- include "trk.fullname" . -}}
  {{- end -}}
{{- else -}}
  {{- if and (eq (include "trk.isIamAuth" .) "true") (eq $rawName "") -}}
    {{- fail "s3.authMode requires serviceAccount.create=true or a non-empty serviceAccount.name" -}}
  {{- end -}}
  {{- if ne $rawName "" -}}
    {{- trunc 63 $rawName | trimSuffix "-" -}}
  {{- else -}}
    {{- "default" -}}
  {{- end -}}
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
        app.kubernetes.io/component: {{ .component | quote }}
{{- end }}

{{- define "trk.needsPg" -}}
{{- $cluster := eq .Values.mode "cluster" -}}
{{- $backends := default (dict) .Values.backends -}}
{{- $catalog := default "" $backends.catalog -}}
{{- if or (eq $catalog "postgres") (eq $catalog "postgres-cluster") (and (eq $catalog "") (or (eq .Values.mode "local") $cluster)) -}}
true
{{- end -}}
{{- end }}

{{- define "trk.usesS3" -}}
{{- $cluster := eq .Values.mode "cluster" -}}
{{- $backends := default (dict) .Values.backends -}}
{{- $blobs := default "" $backends.blobs -}}
{{- if or (eq $blobs "s3") (and (eq $blobs "") $cluster) -}}
true
{{- end -}}
{{- end }}

{{- define "trk.backendsEnv" -}}
{{- $backends := default (dict) .Values.backends -}}
{{- if $backends.catalog }}
- name: TRK_CATALOG_BACKEND
  value: {{ $backends.catalog | toString | quote }}
{{- end }}
{{- if $backends.blobs }}
- name: TRK_BLOB_BACKEND
  value: {{ $backends.blobs | toString | quote }}
{{- end }}
{{- if gt (int (default 0 $backends.nvmeCacheMiB)) 0 }}
- name: TRK_NVME_CACHE_DIR
  value: "/var/lib/trk/nvme-cache"
- name: TRK_NVME_CACHE_MIB
  value: {{ $backends.nvmeCacheMiB | toString | quote }}
{{- end }}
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
{{- $cmName := include "trk.s3ConfigMapName" . -}}
{{- $secretName := default .Values.existingSecret $s3.existingSecret -}}
{{- if $s3.endpoint }}
- name: TRK_S3_ENDPOINT
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_ENDPOINT"
{{- else if ne $auth "anonymous" }}
- name: TRK_S3_ENDPOINT
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: "TRK_S3_ENDPOINT"
{{- end }}
{{- if $s3.bucket }}
- name: TRK_S3_BUCKET
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_BUCKET"
{{- else if ne $auth "anonymous" }}
- name: TRK_S3_BUCKET
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: "TRK_S3_BUCKET"
{{- end }}
{{- if $s3.region }}
- name: TRK_S3_REGION
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_REGION"
{{- else if ne $auth "anonymous" }}
- name: TRK_S3_REGION
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: "TRK_S3_REGION"
{{- end }}
{{- if $s3.prefix }}
- name: TRK_S3_PREFIX
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_PREFIX"
{{- end }}
{{- if not (kindIs "invalid" $s3.virtualHostedStyle) }}
- name: TRK_S3_VIRTUAL_HOSTED
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_VIRTUAL_HOSTED"
{{- end }}
{{- if not (kindIs "invalid" $s3.allowHttp) }}
- name: TRK_S3_ALLOW_HTTP
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_ALLOW_HTTP"
{{- end }}
{{- if not (kindIs "invalid" $s3.createBucket) }}
- name: TRK_S3_CREATE_BUCKET
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_CREATE_BUCKET"
{{- end }}
{{- if $s3.sse }}
- name: TRK_S3_SSE
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_SSE"
{{- end }}
{{- if $s3.sseKmsKeyId }}
- name: TRK_S3_SSE_KMS_KEY_ID
  valueFrom:
    configMapKeyRef:
      name: {{ $cmName | quote }}
      key: "TRK_S3_SSE_KMS_KEY_ID"
{{- end }}
{{- if eq $auth "secret" }}
- name: TRK_S3_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: "TRK_S3_ACCESS_KEY"
- name: TRK_S3_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: "TRK_S3_SECRET_KEY"
{{- end }}
{{- end -}}
{{- end }}

{{- define "trk.s3EgressPorts" -}}
{{- $np := default (dict) .Values.networkPolicy -}}
{{- $egress := default (dict) $np.egress -}}
{{- $npS3 := default (dict) $np.s3 -}}
{{- $rawPorts := list 443 -}}
{{- if $egress.s3Ports -}}
  {{- $rawPorts = $egress.s3Ports -}}
{{- else if $npS3.ports -}}
  {{- $rawPorts = $npS3.ports -}}
{{- end -}}
{{- $seen := dict -}}
{{- $ports := list -}}
{{- range $rawPorts -}}
  {{- $p := int . -}}
  {{- $k := toString $p -}}
  {{- if not (hasKey $seen $k) -}}
    {{- $_ := set $seen $k true -}}
    {{- $ports = append $ports $p -}}
  {{- end -}}
{{- end -}}
{{- $s3 := default (dict) .Values.s3 -}}
{{- $ep := default "" $s3.endpoint | toString -}}
{{- if ne $ep "" -}}
  {{- $noScheme := regexReplaceAll "^https?://" $ep "" -}}
  {{- $authority := first (splitList "/" $noScheme) -}}
  {{- if regexMatch ":[0-9]{1,5}$" $authority -}}
    {{- $epPort := int (trimPrefix ":" (regexFind ":[0-9]{1,5}$" $authority)) -}}
    {{- $k := toString $epPort -}}
    {{- if and (ge $epPort 1) (le $epPort 65535) (not (hasKey $seen $k)) -}}
      {{- $_ := set $seen $k true -}}
      {{- $ports = append $ports $epPort -}}
    {{- end -}}
  {{- else if hasPrefix "http://" $ep -}}
    {{- if not (hasKey $seen "80") -}}
      {{- $_ := set $seen "80" true -}}
      {{- $ports = append $ports 80 -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- range $ports }}
- protocol: TCP
  port: {{ int . }}
{{- end -}}
{{- end }}

{{- define "trk.hasCaBundle" -}}
{{- $tls := default (dict) .Values.tls -}}
{{- $ca := default (dict) $tls.caBundle -}}
{{- if or (ne (default "" $ca.configMapName) "") (ne (default "" $ca.secretName) "") (ne (default "" $ca.pem) "") -}}
true
{{- end -}}
{{- end }}

{{- define "trk.caBundleVolumeMount" -}}
- name: ca-bundle
  mountPath: /etc/trk/certs
  readOnly: true
{{- end }}

{{- define "trk.caBundleVolume" -}}
{{- $tls := default (dict) .Values.tls -}}
{{- $ca := default (dict) $tls.caBundle -}}
{{- $key := default "ca.crt" $ca.key | toString -}}
- name: ca-bundle
  {{- if $ca.configMapName }}
  configMap:
    name: {{ $ca.configMapName | toString | quote }}
    items:
      - key: {{ $key | quote }}
        path: "ca.crt"
  {{- else if $ca.secretName }}
  secret:
    secretName: {{ $ca.secretName | toString | quote }}
    items:
      - key: {{ $key | quote }}
        path: "ca.crt"
  {{- else }}
  configMap:
    name: {{ include "trk.caConfigMapName" . | quote }}
    items:
      - key: {{ $key | quote }}
        path: "ca.crt"
  {{- end }}
{{- end }}
