{{- define "kworkflow.labels" -}}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
app.kubernetes.io/name: kworkflow
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "kworkflow.pairs" -}}
{{- $pairs := list -}}
{{- range $k, $v := . -}}
{{- $pairs = append $pairs (printf "%s=%s" $k $v) -}}
{{- end -}}
{{- join "," $pairs -}}
{{- end }}

{{- define "kworkflow.selectorLabels" -}}
app.kubernetes.io/name: kworkflow
app.kubernetes.io/component: {{ . }}
{{- end }}

{{/* The labels of a process's pods, including the release instance so two releases in one
namespace don't select each other's pods. Takes (dict "root" $ "name" <component>). */}}
{{- define "kworkflow.podLabels" -}}
app.kubernetes.io/name: kworkflow
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .name }}
{{- end }}

{{/* A process's ServiceAccount. Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.serviceAccount" -}}
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ .root.Release.Name }}-{{ .name }}
  labels:
    {{- include "kworkflow.labels" .root | nindent 4 }}
{{- with .root.Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}

{{/* The Service in front of a process's http port. Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.service" -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ .root.Release.Name }}-{{ .name }}
  labels:
    {{- include "kworkflow.labels" .root | nindent 4 }}
spec:
  selector:
    {{- include "kworkflow.podLabels" (dict "root" .root "name" .name) | nindent 4 }}
  ports:
    - name: http
      port: 8080
      targetPort: http
{{- end }}

{{/* Lets a process check the worker's token. system:auth-delegator would also let it ask what anyone may
do. Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.tokenReview" -}}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ .root.Release.Name }}-{{ .name }}-token-review
  labels:
    {{- include "kworkflow.labels" .root | nindent 4 }}
rules:
  - apiGroups: [authentication.k8s.io]
    resources: [tokenreviews]
    verbs: [create]
  - nonResourceURLs: [/openid/v1/jwks]
    verbs: [get]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ .root.Release.Name }}-{{ .name }}-token-review
  labels:
    {{- include "kworkflow.labels" .root | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ .root.Release.Name }}-{{ .name }}-token-review
subjects:
  - kind: ServiceAccount
    name: {{ .root.Release.Name }}-{{ .name }}
    namespace: {{ .root.Release.Namespace }}
{{- end }}

{{/* Lets only the worker's pods reach a process's http port. Takes (dict "root" $ "name" <process>), and
an optional "egress", a list of rules that are all the process may reach. */}}
{{- define "kworkflow.onlyWorker" -}}
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ .root.Release.Name }}-{{ .name }}
  labels:
    {{- include "kworkflow.labels" .root | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      {{- include "kworkflow.podLabels" (dict "root" .root "name" .name) | nindent 6 }}
  policyTypes: [Ingress{{ if .egress }}, Egress{{ end }}]
  ingress:
    - from:
        - podSelector:
            matchLabels:
              {{- include "kworkflow.podLabels" (dict "root" .root "name" "worker") | nindent 14 }}
      ports:
        - port: http
    # Prometheus can run in any namespace.
    - ports:
        - port: metrics
  {{- with .egress }}
  egress:
    # DNS
    - ports:
        - {port: 53, protocol: UDP}
        - {port: 53, protocol: TCP}
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end }}

{{/* The pod fields every process shares. */}}
{{- define "kworkflow.podFields" -}}
{{- with .Values.nodeSelector -}}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{ end -}}
securityContext:
  runAsNonRoot: true
  seccompProfile:
    type: RuntimeDefault
{{- end }}

{{/* How many pods a process runs. The quickstart has one Temporal in memory, so it runs at most one of
each. No value means one, as after helm upgrade --reuse-values from a release that lacks the value.
Takes (dict "root" $ "replicas" <value>). */}}
{{- define "kworkflow.replicas" -}}
{{- $value := toString (ternary 1 .replicas (kindIs "invalid" .replicas)) }}
{{- if not (regexMatch "^(0|[1-9][0-9]{0,5})$" $value) }}
{{- fail (printf "replicas must be a whole number from 0 to 999999, not %q" $value) }}
{{- end }}
{{- $replicas := int $value }}
{{- ternary (min 1 $replicas) $replicas .root.Values.quickstart.enabled }}
{{- end }}

{{/* Prefers another node for each pod of a process. Requiring one would leave a pod Pending on a cluster
with one node. Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.spread" -}}
affinity:
  podAntiAffinity:
    preferredDuringSchedulingIgnoredDuringExecution:
      - weight: 100
        podAffinityTerm:
          topologyKey: kubernetes.io/hostname
          labelSelector:
            matchLabels:
              {{- include "kworkflow.podLabels" (dict "root" .root "name" .name) | nindent 14 }}
{{- end }}

{{/* Keeps one pod of a process up while nodes drain. With one replica it would block the drain, so
there is none. Takes (dict "root" $ "name" <process> "replicas" <value>). */}}
{{- define "kworkflow.disruptionBudget" -}}
{{- if gt (int (include "kworkflow.replicas" .)) 1 }}
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: {{ .root.Release.Name }}-{{ .name }}
  labels:
    {{- include "kworkflow.labels" .root | nindent 4 }}
spec:
  minAvailable: 1
  # Pods that aren't ready, such as every worker while Temporal is away, don't block a drain.
  unhealthyPodEvictionPolicy: AlwaysAllow
  selector:
    matchLabels:
      {{- include "kworkflow.podLabels" (dict "root" .root "name" .name) | nindent 6 }}
{{- end }}
{{- end }}

{{/* Keeps a server that is going away at work while Kubernetes takes it out of its Service. The images
may have no sleep binary, so the kubelet sleeps. */}}
{{- define "kworkflow.preStop" -}}
lifecycle:
  preStop:
    sleep: {seconds: 5}
{{- end }}

{{/* The ports of a process that serves requests, and its preStop. */}}
{{- define "kworkflow.serves" -}}
{{ include "kworkflow.preStop" . }}
ports:
  - name: http
    containerPort: 8080
  - name: metrics
    containerPort: 9090
{{- end }}

{{/* The container fields every process shares. Takes (dict "root" $ "name" <process>), where
<process> also names the values key with its resources, and an optional "args" to run instead. */}}
{{- define "kworkflow.container" -}}
image: {{ .root.Values.image.repository }}:{{ .root.Values.image.tag | default .root.Chart.AppVersion }}
args: [{{ .args | default .name }}]
livenessProbe:
  httpGet: {path: /healthz, port: metrics}
readinessProbe:
  httpGet: {path: /readyz, port: metrics}
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop: [ALL]
resources:
  {{- toYaml (index .root.Values .name).resources | nindent 2 }}
{{- end }}

{{/* A process's key in temporal.tls.clientSecrets. Takes the process name. */}}
{{- define "kworkflow.clientSecretsKey" -}}
{{- get (dict "authoring-gitops" "authoringGitops") . | default . }}
{{- end }}

{{/* The Secret a process presents as its Temporal client certificate, or nothing. Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.temporalClientSecret" -}}
{{- $tls := .root.Values.temporal.tls }}
{{- $own := index $tls.clientSecrets (include "kworkflow.clientSecretsKey" .name) }}
{{- if $own }}{{ $own }}
{{- else if $tls.certManager.issuerRef.name }}{{ .root.Release.Name }}-{{ .name }}-temporal-client
{{- else }}{{ $tls.clientSecret }}
{{- end }}
{{- end }}

{{/* The URI SAN that names a process to Temporal: its ServiceAccount as a SPIFFE ID. Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.spiffeID" -}}
spiffe://{{ .root.Values.temporal.tls.trustDomain }}/ns/{{ .root.Release.Namespace }}/sa/{{ .root.Release.Name }}-{{ .name }}
{{- end }}

{{/* Where the processes dial Temporal: the proxy when it's on, else the frontend. Takes $. */}}
{{- define "kworkflow.temporalAddress" -}}
{{- if .Values.temporal.proxy.enabled }}{{ .Release.Name }}-temporal-proxy.{{ .Release.Namespace }}.svc:7233
{{- else if .Values.quickstart.enabled }}{{ .Release.Name }}-temporal.{{ .Release.Namespace }}.svc:7233
{{- else }}{{ .Values.temporal.address }}
{{- end }}
{{- end }}

{{/* The quickstart's response signing key. It reads the key from the Secret an earlier
install wrote, or makes a new one. The first call stores it, so every template in a render
gets the same key. */}}
{{- define "kworkflow.quickstart.signingKey" -}}
{{- if not (hasKey .Values.quickstart "_signingKey") }}
{{- $old := lookup "v1" "Secret" .Release.Namespace .Values.responseSigning.secret }}
{{- $key := dig "data" "key.pem" "" $old | b64dec | default (genPrivateKey "ed25519") }}
{{- $_ := set .Values.quickstart "_signingKey" $key }}
{{- end }}
{{- .Values.quickstart._signingKey }}
{{- end }}

{{/* The public keys the worker accepts, as JSON. They are responseSigning.publicKeys, plus
the public half of the quickstart's key when it is on. Sprig has no function that derives a public key, but a
certificate carries one, so this takes the Ed25519 SubjectPublicKeyInfo out of a throwaway
certificate's DER by its fixed 12-byte prefix. */}}
{{- define "kworkflow.responsePublicKeys" -}}
{{- $keys := .Values.responseSigning.publicKeys }}
{{- if .Values.quickstart.enabled }}
{{- $cert := genSelfSignedCertWithKey "kworkflow" nil nil 1 (include "kworkflow.quickstart.signingKey" .) }}
{{- $der := $cert.Cert | replace "-----BEGIN CERTIFICATE-----" "" | replace "-----END CERTIFICATE-----" "" | nospace | b64dec }}
{{- $prefix := "\x30\x2a\x30\x05\x06\x03\x2b\x65\x70\x03\x21\x00" }}
{{- $spki := printf "%s%s" $prefix (index (splitList $prefix $der) 1 | trunc 32) }}
{{- $keys = append $keys (printf "-----BEGIN PUBLIC KEY-----\n%s\n-----END PUBLIC KEY-----\n" (b64enc $spki)) }}
{{- end }}
{{- toJson $keys }}
{{- end }}

{{- define "kworkflow.eventTokenAudience" -}}
{{- $aud := ternary "" (toString .Values.server.eventTokenAudience) (kindIs "invalid" .Values.server.eventTokenAudience) | trim }}
{{- if not $aud }}{{ fail "server.eventTokenAudience is required: a sender token must carry it" }}{{ end }}
{{- $aud }}
{{- end }}

{{- define "kworkflow.temporalNamespace" -}}
{{- $ns := ternary "" (toString .Values.temporal.namespace) (kindIs "invalid" .Values.temporal.namespace) | trim }}
{{- if not $ns }}{{ fail "temporal.namespace is required: it names the Temporal namespace that holds the runs" }}{{ end }}
{{- $ns }}
{{- end }}

{{/* How a process reaches Temporal, in the variables Temporal's SDKs and its Worker Controller read. Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.temporalEnv" -}}
- name: TEMPORAL_ADDRESS
  value: {{ include "kworkflow.temporalAddress" .root | quote }}
- name: TEMPORAL_NAMESPACE
  value: {{ include "kworkflow.temporalNamespace" .root | quote }}
{{- $tls := .root.Values.temporal.tls }}
{{- if .root.Values.temporal.proxy.enabled }}
- name: TEMPORAL_TLS_SERVER_CA_CERT_PATH
  value: /etc/temporal-client/ca.crt
{{- else }}
{{- if $tls.enabled }}
- name: TEMPORAL_TLS
  value: "true"
{{- end }}
{{- with $tls.serverName }}
- name: TEMPORAL_TLS_SERVER_NAME
  value: {{ . | quote }}
{{- end }}
{{- if $tls.caSecret }}
- name: TEMPORAL_TLS_SERVER_CA_CERT_PATH
  value: /etc/temporal-ca/ca.crt
{{- end }}
{{- end }}
{{- if include "kworkflow.temporalClientSecret" . }}
- name: TEMPORAL_TLS_CLIENT_CERT_PATH
  value: /etc/temporal-client/tls.crt
- name: TEMPORAL_TLS_CLIENT_KEY_PATH
  value: /etc/temporal-client/tls.key
{{- end }}
{{- with .root.Values.temporal.apiKey.secret }}
- name: TEMPORAL_API_KEY
  valueFrom:
    secretKeyRef: {name: {{ . | quote }}, key: {{ $.root.Values.temporal.apiKey.key | quote }}}
{{- end }}
{{- end }}

{{/* The Worker Controller mounts its own Secrets as temporal-tls and temporal-tls-ca, so these names differ. Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.temporalMounts" -}}
{{- if and .root.Values.temporal.tls.caSecret (not .root.Values.temporal.proxy.enabled) }}
- name: temporal-ca
  mountPath: /etc/temporal-ca
  readOnly: true
{{- end }}
{{- if include "kworkflow.temporalClientSecret" . }}
- name: temporal-client
  mountPath: /etc/temporal-client
  readOnly: true
{{- end }}
{{- end }}

{{/* The CA volume holds only ca.crt, because caSecret may be the worker's client Secret. */}}
{{- define "kworkflow.temporalVolumes" -}}
{{- if and .root.Values.temporal.tls.caSecret (not .root.Values.temporal.proxy.enabled) }}
- name: temporal-ca
  secret:
    secretName: {{ .root.Values.temporal.tls.caSecret }}
    items:
      - key: ca.crt
        path: ca.crt
{{- end }}
{{- with include "kworkflow.temporalClientSecret" . }}
- name: temporal-client
  secret:
    secretName: {{ . }}
{{- end }}
{{- end }}

{{/* Takes (dict "root" $ "name" <process>). */}}
{{- define "kworkflow.env" -}}
{{ include "kworkflow.temporalEnv" . }}
{{- $values := .root.Values }}
{{- with $values.otlpEndpoint }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ . | quote }}
{{- end }}
{{- $storage := $values.externalStorage }}
{{- if $storage.bucket }}
- name: EXTERNAL_STORAGE_BUCKET
  value: {{ $storage.bucket | quote }}
- name: EXTERNAL_STORAGE_THRESHOLD
  value: {{ int $storage.threshold | quote }}
- name: EXTERNAL_STORAGE_PATH_STYLE
  value: {{ $storage.pathStyle | quote }}
- name: AWS_REGION
  value: {{ $storage.region | quote }}
{{- with $storage.endpoint }}
- name: AWS_ENDPOINT_URL_S3
  value: {{ . | quote }}
{{- end }}
{{- with $storage.credentials.secret }}
- name: AWS_ACCESS_KEY_ID
  valueFrom:
    secretKeyRef: {name: {{ . | quote }}, key: {{ $storage.credentials.accessKeyIdKey | quote }}}
- name: AWS_SECRET_ACCESS_KEY
  valueFrom:
    secretKeyRef: {name: {{ . | quote }}, key: {{ $storage.credentials.secretAccessKeyKey | quote }}}
{{- end }}
{{- end }}
{{- if $values.payloadEncryption.keysSecret }}
- name: PAYLOAD_KEYS_DIR
  value: /etc/payload-keys
{{- end }}
{{- end }}

{{/* The key ring mount and volume, for every process that gets kworkflow.env. */}}
{{- define "kworkflow.payloadKeysMount" -}}
- name: payload-keys
  mountPath: /etc/payload-keys
  readOnly: true
{{- end }}

{{- define "kworkflow.payloadKeysVolume" -}}
- name: payload-keys
  secret:
    secretName: {{ .Values.payloadEncryption.keysSecret }}
{{- end }}

{{/* "true" when an identity provider pushes people, and empty otherwise. It refuses a configuration
in which the admission policy would hold the server to another user name than the sign-in gives. */}}
{{- define "kworkflow.scim" -}}
{{- $scim := (.Values.people).scim | default dict -}}
{{- if $scim.tokensSecret -}}
{{- if not .Values.server.oidc.issuer }}{{ fail "people.scim.tokensSecret needs server.oidc.issuer, because a pushed person signs in with it" }}{{ end -}}
{{- if ne .Values.server.oidc.usernameClaim "sub" }}{{ fail "people.scim.tokensSecret needs server.oidc.usernameClaim: sub, because a pushed person's user is the username prefix and the subject" }}{{ end -}}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" ($scim.source | default ""))) (gt (len $scim.source) 63) (has $scim.source (list "system" "kworkflow" "machine" "oidc" "kubeadm")) }}{{ fail "people.scim.source must be a short lower case name other than system, kworkflow, machine, oidc and kubeadm" }}{{ end -}}
{{- if eq (.Values.server.oidc.groupsPrefix | default "oidc:") (printf "%s:" $scim.source) }}{{ fail "server.oidc.groupsPrefix is the prefix of the groups that people.scim.source pushes, so a group of a token would be taken for a pushed one. Use another prefix" }}{{ end -}}
true
{{- end -}}
{{- end }}

{{/* "true" when the bridge connects a Slack account by the address of a pushed person. */}}
{{- define "kworkflow.connectByEmail" -}}
{{- $on := ((.Values.people).connect | default dict).byEmail -}}
{{- if not (kindIs "invalid" $on) -}}
{{- if not (kindIs "bool" $on) }}{{ fail "people.connect.byEmail must be true or false, as a boolean" }}{{ end -}}
{{- if $on -}}
{{- if not (include "kworkflow.scim" .) }}{{ fail "people.connect.byEmail needs people.scim.tokensSecret: only a pushed person has an address to connect by" }}{{ end -}}
true
{{- end -}}
{{- end -}}
{{- end }}

{{/* "true" when a person connects their Slack account with a link. It needs the sign-in, and the address that the link opens. */}}
{{- define "kworkflow.connectByLink" -}}
{{- $on := ((.Values.people).connect | default dict).byLink -}}
{{- if not (kindIs "invalid" $on) -}}
{{- if not (kindIs "bool" $on) }}{{ fail "people.connect.byLink must be true or false, as a boolean" }}{{ end -}}
{{- if $on -}}
{{- if not .Values.server.oidc.issuer }}{{ fail "people.connect.byLink needs server.oidc.issuer: the person signs in with it" }}{{ end -}}
{{- if not .Values.worker.inboxURL }}{{ fail "people.connect.byLink needs worker.inboxURL: the link opens it" }}{{ end -}}
{{- if not (regexMatch "^https?://[^/]+" .Values.worker.inboxURL) }}{{ fail "people.connect.byLink needs worker.inboxURL to be an http or https address with a host, such as https://inbox.example.com" }}{{ end -}}
true
{{- end -}}
{{- end -}}
{{- end }}

{{/* The prefix of a pushed person's user, which the server resolves from server.oidc.usernamePrefix for the sub claim. */}}
{{- define "kworkflow.scimUserPrefix" -}}
{{- $p := .Values.server.oidc.usernamePrefix -}}
{{- if eq $p "-" -}}{{- else if eq $p "" -}}{{ .Values.server.oidc.issuer }}#{{- else -}}{{ $p }}{{- end -}}
{{- end }}

{{/* A users and groups list as the flags take it: users=a,b,groups=x. */}}
{{- define "kworkflow.people" -}}
{{- $parts := list }}
{{- with .users }}
{{- $parts = append $parts (printf "users=%s" (join "," .)) }}
{{- end }}
{{- with .groups }}
{{- $parts = append $parts (printf "groups=%s" (join "," .)) }}
{{- end }}
{{- join "," $parts }}
{{- end }}

{{/* How an authoring server learns which agent called, shared by both modes. */}}
{{- define "kworkflow.authoring.identityCheck" -}}
{{- $identity := .Values.authoring.identity }}
{{- if eq (not $identity.agentTokensSecret) (not $identity.actorJwt.issuer) }}
{{- fail "set exactly one of authoring.identity.agentTokensSecret and authoring.identity.actorJwt.issuer" }}
{{- end }}
{{- end }}

{{- define "kworkflow.authoring.identityEnv" -}}
{{- $identity := .Values.authoring.identity }}
{{- if $identity.agentTokensSecret -}}
- name: AGENT_TOKENS_FILE
  value: /etc/agent-tokens/tokens.json
{{- else -}}
- name: ACTOR_JWT_ISSUER
  value: {{ $identity.actorJwt.issuer | quote }}
- name: ACTOR_JWT_CA_FILE
  value: /run/substrate-servicedns/trust-bundle.pem
- name: KAGENT_GRPC_ADDR
  value: {{ .Values.kagent.grpcAddress | quote }}
{{- end }}
{{- end }}

{{- define "kworkflow.authoring.identityMount" -}}
{{- if .Values.authoring.identity.agentTokensSecret -}}
- name: agent-tokens
  mountPath: /etc/agent-tokens
  readOnly: true
{{- else -}}
- name: trust-bundle
  mountPath: /run/substrate-servicedns
  readOnly: true
{{- end }}
{{- end }}

{{- define "kworkflow.authoring.identityVolume" -}}
{{- if .Values.authoring.identity.agentTokensSecret -}}
- name: agent-tokens
  secret:
    secretName: {{ .Values.authoring.identity.agentTokensSecret }}
{{- else -}}
- name: trust-bundle
  projected:
    sources:
      - clusterTrustBundle:
          signerName: servicedns.podcert.ate.dev/identity
          labelSelector:
            matchLabels:
              podcert.ate.dev/canarying: live
          path: trust-bundle.pem
{{- end }}
{{- end }}
