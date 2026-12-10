{{- define "centaur.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "centaur.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "centaur.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "centaur.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" -}}
{{- end -}}

{{- define "centaur.labels" -}}
helm.sh/chart: {{ include "centaur.chart" . }}
{{ include "centaur.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "centaur.selectorLabels" -}}
app.kubernetes.io/name: {{ include "centaur.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "centaur.componentLabels" -}}
{{ include "centaur.labels" .root }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "centaur.componentSelectorLabels" -}}
{{ include "centaur.selectorLabels" .root }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{/*
NetworkPolicy egress rule for Postgres clients. With the bundled Postgres,
allow only its pod. With an external database (postgres.enabled=false), allow
externalDatabase.cidrs (e.g. RDS or Cloud SQL) and the pods matching
externalDatabase.podSelector (an in-cluster database) on externalDatabase.port.
NetworkPolicy cannot match hostnames, so the ranges must cover every address
the database endpoint can resolve to.
*/}}
{{- define "centaur.postgresEgress" -}}
{{- $root := . -}}
{{- if $root.Values.postgres.enabled -}}
- to:
    - podSelector:
        matchLabels:
{{ include "centaur.componentSelectorLabels" (dict "root" $root "component" "postgres") | indent 10 }}
  ports:
    - protocol: TCP
      port: 5432
{{- else -}}
{{- $external := $root.Values.externalDatabase -}}
{{- if and (not $external.cidrs) (not $external.podSelector) -}}
{{- fail "externalDatabase.cidrs or externalDatabase.podSelector must select the external database when postgres.enabled=false and networkPolicy.enabled=true" -}}
{{- end -}}
- to:
{{- range $external.cidrs }}
    - ipBlock:
        cidr: {{ . | quote }}
{{- end }}
{{- with $external.podSelector }}
    - podSelector:
        matchLabels:
{{ toYaml . | indent 10 }}
{{- with $external.namespace }}
      namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: {{ . | quote }}
{{- end }}
{{- end }}
  ports:
    - protocol: TCP
      port: {{ $external.port }}
{{- end -}}
{{- end -}}

{{- define "centaur.componentName" -}}
{{- printf "%s-%s" (include "centaur.fullname" .root) .component | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "centaur.secretEnvName" -}}
{{- required "secretManager.existingSecretName is required" .Values.secretManager.existingSecretName | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "centaur.trustedCaSecretName" -}}
{{- required "firewall.existingCaSecretName is required" .Values.firewall.existingCaSecretName | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "centaur.trustedCaKeySecretName" -}}
{{- required "firewall.existingCaKeySecretName is required" .Values.firewall.existingCaKeySecretName | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "centaur.repoCacheGithubTokenSecretName" -}}
{{- if .Values.repoCache.githubToken.existingSecretName -}}
{{- .Values.repoCache.githubToken.existingSecretName | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-repo-cache-github-token" (include "centaur.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "centaur.repoCachePvcName" -}}
{{- if .Values.repoCache.storage.persistentVolumeClaim.existingClaim -}}
{{- .Values.repoCache.storage.persistentVolumeClaim.existingClaim | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-repo-cache" (include "centaur.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "centaur.repoCacheStorageType" -}}
{{- $storageType := default "hostPath" .Values.repoCache.storage.type -}}
{{- if and (ne $storageType "hostPath") (ne $storageType "persistentVolumeClaim") -}}
{{- fail "repoCache.storage.type must be either hostPath or persistentVolumeClaim" -}}
{{- end -}}
{{- $storageType -}}
{{- end -}}

{{- define "centaur.repositoryVisibility" -}}
{{- $visibility := lower (default "private" .) -}}
{{- if eq $visibility "public" -}}public{{- else -}}private{{- end -}}
{{- end -}}

{{- define "centaur.overlaySources" -}}
{{- $sources := list -}}
{{- with .Values.overlays.sources -}}
{{- range . -}}
{{- if .repo -}}
{{- $source := dict "repo" .repo -}}
{{- with .ref }}{{- $_ := set $source "ref" . -}}{{- end -}}
{{- $_ := set $source "visibility" (include "centaur.repositoryVisibility" .visibility) -}}
{{- /*
Subdir defaults: an omitted key falls back to the conventional layout
(tools, workflows, .agents/skills, connectors); a key explicitly set to ""
disables that surface for the source. Missing directories are skipped at
runtime, so the defaults are safe for repos that only carry some surfaces.
*/ -}}
{{- if hasKey . "toolsSubdir" -}}
{{- with .toolsSubdir }}{{- $_ := set $source "toolsSubdir" . -}}{{- end -}}
{{- else -}}
{{- $_ := set $source "toolsSubdir" "tools" -}}
{{- end -}}
{{- if hasKey . "workflowsSubdir" -}}
{{- with .workflowsSubdir }}{{- $_ := set $source "workflowsSubdir" . -}}{{- end -}}
{{- else -}}
{{- $_ := set $source "workflowsSubdir" "workflows" -}}
{{- end -}}
{{- if hasKey . "skillsSubdir" -}}
{{- with .skillsSubdir }}{{- $_ := set $source "skillsSubdir" . -}}{{- end -}}
{{- else -}}
{{- $_ := set $source "skillsSubdir" ".agents/skills" -}}
{{- end -}}
{{- if hasKey . "connectorsSubdir" -}}
{{- with .connectorsSubdir }}{{- $_ := set $source "connectorsSubdir" . -}}{{- end -}}
{{- else -}}
{{- $_ := set $source "connectorsSubdir" "connectors" -}}
{{- end -}}
{{- with .promptPath }}{{- $_ := set $source "promptPath" . -}}{{- end -}}
{{- with .personasSubdir }}{{- $_ := set $source "personasSubdir" . -}}{{- end -}}
{{- $sources = append $sources $source -}}
{{- end -}}
{{- end -}}
{{- else -}}
{{- if and .Values.toolServer.enabled .Values.toolServer.repo -}}
{{- $source := dict "repo" .Values.toolServer.repo "toolsSubdir" (default "tools" .Values.toolServer.subdir) "workflowsSubdir" "workflows" "skillsSubdir" ".agents/skills" "connectorsSubdir" "connectors" -}}
{{- with .Values.toolServer.ref }}{{- $_ := set $source "ref" . -}}{{- end -}}
{{- $_ := set $source "visibility" (include "centaur.repositoryVisibility" .Values.toolServer.visibility) -}}
{{- $sources = append $sources $source -}}
{{- range .Values.toolServer.extraSources -}}
{{- if .repo -}}
{{- $source := dict "repo" .repo "toolsSubdir" (default "tools" .subdir) "workflowsSubdir" (default "workflows" .workflowsSubdir) "skillsSubdir" (default ".agents/skills" .skillsSubdir) "connectorsSubdir" (default "connectors" .connectorsSubdir) -}}
{{- with .ref }}{{- $_ := set $source "ref" . -}}{{- end -}}
{{- $_ := set $source "visibility" (include "centaur.repositoryVisibility" .visibility) -}}
{{- $sources = append $sources $source -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toJson $sources -}}
{{- end -}}

{{- define "centaur.httpRouteName" -}}
{{- $suffix := default (printf "route-%v" .index) .route.name -}}
{{- printf "%s-%s" (include "centaur.fullname" .root) $suffix | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "centaur.secretResourceVersion" -}}
{{- $secret := lookup "v1" "Secret" .root.Release.Namespace .name -}}
{{- if $secret -}}
{{- $secret.metadata.resourceVersion -}}
{{- else -}}
{{- .name -}}
{{- end -}}
{{- end -}}

{{- define "centaur.infraSecretsChecksum" -}}
{{- if include "centaur.secretFiles" . -}}
{{- /* Files mode names no Secret to follow: mounted files change in place. */ -}}
{{- dict "files" (include "centaur.secretFilePath" (dict "root" . "name" "")) | toJson | sha256sum -}}
{{- else -}}
{{- $envName := include "centaur.secretEnvName" . -}}
{{- $caName := include "centaur.trustedCaSecretName" . -}}
{{- $caKeyName := include "centaur.trustedCaKeySecretName" . -}}
{{- $payload := dict "env" (include "centaur.secretResourceVersion" (dict "root" . "name" $envName)) "ca" (include "centaur.secretResourceVersion" (dict "root" . "name" $caName)) "caKey" (include "centaur.secretResourceVersion" (dict "root" . "name" $caKeyName)) -}}
{{- toJson $payload | sha256sum -}}
{{- end -}}
{{- end -}}

{{- /*
The upstream 1Password Connect subchart names its Service after
`connect.applicationName` (default `onepassword-connect`) and exposes the
API on `connect.api.httpPort` (default 8080). The Service is in the same
namespace as this release, so a short DNS name is enough.
*/ -}}
{{- define "centaur.onepasswordConnectAppName" -}}
{{- default "onepassword-connect" (((.Values.onepasswordConnect).connect).applicationName) -}}
{{- end -}}

{{- define "centaur.onepasswordConnectPort" -}}
{{- default 8080 ((((.Values.onepasswordConnect).connect).api).httpPort) -}}
{{- end -}}

{{- define "centaur.onepasswordConnectHost" -}}
{{- include "centaur.onepasswordConnectAppName" . -}}
{{- end -}}

{{- define "centaur.onepasswordConnectUrl" -}}
{{- printf "http://%s:%v" (include "centaur.onepasswordConnectHost" .) (include "centaur.onepasswordConnectPort" .) -}}
{{- end -}}

{{- /*
Render the standard Kubernetes PodSpec scheduling fields supported by
chart-managed workloads.
*/ -}}
{{- define "centaur.podScheduling" -}}
{{- $values := .values -}}
{{- $indent := .indent -}}
{{- with $values.nodeSelector -}}
{{- printf "nodeSelector:\n%s" (toYaml . | indent 2) | nindent $indent }}
{{- end -}}
{{- with $values.affinity -}}
{{- printf "affinity:\n%s" (toYaml . | indent 2) | nindent $indent }}
{{- end -}}
{{- with $values.tolerations -}}
{{- printf "tolerations:\n%s" (toYaml . | indent 2) | nindent $indent }}
{{- end -}}
{{- end -}}

{{- /*
console — control plane (formerly "iron-control"), served by api-rs, for authenticated API
access and encrypted secret storage. Required in-cluster ClusterIP Service.

Backwards compatibility: the canonical values key is `console`; `ironControl` is
a deprecated alias that is still honored. `centaur.consoleValues` returns the
effective config by deep-merging the two — chart defaults live under `console`,
and any explicitly set `ironControl.*` values are layered on top so existing
deployments that still configure `ironControl` keep working unchanged. If a key
is set under BOTH, the legacy `ironControl` value wins for that key. All
templates should consume this helper rather than `.Values.console` /
`.Values.ironControl` directly.

In-cluster Service/DNS names use the "console" component (e.g.
`<release>-centaur-console`). The api-rs-facing env var stays IRON_CONTROL_URL
(its name is hardcoded in the Rust binaries); the URL *value* is derived from
`centaur.consoleUrl`.

The Console is served by api-rs. The `console` Service survives only as a
compatibility alias (same name and port, forwarding to api-rs) for in-cluster
clients that default to `centaur-console:3000`, and `centaur.consoleUrl` returns
the api-rs Service URL. api-rs also owns the Console schema and the Slack
channel catalog.
*/ -}}
{{- define "centaur.consoleValues" -}}
{{- $console := deepCopy (.Values.console | default dict) -}}
{{- $legacy := .Values.ironControl | default dict -}}
{{- toYaml (mergeOverwrite $console $legacy) -}}
{{- end -}}

{{- /*
Company-context values. `companyContext` used to be named
`experimentalCompanyContext`; the old key is a deprecated alias that is still
honored. As with `ironControl`, explicitly set alias values are layered over
the chart defaults and win for any key set under both. Templates should
consume this helper rather than the raw values.
*/ -}}
{{- define "centaur.companyContextValues" -}}
{{- $companyContext := deepCopy (.Values.companyContext | default dict) -}}
{{- $legacy := .Values.experimentalCompanyContext | default dict -}}
{{- toYaml (mergeOverwrite $companyContext $legacy) -}}
{{- end -}}

{{- define "centaur.consoleName" -}}
{{- include "centaur.componentName" (dict "root" . "component" "console") -}}
{{- end -}}

{{- /*
The in-cluster Console URL. The Console is served by api-rs, so this is always
the api-rs Service: sandboxes, iron-proxy, proxy-sync, and api-rs itself
(`IRON_CONTROL_URL`) dial it. The Console is part of api-rs, so a deployment with
apiRs.enabled=false has none; fail rather than render a URL nothing answers.
*/ -}}
{{- define "centaur.consoleUrl" -}}
{{- if not .Values.apiRs.enabled -}}
{{- fail "the Console is served by api-rs: this chart requires apiRs.enabled=true" -}}
{{- end -}}
{{- printf "http://%s:%v" (include "centaur.serviceHost" (dict "root" . "name" (include "centaur.componentName" (dict "root" . "component" "api-rs")))) .Values.apiRs.port -}}
{{- end -}}

{{- /*
Init container that blocks on a psql predicate against a Console database.
Console-database clients use it so they start only after api-rs has applied
the schema.

Params: root, name (container name), database (PGDATABASE), query (SQL returning
t for ready), message (log line while waiting), key (optional values key of the
calling service, whose `database.existingSecretName` then supplies the URL). A
caller must also render centaur.databaseTlsVolume in its pod. It connects through
IRON_CONTROL_DATABASE_URL, which carries no database path, so PGDATABASE selects
the logical database.
*/ -}}
{{- define "centaur.consoleDbWait" -}}
{{- $root := .root -}}
- name: {{ .name }}
  image: {{ include "centaur.image" $root.Values.postgres.image | quote }}
  imagePullPolicy: {{ $root.Values.postgres.image.pullPolicy }}
  command:
    - /bin/sh
    - -ec
    - |
{{- if include "centaur.secretFiles" $root }}
      if [ ! -s "$CONSOLE_DATABASE_PASSWORD_FILE" ]; then
        echo "CONSOLE_DATABASE_PASSWORD_FILE names a file that is missing or empty" >&2
        exit 1
      fi
      PGPASSWORD="$(cat "$CONSOLE_DATABASE_PASSWORD_FILE")"
      export PGPASSWORD
{{- end }}
      until [ "$(psql "$CONSOLE_DATABASE_URL" -tAc "{{ .query }}")" = "t" ]; do
        echo "{{ .message }}"
        sleep 2
      done
  env:
{{- if include "centaur.secretFiles" $root }}
{{- $waitValues := include "centaur.serviceValues" (dict "root" $root "key" (required "centaur.consoleDbWait needs the calling service's values key when secrets.source=files" .key)) | fromYaml }}
{{ include "centaur.databaseUrlFileEnv" (dict "root" $root "name" "CONSOLE_DATABASE_URL" "url" ($waitValues.database | default dict).consoleUrl "from" (printf "%s.database.consoleUrl" .key)) | indent 4 }}
{{- else }}
    - name: CONSOLE_DATABASE_URL
      valueFrom:
        secretKeyRef:
{{- if .key }}
{{ include "centaur.databaseUrlSecretRef" (dict "root" $root "key" .key "url" "console") | indent 10 }}
{{- else }}
          name: {{ include "centaur.secretEnvName" $root }}
          key: {{ printf "%sIRON_CONTROL_DATABASE_URL" $root.Values.secretManager.envPrefix }}
{{- end }}
{{- end }}
    - name: PGDATABASE
      value: {{ .database | quote }}
{{- with (include "centaur.databaseTlsEnv" $root | trim) }}
{{ . | indent 4 }}
{{- end }}
{{- if or (include "centaur.databaseTlsVolumeMount" $root | trim) .extraVolumeMounts }}
  volumeMounts:
{{- with (include "centaur.databaseTlsVolumeMount" $root | trim) }}
{{ . | indent 4 }}
{{- end }}
{{- with .extraVolumeMounts }}
{{ toYaml . | indent 4 }}
{{- end }}
{{- end }}
  securityContext:
{{ toYaml $root.Values.containerSecurityContext | nindent 4 }}
    seccompProfile:
      type: RuntimeDefault
{{- end -}}

{{- define "centaur.proxySyncName" -}}
{{- include "centaur.componentName" (dict "root" . "component" "proxy-sync") -}}
{{- end -}}

{{- define "centaur.proxySyncUrl" -}}
{{- printf "http://%s:%v" (include "centaur.serviceHost" (dict "root" . "name" (include "centaur.proxySyncName" .))) .Values.proxySync.port -}}
{{- end -}}

{{- /*
Keyword search backend the database is migrated with: an explicit
DATABASE_TEXT_SEARCH in apiRs.extraEnv wins, then "paradedb" for the bundled
Postgres, then externalDatabase.textSearch (default "postgres").
*/ -}}
{{- define "centaur.databaseTextSearch" -}}
{{- get .Values.apiRs.extraEnv "DATABASE_TEXT_SEARCH" | default (ternary "paradedb" (default "postgres" .Values.externalDatabase.textSearch) .Values.postgres.enabled) -}}
{{- end -}}

{{- /*
Effective values for a service key. companyContext goes through its alias
merge; every other key is read as is. Params: root, key.
*/ -}}
{{- define "centaur.serviceValues" -}}
{{- if eq .key "companyContext" -}}
{{- include "centaur.companyContextValues" .root -}}
{{- else -}}
{{- toYaml (index .root.Values .key | default dict) -}}
{{- end -}}
{{- end -}}

{{- /*
Whether a service applies its own schema migrations when it starts:
`<key>.migrateOnStart`, default true. Renders "true" or "false"; anything but
true (the boolean or the string, as `--set-string` passes it) is "false". Set
it false when the database is migrated ahead of time (for example by the
migrate Job) and the service connects as a role that may not change the
schema. Params: root, key.
*/ -}}
{{- define "centaur.migrateOnStart" -}}
{{- $values := include "centaur.serviceValues" . | fromYaml -}}
{{- $migrate := true -}}
{{- if hasKey $values "migrateOnStart" -}}
{{- $migrate = $values.migrateOnStart -}}
{{- end -}}
{{- ternary "true" "false" (eq (toString $migrate) "true") -}}
{{- end -}}

{{- /*
Per-service database credentials. A service whose `<key>.database.existingSecretName`
is set reads its connection URLs from that Secret, so each service can connect
as its own least-privilege role; otherwise it reads them from the shared
secretManager Secret under the usual keys, as before. Renders the `name` and
`key` of a secretKeyRef. Params: root, key (values key, e.g. "proxySync"),
url ("session" for DATABASE_URL, "console" for IRON_CONTROL_DATABASE_URL).
*/ -}}
{{- define "centaur.databaseUrlSecretRef" -}}
{{- $root := .root -}}
{{- $values := include "centaur.serviceValues" . | fromYaml -}}
{{- $database := $values.database | default dict -}}
{{- $isConsole := eq (default "session" .url) "console" -}}
{{- if $database.existingSecretName -}}
name: {{ $database.existingSecretName | quote }}
key: {{ ternary (default "IRON_CONTROL_DATABASE_URL" $database.consoleUrlKey) (default "DATABASE_URL" $database.urlKey) $isConsole | quote }}
{{- else -}}
name: {{ include "centaur.secretEnvName" $root }}
key: {{ printf "%s%s" $root.Values.secretManager.envPrefix (ternary "IRON_CONTROL_DATABASE_URL" "DATABASE_URL" $isConsole) }}
{{- end -}}
{{- end -}}

{{- /*
TLS to the database. externalDatabase.tls.sslMode becomes PGSSLMODE and the
CA in externalDatabase.tls.caSecretName becomes PGSSLROOTCERT. libpq (psql)
and sqlx read both when the connection URL does not set sslmode or
sslrootcert itself, so the same Secrets work with and without the CA. A
caller that renders the env must also render the volume and the mount below.
All three render nothing while sslMode and caSecretName are empty.
*/ -}}
{{- define "centaur.databaseTlsCaPath" -}}
{{- $tls := .Values.externalDatabase.tls | default dict -}}
{{- printf "%s/%s" (trimSuffix "/" (default "/etc/centaur/database-ca" $tls.mountPath)) (default "ca.crt" $tls.caSecretKey) -}}
{{- end -}}

{{- define "centaur.databaseTlsEnv" -}}
{{- $tls := .Values.externalDatabase.tls | default dict -}}
{{- if $tls.sslMode }}
{{- if not (has (toString $tls.sslMode) (list "disable" "allow" "prefer" "require" "verify-ca" "verify-full")) }}
{{- fail (printf "externalDatabase.tls.sslMode=%q is not one of disable, allow, prefer, require, verify-ca, verify-full" (toString $tls.sslMode)) }}
{{- end }}
- name: PGSSLMODE
  value: {{ $tls.sslMode | quote }}
{{- end }}
{{- if and $tls.caSecretName $tls.caConfigMapName }}
{{- fail "externalDatabase.tls.caSecretName and externalDatabase.tls.caConfigMapName are both set: give the database CA once" }}
{{- end }}
{{- if or $tls.caSecretName $tls.caConfigMapName }}
- name: PGSSLROOTCERT
  value: {{ include "centaur.databaseTlsCaPath" . | quote }}
{{- end }}
{{- end -}}

{{- /*
The same for a Node service (the chat bots, which connect with node-postgres).
node-postgres reads PGSSLMODE: require, verify-ca and verify-full all turn on
TLS with full verification (chain and host name) against Node's trust store.
It does not read PGSSLROOTCERT, so the database CA is added to that trust
store through NODE_EXTRA_CA_CERTS. Node takes a single file there: a service
that already sets it from its own `extraCaCertificates` keeps that file, and
its bundle must then include the database CA (the connection fails closed if
it does not). Params: root, extraCa (the service's extraCaCertificates, or
empty).
*/ -}}
{{- define "centaur.databaseTlsNodeEnv" -}}
{{- $tls := .root.Values.externalDatabase.tls | default dict -}}
{{- include "centaur.databaseTlsEnv" .root }}
{{- if and (or $tls.caSecretName $tls.caConfigMapName) (not .extraCa) }}
- name: NODE_EXTRA_CA_CERTS
  value: {{ include "centaur.databaseTlsCaPath" .root | quote }}
{{- end }}
{{- end -}}

{{- define "centaur.databaseTlsVolumeMount" -}}
{{- $tls := .Values.externalDatabase.tls | default dict -}}
{{- if or $tls.caSecretName $tls.caConfigMapName }}
- name: database-ca
  mountPath: {{ trimSuffix "/" (default "/etc/centaur/database-ca" $tls.mountPath) | quote }}
  readOnly: true
{{- end }}
{{- end -}}

{{- define "centaur.databaseTlsVolume" -}}
{{- $tls := .Values.externalDatabase.tls | default dict -}}
{{- if $tls.caSecretName }}
{{- include "centaur.rejectInFilesMode" (dict "root" . "set" true "what" "externalDatabase.tls.caSecretName (use externalDatabase.tls.caConfigMapName)") }}
- name: database-ca
  secret:
    secretName: {{ $tls.caSecretName | quote }}
    items:
      - key: {{ default "ca.crt" $tls.caSecretKey | quote }}
        path: {{ default "ca.crt" $tls.caSecretKey | quote }}
{{- else if $tls.caConfigMapName }}
- name: database-ca
  configMap:
    name: {{ $tls.caConfigMapName | quote }}
    items:
      - key: {{ default "ca.crt" $tls.caSecretKey | quote }}
        path: {{ default "ca.crt" $tls.caSecretKey | quote }}
{{- end }}
{{- end -}}

{{- /*
Per-service ServiceAccounts. Each entry is a values key, the component name
its workload uses, and whether the workload renders. api-rs is not listed: it
always renders its own ServiceAccount with the RBAC it needs.
*/ -}}
{{- define "centaur.serviceAccountServices" -}}
{{- $companyContext := include "centaur.companyContextValues" . | fromYaml -}}
- {key: companyContext, component: company-context, enabled: {{ $companyContext.enabled | default false }}}
- {key: brain, component: brain, enabled: {{ .Values.brain.enabled | default false }}}
- {key: proxySync, component: proxy-sync, enabled: true}
- {key: tokenBroker, component: token-broker, enabled: {{ .Values.tokenBroker.enabled | default false }}}
- {key: workflowDiscovery, component: workflow-discovery, enabled: {{ .Values.apiRs.enabled | default false }}}
- {key: repoCache, component: repo-cache, enabled: {{ .Values.repoCache.enabled | default false }}}
- {key: slackbotv2, component: slackbotv2, enabled: {{ .Values.slackbotv2.enabled | default false }}}
- {key: linearbot, component: linearbot, enabled: {{ .Values.linearbot.enabled | default false }}}
- {key: githubbot, component: githubbot, enabled: {{ .Values.githubbot.enabled | default false }}}
- {key: discordbot, component: discordbot, enabled: {{ .Values.discordbot.enabled | default false }}}
- {key: teamsbot, component: teamsbot, enabled: {{ .Values.teamsbot.enabled | default false }}}
{{- end -}}

{{- /*
The ServiceAccount a service's pods run as. With `<key>.serviceAccount.create`
the chart renders it, named `<key>.serviceAccount.name` or after the
component. Without create, `<key>.serviceAccount.name` names an existing one,
and empty leaves the namespace default (the chart's behavior before per-service
accounts). Params: root, key, component.
*/ -}}
{{- define "centaur.serviceAccountName" -}}
{{- $values := include "centaur.serviceValues" . | fromYaml -}}
{{- $serviceAccount := $values.serviceAccount | default dict -}}
{{- if $serviceAccount.create -}}
{{- default (include "centaur.componentName" (dict "root" .root "component" .component)) $serviceAccount.name -}}
{{- else -}}
{{- $serviceAccount.name | default "" -}}
{{- end -}}
{{- end -}}

{{- /*
An image reference. `image.digest` (sha256:<64 hex>) pins the image by
content and wins over the tag: `repository@sha256:...`. Without it the
reference is `repository:tag`. Param: the image values (repository, tag,
digest).
*/ -}}
{{- define "centaur.image" -}}
{{- if .digest -}}
{{- if not (regexMatch "^sha256:[0-9a-f]{64}$" (toString .digest)) -}}
{{- fail (printf "image.digest %q for %s is not sha256:<64 lowercase hex characters>" (toString .digest) .repository) -}}
{{- end -}}
{{- printf "%s@%s" .repository .digest -}}
{{- else -}}
{{- printf "%s:%s" .repository .tag -}}
{{- end -}}
{{- end -}}

{{- /*
The namespace sandboxes, their proxies and the objects api-rs creates for
them live in: `sandbox.namespace`, or the release namespace when it is empty.
*/ -}}
{{- define "centaur.sandboxNamespace" -}}
{{- default .Release.Namespace .Values.sandbox.namespace -}}
{{- end -}}

{{- /* "true" when sandboxes run in a namespace other than the release's. */ -}}
{{- define "centaur.sandboxNamespaceSplit" -}}
{{- if ne (include "centaur.sandboxNamespace" .) .Release.Namespace -}}true{{- end -}}
{{- end -}}

{{- /*
The host a pod dials a control-plane Service at. Sandboxes and their proxies
are handed these, so when they run in a namespace of their own the name is
qualified with the release namespace; otherwise it is the bare Service name,
as before. Params: root, name (the Service name).
*/ -}}
{{- define "centaur.serviceHost" -}}
{{- if include "centaur.sandboxNamespaceSplit" .root -}}
{{- printf "%s.%s.svc" .name .root.Release.Namespace -}}
{{- else -}}
{{- .name -}}
{{- end -}}
{{- end -}}

{{- /*
`metadata.namespace` for an object that belongs with the sandboxes. Renders
nothing while sandboxes share the release namespace. Param: root.
*/ -}}
{{- define "centaur.sandboxNamespaceMetadata" -}}
{{- if include "centaur.sandboxNamespaceSplit" . }}
  namespace: {{ include "centaur.sandboxNamespace" . | quote }}
{{- end }}
{{- end -}}

{{- /*
The namespaceSelector line of a NetworkPolicy peer that selects pods across
the control-plane/sandbox boundary. Renders nothing while both share the
release namespace. Params: root, namespace, indent.
*/ -}}
{{- define "centaur.crossNamespaceSelector" -}}
{{- if include "centaur.sandboxNamespaceSplit" .root }}
{{ printf "namespaceSelector:\n  matchLabels:\n    kubernetes.io/metadata.name: %s" (.namespace | quote) | indent (int .indent) }}
{{- end }}
{{- end -}}

{{- /*
Postgres egress for a policy rendered in the sandbox namespace. Same as
centaur.postgresEgress, except that an in-cluster database selected without
a namespace (the bundled Postgres, or externalDatabase.podSelector alone) is
matched in the release namespace, where it runs.
*/ -}}
{{- define "centaur.postgresEgressFromSandbox" -}}
{{- $root := . -}}
{{- $external := $root.Values.externalDatabase -}}
{{- if not (include "centaur.sandboxNamespaceSplit" $root) -}}
{{- include "centaur.postgresEgress" $root -}}
{{- else if $root.Values.postgres.enabled -}}
- to:
    - podSelector:
        matchLabels:
{{ include "centaur.componentSelectorLabels" (dict "root" $root "component" "postgres") | indent 10 }}
      namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: {{ $root.Release.Namespace | quote }}
  ports:
    - protocol: TCP
      port: 5432
{{- else if and $external.podSelector (not $external.namespace) -}}
{{- include "centaur.postgresEgress" (dict "Values" (mergeOverwrite (deepCopy $root.Values) (dict "externalDatabase" (dict "namespace" $root.Release.Namespace))) "Release" $root.Release "Chart" $root.Chart) -}}
{{- else -}}
{{- include "centaur.postgresEgress" $root -}}
{{- end -}}
{{- end -}}

{{- /*
Where secrets come from. `secrets.source: kubernetes` (the default) reads
them from Kubernetes Secrets with secretKeyRef and envFrom, as before.
`secrets.source: files` renders no Secret, secretKeyRef or envFrom: every
secret variable X becomes X_FILE, the path of a file under
`secrets.filesMountPath` named after the variable, and every database URL
becomes a plain password-less value beside <NAME>_PASSWORD_FILE. The files
come from volumes the operator adds to each workload with `extraVolumes` and
`extraVolumeMounts` (for example a CSI secrets-store volume per
ServiceAccount). Renders "true" in files mode.
*/ -}}
{{- define "centaur.secretFiles" -}}
{{- $source := default "kubernetes" (.Values.secrets | default dict).source -}}
{{- if not (has $source (list "kubernetes" "files")) -}}
{{- fail (printf "secrets.source=%q is not one of kubernetes, files" (toString $source)) -}}
{{- end -}}
{{- if eq $source "files" -}}true{{- end -}}
{{- end -}}

{{- /* Path of the file holding a secret. Params: root, name (the variable). */ -}}
{{- define "centaur.secretFilePath" -}}
{{- printf "%s/%s" (trimSuffix "/" (default "/var/run/secrets/centaur" (.root.Values.secrets | default dict).filesMountPath)) .name -}}
{{- end -}}

{{- /* The X_FILE variable for secret variable X. Params: root, name. */ -}}
{{- define "centaur.secretFileEnv" -}}
- name: {{ .name }}_FILE
  value: {{ include "centaur.secretFilePath" . | quote }}
{{- end -}}

{{- /*
A secret variable read from the shared secretManager Secret, or in files mode
its X_FILE. Params: root, name (the variable the service reads), key (the
Secret key without the prefix; defaults to name), optional. An optional
variable renders in files mode only when `secrets.optionalFiles` lists it: a
file variable that points at nothing stops the service.
*/ -}}
{{- define "centaur.sharedSecretEnv" -}}
{{- if include "centaur.secretFiles" .root -}}
{{- if or (not .optional) (has .name ((.root.Values.secrets | default dict).optionalFiles | default list)) -}}
{{ include "centaur.secretFileEnv" . }}
{{- end -}}
{{- else -}}
- name: {{ .name }}
  valueFrom:
    secretKeyRef:
      name: {{ include "centaur.secretEnvName" .root }}
      key: {{ printf "%s%s" .root.Values.secretManager.envPrefix (default .name .key) }}
{{- if .optional }}
      optional: true
{{- end }}
{{- end -}}
{{- end -}}

{{- /*
A database URL without a password, and the file its password is read from:
NAME_URL beside NAME_PASSWORD_FILE. Params: root, name (the URL variable),
url (the value), from (the values path it comes from, for messages).
*/ -}}
{{- define "centaur.databaseUrlFileEnv" -}}
{{- $url := required (printf "%s is required when secrets.source=files: the database URL without a password" .from) .url | toString -}}
{{- /* A password can sit in the userinfo, in a `password` query parameter
(a percent-encoded parameter name could spell one, so it is refused too), or
in a keyword/value string. The value is never echoed in the message. */ -}}
{{- if not (regexMatch "^[A-Za-z][A-Za-z0-9+.-]*://" $url) -}}
{{- fail (printf "%s is not a URL (scheme://user@host:port/database): with secrets.source=files a keyword/value connection string is not accepted, since it could carry a password" .from) -}}
{{- end -}}
{{- if or (regexMatch "^[A-Za-z][A-Za-z0-9+.-]*://[^/?#@]*:[^/?#@]*@" $url) (regexMatch "(?i)[?&]password=" $url) (regexMatch "(?i)[?&][^=&#]*%[0-9a-f]{2}[^=&#]*=" $url) -}}
{{- fail (printf "%s carries a password: with secrets.source=files the password is read from a file and the URL must not hold one" .from) -}}
{{- end -}}
- name: {{ .name }}
  value: {{ $url | quote }}
- name: {{ trimSuffix "_URL" .name }}_PASSWORD_FILE
  value: {{ include "centaur.secretFilePath" (dict "root" .root "name" (printf "%s_PASSWORD" (trimSuffix "_URL" .name))) | quote }}
{{- end -}}

{{- /*
A service's database URL variable: from its Secret (centaur.databaseUrlSecretRef)
or, in files mode, `<key>.database.url` / `<key>.database.consoleUrl` beside
the password file. Params: root, key, url ("session" or "console"), name (the
variable).
*/ -}}
{{- define "centaur.databaseUrlEnv" -}}
{{- if include "centaur.secretFiles" .root -}}
{{- $values := include "centaur.serviceValues" . | fromYaml -}}
{{- $database := $values.database | default dict -}}
{{- $isConsole := eq (default "session" .url) "console" -}}
{{- include "centaur.rejectInFilesMode" (dict "root" .root "set" $database.existingSecretName "what" (printf "%s.database.existingSecretName (use %s.database.url and consoleUrl)" .key .key)) -}}
{{- include "centaur.databaseUrlFileEnv" (dict "root" .root "name" .name "url" (ternary $database.consoleUrl $database.url $isConsole) "from" (printf "%s.database.%s" .key (ternary "consoleUrl" "url" $isConsole))) -}}
{{- else -}}
- name: {{ .name }}
  valueFrom:
    secretKeyRef:
{{ include "centaur.databaseUrlSecretRef" . | indent 6 }}
{{- end -}}
{{- end -}}

{{- /*
Fail when a value that needs a Kubernetes Secret is set in files mode.
Params: root, set (the value), what (its name and what to do instead).
*/ -}}
{{- define "centaur.rejectInFilesMode" -}}
{{- if and (include "centaur.secretFiles" .root) .set -}}
{{- fail (printf "%s cannot be used with secrets.source=files: it reads a Kubernetes Secret" .what) -}}
{{- end -}}
{{- end -}}

{{- /*
runtimeClassName and priorityClassName for a chart-managed workload, beside
centaur.podScheduling. Params: values, indent, skipPriority (for a workload
that already renders its priorityClassName).
*/ -}}
{{- define "centaur.podClasses" -}}
{{- $values := .values -}}
{{- $indent := .indent -}}
{{- with $values.runtimeClassName -}}
{{- printf "runtimeClassName: %s" (. | quote) | nindent $indent }}
{{- end -}}
{{- if not .skipPriority -}}
{{- with $values.priorityClassName -}}
{{- printf "priorityClassName: %s" (. | quote) | nindent $indent }}
{{- end -}}
{{- end -}}
{{- end -}}
