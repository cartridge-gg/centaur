#!/usr/bin/env bash
# Render tests for the chart: external database, migrate Job, per-service
# database Secrets and ServiceAccounts, database TLS and isolated sandboxes;
# and a sandbox namespace of its own, secrets from mounted files, images by
# digest, per-workload placement, the sandbox proxy switches and the proxies'
# own placement and security contexts. They render the example values and check that each setting
# reaches the pods it is meant for, and that the default render does not
# change. Needs only helm.
#
#   contrib/chart/tests/render-test.sh            # check
#   UPDATE_GOLDEN=1 contrib/chart/tests/render-test.sh   # rewrite the golden
set -euo pipefail

tests_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chart_src="$(cd "$tests_dir/.." && pwd)"
example_values="$chart_src/values.external-database.example.yaml"
golden="$tests_dir/golden/external-database.yaml"
default_golden="$tests_dir/golden/default.yaml"
isolated_values="$tests_dir/values/isolated.yaml"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# The 1Password Connect subchart is fetched by `helm dependency build`. It is
# off by default and never rendered here, so without it, render a copy of the
# chart that does not declare it instead of reaching the network.
chart="$chart_src"
if ! ls "$chart_src"/charts/connect-*.tgz >/dev/null 2>&1; then
  cp -R "$chart_src" "$tmp/chart"
  awk '
    /^  - name: connect$/ { skip = 1; next }
    skip && /^  - name:/ { skip = 0 }
    !skip
  ' "$chart_src/Chart.yaml" >"$tmp/chart/Chart.yaml"
  chart="$tmp/chart"
fi

failures=0
fail() {
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}
pass() {
  echo "ok: $*"
}

render() {
  helm template t "$chart" --namespace centaur "$@"
}

helm lint "$chart" >/dev/null && pass "helm lint (defaults)" || fail "helm lint (defaults)"
helm lint "$chart" -f "$example_values" >/dev/null && pass "helm lint (example)" || fail "helm lint (example)"

# Defaults: the bundled Postgres, no migrate Job, no per-service accounts.
render >"$tmp/default.yaml"
grep -q '^kind: StatefulSet$' "$tmp/default.yaml" && pass "defaults render the bundled Postgres" \
  || fail "defaults no longer render the bundled Postgres"
grep -q 'centaur/templates/migrate-job.yaml' "$tmp/default.yaml" && fail "defaults render the migrate Job" \
  || pass "defaults render no migrate Job"
grep -q 'centaur/templates/serviceaccounts.yaml' "$tmp/default.yaml" && fail "defaults render per-service ServiceAccounts" \
  || pass "defaults render no per-service ServiceAccounts"

# The example: external database, migrate Job, accounts, isolated sandboxes.
render -f "$example_values" >"$tmp/example.yaml"
grep -q '^kind: StatefulSet$' "$tmp/example.yaml" && fail "example renders a StatefulSet" \
  || pass "example renders no StatefulSet"
grep -q 'name: t-centaur-postgres$' "$tmp/example.yaml" && fail "example renders a Postgres object" \
  || pass "example renders no Postgres object"
grep -qi 'local-path' "$tmp/example.yaml" && fail "example references local-path" \
  || pass "example references no local-path storage"
# Only core Kubernetes APIs: no controller- or operator-specific object
# (ingress controllers, VPN operators, proxy classes) is needed to install.
unexpected_apis="$(grep '^apiVersion: ' "$tmp/example.yaml" | sort -u |
  grep -vxE 'apiVersion: (v1|apps/v1|batch/v1|networking\.k8s\.io/v1|rbac\.authorization\.k8s\.io/v1)' || true)"
[ -z "$unexpected_apis" ] && pass "example renders only core Kubernetes APIs" \
  || fail "example renders non-core APIs: $unexpected_apis"
grep -qE '^kind: (Ingress|HTTPRoute|Gateway)$' "$tmp/example.yaml" && fail "example renders an ingress-like object" \
  || pass "example renders no ingress-like object"
grep -qE 'ingressClassName|kubernetes\.io/ingress' "$tmp/example.yaml" && fail "example references an ingress class" \
  || pass "example references no ingress class"

for component in api-rs company-context brain proxy-sync token-broker workflow-discovery repo-cache slackbotv2 migrate; do
  if awk -v want="t-centaur-$component" '
      /^kind: / { kind = $2 }
      /^  name: / && kind == "ServiceAccount" && $2 == want { found = 1 }
      END { exit !found }
    ' "$tmp/example.yaml"; then
    pass "ServiceAccount for $component"
  else
    fail "no ServiceAccount for $component"
  fi
done

grep -q '^kind: Job$' "$tmp/example.yaml" && grep -q 'helm.sh/hook: pre-install,pre-upgrade' "$tmp/example.yaml" \
  && pass "migrate Job renders as a pre-install/pre-upgrade hook" || fail "migrate Job missing or not a hook"
for env in 'SESSION_SANDBOX_RUNTIME_CLASS_NAME' 'SESSION_SANDBOX_TOLERATIONS' 'SESSION_SANDBOX_NODE_SELECTOR' 'SESSION_SANDBOX_STATE_VOLUME_STORAGE_CLASS_NAME'; do
  grep -q "name: $env\$" "$tmp/example.yaml" && pass "api-rs passes $env" || fail "api-rs does not pass $env"
done

# Every value the example sets must reach the pods it is meant for. The other
# chat bots are off in the example; turn them on with the same settings.
all_bots=(
  --set linearbot.enabled=true --set githubbot.enabled=true --set githubbot.userName=bot
  --set discordbot.enabled=true --set teamsbot.enabled=true
)
for bot in linearbot githubbot discordbot teamsbot; do
  all_bots+=(--set "$bot.database.existingSecretName=centaur-db-$bot" --set "$bot.serviceAccount.create=true")
done
# One file per template, so a check reads one workload's pods only.
tpl() {
  local template="$1" out="$tmp/tpl-$1"
  [ -f "$out" ] || render -f "$example_values" "${all_bots[@]}" --show-only "templates/$template.yaml" >"$out"
  echo "$out"
}
count() {
  grep -cE -- "$1" "$2" || true
}
# The Secret names an env var is read from, one per container that has it.
env_secrets() {
  awk -v want="- name: $2" '
    $0 ~ /^ *- name: / { inside = ($0 ~ want "$") }
    inside && $1 == "name:" { gsub(/"/, "", $2); print $2 }
  ' "$1" | sort -u | tr '\n' ' '
}

# template : component : containers that connect to the database
workloads='
apirs:api-rs:1
brain:brain:1
company-context:company-context:1
proxy-sync:proxy-sync:2
token-broker:token-broker:2
slackbotv2:slackbotv2:1
linearbot:linearbot:1
githubbot:githubbot:1
discordbot:discordbot:1
teamsbot:teamsbot:1
workflow-discovery:workflow-discovery:0
repo-cache:repo-cache:0
'
for entry in $workloads; do
  IFS=: read -r template component db_containers <<<"$entry"
  file="$(tpl "$template")"
  [ "$(count "^      serviceAccountName: \"?t-centaur-$component\"?\$" "$file")" = 1 ] \
    && pass "$component pods run as their own ServiceAccount" \
    || fail "$component pods do not set serviceAccountName"
  if [ "$component" != api-rs ]; then
    grep -q '^      automountServiceAccountToken: false$' "$file" \
      && pass "$component pods mount no API token" || fail "$component pods may mount an API token"
  fi
  if [ "$db_containers" -gt 0 ]; then
    [ "$(count 'name: PGSSLMODE$' "$file")" = "$db_containers" ] &&
      [ "$(count 'value: "verify-full"$' "$file")" = "$db_containers" ] &&
      [ "$(count 'name: PGSSLROOTCERT$' "$file")" = "$db_containers" ] &&
      [ "$(count 'mountPath: "/etc/centaur/database-ca"$' "$file")" = "$db_containers" ] &&
      [ "$(count 'secretName: "centaur-db-server-ca"$' "$file")" = 1 ] \
      && pass "$component: database TLS on every database container" \
      || fail "$component: database TLS env, CA mount or CA volume missing"
  else
    grep -q 'PGSSL' "$file" && fail "$component: unexpected database TLS env" \
      || pass "$component: no database, no database TLS env"
  fi
done
for bot in slackbotv2 linearbot githubbot discordbot teamsbot; do
  grep -A1 'name: NODE_EXTRA_CA_CERTS$' "$(tpl "$bot")" | grep -q 'value: "/etc/centaur/database-ca/ca.crt"$' \
    && pass "$bot trusts the database CA" || fail "$bot does not trust the database CA"
done
# A bot with its own CA bundle keeps it (Node reads one file).
render -f "$example_values" --set-string slackbotv2.extraCaCertificates=PEM --show-only templates/slackbotv2.yaml >"$tmp/bot-ca.yaml"
[ "$(count 'name: NODE_EXTRA_CA_CERTS$' "$tmp/bot-ca.yaml")" = 1 ] &&
  grep -A1 'name: NODE_EXTRA_CA_CERTS$' "$tmp/bot-ca.yaml" | grep -q 'extra-ca-certificates.pem$' &&
  grep -q 'name: PGSSLMODE$' "$tmp/bot-ca.yaml" \
  && pass "a bot with extraCaCertificates keeps its bundle" || fail "extraCaCertificates and the database CA collide"

# template : env var : the only Secret it may come from
secret_refs='
apirs:DATABASE_URL:centaur-db-api
apirs:IRON_CONTROL_DATABASE_URL:centaur-db-api
company-context:DATABASE_URL:centaur-db-company-context
company-context:IRON_CONTROL_DATABASE_URL:centaur-db-company-context
proxy-sync:IRON_CONTROL_DATABASE_URL:centaur-db-console
proxy-sync:CONSOLE_DATABASE_URL:centaur-db-console
token-broker:IRON_CONTROL_DATABASE_URL:centaur-db-console
token-broker:CONSOLE_DATABASE_URL:centaur-db-console
brain:BRAIN_DATABASE_URL:centaur-db-brain
slackbotv2:SLACKBOTV2_DATABASE_URL:centaur-db-slackbot
linearbot:LINEARBOT_DATABASE_URL:centaur-db-linearbot
githubbot:GITHUBBOT_DATABASE_URL:centaur-db-githubbot
discordbot:DISCORDBOT_DATABASE_URL:centaur-db-discordbot
teamsbot:TEAMSBOT_DATABASE_URL:centaur-db-teamsbot
'
for entry in $secret_refs; do
  IFS=: read -r template env secret <<<"$entry"
  got="$(env_secrets "$(tpl "$template")" "$env")"
  [ "$got" = "$secret " ] && pass "$template reads $env from $secret" \
    || fail "$template reads $env from '${got}', not $secret"
done

# Services that do not migrate at start.
grep -A1 'name: API_RS_MIGRATE_ON_START$' "$(tpl apirs)" | grep -q 'value: "false"$' \
  && pass "api-rs starts verify-only" || fail "api-rs still migrates on start"
grep -A1 'name: COMPANY_CONTEXT_MIGRATE_ON_START$' "$(tpl company-context)" | grep -q 'value: "false"$' \
  && pass "company-context starts verify-only" || fail "company-context still migrates on start"
grep -qE 'initContainers:|name: migrate$|name: DATABASE_URL$' "$(tpl brain)" \
  && fail "brain still renders its migrating init container" || pass "brain renders no migrating init container"
render -f "$example_values" --set brain.migrateOnStart=true --show-only templates/brain.yaml >"$tmp/brain-migrates.yaml"
grep -q 'name: migrate$' "$tmp/brain-migrates.yaml" && [ "$(count 'name: PGSSLMODE$' "$tmp/brain-migrates.yaml")" = 2 ] \
  && pass "brain migrates at start when asked, over verified TLS" || fail "brain init container missing or without TLS"
# `--set-string` passes the string "false", which must not read as true.
render --set-string apiRs.migrateOnStart=false --show-only templates/apirs.yaml >"$tmp/set-string.yaml"
grep -A1 'name: API_RS_MIGRATE_ON_START$' "$tmp/set-string.yaml" | grep -q 'value: "false"$' \
  && pass "apiRs.migrateOnStart=\"false\" (string) starts verify-only" || fail "the string \"false\" migrates on start"
grep -q 'API_RS_MIGRATE_ON_START' "$tmp/default.yaml" && fail "defaults set API_RS_MIGRATE_ON_START" \
  || pass "defaults leave api-rs migrating on start"
grep -qE 'PGSSLMODE|PGSSLROOTCERT|database-ca' "$tmp/default.yaml" && fail "defaults render database TLS settings" \
  || pass "defaults render no database TLS settings"

# The Job migrates everything a verify-only api-rs checks: the session and the
# Console database.
job="$(tpl migrate-job)"
awk '/^        - name: /{step = $3} step == "api-rs"' "$job" >"$tmp/job-api-rs.yaml"
awk '/^        - name: /{step = $3} step == "company-context"' "$job" >"$tmp/job-company-context.yaml"
grep -qx -- '            - --database-url' "$tmp/job-api-rs.yaml" &&
  grep -qx -- '            - \$(DATABASE_URL)' "$tmp/job-api-rs.yaml" &&
  grep -qx -- '            - --console-database-url' "$tmp/job-api-rs.yaml" &&
  grep -qx -- '            - \$(IRON_CONTROL_DATABASE_URL)' "$tmp/job-api-rs.yaml" \
  && pass "migrate Job: api-rs step migrates the session and Console databases" \
  || fail "migrate Job: api-rs step does not pass both database URLs"
grep -A1 'name: PGDATABASE$' "$tmp/job-api-rs.yaml" | grep -q 'value: "iron_control_production"$' \
  && pass "migrate Job: the Console URL resolves to the Console database" \
  || fail "migrate Job: no database name for a Console server URL"
[ "$(env_secrets "$tmp/job-api-rs.yaml" DATABASE_URL)$(env_secrets "$tmp/job-api-rs.yaml" IRON_CONTROL_DATABASE_URL)$(env_secrets "$tmp/job-api-rs.yaml" PGPASSWORD)" = "centaur-db-migrator centaur-db-migrator centaur-db-migrator " ] \
  && pass "migrate Job: credentials come only from the migrator Secret" \
  || fail "migrate Job: api-rs step credentials are not from the migrator Secret"
grep -q 'name: DATABASE_URL$' "$tmp/job-company-context.yaml" && ! grep -q 'IRON_CONTROL' "$tmp/job-company-context.yaml" \
  && pass "migrate Job: company-context step gets no Console URL" \
  || fail "migrate Job: company-context step is handed the Console URL"
[ "$(count 'name: PGSSLMODE$' "$job")" = 3 ] && pass "migrate Job: database TLS on every step" \
  || fail "migrate Job: a step lacks database TLS"
grep -rl 'centaur-db-migrator' "$tmp"/tpl-* | grep -qv 'tpl-migrate-job$' \
  && fail "a workload other than the migrate Job references the migrator Secret" \
  || pass "only the migrate Job references the migrator Secret"
# As a hook, the Job's ServiceAccount and NetworkPolicy go when it succeeds,
# so an uninstall leaves nothing behind.
[ "$(count 'helm.sh/hook-delete-policy: before-hook-creation,hook-succeeded$' "$job")" = 3 ] \
  && pass "migrate hook objects are deleted on success" || fail "a migrate hook object outlives the release"

# The migrate Job fails closed without its credentials.
if render --set migrations.job.enabled=true >/dev/null 2>"$tmp/err"; then
  fail "migrate Job renders without migrations.job.database.existingSecretName"
elif grep -q 'migrations.job.database.existingSecretName is required' "$tmp/err"; then
  pass "migrate Job requires its database Secret"
else
  fail "unexpected error without the migrate Secret: $(cat "$tmp/err")"
fi

# Values that cannot take effect fail the render instead of doing nothing.
expect_fail() {
  local label="$1" message="$2"
  shift 2
  if render -f "$example_values" "$@" >/dev/null 2>"$tmp/err"; then
    fail "$label renders"
  elif grep -q -- "$message" "$tmp/err"; then
    pass "$label is rejected"
  else
    fail "$label: unexpected error: $(cat "$tmp/err")"
  fi
}
expect_fail "an unknown sslMode" 'externalDatabase.tls.sslMode' --set externalDatabase.tls.sslMode=verify
expect_fail "annotations for an account the chart does not create" 'serviceAccount.annotations is set' \
  --set brain.serviceAccount.create=false

# Without the hook the Job is an ordinary object named after a hash of its
# spec: stable while nothing changes, new when an image or setting does, and
# never tied to the release revision (always 1 under `helm template`).
nohook_name() {
  render -f "$example_values" --set migrations.job.helmHook=false "$@" --show-only templates/migrate-job.yaml >"$tmp/nohook.yaml"
  awk '/^kind: /{kind = $2} kind == "Job" && /^  name: /{print $2; exit}' "$tmp/nohook.yaml"
}
name_a="$(nohook_name)"
name_again="$(nohook_name)"
name_image="$(nohook_name --set apiRs.image.tag=next)"
name_tls="$(nohook_name --set externalDatabase.tls.sslMode=verify-ca)"
if [[ "$name_a" =~ ^t-centaur-migrate-[0-9a-f]{10}$ ]] && [ "$name_a" = "$name_again" ] &&
  [ "$name_a" != "$name_image" ] && [ "$name_a" != "$name_tls" ] && [ "$name_image" != "$name_tls" ] &&
  ! grep -q 'helm.sh/hook' "$tmp/nohook.yaml"; then
  pass "migrate Job without the hook is named after a hash of its spec"
else
  fail "migrate Job without the hook: names '$name_a' '$name_again' '$name_image' '$name_tls'"
fi

# ---------------------------------------------------------------------------
# Everything below is opt-in: a sandbox namespace, the sandbox proxy switches,
# secrets from files, digests, placement. Each is checked against the render
# it changes and, where it has an "off" value, against the default render.

# Blank lines and the chart version label are not under test (see the golden).
normalize() {
  sed -e '/helm.sh\/chart:/d' -e '/^[[:space:]]*$/d'
}
# The value of an env var: the `value:` line after its `- name:` line.
env_value() {
  awk -v want="- name: $2" '
    found { sub(/^ *value: /, ""); gsub(/"/, ""); print; exit }
    $0 ~ /^ *- name: / && $0 ~ want "$" { found = 1 }
  ' "$1"
}
expect_env() {
  local file="$1" name="$2" want="$3" got
  got="$(env_value "$file" "$name")"
  [ "$got" = "$want" ] && pass "$name is $want" || fail "$name is '$got', not '$want'"
}
expect_no_env() {
  grep -qE "^ *- name: $2\$" "$1" && fail "$3 sets $2" || pass "$3 sets no $2"
}
# The namespace of an object, by kind and name ("" when it has none).
object_namespace() {
  awk -v kind="$2" -v name="$3" '
    /^---/ { k = ""; n = ""; ns = "" }
    /^kind: / { k = $2 }
    /^  name: / { n = $2 }
    /^  namespace: / { ns = $2; gsub(/"/, "", ns) }
    /^(spec|rules|subjects|data):/ && k == kind && n == name { print ns; found = 1; exit }
    END { if (!found) print "missing" }
  ' "$1"
}
expect_render_fail() {
  local label="$1" message="$2"
  shift 2
  if render "$@" >/dev/null 2>"$tmp/err"; then
    fail "$label renders"
  elif grep -q -- "$message" "$tmp/err"; then
    pass "$label is rejected"
  else
    fail "$label: unexpected error: $(cat "$tmp/err")"
  fi
}

# Values that spell out the defaults render the defaults.
render --set sandbox.namespace=centaur --set ironProxy.clusterDnsEgress=true \
  --set ironProxy.databaseRoute=true --set secrets.source=kubernetes \
  --set apiRs.serviceAccount.create=true --set ironProxy.serviceAccountName= >"$tmp/explicit-defaults.yaml"
cmp -s "$tmp/default.yaml" "$tmp/explicit-defaults.yaml" \
  && pass "the opt-in values at their defaults render the default output" \
  || fail "spelling out the opt-in defaults changes the render"
for name in KUBERNETES_CONTROL_PLANE_NAMESPACE KUBERNETES_IRON_PROXY_CLUSTER_DNS_EGRESS \
  KUBERNETES_IRON_PROXY_DATABASE_ROUTE KUBERNETES_IRON_PROXY_SERVICE_ACCOUNT_NAME; do
  expect_no_env "$tmp/default.yaml" "$name" "the default render"
done
grep -qE '^ *- name: [A-Z0-9_]+_FILE$' "$tmp/default.yaml" && fail "the default render sets a *_FILE variable" \
  || pass "the default render sets no *_FILE variable"
grep -qE '^  namespace: ' "$tmp/default.yaml" && grep -E '^  namespace: ' "$tmp/default.yaml" | grep -qv 'agent-sandbox-system' \
  && fail "the default render places an object outside the release namespace" \
  || pass "the default render places its own objects in the release namespace only"

# --- A sandbox namespace of its own -----------------------------------------
render --set sandbox.namespace=sandboxes --set companyContext.enabled=true \
  --set networkPolicy.otlpEgress.enabled=true --set networkPolicy.otlpEgress.namespace=otel >"$tmp/split.yaml"
render --set sandbox.namespace=sandboxes --set companyContext.enabled=true --show-only templates/apirs.yaml >"$tmp/split-apirs.yaml"
expect_env "$tmp/split-apirs.yaml" SESSION_SANDBOX_K8S_NAMESPACE sandboxes
expect_env "$tmp/split-apirs.yaml" KUBERNETES_CONTROL_PLANE_NAMESPACE centaur
expect_env "$tmp/default.yaml" SESSION_SANDBOX_K8S_NAMESPACE centaur
# Service URLs handed to sandboxes and their proxies name the release namespace.
expect_env "$tmp/split-apirs.yaml" SESSION_SANDBOX_CENTAUR_API_URL http://t-centaur-api-rs.centaur.svc:8080
expect_env "$tmp/split-apirs.yaml" IRON_CONTROL_URL http://t-centaur-api-rs.centaur.svc:8080
expect_env "$tmp/split-apirs.yaml" IRON_CONTROL_PROXY_SYNC_URL http://t-centaur-proxy-sync.centaur.svc:8080
expect_env "$tmp/split-apirs.yaml" KUBERNETES_IRON_PROXY_COMPANY_CONTEXT_URL http://t-centaur-company-context.centaur.svc:8080
expect_env "$tmp/split-apirs.yaml" COMPANY_CONTEXT_API_URL http://t-centaur-company-context.centaur.svc:8080
grep -q 'COMPANY_CONTEXT_API_URL\\",\\"value\\":\\"http://t-centaur-company-context.centaur.svc:8080' "$tmp/split-apirs.yaml" \
  && pass "the sandbox env carries the qualified company-context URL" \
  || fail "the sandbox env carries an unqualified company-context URL"
expect_env "$tmp/default.yaml" SESSION_SANDBOX_CENTAUR_API_URL http://t-centaur-api-rs:8080
# The bundled Postgres runs in the release namespace, not the sandboxes'.
expect_env "$tmp/split-apirs.yaml" KUBERNETES_IRON_PROXY_DATABASE_NAMESPACE centaur
render --set sandbox.namespace=sandboxes --set companyContext.enabled=true --show-only templates/proxy-sync.yaml >"$tmp/split-proxy-sync.yaml"
# proxy-sync tells the proxies which hosts get the sandbox token: the same
# qualified names the sandboxes dial.
expect_env "$tmp/split-proxy-sync.yaml" CENTAUR_CONSOLE_URL http://t-centaur-api-rs.centaur.svc:8080
expect_env "$tmp/split-proxy-sync.yaml" CENTAUR_API_URL http://t-centaur-api-rs.centaur.svc:8080
expect_env "$tmp/split-proxy-sync.yaml" CENTAUR_API_SERVER_PROXY_HOSTS t-centaur-console.centaur.svc,t-centaur-company-context.centaur.svc
# api-rs's rights over pods live in the sandbox namespace only.
for kind in Role RoleBinding; do
  [ "$(object_namespace "$tmp/split-apirs.yaml" "$kind" t-centaur-api-rs-sandbox-manager)" = sandboxes ] \
    && pass "the sandbox-manager $kind is in the sandbox namespace" \
    || fail "the sandbox-manager $kind is not in the sandbox namespace"
  [ "$(object_namespace "$tmp/default.yaml" "$kind" t-centaur-api-rs-sandbox-manager)" = "" ] \
    && pass "by default the sandbox-manager $kind is in the release namespace" \
    || fail "by default the sandbox-manager $kind names a namespace"
done
awk '/^kind: RoleBinding$/{rb = 1} rb && /^subjects:/{s = 1} s && /^    namespace: "centaur"$/{found = 1} END{exit !found}' "$tmp/split-apirs.yaml" \
  && pass "the RoleBinding's subject is api-rs's account in the release namespace" \
  || fail "the RoleBinding's subject names no namespace"
[ "$(object_namespace "$tmp/split-apirs.yaml" Deployment t-centaur-api-rs)" = "" ] \
  && pass "api-rs itself stays in the release namespace" || fail "api-rs moved namespace"
# Chart policies that select sandbox pods move with them; a default-deny too.
for policy in t-centaur-workflow-run t-centaur-proxy-api-server t-centaur-codemode t-centaur-default-deny t-centaur-otlp-egress; do
  awk -v name="$policy" '
    /^---/ { n = ""; ns = "" }
    /^  name: / { n = $2 }
    /^  namespace: "sandboxes"$/ && n == name { found = 1 }
    END { exit !found }
  ' "$tmp/split.yaml" && pass "NetworkPolicy $policy is rendered in the sandbox namespace" \
    || fail "NetworkPolicy $policy is not rendered in the sandbox namespace"
done
[ "$(grep -c '^  name: t-centaur-default-deny$' "$tmp/split.yaml")" = 2 ] &&
  [ "$(grep -c '^  name: t-centaur-otlp-egress$' "$tmp/split.yaml")" = 2 ] \
  && pass "default-deny and the observability egress cover both namespaces" \
  || fail "default-deny or the observability egress misses a namespace"
# One document per file, so a peer is read with the policy it belongs to.
policy_doc() {
  awk -v name="$2" -v ns="$3" '
    function flush() { if (n == name && namespace == ns) printf "%s", doc }
    /^---/ { flush(); doc = ""; n = ""; namespace = ""; next }
    /^  name: / && n == "" { n = $2 }
    /^  namespace: / { namespace = $2; gsub(/"/, "", namespace) }
    { doc = doc $0 "\n" }
    END { flush() }
  ' "$1"
}
# A peer: the selector line and the namespaceSelector that follows it, if any.
peer_namespaces() {
  awk -v label="$2" '
    index($0, label) { hit = NR }
    hit && NR == hit + 1 && /namespaceSelector:/ { sel = NR }
    sel && NR == sel + 2 { gsub(/"/, "", $2); print $2; hit = 0; sel = 0 }
    hit && NR == hit + 1 && !/namespaceSelector:/ { print "same-namespace"; hit = 0 }
  ' | sort -u | tr '\n' ' '
}
check_peer() {
  local label="$1" policy="$2" ns="$3" selector="$4" want="$5" got
  got="$(policy_doc "$tmp/split.yaml" "$policy" "$ns" | peer_namespaces - "$selector")"
  [ "$got" = "$want " ] && pass "$label" || fail "$label: peers in '${got}', not '$want'"
}
check_peer "proxies reach api-rs across namespaces" t-centaur-proxy-api-server sandboxes 'component: api-rs' centaur
check_peer "proxies reach proxy-sync across namespaces" t-centaur-proxy-api-server sandboxes 'component: proxy-sync' centaur
check_peer "Code Mode sandboxes accept api-rs across namespaces" t-centaur-codemode sandboxes 'component: api-rs' centaur
check_peer "workflow hosts reach the bundled Postgres across namespaces" t-centaur-workflow-run sandboxes 'component: postgres' centaur
check_peer "api-rs accepts proxies from the sandbox namespace" t-centaur-api-rs "" 'centaur.ai/iron-proxy: "true"' sandboxes
check_peer "api-rs reaches proxies in the sandbox namespace" t-centaur-api-rs-egress "" 'centaur.ai/iron-proxy: "true"' sandboxes
check_peer "api-rs reaches Code Mode sandboxes in the sandbox namespace" t-centaur-api-rs-egress "" 'centaur.ai/workload: codemode' sandboxes
check_peer "proxy-sync accepts proxies from the sandbox namespace" t-centaur-proxy-sync "" 'centaur.ai/iron-proxy: "true"' sandboxes
check_peer "Postgres accepts proxies from the sandbox namespace" t-centaur-postgres "" 'centaur.ai/iron-proxy: "true"' sandboxes
check_peer "Postgres accepts workflow hosts from the sandbox namespace" t-centaur-postgres "" 'centaur.ai/component: workflow-run' sandboxes
policy_doc "$tmp/default.yaml" t-centaur-proxy-api-server "" | grep -q namespaceSelector \
  && fail "by default a proxy policy peer names a namespace" || pass "by default proxy policy peers stay in the release namespace"
# The proxies' envFrom Secrets must exist where the proxies run. The control
# plane's env Secret does not exist in a sandbox namespace of its own and is
# never named for it; only Secrets the operator names for the proxies are.
expect_env "$tmp/default.yaml" KUBERNETES_SECRET_ENV_NAME centaur-infra-env
render --set secrets.bootstrapSecretName=boot --show-only templates/apirs.yaml >"$tmp/shared-boot.yaml"
expect_env "$tmp/shared-boot.yaml" KUBERNETES_BOOTSTRAP_SECRET_NAME boot
render --set sandbox.namespace=sandboxes --set secrets.bootstrapSecretName=boot --show-only templates/apirs.yaml >"$tmp/split-boot.yaml"
expect_no_env "$tmp/split-boot.yaml" KUBERNETES_SECRET_ENV_NAME "a sandbox namespace, with no Secret named for the proxies,"
expect_no_env "$tmp/split-boot.yaml" KUBERNETES_BOOTSTRAP_SECRET_NAME "a sandbox namespace, with no Secret named for the proxies,"
grep -A2 '^          envFrom:$' "$tmp/split-boot.yaml" | grep -q 'name: centaur-infra-env$' \
  && pass "api-rs itself keeps its env Secret with a sandbox namespace" \
  || fail "api-rs lost its own env Secret with a sandbox namespace"
# Nothing handed to api-rs for sandbox pods names a control-plane Secret.
split_secret_names="$(grep -A1 -E '^ *- name: [A-Z0-9_]*(SECRET|SECRET_NAME|SECRET_ENV_NAME)$' "$tmp/split-boot.yaml" |
  grep -E '^ *value: ' | grep -E 'centaur-infra-env|"boot"' || true)"
[ -z "$split_secret_names" ] && pass "a sandbox namespace is handed no control-plane Secret name" \
  || fail "a sandbox namespace is handed control-plane Secret names: $split_secret_names"
render --set sandbox.namespace=sandboxes --set ironProxy.envSecretName=proxy-env \
  --set ironProxy.bootstrapSecretName=proxy-boot --show-only templates/apirs.yaml >"$tmp/split-proxy-env.yaml"
expect_env "$tmp/split-proxy-env.yaml" KUBERNETES_SECRET_ENV_NAME proxy-env
expect_env "$tmp/split-proxy-env.yaml" KUBERNETES_BOOTSTRAP_SECRET_NAME proxy-boot
render --set ironProxy.envSecretName=proxy-env --show-only templates/apirs.yaml >"$tmp/shared-proxy-env.yaml"
expect_env "$tmp/shared-proxy-env.yaml" KUBERNETES_SECRET_ENV_NAME proxy-env
expect_render_fail "a shared repo-cache claim with a sandbox namespace" 'cannot be mounted from another namespace' \
  --set sandbox.namespace=sandboxes --set repoCache.storage.type=persistentVolumeClaim
expect_render_fail "a sandbox namespace that is not a DNS label" 'sandbox' --set sandbox.namespace=Not_A_Namespace

# --- Sandbox proxy switches --------------------------------------------------
render --set ironProxy.clusterDnsEgress=false --show-only templates/apirs.yaml >"$tmp/no-dns.yaml"
expect_env "$tmp/no-dns.yaml" KUBERNETES_IRON_PROXY_CLUSTER_DNS_EGRESS false
render --set ironProxy.serviceAccountName=sandbox-proxy --show-only templates/apirs.yaml >"$tmp/proxy-sa.yaml"
expect_env "$tmp/proxy-sa.yaml" KUBERNETES_IRON_PROXY_SERVICE_ACCOUNT_NAME sandbox-proxy
# Proxy placement of its own: unset inherits the sandbox's (no variable),
# set replaces it, and an empty value is passed through to clear it.
for name in KUBERNETES_IRON_PROXY_NODE_SELECTOR KUBERNETES_IRON_PROXY_TOLERATIONS \
  KUBERNETES_IRON_PROXY_RUNTIME_CLASS_NAME; do
  expect_no_env "$tmp/default.yaml" "$name" "the default render"
done
cat >"$tmp/proxy-placement-values.yaml" <<'VALUES'
ironProxy:
  nodeSelector:
    pool: proxy
  tolerations:
    - key: example.com/proxy
      operator: Exists
      effect: NoSchedule
  runtimeClassName: runc
VALUES
render -f "$tmp/proxy-placement-values.yaml" --show-only templates/apirs.yaml >"$tmp/proxy-placement.yaml"
# The exact rendered value line, JSON quoting included.
expect_env_line() {
  local file="$1" name="$2" want="$3"
  grep -A1 -E "^ *- name: $name\$" "$file" | grep -qxF "              value: $want" \
    && pass "$name is $want" || fail "$name is not $want in $file"
}
expect_env_line "$tmp/proxy-placement.yaml" KUBERNETES_IRON_PROXY_NODE_SELECTOR '"{\"pool\":\"proxy\"}"'
expect_env_line "$tmp/proxy-placement.yaml" KUBERNETES_IRON_PROXY_TOLERATIONS \
  '"[{\"effect\":\"NoSchedule\",\"key\":\"example.com/proxy\",\"operator\":\"Exists\"}]"'
expect_env_line "$tmp/proxy-placement.yaml" KUBERNETES_IRON_PROXY_RUNTIME_CLASS_NAME '"runc"'
for name in SESSION_SANDBOX_NODE_SELECTOR SESSION_SANDBOX_TOLERATIONS SESSION_SANDBOX_RUNTIME_CLASS_NAME; do
  expect_no_env "$tmp/proxy-placement.yaml" "$name" "proxy placement alone"
done
cat >"$tmp/proxy-placement-clear-values.yaml" <<'VALUES'
sandbox:
  nodeSelector:
    pool: sandbox
  runtimeClassName: gvisor
ironProxy:
  nodeSelector: {}
  tolerations: []
  runtimeClassName: ""
VALUES
render -f "$tmp/proxy-placement-clear-values.yaml" --show-only templates/apirs.yaml >"$tmp/proxy-placement-clear.yaml"
expect_env_line "$tmp/proxy-placement-clear.yaml" KUBERNETES_IRON_PROXY_NODE_SELECTOR '"{}"'
expect_env_line "$tmp/proxy-placement-clear.yaml" KUBERNETES_IRON_PROXY_TOLERATIONS '"[]"'
expect_env_line "$tmp/proxy-placement-clear.yaml" KUBERNETES_IRON_PROXY_RUNTIME_CLASS_NAME '""'
expect_env "$tmp/proxy-placement-clear.yaml" SESSION_SANDBOX_RUNTIME_CLASS_NAME gvisor
# Proxy security contexts: unset leaves api-rs's restricted-profile default (no
# variable), set replaces it, and an empty map is passed through to clear it.
for name in KUBERNETES_IRON_PROXY_POD_SECURITY_CONTEXT \
  KUBERNETES_IRON_PROXY_CONTAINER_SECURITY_CONTEXT; do
  expect_no_env "$tmp/default.yaml" "$name" "the default render"
done
cat >"$tmp/proxy-security-values.yaml" <<'VALUES'
ironProxy:
  podSecurityContext:
    runAsNonRoot: true
    seccompProfile:
      type: RuntimeDefault
  containerSecurityContext:
    allowPrivilegeEscalation: false
    readOnlyRootFilesystem: true
VALUES
render -f "$tmp/proxy-security-values.yaml" --show-only templates/apirs.yaml >"$tmp/proxy-security.yaml"
expect_env_line "$tmp/proxy-security.yaml" KUBERNETES_IRON_PROXY_POD_SECURITY_CONTEXT \
  '"{\"runAsNonRoot\":true,\"seccompProfile\":{\"type\":\"RuntimeDefault\"}}"'
expect_env_line "$tmp/proxy-security.yaml" KUBERNETES_IRON_PROXY_CONTAINER_SECURITY_CONTEXT \
  '"{\"allowPrivilegeEscalation\":false,\"readOnlyRootFilesystem\":true}"'
expect_no_env "$tmp/proxy-security.yaml" SESSION_SANDBOX_CONTAINER_SECURITY_CONTEXT "proxy security contexts alone"
render --set-json 'ironProxy.podSecurityContext={}' --set-json 'ironProxy.containerSecurityContext={}' \
  --show-only templates/apirs.yaml >"$tmp/proxy-security-clear.yaml"
expect_env_line "$tmp/proxy-security-clear.yaml" KUBERNETES_IRON_PROXY_POD_SECURITY_CONTEXT '"{}"'
expect_env_line "$tmp/proxy-security-clear.yaml" KUBERNETES_IRON_PROXY_CONTAINER_SECURITY_CONTEXT '"{}"'
# The database route: on by default for both database kinds, and gone entirely
# when switched off.
grep -q 'name: KUBERNETES_IRON_PROXY_DATABASE_POD_LABEL_SELECTOR$' "$tmp/default.yaml" &&
  grep -q 'name: KUBERNETES_IRON_PROXY_DATABASE_CIDRS$' "$tmp/example.yaml" \
  && pass "by default proxies are given the database's address" || fail "the default database route is missing"
for values in "" "$example_values"; do
  label="${values:+external }database"
  render ${values:+-f "$values"} --set ironProxy.databaseRoute=false >"$tmp/no-db-route.yaml"
  expect_env "$tmp/no-db-route.yaml" KUBERNETES_IRON_PROXY_DATABASE_ROUTE false
  grep -qE 'name: KUBERNETES_IRON_PROXY_DATABASE_(CIDRS|POD_LABEL_SELECTOR|NAMESPACE|PORT)$' "$tmp/no-db-route.yaml" \
    && fail "databaseRoute=false still passes a $label address to the proxies" \
    || pass "databaseRoute=false passes no $label address to the proxies"
done
render --set ironProxy.databaseRoute=false >"$tmp/no-db-route.yaml"
policy_doc "$tmp/no-db-route.yaml" t-centaur-postgres "" | grep -q 'centaur.ai/iron-proxy' \
  && fail "databaseRoute=false still lets proxies into the bundled Postgres" \
  || pass "databaseRoute=false keeps proxies out of the bundled Postgres"
policy_doc "$tmp/default.yaml" t-centaur-postgres "" | grep -q 'centaur.ai/iron-proxy' \
  && pass "by default proxies may reach the bundled Postgres" || fail "the default Postgres policy lost the proxies"

# The rule from api-rs to the proxies: the ports after the proxy peer.
proxy_rule_ports() {
  policy_doc "$1" t-centaur-api-rs-egress "" | awk '
    /^    - to:/ { rule = "" ; hit = 0 }
    /centaur.ai\/iron-proxy/ { hit = 1 }
    hit && /port: / { printf "%s ", $2 }
  '
}
[ "$(proxy_rule_ports "$tmp/default.yaml")" = "8080 5432 9092 " ] && [ "$(proxy_rule_ports "$tmp/no-db-route.yaml")" = "8080 9092 " ] \
  && pass "databaseRoute=false drops the proxies' Postgres port from api-rs's egress" \
  || fail "api-rs egress to proxies: '$(proxy_rule_ports "$tmp/default.yaml")' by default, '$(proxy_rule_ports "$tmp/no-db-route.yaml")' with databaseRoute=false"
# Workflow hosts connect to the database directly, whatever databaseRoute
# says; their rule has a switch of its own.
for values in "" "$example_values"; do
  label="${values:+external }database"
  # (The example shares its repo cache on a claim, which a sandbox namespace rejects.)
  render ${values:+-f "$values"} --set repoCache.enabled=false --set sandbox.namespace=sandboxes --set ironProxy.databaseRoute=false >"$tmp/wf-db.yaml"
  policy_doc "$tmp/wf-db.yaml" t-centaur-workflow-run sandboxes | grep -q 'port: 5432$' \
    && pass "by default workflow hosts keep their $label rule, with databaseRoute=false too" \
    || fail "the workflow-run $label rule is gone by default"
  render ${values:+-f "$values"} --set repoCache.enabled=false --set sandbox.namespace=sandboxes --set ironProxy.databaseRoute=false \
    --set networkPolicy.workflowRunDatabaseEgress=false >"$tmp/wf-no-db.yaml"
  policy_doc "$tmp/wf-no-db.yaml" t-centaur-workflow-run sandboxes | grep -q 'port: 443$' &&
    ! policy_doc "$tmp/wf-no-db.yaml" t-centaur-workflow-run sandboxes | grep -qE 'port: 5432$|ipBlock|component: postgres' \
    && pass "workflowRunDatabaseEgress=false leaves workflow hosts HTTPS and no $label rule" \
    || fail "workflowRunDatabaseEgress=false keeps a $label rule for workflow hosts"
  # No policy this chart renders in the sandbox namespace allows the database.
  sandbox_db_rules="$(awk '
    /^---/ { if (ns && db) print n; n = ""; ns = 0; db = 0; next }
    /^  name: / && n == "" { n = $2 }
    /^  namespace: "sandboxes"$/ { ns = 1 }
    /port: 5432$/ { db = 1 }
    END { if (ns && db) print n }
  ' "$tmp/wf-no-db.yaml")"
  [ -z "$sandbox_db_rules" ] && pass "with both switches off no sandbox-namespace policy allows the $label" \
    || fail "sandbox-namespace policies still allow the $label: $sandbox_db_rules"
done
render --set sandbox.namespace=sandboxes --set networkPolicy.workflowRunDatabaseEgress=false >"$tmp/wf-no-db.yaml"
policy_doc "$tmp/wf-no-db.yaml" t-centaur-postgres "" | grep -q 'workflow-run' \
  && fail "workflowRunDatabaseEgress=false still lets workflow hosts into the bundled Postgres" \
  || pass "workflowRunDatabaseEgress=false keeps workflow hosts out of the bundled Postgres"
render --set networkPolicy.workflowRunDatabaseEgress=true >"$tmp/wf-explicit.yaml"
cmp -s "$tmp/default.yaml" "$tmp/wf-explicit.yaml" && pass "workflowRunDatabaseEgress=true renders the default output" \
  || fail "workflowRunDatabaseEgress=true changes the render"

# --- The api-rs ServiceAccount ----------------------------------------------
render --set apiRs.serviceAccount.create=false --set apiRs.serviceAccount.name=api --show-only templates/apirs.yaml >"$tmp/api-sa.yaml"
grep -q '^kind: ServiceAccount$' "$tmp/api-sa.yaml" && fail "apiRs.serviceAccount.create=false renders a ServiceAccount" \
  || pass "apiRs.serviceAccount.create=false renders no ServiceAccount"
grep -q '^      serviceAccountName: api$' "$tmp/api-sa.yaml" &&
  awk '/^subjects:/{s = 1} s && /^    name: api$/{found = 1} END{exit !found}' "$tmp/api-sa.yaml" \
  && pass "api-rs runs as, and the Role is bound to, the existing account" \
  || fail "the existing api-rs account is not used"
grep -q '^kind: ServiceAccount$' "$(tpl apirs)" && pass "the api-rs ServiceAccount is created by default" \
  || fail "the api-rs ServiceAccount is no longer created by default"
expect_render_fail "annotations for an api-rs account the chart does not create" 'apiRs.serviceAccount.annotations is set' \
  --set apiRs.serviceAccount.create=false --set apiRs.serviceAccount.annotations.a=b

# --- api-rs reads every KUBERNETES_* variable the chart gives it --------------
# Each is a clap argument's env in crates/centaur-api-server/src/args.rs; one
# without a reader is silently ignored (the sandbox namespace split would
# render and do nothing).
args_rs="$chart_src/../../crates/centaur-api-server/src/args.rs"
if [ -f "$args_rs" ]; then
  render --set sandbox.namespace=sandboxes --set companyContext.enabled=true \
    --set ironProxy.databaseRoute=false --set ironProxy.clusterDnsEgress=false \
    --set ironProxy.serviceAccountName=sandbox-proxy -f "$tmp/proxy-placement-values.yaml" \
    --show-only templates/apirs.yaml >"$tmp/apirs-env.yaml" \
    || fail "the api-rs render for the argument check failed"
  seen=0 unread=""
  for name in $(grep -oE '^ *- name: KUBERNETES_[A-Z0-9_]+$' "$tmp/apirs-env.yaml" | awk '{print $3}' | sort -u); do
    seen=$((seen + 1))
    grep -qF "env = \"$name\"" "$args_rs" || unread="$unread $name"
  done
  [ -z "$unread" ] && [ "$seen" -ge 10 ] && pass "api-rs reads every KUBERNETES_* variable the chart sets ($seen)" \
    || fail "api-rs has no argument for:${unread:- (only $seen variables seen)}"
else
  echo "skip: $args_rs not found (chart outside its repository)"
fi

# --- Images by digest --------------------------------------------------------
digest="sha256:$(printf 'a%.0s' $(seq 64))"
render --set "apiRs.image.digest=$digest" --show-only templates/apirs.yaml >"$tmp/digest.yaml"
grep -q "^          image: \"centaur-api-rs@$digest\"\$" "$tmp/digest.yaml" && ! grep -q 'image: "centaur-api-rs:' "$tmp/digest.yaml" \
  && pass "image.digest renders repository@sha256 and drops the tag" || fail "image.digest does not replace the tag"
expect_render_fail "a digest that is not sha256:<64 hex>" 'is not sha256' --set apiRs.image.digest=sha256:abc
expect_render_fail "a tag given as a digest" 'is not sha256' --set sandbox.image.digest=latest

# --- /mcp behind Google IAP ---------------------------------------------------
# Off by default: no sign-in mode is rendered, and api-rs takes the bearer.
expect_no_env "$tmp/default.yaml" CENTAUR_MCP_AUTH "the default render"
expect_no_env "$tmp/default.yaml" CENTAUR_MCP_IAP_AUDIENCE "the default render"
iap_audience=/projects/123/global/backendServices/456
render --set apiRs.mcpAuth=iap --set "apiRs.mcpIapAudience=$iap_audience" \
  --set 'console.ssoEmailDomains={example.com}' --show-only templates/apirs.yaml >"$tmp/mcp-iap.yaml"
expect_env "$tmp/mcp-iap.yaml" CENTAUR_MCP_AUTH iap
expect_env "$tmp/mcp-iap.yaml" CENTAUR_MCP_IAP_AUDIENCE "$iap_audience"
expect_env "$tmp/mcp-iap.yaml" CENTAUR_CONSOLE_SSO_EMAIL_DOMAINS example.com
# A half-set IAP mode fails the render: api-rs would refuse to start, or /mcp
# would accept the bearer again without a sign.
expect_render_fail "IAP mode without an audience" 'requires apiRs.mcpIapAudience' \
  --set apiRs.mcpAuth=iap --set 'console.ssoEmailDomains={example.com}'
expect_render_fail "IAP mode without email domains" 'requires console.ssoEmailDomains' \
  --set apiRs.mcpAuth=iap --set "apiRs.mcpIapAudience=$iap_audience"
expect_render_fail "an IAP audience without the IAP mode" 'apiRs.mcpAuth is not iap' \
  --set "apiRs.mcpIapAudience=$iap_audience"
expect_render_fail "an unknown /mcp sign-in mode" 'mcpAuth' --set apiRs.mcpAuth=iap-only

# --- Secrets from files, digests and placement for every workload -----------
# linearbot, githubbot, discordbot and teamsbot read no *_FILE variable, so
# files mode refuses them (below); every other workload is on.
iso() {
  render -f "$example_values" -f "$isolated_values" "$@"
}
for bot in linearbot githubbot discordbot teamsbot; do
  expect_render_fail "$bot in files mode" "$bot reads its secrets only from plain variables" \
    -f "$example_values" -f "$isolated_values" --set "$bot.enabled=true" --set githubbot.userName=bot
done
iso_tpl() {
  local out="$tmp/iso-$1"
  [ -f "$out" ] || iso --show-only "templates/$1.yaml" >"$out"
  echo "$out"
}
iso --set agentSandbox.image.digest="$digest" >"$tmp/iso.yaml"
helm lint "$chart" -f "$example_values" -f "$isolated_values" >/dev/null && pass "helm lint (isolated)" || fail "helm lint (isolated)"
for forbidden in '^kind: Secret$' 'secretKeyRef' 'envFrom' 'secretRef' 'secretName:'; do
  grep -qE -- "$forbidden" "$tmp/iso.yaml" && fail "files mode renders $forbidden" || pass "files mode renders no $forbidden"
done
# A Secret can also reach a pod by name, through a variable api-rs reads and
# turns into a volume or envFrom of the pods it creates. Only the firewall CA
# Secrets, which the docs call out, are named in files mode.
secret_name_envs="$(grep -oE '^ *- name: [A-Z0-9_]*(_SECRET|_SECRET_NAME|_SECRET_ENV_NAME)$' "$tmp/iso.yaml" | awk '{print $3}' | sort -u |
  grep -vxE 'KUBERNETES_FIREWALL_CA_SECRET_NAME|KUBERNETES_FIREWALL_CA_KEY_SECRET_NAME' | tr '\n' ' ' || true)"
[ -z "$secret_name_envs" ] && pass "files mode hands api-rs no Secret name but the firewall CA's" \
  || fail "files mode hands api-rs Secret names: $secret_name_envs"
[ "$(grep -cE '^ *- name: KUBERNETES_FIREWALL_CA(_KEY)?_SECRET_NAME$' "$tmp/iso.yaml")" = 2 ] \
  && pass "the Secret-name check saw the firewall CA variables" || fail "the Secret-name check matched nothing"
# Every image, in a pod or handed to api-rs for the pods it creates.
not_pinned="$( { grep -E '^ *image: ' "$tmp/iso.yaml"; grep -A1 -E '^ *- name: [A-Z_]*_IMAGE$' "$tmp/iso.yaml" | grep 'value:'; } |
  grep -vE '@sha256:[0-9a-f]{64}"?$' || true)"
[ -z "$not_pinned" ] && pass "every image is pinned by digest" || fail "images not pinned by digest: $not_pinned"
[ "$(grep -cE '^ *image: ' "$tmp/iso.yaml")" -ge 14 ] && [ "$(grep -cE '^ *- name: [A-Z_]*_IMAGE$' "$tmp/iso.yaml")" -ge 3 ] \
  && pass "the digest check saw every workload and runtime image" || fail "the digest check saw too few images"

# template : account : containers : variables it must read from files
files='
apirs:api:1:DATABASE_PASSWORD_FILE,IRON_CONTROL_DATABASE_PASSWORD_FILE,CENTAUR_JWT_SIGNING_SECRET_FILE,CONSOLE_SESSION_SECRET_FILE,CENTAUR_CONSOLE_AR_ENCRYPTION_PRIMARY_KEY_FILE,CENTAUR_CONSOLE_AR_ENCRYPTION_KEY_DERIVATION_SALT_FILE,CENTAUR_CONSOLE_INITIAL_USER_EMAIL_FILE,CENTAUR_CONSOLE_INITIAL_USER_PASSWORD_FILE,SLACKBOT_API_KEY_FILE
proxy-sync:proxy-sync:2:CONSOLE_DATABASE_PASSWORD_FILE,IRON_CONTROL_DATABASE_PASSWORD_FILE,IRON_CONTROL_AR_ENCRYPTION_PRIMARY_KEY_FILE,IRON_CONTROL_AR_ENCRYPTION_KEY_DERIVATION_SALT_FILE,CENTAUR_JWT_SIGNING_SECRET_FILE
token-broker:token-broker:2:CONSOLE_DATABASE_PASSWORD_FILE,IRON_CONTROL_DATABASE_PASSWORD_FILE,IRON_CONTROL_AR_ENCRYPTION_PRIMARY_KEY_FILE,IRON_CONTROL_AR_ENCRYPTION_KEY_DERIVATION_SALT_FILE
company-context:company-context:1:DATABASE_PASSWORD_FILE,IRON_CONTROL_DATABASE_PASSWORD_FILE,CENTAUR_JWT_SIGNING_SECRET_FILE,OPENAI_API_KEY_FILE,SLACK_BOT_TOKEN_FILE
brain:brain:1:BRAIN_DATABASE_PASSWORD_FILE
slackbotv2:slackbot:1:SLACKBOTV2_DATABASE_PASSWORD_FILE,SLACK_BOT_TOKEN_FILE,SLACK_SIGNING_SECRET_FILE,SLACKBOT_API_KEY_FILE
migrate-job:migrate:3:DATABASE_PASSWORD_FILE,IRON_CONTROL_DATABASE_PASSWORD_FILE,BRAIN_DATABASE_PASSWORD_FILE,PGPASSWORD_FILE
'
for entry in $files; do
  IFS=: read -r template account containers variables <<<"$entry"
  file="$(iso_tpl "$template")"
  missing=""
  for variable in ${variables//,/ }; do
    # Named after the variable, under the mount path, and never beside the
    # plain variable (both set is a startup error).
    [ "$(env_value "$file" "$variable")" = "/var/run/secrets/app/${variable%_FILE}" ] || missing="$missing $variable"
    grep -qE "^ *- name: ${variable%_FILE}\$" "$file" && missing="$missing ${variable%_FILE}(also set)"
  done
  [ -z "$missing" ] && pass "$template reads its secrets from files" || fail "$template file variables wrong:$missing"
  [ "$(count '^ *(- )?name: secret-files$' "$file")" = "$((containers + 1))" ] &&
    [ "$(count '^ *(- )?mountPath: /var/run/secrets/app$' "$file")" = "$containers" ] &&
    [ "$(count "secretProviderClass: $account\$" "$file")" = 1 ] \
    && pass "$template mounts its own volume in every container" || fail "$template: extraVolumes or extraVolumeMounts missing"
  [ "$(count '^      runtimeClassName: "runc"$' "$file")" = 1 ] &&
    [ "$(count '^      priorityClassName: "control-plane"$' "$file")" = 1 ] &&
    [ "$(count '^        pool: control$' "$file")" = 1 ] &&
    [ "$(count '^        - effect: NoSchedule$' "$file")" = 1 ] \
    && pass "$template pods carry their own placement" || fail "$template: runtimeClassName, priorityClassName, nodeSelector or tolerations missing"
  [ "$(count "^      serviceAccountName: \"?$account\"?\$" "$file")" = 1 ] \
    && pass "$template pods run as $account" || fail "$template pods do not run as $account"
done
# workflow-discovery reads no secret; its placement can leave the sandboxes'.
file="$(iso_tpl workflow-discovery)"
[ "$(count '^      runtimeClassName: "runc"$' "$file")" = 1 ] && [ "$(count '^        pool: control$' "$file")" = 1 ] &&
  ! grep -q '_FILE$' "$file" && ! grep -q 'gvisor' "$file" \
  && pass "workflow-discovery takes its own placement and no secret" || fail "workflow-discovery placement or secrets wrong"
grep -q 'runtimeClassName: "gvisor"' "$(tpl workflow-discovery)" \
  && pass "workflow-discovery follows the sandbox placement by default" || fail "workflow-discovery lost the sandbox placement"
# Database URLs come from the values, carry no password, and sit beside the
# password file.
expect_env "$(iso_tpl apirs)" DATABASE_URL postgres://session@db.example.internal:5432/app
expect_env "$(iso_tpl apirs)" IRON_CONTROL_DATABASE_URL postgres://console@db.example.internal:5432
expect_env "$(iso_tpl slackbotv2)" SLACKBOTV2_DATABASE_URL postgres://slackbot@db.example.internal:5432/app
expect_env "$(iso_tpl brain)" BRAIN_DATABASE_URL postgres://brain@db.example.internal:5432/app
expect_env "$(iso_tpl proxy-sync)" CONSOLE_DATABASE_URL postgres://console@db.example.internal:5432
grep -q 'PGPASSWORD="$(cat "$CONSOLE_DATABASE_PASSWORD_FILE")"' "$(iso_tpl proxy-sync)" &&
  grep -q 'CONSOLE_DATABASE_PASSWORD_FILE names a file that is missing or empty' "$(iso_tpl proxy-sync)" \
  && pass "the schema wait reads its password from the file and fails closed without it" \
  || fail "the schema wait does not read the password file"
grep -q 'PGPASSWORD=' "$(tpl proxy-sync)" && fail "the schema wait reads a password file outside files mode" \
  || pass "the schema wait is unchanged outside files mode"
# The database CA comes from a ConfigMap; nothing is handed to the proxies by
# envFrom; an optional variable is rendered only when listed.
grep -A2 '^        - name: database-ca$' "$(iso_tpl apirs)" | grep -q 'name: "database-server-ca"$' &&
  grep -A1 'name: PGSSLROOTCERT$' "$(iso_tpl apirs)" | grep -q 'value: "/etc/centaur/database-ca/ca.crt"$' \
  && pass "the database CA is mounted from a ConfigMap" || fail "the database CA ConfigMap is not mounted"
expect_no_env "$(iso_tpl apirs)" KUBERNETES_SECRET_ENV_NAME "files mode"
expect_no_env "$(iso_tpl apirs)" SLACK_BOT_TOKEN_FILE "files mode, for an optional variable,"
iso --set 'secrets.optionalFiles={SLACK_BOT_TOKEN}' --show-only templates/apirs.yaml >"$tmp/optional.yaml"
expect_env "$tmp/optional.yaml" SLACK_BOT_TOKEN_FILE /var/run/secrets/app/SLACK_BOT_TOKEN
# The sandbox side of the same render.
expect_env "$(iso_tpl apirs)" SESSION_SANDBOX_K8S_NAMESPACE sandboxes
expect_env "$(iso_tpl apirs)" KUBERNETES_IRON_PROXY_SERVICE_ACCOUNT_NAME sandbox-proxy
expect_env "$(iso_tpl apirs)" KUBERNETES_IRON_PROXY_CLUSTER_DNS_EGRESS false
expect_env "$(iso_tpl apirs)" KUBERNETES_IRON_PROXY_DATABASE_ROUTE false
grep -q '^kind: ServiceAccount$' "$tmp/iso.yaml" && grep '^kind: ServiceAccount$' -A3 "$tmp/iso.yaml" | grep -q 'name: api$' \
  && fail "the isolated render creates the api-rs ServiceAccount" || pass "the isolated render creates no api-rs ServiceAccount"

# Files mode fails closed on anything that would need a Kubernetes Secret or
# put a password in the manifest.
iso_fail() {
  local label="$1" message="$2"
  shift 2
  if iso "$@" >/dev/null 2>"$tmp/err"; then
    fail "$label renders"
  elif grep -q -- "$message" "$tmp/err"; then
    pass "$label is rejected"
  else
    fail "$label: unexpected error: $(cat "$tmp/err")"
  fi
}
iso_fail "a database URL with a password, in files mode" 'apiRs.database.url carries a password' \
  --set 'apiRs.database.url=postgres://session:fake-password@db.example.internal:5432/app'
iso_fail "a database URL with a password in its query, in files mode" 'apiRs.database.url carries a password' \
  --set-string 'apiRs.database.url=postgres://session@db.example.internal:5432/app?password=fake-password'
iso_fail "a database URL with user and password in its query, in files mode" 'apiRs.database.consoleUrl carries a password' \
  --set-string 'apiRs.database.consoleUrl=postgres://db.example.internal/app?user=u&PassWord=fake-password'
iso_fail "a database URL with an encoded query parameter name, in files mode" 'brain.databaseUrl.url carries a password' \
  --set-string 'brain.databaseUrl.url=postgres://brain@db.example.internal/app?sslmode=require&pass%77ord=fake-password'
iso_fail "a keyword/value connection string, in files mode" 'slackbotv2.database.url is not a URL' \
  --set-string 'slackbotv2.database.url=host=db.example.internal user=u password=fake-password'
grep -q 'fake-password' "$tmp/err" && fail "a rejected database URL is echoed in the error" \
  || pass "a rejected database URL is not echoed in the error"
iso --set-string 'apiRs.database.url=postgres://session@db.example.internal:5432/app?sslmode=verify-full&application_name=api' \
  --show-only templates/apirs.yaml >"$tmp/iso-query.yaml" 2>"$tmp/err" \
  && pass "a database URL with ordinary query parameters renders in files mode" \
  || fail "a password-less URL with query parameters is rejected: $(cat "$tmp/err")"
iso_fail "a tools token Secret for direct clones, in files mode" 'toolServer.githubToken.existingSecretName' \
  --set repoCache.enabled=false --set toolServer.githubToken.existingSecretName=gh-tok
iso_fail "a proxy env Secret, in files mode" 'ironProxy.envSecretName' --set ironProxy.envSecretName=proxy-env
iso_fail "a proxy bootstrap Secret, in files mode" 'ironProxy.bootstrapSecretName' --set ironProxy.bootstrapSecretName=proxy-boot
iso_fail "a missing database URL, in files mode" 'proxySync.database.consoleUrl is required' --set proxySync.database.consoleUrl=
iso_fail "a database Secret, in files mode" 'apiRs.database.existingSecretName' --set apiRs.database.existingSecretName=db-api
iso_fail "a migrate Secret, in files mode" 'migrations.job.database.existingSecretName' \
  --set migrations.job.database.existingSecretName=db-migrator
iso_fail "the bundled Postgres, in files mode" 'postgres.enabled=true cannot be used' --set postgres.enabled=true \
  --set externalDatabase.cidrs=null --set externalDatabase.textSearch=
iso_fail "a database CA Secret, in files mode" 'externalDatabase.tls.caSecretName' \
  --set externalDatabase.tls.caSecretName=db-ca --set externalDatabase.tls.caConfigMapName=
iso_fail "the release CA Secret, in files mode" 'brain.trustReleaseCa' --set brain.trustReleaseCa=true
iso_fail "a repo-cache token Secret, in files mode" 'repoCache.githubToken' --set repoCache.enabled=true \
  --set repoCache.githubToken.existingSecretName=gh
expect_render_fail "an unknown secrets.source" 'secrets' --set secrets.source=vault
expect_render_fail "a database CA given twice" 'both set' -f "$example_values" --set externalDatabase.tls.caConfigMapName=ca

# Golden: the whole default render. Every switch above is opt-in, so a change
# here is a change for every existing install.
normalize <"$tmp/default.yaml" >"$tmp/default-golden.yaml"
if [ "${UPDATE_GOLDEN:-}" = 1 ]; then
  cp "$tmp/default-golden.yaml" "$default_golden"
  echo "updated $default_golden"
elif diff -u "$default_golden" "$tmp/default-golden.yaml" >"$tmp/default.diff"; then
  pass "golden $(basename "$default_golden") (the default render is unchanged)"
else
  head -n 60 "$tmp/default.diff"
  fail "golden $(basename "$default_golden") differs (rerun with UPDATE_GOLDEN=1 if intended)"
fi

# Golden: the new objects for the example values.
render -f "$example_values" \
  --show-only templates/migrate-job.yaml \
  --show-only templates/serviceaccounts.yaml |
  # The chart version changes with every release, and helm versions differ in
  # the blank lines they leave around documents; neither is under test.
  sed -e '/helm.sh\/chart:/d' -e '/^[[:space:]]*$/d' >"$tmp/golden.yaml"
if [ "${UPDATE_GOLDEN:-}" = 1 ]; then
  cp "$tmp/golden.yaml" "$golden"
  echo "updated $golden"
elif diff -u "$golden" "$tmp/golden.yaml"; then
  pass "golden $(basename "$golden")"
else
  fail "golden $(basename "$golden") differs (rerun with UPDATE_GOLDEN=1 if intended)"
fi

if [ "$failures" -gt 0 ]; then
  echo "$failures check(s) failed" >&2
  exit 1
fi
echo "all chart render checks passed"
