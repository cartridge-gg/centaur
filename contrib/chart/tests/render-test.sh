#!/usr/bin/env bash
# Render tests for the chart: external database, migrate Job, per-service
# database Secrets and ServiceAccounts, database TLS and isolated sandboxes.
# They render the example values and check that each setting reaches the pods
# it is meant for. Needs only helm.
#
#   contrib/chart/tests/render-test.sh            # check
#   UPDATE_GOLDEN=1 contrib/chart/tests/render-test.sh   # rewrite the golden
set -euo pipefail

tests_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chart_src="$(cd "$tests_dir/.." && pwd)"
example_values="$chart_src/values.external-database.example.yaml"
golden="$tests_dir/golden/external-database.yaml"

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
