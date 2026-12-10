#!/usr/bin/env bash
# Render tests for the chart: external database, migrate Job, per-service
# ServiceAccounts and isolated sandboxes. Needs only helm.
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

# The migrate Job fails closed without its credentials.
if render --set migrations.job.enabled=true >/dev/null 2>"$tmp/err"; then
  fail "migrate Job renders without migrations.job.database.existingSecretName"
elif grep -q 'migrations.job.database.existingSecretName is required' "$tmp/err"; then
  pass "migrate Job requires its database Secret"
else
  fail "unexpected error without the migrate Secret: $(cat "$tmp/err")"
fi

# Without the hook the Job is named per revision, so upgrades never patch it.
render -f "$example_values" --set migrations.job.helmHook=false --show-only templates/migrate-job.yaml >"$tmp/nohook.yaml"
grep -q 'name: t-centaur-migrate-r1$' "$tmp/nohook.yaml" && ! grep -q 'helm.sh/hook' "$tmp/nohook.yaml" \
  && pass "migrate Job without the hook is a per-revision release object" || fail "migrate Job without the hook"

# Golden: the new objects for the example values.
render -f "$example_values" \
  --show-only templates/migrate-job.yaml \
  --show-only templates/serviceaccounts.yaml |
  # The chart version changes with every release; it is not under test.
  sed '/helm.sh\/chart:/d' >"$tmp/golden.yaml"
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
