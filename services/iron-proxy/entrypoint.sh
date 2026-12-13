#!/bin/sh
set -eu

CONFIG_DIR="/etc/iron-proxy"
CONFIG_FILE="$CONFIG_DIR/proxy.yaml"
DEFAULT_CONFIG="/usr/local/share/iron-proxy/proxy.yaml.default"
CA_CERT="$CONFIG_DIR/ca.crt"
CA_KEY="$CONFIG_DIR/ca.key"
CERT_SHARE="/certs"
CA_MOUNT_DIR="${IRON_PROXY_CA_MOUNT:-/etc/iron-proxy-ca}"

log_json() {
    printf '{"timestamp":"%s","level":"%s","service":"iron-proxy","event":"%s","msg":"%s"}\n' \
        "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$1" "$2" "$3"
}

# ── Secrets from mounted files ────────────────────────────────────────────
# iron-proxy reads its secrets from the environment. A deployment may instead
# set X_FILE to the path of a file holding the value of X, for the variables
# below and any named in CENTAUR_SECRET_FILE_VARS (commas or white space). The
# rules match crates/centaur-secret-env: the file's content, without trailing
# line breaks, is the value; X and X_FILE both set, or a missing, unreadable or
# empty file, stops the proxy; an error names the variable, never the value.
IRON_FILE_SECRETS="IRON_TENANCY_CONTROL_PLANE_TOKEN IRON_TENANT_PUBLIC_KEYS IRON_MANAGEMENT_API_KEY IRON_PROXY_TOKEN OP_CONNECT_TOKEN OP_SERVICE_ACCOUNT_TOKEN"

load_secret_files() {
    for name in $IRON_FILE_SECRETS $(printf '%s' "${CENTAUR_SECRET_FILE_VARS:-}" | tr ',' ' '); do
        case "$name" in
            ''|[!A-Za-z_]*|*[!A-Za-z0-9_]*)
                log_json "error" "secret_file_invalid_name" "CENTAUR_SECRET_FILE_VARS lists an invalid variable name"
                exit 1
                ;;
        esac
        eval "file_set=\${${name}_FILE+x}"
        [ -n "$file_set" ] || continue
        eval "path=\${${name}_FILE}"
        eval "plain=\${${name}:-}"
        if [ -n "$plain" ]; then
            log_json "error" "secret_file_conflict" "$name and ${name}_FILE are both set; set only one of them"
            exit 1
        fi
        if [ -z "$path" ]; then
            log_json "error" "secret_file_empty_path" "${name}_FILE is set but empty; it must name a file"
            exit 1
        fi
        if [ ! -f "$path" ] || [ ! -r "$path" ]; then
            log_json "error" "secret_file_unreadable" "${name}_FILE names a file that cannot be read: $path"
            exit 1
        fi
        # Command substitution drops every trailing newline; drop a trailing
        # carriage return as well.
        value="$(cat "$path")"
        value="${value%"$(printf '\r')"}"
        if [ -z "$value" ]; then
            log_json "error" "secret_file_empty" "${name}_FILE names an empty file: $path"
            exit 1
        fi
        export "$name=$value"
        unset "${name}_FILE"
    done
    unset value plain path file_set
}

load_secret_files

mkdir -p "$CONFIG_DIR" "$CERT_SHARE"

# ── Load required CA from the pre-created Kubernetes Secret volume ─────────
if [ ! -f "$CA_MOUNT_DIR/ca-cert.pem" ] || [ ! -f "$CA_MOUNT_DIR/ca-key.pem" ]; then
    log_json "error" "ca_unavailable" "required CA files not found at $CA_MOUNT_DIR; refusing to start"
    exit 1
fi

# The image runs as a non-root user; a key projected with a mode that user
# cannot read (and no fsGroup to grant it) is a configuration error.
if [ ! -r "$CA_MOUNT_DIR/ca-cert.pem" ] || [ ! -r "$CA_MOUNT_DIR/ca-key.pem" ]; then
    log_json "error" "ca_unreadable" "CA files at $CA_MOUNT_DIR are not readable by uid $(id -u); refusing to start"
    exit 1
fi

cp "$CA_MOUNT_DIR/ca-cert.pem" "$CA_CERT"
cp "$CA_MOUNT_DIR/ca-key.pem" "$CA_KEY"
chmod 600 "$CA_KEY"
log_json "info" "ca_loaded" "loaded CA from mounted volume at $CA_MOUNT_DIR"

# ── Share CA cert with sandboxes ──────────────────────────────────────────
cp "$CA_CERT" "$CERT_SHARE/ca-cert.pem"
log_json "info" "ca_shared" "CA cert shared at /certs/ca-cert.pem"

# ── Tenancy mode: one shared proxy serving every Code Mode turn, each tunnel
# authenticated by its turn token. The baked config is read-only; its
# environment (IRON_TENANCY_*, IRON_TENANT_PUBLIC_KEYS) fills in the rest. ──
if [ "${IRON_TENANCY_ENABLED:-}" = "true" ]; then
    log_json "info" "tenancy_mode" "IRON_TENANCY_ENABLED set; serving tenants"
    exec iron-proxy -config /usr/local/share/iron-proxy/tenancy.yaml
fi

# ── Managed mode: the control plane is the source of truth for the proxy
# config, and everything local comes from IRON_* env vars, so run with no
# -config. A local config file would conflict (e.g. management.listen). ────
if [ -n "${IRON_CONTROL_PLANE_URL:-}" ]; then
    log_json "info" "managed_mode" "IRON_CONTROL_PLANE_URL set; running without a local config"
    exec iron-proxy
fi

# ── Unmanaged mode: seed the local config from the baked default and pass it
# explicitly. `set -C` + `>` opens with O_EXCL — atomic create-only, no TOCTOU
# race with a concurrent writer (cp -n / mv -n are check-then-write). ───────
if (set -C; cat "$DEFAULT_CONFIG" > "$CONFIG_FILE") 2>/dev/null; then
    log_json "info" "config_seeded" "seeded $CONFIG_FILE from default"
fi

exec iron-proxy -config "$CONFIG_FILE"
