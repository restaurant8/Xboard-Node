#!/usr/bin/env bash
set -Eeuo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

APP_NAME="xboard-node"
INSTALL_ROOT="/etc/xboard-node"
BACKUP_DIR="${INSTALL_ROOT}/backups"
INSTALL_META="${INSTALL_ROOT}/install-meta.json"
CONFIG_FILE="${INSTALL_ROOT}/config.yml"
CREDENTIALS_FILE="${INSTALL_ROOT}/credentials.env"
BINARY_PATH="/usr/local/bin/xboard-node"
SERVICE_NAME="xboard-node.service"
SERVICE_PATH="/etc/systemd/system/${SERVICE_NAME}"
CLI_PATH="/usr/local/bin/xbctl"
INSTALLER_COPY_PATH="${INSTALL_ROOT}/install.sh"
CLI_BINARY_SOURCE=""
DEFAULT_HEALTH_PORT=65530
DEFAULT_KERNEL="singbox"
DEFAULT_MODE="node"
DEFAULT_ACTION="install"
DEFAULT_RELEASE_VERSION="latest"
DEFAULT_RUST_VERSION="0.1.0-beta.5"
DEFAULT_LOG_LEVEL="info"
DEFAULT_KERNEL_LOG_LEVEL="warn"
DEFAULT_DOWNLOAD_BASE="https://github.com/restaurant8/Xboard-Node/releases"

ACTION="${DEFAULT_ACTION}"
MODE=""
PANEL_URL=""
TOKEN=""
NODE_ID=""
NODE_TYPE=""
MACHINE_ID=""
KERNEL_TYPE="${DEFAULT_KERNEL}"
RELEASE_VERSION="${DEFAULT_RELEASE_VERSION}"
HEALTH_PORT="${DEFAULT_HEALTH_PORT}"
HEALTH_ENABLED=1
RUNTIME_GOMEMLIMIT=""
RUNTIME_GOGC=""
BINARY_SOURCE=""
CLI_BINARY_SOURCE=""
FORCE_RECONFIGURE=0
PURGE=0
YES=0
ARCH=""
OS=""
DOWNLOAD_URL=""
CURRENT_STATE="fresh"
TMP_DIR=""
BACKUP_PATH=""
SERVICE_EXISTED=0
CLEANUP_DONE=0

log_info()  { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }
log_step()  { echo -e "${CYAN}[STEP]${NC} ${BOLD}$1${NC}"; }

cleanup_tmp() {
    if [ "$CLEANUP_DONE" -eq 1 ]; then
        return
    fi
    CLEANUP_DONE=1
    if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
        rm -rf "$TMP_DIR"
    fi
}

load_health_port_from_config() {
    local cfg_path="$1"
    if [ ! -f "$cfg_path" ]; then
        return
    fi
    local parsed
    if [ -x "$CLI_PATH" ]; then
        parsed=$("$CLI_PATH" config health-port --config "$cfg_path" 2>/dev/null)
    else
        parsed=$(grep -m1 'health_port:' "$cfg_path" 2>/dev/null | sed 's/.*health_port:[[:space:]]*//' | tr -cd '0-9')
    fi
    if [ -n "$parsed" ] && [ "$parsed" -ge 0 ] 2>/dev/null; then
        HEALTH_PORT="$parsed"
        if [ "$HEALTH_PORT" -eq 0 ]; then
            HEALTH_ENABLED=0
        else
            HEALTH_ENABLED=1
        fi
    fi
}

install_cli_links() {
    ln -sf "$CLI_PATH" /usr/bin/xbctl 2>/dev/null || true
    local dest
    dest=$(readlink /usr/bin/xb 2>/dev/null || true)
    if [[ ! -e /usr/bin/xb && ! -L /usr/bin/xb ]] || [[ "${dest##*/}" == xbctl ]]; then
        ln -sf "$CLI_PATH" /usr/bin/xb 2>/dev/null || true
    else
        log_warn "Keeping existing /usr/bin/xb. Use xbctl for the menu."
    fi
}

remove_cli_links() {
    rm -f /usr/bin/xbctl 2>/dev/null || true
    if [[ "$(readlink /usr/bin/xb 2>/dev/null || true)" == "$CLI_PATH" ]]; then
        rm -f /usr/bin/xb 2>/dev/null || true
    fi
}

rollback_install() {
    log_warn "Rolling back installation"
    if [ -n "$BACKUP_PATH" ] && [ -d "$BACKUP_PATH" ]; then
        if [ -f "$BACKUP_PATH/xboard-node" ]; then
            install -m 755 "$BACKUP_PATH/xboard-node" "$BINARY_PATH"
        else
            rm -f "$BINARY_PATH"
        fi
        if [ -f "$BACKUP_PATH/config.yml" ]; then
            install -m 600 "$BACKUP_PATH/config.yml" "$CONFIG_FILE"
        else
            rm -f "$CONFIG_FILE"
        fi
        if [ -f "$BACKUP_PATH/credentials.env" ]; then
            install -m 600 "$BACKUP_PATH/credentials.env" "$CREDENTIALS_FILE"
        else
            rm -f "$CREDENTIALS_FILE"
        fi
        if [ -f "$BACKUP_PATH/install-meta.json" ]; then
            install -m 644 "$BACKUP_PATH/install-meta.json" "$INSTALL_META"
        else
            rm -f "$INSTALL_META"
        fi
        if [ -f "$BACKUP_PATH/xbctl" ]; then
            install -m 755 "$BACKUP_PATH/xbctl" "$CLI_PATH"
        else
            rm -f "$CLI_PATH"
            remove_cli_links
            rm -f /run/xboard-node-status.json 2>/dev/null || true
        fi
        if [ -f "$BACKUP_PATH/${SERVICE_NAME}" ]; then
            install -m 644 "$BACKUP_PATH/${SERVICE_NAME}" "$SERVICE_PATH"
        else
            rm -f "$SERVICE_PATH"
        fi
    fi
    load_health_port_from_config "$CONFIG_FILE"
    systemctl daemon-reload || true
    if [ "$SERVICE_EXISTED" -eq 1 ] || [ -f "$SERVICE_PATH" ]; then
        systemctl reset-failed "$SERVICE_NAME" >/dev/null 2>&1 || true
        systemctl restart "$SERVICE_NAME" >/dev/null 2>&1 || true
        if ! wait_for_health; then
            log_error "Rollback completed but restored service did not become healthy"
            show_recent_logs
            return 1
        fi
    else
        systemctl disable "$SERVICE_NAME" >/dev/null 2>&1 || true
    fi
    log_warn "Rollback complete"
}

on_error() {
    local exit_code=$?
    local line_no=${1:-unknown}
    if [ "$exit_code" -ne 0 ]; then
        log_error "Install failed at line ${line_no} (exit=${exit_code})"
        if [ -n "$BACKUP_PATH" ]; then
            rollback_install || true
        fi
    fi
    cleanup_tmp
    exit "$exit_code"
}
trap 'on_error $LINENO' ERR
trap cleanup_tmp EXIT

usage() {
    cat <<'HELP'

  xboard-node Installer

  ACTIONS:
    install      Install or reconcile the configured deployment (default)
    upgrade      Upgrade binary and restart service
    upgrade --rust  Explicitly migrate the existing Go service to Rust
    uninstall    Remove installed service and binary (config kept unless --purge)
    status       Show current installation status
    help         Show this help

  RUST MIGRATION (Linux, Python 3, separate from the Go options below):
    upgrade --rust [--version VERSION] [--rust-package /absolute/path/to/archive.tar.gz]
                   [--dry-run | --rollback]
    Uses a pinned release, preferring a trusted dist/ beside this script. Supply the matching
    .sha256 file for offline use or set XBOARD_RELEASE_MANIFEST. A configured
    release public key also requires the corresponding manifest signature.
    --dry-run keeps Go running and installs the inactive Rust binaries and unit.

  MODES (auto-detected from --node-id or --machine-id if omitted):
    --mode node      Panel single-node mode (default)
    --mode machine   Panel machine mode

  REQUIRED FOR NODE MODE:
    --panel, -a      Panel URL
    --token, -t      Panel server token
    --node-id, -n    Node ID

  REQUIRED FOR MACHINE MODE:
    --panel, -a       Panel URL
    --token, -t       Machine token
    --machine-id      Machine ID

  OPTIONAL:
    --node-type, -T     Explicit node type for node mode
    --kernel, -k        singbox or xray (default: singbox)
    --version           Release version or latest (default: latest)
    --binary            Use a local xboard-node binary path instead of downloading
    --xbctl-binary      Use a local xbctl binary path instead of downloading
    --health-port       Local health port (default: 65530, use 0 to disable)
    --gomemlimit        Runtime GOMEMLIMIT value, e.g. 256MiB
    --gogc              Runtime GOGC value, e.g. 50
    --force-reconfigure Overwrite an existing install even if mode/target changed
    --purge             With uninstall, delete /etc/xboard-node too
    --yes, -y           Non-interactive confirmation for destructive operations

  EXAMPLES:
    sudo bash install.sh --panel https://panel.example.com --token TOKEN --node-id 1
    sudo bash install.sh --panel https://panel.example.com --token TOKEN --machine-id 1
    sudo bash install.sh upgrade
    sudo bash install.sh upgrade --rust --dry-run
    sudo bash install.sh uninstall --purge --yes

HELP
}

parse_args() {
    local positional=()
    while [ $# -gt 0 ]; do
        case "$1" in
            --rust|--rust=*|--rust-package|--rust-package=*|--dry-run|--rollback)
                log_error "Rust migration requires 'upgrade --rust' first, without Go options"
                exit 2
                ;;
            install|upgrade|uninstall|status|help)
                ACTION="$1"
                shift
                ;;
            --mode)
                MODE="$2"
                shift 2
                ;;
            --panel|-a|--api)
                PANEL_URL="$2"
                shift 2
                ;;
            --token|-t)
                TOKEN="$2"
                shift 2
                ;;
            --node-id|-n)
                NODE_ID="$2"
                shift 2
                ;;
            --node-type|-T)
                NODE_TYPE="$2"
                shift 2
                ;;
            --machine-id)
                MACHINE_ID="$2"
                shift 2
                ;;
            --kernel|-k)
                KERNEL_TYPE="$2"
                shift 2
                ;;
            --version)
                RELEASE_VERSION="$2"
                shift 2
                ;;
            --binary)
                BINARY_SOURCE="$2"
                shift 2
                ;;
            --xbctl-binary)
                CLI_BINARY_SOURCE="$2"
                shift 2
                ;;
            --health-port)
                HEALTH_PORT="$2"
                shift 2
                ;;
            --gomemlimit)
                RUNTIME_GOMEMLIMIT="$2"
                shift 2
                ;;
            --gogc)
                RUNTIME_GOGC="$2"
                shift 2
                ;;
            --force-reconfigure)
                FORCE_RECONFIGURE=1
                shift
                ;;
            --purge)
                PURGE=1
                shift
                ;;
            --yes|-y)
                YES=1
                shift
                ;;
            --help|-h)
                ACTION="help"
                shift
                ;;
            *)
                positional+=("$1")
                shift
                ;;
        esac
    done

    if [ ${#positional[@]} -gt 0 ] && [ "$ACTION" = "install" ]; then
        ACTION="${positional[0]}"
    fi

    case "$KERNEL_TYPE" in
        singbox|SingBox|SINGBOX) KERNEL_TYPE="singbox" ;;
        xray|Xray|XRAY) KERNEL_TYPE="xray" ;;
        *) ;;
    esac

    # Auto-detect mode from arguments when --mode is not specified.
    if [ -z "$MODE" ]; then
        if [ -n "$MACHINE_ID" ]; then
            MODE="machine"
        else
            MODE="node"
        fi
    fi

    case "$MODE" in
        node|machine) ;;
        *)
            log_error "Unsupported mode: $MODE"
            usage
            exit 1
            ;;
    esac
}

check_root() {
    if [ "$(id -u)" -ne 0 ]; then
        log_error "Please run as root or with sudo"
        exit 1
    fi
}

detect_arch() {
    local raw
    raw=$(uname -m)
    case "$raw" in
        x86_64|amd64) ARCH="amd64" ;;
        aarch64|arm64) ARCH="arm64" ;;
        *)
            log_error "Unsupported architecture: $raw"
            exit 1
            ;;
    esac
}

detect_os() {
    if [ -f /etc/os-release ]; then
        . /etc/os-release
        OS="$ID"
    else
        OS="unknown"
    fi
}

ensure_systemd() {
    if ! command -v systemctl >/dev/null 2>&1; then
        log_error "systemd is required for this installer"
        exit 1
    fi
    if [ ! -d /run/systemd/system ]; then
        log_error "This host does not appear to be running systemd"
        exit 1
    fi
}

run_with_retry() {
    local attempts="$1"
    local delay="$2"
    shift 2
    local i=1
    while [ "$i" -le "$attempts" ]; do
        if "$@"; then
            return 0
        fi
        if [ "$i" -lt "$attempts" ]; then
            log_warn "Command failed, retrying in ${delay}s: $*"
            sleep "$delay"
        fi
        i=$((i + 1))
    done
    return 1
}

install_dependencies() {
    case "$OS" in
        ubuntu|debian)
            DEBIAN_FRONTEND=noninteractive run_with_retry 10 3 apt-get update -qq
            DEBIAN_FRONTEND=noninteractive run_with_retry 10 3 apt-get install -y -qq curl wget ca-certificates >/dev/null 2>&1
            ;;
        centos|rhel|rocky|almalinux|fedora)
            if command -v dnf >/dev/null 2>&1; then
                run_with_retry 5 3 dnf install -y -q curl wget ca-certificates >/dev/null 2>&1
            else
                run_with_retry 5 3 yum install -y -q curl wget ca-certificates >/dev/null 2>&1
            fi
            ;;
        *)
            log_warn "OS ${OS} is not in the official support set; continuing best-effort"
            ;;
    esac
}

ensure_dirs() {
    mkdir -p "$INSTALL_ROOT" "$BACKUP_DIR"
    chmod 700 "$INSTALL_ROOT"
}

validate_positive_int() {
    local label="$1"
    local value="$2"
    if ! [[ "$value" =~ ^[0-9]+$ ]] || [ "$value" -le 0 ]; then
        log_error "${label} must be a positive integer, got: ${value}"
        exit 1
    fi
}

validate_install_request() {
    if [ -z "$PANEL_URL" ]; then
        log_error "Panel URL is required"
        exit 1
    fi
    if [ -z "$TOKEN" ]; then
        log_error "Token is required"
        exit 1
    fi
    if ! [[ "$HEALTH_PORT" =~ ^[0-9]+$ ]]; then
        log_error "health-port must be a non-negative integer"
        exit 1
    fi
    if [ "$HEALTH_PORT" -eq 0 ]; then
        HEALTH_ENABLED=0
    fi
    case "$KERNEL_TYPE" in
        singbox|xray) ;;
        *)
            log_error "Kernel must be singbox or xray"
            exit 1
            ;;
    esac
    case "$MODE" in
        node)
            validate_positive_int "Node ID" "$NODE_ID"
            ;;
        machine)
            validate_positive_int "Machine ID" "$MACHINE_ID"
            ;;
    esac
}

detect_current_state() {
    local has_binary=0 has_config=0 has_service=0
    [ -x "$BINARY_PATH" ] && has_binary=1
    [ -f "$CONFIG_FILE" ] && has_config=1
    [ -f "$SERVICE_PATH" ] && has_service=1

    if [ "$has_binary" -eq 0 ] && [ "$has_config" -eq 0 ] && [ "$has_service" -eq 0 ]; then
        CURRENT_STATE="fresh"
    elif [ "$has_binary" -eq 1 ] && [ "$has_config" -eq 1 ] && [ "$has_service" -eq 1 ]; then
        CURRENT_STATE="installed"
    else
        CURRENT_STATE="partial"
    fi
}

require_reconfigure_confirmation() {
    return
}

select_binary_source() {
    if [ -n "$BINARY_SOURCE" ]; then
        if [ ! -f "$BINARY_SOURCE" ]; then
            log_error "Binary source not found: $BINARY_SOURCE"
            exit 1
        fi
        echo "$BINARY_SOURCE"
        return
    fi
    if [ -f "./xboard-node" ]; then
        echo "./xboard-node"
        return
    fi
    if [ -f "./xboard-node-linux-${ARCH}" ]; then
        echo "./xboard-node-linux-${ARCH}"
        return
    fi
    echo ""
}

resolve_download_url() {
    local artifact="$1"
    if [ "$RELEASE_VERSION" = "latest" ]; then
        DOWNLOAD_URL="${DEFAULT_DOWNLOAD_BASE}/latest/download/${artifact}"
    else
        DOWNLOAD_URL="${DEFAULT_DOWNLOAD_BASE}/download/${RELEASE_VERSION}/${artifact}"
    fi
}

verify_release_asset() {
    local artifact="$1" staged="$2" source="$3"
    local manifest="$TMP_DIR/SHA256SUMS" key="${XBOARD_RELEASE_PUBLIC_KEY:-/etc/xboard-node/release-public.pem}"
    local expected actual bits
    # Operators may still bring independently verified local packages.
    if [[ "$source" == local && -z "${XBOARD_RELEASE_MANIFEST:-}" && -z "${XBOARD_RELEASE_PUBLIC_KEY:-}" && ! -e "$key" ]]; then
        return
    fi
    if [[ ! -f "$manifest" ]]; then
        if [[ -n "${XBOARD_RELEASE_MANIFEST:-}" ]]; then
            cp "$XBOARD_RELEASE_MANIFEST" "$manifest"
        else
            resolve_download_url SHA256SUMS
            curl -fsSL --max-time 60 "$DOWNLOAD_URL" -o "$manifest"
        fi
        if [[ -n "${XBOARD_RELEASE_PUBLIC_KEY:-}" || -e "$key" ]]; then
            if [[ -n "${XBOARD_RELEASE_MANIFEST:-}" ]]; then
                cp "$XBOARD_RELEASE_MANIFEST.sig" "$manifest.sig"
            else
                resolve_download_url SHA256SUMS.sig
                curl -fsSL --max-time 60 "$DOWNLOAD_URL" -o "$manifest.sig"
            fi
            bits=$(openssl rsa -pubin -in "$key" -text -noout 2>/dev/null | sed -n 's/.*(\([0-9][0-9]*\) bit).*/\1/p')
            if [[ ! "$bits" =~ ^[0-9]+$ ]] || (( bits < 2048 )); then
                log_error "A trusted RSA key of at least 2048 bits is required"
                exit 1
            fi
            openssl dgst -sha256 -verify "$key" -signature "$manifest.sig" "$manifest" || {
                log_error "Release signature verification failed"
                exit 1
            }
        fi
    fi
    expected=$(awk -v file="$artifact" 'NF == 2 { sub(/^.*\//,"",$2); sub(/\r$/,"",$2); if ($2 == file) print tolower($1) }' "$manifest")
    actual=$(sha256sum "$staged")
    if [[ ! "$expected" =~ ^[a-f0-9]{64}$ || "$expected" != "${actual%% *}" ]]; then
        log_error "Missing or incorrect SHA256SUMS entry for $artifact"
        exit 1
    fi
}

stage_binary() {
    local staged="$TMP_DIR/xboard-node"
    local local_src
    local_src=$(select_binary_source)
    if [ -n "$local_src" ]; then
        log_step "Using local binary: ${local_src}"
        cp "$local_src" "$staged"
    else
        resolve_download_url "xboard-node-linux-${ARCH}"
        log_step "Downloading binary: ${DOWNLOAD_URL}"
        if ! curl -fsSL "$DOWNLOAD_URL" -o "$staged"; then
            log_error "Failed to download binary from ${DOWNLOAD_URL}"
            exit 1
        fi
    fi
    verify_release_asset "xboard-node-linux-${ARCH}" "$staged" "${local_src:+local}"
    chmod +x "$staged"
    if ! "$staged" -v >/dev/null 2>&1; then
        log_error "Downloaded binary failed version check"
        exit 1
    fi
}

stage_xbctl() {
    local staged="$TMP_DIR/xbctl"
    local local_src=""
    if [ -n "$CLI_BINARY_SOURCE" ]; then
        if [ ! -f "$CLI_BINARY_SOURCE" ]; then
            log_error "xbctl binary source not found: $CLI_BINARY_SOURCE"
            exit 1
        fi
        local_src="$CLI_BINARY_SOURCE"
    elif [ -f "./xbctl" ]; then
        local_src="./xbctl"
    elif [ -f "./xbctl-linux-${ARCH}" ]; then
        local_src="./xbctl-linux-${ARCH}"
    fi
    if [ -n "$local_src" ]; then
        log_step "Using local xbctl binary: ${local_src}"
        cp "$local_src" "$staged"
    else
        resolve_download_url "xbctl-linux-${ARCH}"
        log_step "Downloading xbctl: ${DOWNLOAD_URL}"
        if ! curl -fsSL "$DOWNLOAD_URL" -o "$staged"; then
            log_error "Failed to download xbctl from ${DOWNLOAD_URL}"
            exit 1
        fi
    fi
    verify_release_asset "xbctl-linux-${ARCH}" "$staged" "${local_src:+local}"
    chmod +x "$staged"
    if ! "$staged" version > /dev/null 2>&1; then
        log_error "Downloaded xbctl failed version check"
        exit 1
    fi
}

render_config() {
    local init_args=(
        config init
        --mode "$MODE"
        --panel-url "$PANEL_URL"
        --kernel "${KERNEL_TYPE:-singbox}"
        --health-port "${HEALTH_PORT:-0}"
        --token "$TOKEN"
        --version "$RELEASE_VERSION"
        --output "$TMP_DIR/config.yml"
        --credentials-out "$TMP_DIR/credentials.env"
        --meta "$TMP_DIR/install-meta.json"
        --install-root "$INSTALL_ROOT"
    )
    if [ -f "$CONFIG_FILE" ]; then
        init_args+=(--config "$CONFIG_FILE")
    fi
    if [ -f "$CREDENTIALS_FILE" ]; then
        init_args+=(--credentials-in "$CREDENTIALS_FILE")
    fi
    if [ "$MODE" = "machine" ]; then
        init_args+=(--machine-id "$MACHINE_ID")
    else
        init_args+=(--node-id "$NODE_ID")
        if [ -n "$NODE_TYPE" ]; then
            init_args+=(--node-type "$NODE_TYPE")
        fi
    fi
    if [ -n "$RUNTIME_GOMEMLIMIT" ]; then
        init_args+=(--gomemlimit "$RUNTIME_GOMEMLIMIT")
    fi
    if [ -n "$RUNTIME_GOGC" ] && [ "$RUNTIME_GOGC" -gt 0 ] 2>/dev/null; then
        init_args+=(--gogc "$RUNTIME_GOGC")
    fi

    local output
    output=$("$TMP_DIR/xbctl" "${init_args[@]}") || {
        log_error "xbctl config init failed"
        exit 1
    }

    INSTANCE_ID=$(echo "$output" | grep '^INSTANCE_ID=' | cut -d= -f2-)
    chmod 600 "$TMP_DIR/credentials.env"
}

render_service() {
    cat >"$TMP_DIR/${SERVICE_NAME}" <<EOF_UNIT
[Unit]
Description=Xboard Node Backend
Documentation=https://github.com/restaurant8/Xboard-Node
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${INSTALL_ROOT}
EnvironmentFile=-${CREDENTIALS_FILE}
ExecStart=${BINARY_PATH} -c ${CONFIG_FILE}
Restart=always
RestartSec=5
LimitNOFILE=1048576
NoNewPrivileges=true
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF_UNIT
}

backup_existing_state() {
    BACKUP_PATH="${BACKUP_DIR}/$(date +%Y%m%d-%H%M%S)"
    mkdir -p "$BACKUP_PATH"
    if [ -x "$BINARY_PATH" ]; then
        cp "$BINARY_PATH" "$BACKUP_PATH/xboard-node"
    fi
    if [ -x "$CLI_PATH" ]; then
        cp "$CLI_PATH" "$BACKUP_PATH/xbctl"
    fi
    if [ -f "$CONFIG_FILE" ]; then
        cp "$CONFIG_FILE" "$BACKUP_PATH/config.yml"
    fi
    if [ -f "$CREDENTIALS_FILE" ]; then
        cp "$CREDENTIALS_FILE" "$BACKUP_PATH/credentials.env"
    fi
    if [ -f "$INSTALL_META" ]; then
        cp "$INSTALL_META" "$BACKUP_PATH/install-meta.json"
    fi
    if [ -f "$SERVICE_PATH" ]; then
        cp "$SERVICE_PATH" "$BACKUP_PATH/${SERVICE_NAME}"
        SERVICE_EXISTED=1
    else
        SERVICE_EXISTED=0
    fi
}

stop_existing_service() {
    if [ -f "$SERVICE_PATH" ] || systemctl is-active "$SERVICE_NAME" >/dev/null 2>&1; then
        systemctl stop "$SERVICE_NAME" >/dev/null 2>&1 || true
    fi
}

install_staged_files() {
    stop_existing_service
    install -m 755 "$TMP_DIR/xboard-node" "$BINARY_PATH"
    install -m 600 "$TMP_DIR/config.yml" "$CONFIG_FILE"
    install -m 600 "$TMP_DIR/credentials.env" "$CREDENTIALS_FILE"
    install -m 644 "$TMP_DIR/install-meta.json" "$INSTALL_META"
    if [ -f "$0" ] && [ "$(realpath "$0")" != "$(realpath "$INSTALLER_COPY_PATH" 2>/dev/null || echo "$INSTALLER_COPY_PATH")" ]; then
        install -m 755 "$0" "$INSTALLER_COPY_PATH"
    fi
    install -m 755 "$TMP_DIR/xbctl" "$CLI_PATH"
    install_cli_links
    install -m 644 "$TMP_DIR/${SERVICE_NAME}" "$SERVICE_PATH"
    systemctl daemon-reload
    systemctl enable "$SERVICE_NAME" > /dev/null 2>&1
}

wait_for_health() {
    if ! systemctl is-active "$SERVICE_NAME" >/dev/null 2>&1; then
        return 1
    fi
    if [ "$HEALTH_ENABLED" -eq 0 ]; then
        return 0
    fi
    local attempt=0
    local max_attempts=30
    while [ "$attempt" -lt "$max_attempts" ]; do
        if ! systemctl is-active "$SERVICE_NAME" >/dev/null 2>&1; then
            return 1
        fi
        if curl -fsS "http://127.0.0.1:${HEALTH_PORT}/healthz" >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
        attempt=$((attempt + 1))
    done
    return 1
}

show_recent_logs() {
    if command -v journalctl >/dev/null 2>&1; then
        journalctl -u "$SERVICE_NAME" -n 30 --no-pager || true
    fi
}

start_service() {
    if systemctl is-enabled "$SERVICE_NAME" >/dev/null 2>&1; then
        systemctl restart "$SERVICE_NAME"
    else
        systemctl start "$SERVICE_NAME"
    fi
    if ! wait_for_health; then
        log_error "Service failed health check"
        show_recent_logs
        return 1
    fi
}

perform_install() {
    validate_install_request
    detect_current_state
    require_reconfigure_confirmation
    TMP_DIR=$(mktemp -d)
    ensure_dirs
    stage_binary
    stage_xbctl
    render_config
    render_service
    backup_existing_state
    install_staged_files
    start_service

    log_info "Installation succeeded"
    log_info "Service: ${SERVICE_NAME}"
    log_info "Config: ${CONFIG_FILE}"
    log_info "Credentials: ${CREDENTIALS_FILE}"
    if [ "$HEALTH_ENABLED" -eq 1 ]; then
        log_info "Health: http://127.0.0.1:${HEALTH_PORT}/healthz"
    fi
    log_info "CLI: ${CLI_PATH}  (run 'sudo xbctl' for the interactive menu)"
}

perform_upgrade() {
    detect_current_state
    if [ "$CURRENT_STATE" = "fresh" ]; then
        log_warn "No existing install found; falling back to install"
        perform_install
        return
    fi
    TMP_DIR=$(mktemp -d)
    ensure_dirs
    stage_binary
    stage_xbctl
    render_service
    backup_existing_state
    install -m 755 "$TMP_DIR/xboard-node" "$BINARY_PATH"
    install -m 755 "$TMP_DIR/xbctl" "$CLI_PATH"
    install_cli_links
    install -m 644 "$TMP_DIR/${SERVICE_NAME}" "$SERVICE_PATH"
    systemctl daemon-reload
    systemctl restart "$SERVICE_NAME"
    if ! wait_for_health; then
        log_error "Upgrade health check failed"
        show_recent_logs
        return 1
    fi
    log_info "Upgrade succeeded"
}

confirm_uninstall() {
    if [ "$YES" -eq 1 ]; then
        return
    fi
    echo
    read -r -p "Proceed with uninstall? [y/N]: " answer
    if ! [[ "$answer" =~ ^[Yy]$ ]]; then
        log_warn "Uninstall cancelled"
        exit 0
    fi
}

perform_uninstall() {
    confirm_uninstall
    if [ -f "$SERVICE_PATH" ]; then
        systemctl stop "$SERVICE_NAME" >/dev/null 2>&1 || true
        systemctl disable "$SERVICE_NAME" >/dev/null 2>&1 || true
        rm -f "$SERVICE_PATH"
        systemctl daemon-reload || true
    fi
    rm -f "$BINARY_PATH"
    rm -f "$CLI_PATH"
    remove_cli_links
    rm -f /run/xboard-node-status.json 2>/dev/null || true
    if [ "$PURGE" -eq 1 ]; then
        rm -rf "$INSTALL_ROOT"
        log_info "Removed ${INSTALL_ROOT}"
    else
        rm -f "$INSTALL_META"
        log_info "Config preserved under ${INSTALL_ROOT}"
    fi
    log_info "Uninstall complete"
}

perform_status() {
    detect_current_state
    echo
    echo -e "${BOLD}xboard-node install status${NC}"
    echo "  state:   ${CURRENT_STATE}"
    if [ -f "$INSTALL_META" ]; then
        echo "  meta:    ${INSTALL_META}"
        if [ -x "$CLI_PATH" ]; then
            "$CLI_PATH" list 2>/dev/null || true
        else
            # Simple key extraction from JSON (no Python needed)
            local val
            for key in config_mode version latest_instance_id instance_count updated_at; do
                val=$(sed -n "s/.*\"${key}\": *\"\{0,1\}\([^\"]*\)\"\{0,1\}.*/\1/p" "$INSTALL_META" | head -1)
                val="${val%,}"  # strip trailing comma from numeric JSON values
                [ -n "$val" ] && echo "  ${key}: ${val}"
            done
        fi
    fi
    if [ -f "$SERVICE_PATH" ]; then
        echo "  service: ${SERVICE_NAME}"
        systemctl status "$SERVICE_NAME" --no-pager || true
    fi
}

rust_fail() {
    printf 'Rust migration failed: %s\n' "$1" >&2
    exit 1
}

rust_download() {
    curl -q -fsSL --proto '=https' --proto-redir '=https' --connect-timeout 30 --speed-time 60 --speed-limit 1 --max-time 1800 --max-filesize 134217728 \
        "$DEFAULT_DOWNLOAD_BASE/download/rust-v$1/$2" -o "$TMP_DIR/$2" ||
        rust_fail "Cannot download $2 from rust-v$1. Supply a verified offline package with --rust-package."
}

unpack_rust_release() {
    # No extractall, shell parsing of tar listings, or archive-controlled
    # ownership, permissions or paths. Ignore the invoking user's Python path.
    python3 -I -S - "$TMP_DIR" "$1" "$ARCH" <<'PY'
import hashlib
import re
import shutil
import sys
import tarfile
from pathlib import Path

temp, name, arch = sys.argv[1:]
base = Path(temp) / name
files = {"bin/xbctl", "bin/xboard-node", "install-linux.sh", "migrate-linux.sh",
         "config.yml.example", "compose.yml", "xboard-node-rust.service", "linux.md"}
operations = {"release-tool.sh", "upgrade-linux.sh", "xboard-node-rust-update.socket",
              "xboard-node-rust-update@.service", "xboard-node-rust-tune.service", "20-operations.conf"}
allowed = {name + "/" + f for f in files | {"SHA256SUMS"}}
seen = set()
(base / "bin").mkdir(parents=True)
with tarfile.open(str(base) + ".tar.gz", "r|gz") as archive:
    for item in archive:
        if item.name in seen:
            sys.exit("Duplicate Rust archive member")
        seen.add(item.name)
        if item.isdir() and item.name in (name, name + "/bin") and item.size == 0:
            continue
        if item.name in {name + "/" + f for f in operations}:
            allowed.update(name + "/" + f for f in operations)
            files.update(operations)
        if item.name not in allowed or not item.isfile() or item.issparse():
            sys.exit("Unexpected path, link or file type in Rust archive")
        path = Path(temp) / item.name
        if not 0 < item.size <= (128 << 20 if path.parent == base / "bin" else 4 << 20):
            sys.exit("Invalid Rust archive member size")
        with archive.extractfile(item) as src, path.open("xb") as dst:
            shutil.copyfileobj(src, dst)
if not allowed.issubset(seen):
    sys.exit("Incomplete Rust archive. A release containing migrate-linux.sh is required.")
for line in (base / "SHA256SUMS").read_text("ascii").splitlines():
    entry = re.fullmatch(r"([a-fA-F0-9]{64}) [ *](.+)", line)
    if not entry or entry[2] not in files:
        sys.exit("Invalid Rust SHA256SUMS entry")
    files.remove(entry[2])
    digest = hashlib.sha256()
    with (base / entry[2]).open("rb") as src:
        for block in iter(lambda: src.read(65536), b""):
            digest.update(block)
    if digest.hexdigest() != entry[1].lower():
        sys.exit("Rust archive member checksum mismatch")
if files:
    sys.exit("Missing Rust archive member checksum")
for exe in ("bin/xboard-node", "bin/xbctl"):
    with (base / exe).open("rb") as src:
        header = src.read(20)
    if header[:6] != b"\x7fELF\x02\x01" or header[18:20] != {"arm64": b"\xb7\0", "amd64": b"\x3e\0"}[arch]:
        sys.exit("Rust binary architecture mismatch")
PY
}

rust_upgrade() {
    # Set only by the local migration launcher after checking the host's release-base.
    local DEFAULT_DOWNLOAD_BASE="${XBOARD_RUST_MIGRATION_BASE:-$DEFAULT_DOWNLOAD_BASE}"
    rust_stage_release migration "$@"
}

rust_stage_release() {
    local purpose=$1
    shift
    local version="" package="" action="" name artifact script key
    local XBOARD_RELEASE_MANIFEST="${XBOARD_RELEASE_MANIFEST:-}"
    while (( $# )); do
        case "$1" in
            --version)
                [[ -z "$version" && -n "${2:-}" ]] || rust_fail "Expected one --version VERSION"
                version=$2
                shift 2 ;;
            --rust-package)
                [[ -z "$package" && "${2:-}" == /* ]] || rust_fail "Expected one absolute --rust-package path"
                package=$2
                shift 2 ;;
            --dry-run|--rollback)
                [[ -z "$action" ]] || rust_fail "Choose only one of --dry-run or --rollback"
                action=$1
                shift ;;
            *) rust_fail "Use upgrade --rust [--version VERSION] [--rust-package /path] [--dry-run|--rollback]" ;;
        esac
    done
    version=${version:-$DEFAULT_RUST_VERSION}
    [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9]+([.-][a-zA-Z0-9]+)*)?$ ]] ||
        rust_fail "A specific Rust version is required, for example $DEFAULT_RUST_VERSION"
    check_root
    [[ $(uname -s) == Linux ]] || rust_fail "Linux is required"
    detect_arch
    command -v python3 >/dev/null || rust_fail "Python 3 is required to verify the release archive"
    name="xboard-node-rust-$version-linux-$ARCH"
    artifact="$name.tar.gz"
    if [[ $purpose == migration && -z "$package" && -f "${BASH_SOURCE[0]:-}" ]]; then
        script=$(readlink -f -- "${BASH_SOURCE[0]}")
        if [[ -e "${script%/*}/dist/$artifact" || -L "${script%/*}/dist/$artifact" ]]; then
            package="${script%/*}/dist/$artifact"
            # A standalone installer in /tmp must not pick up another user's
            # archive and matching checksum from a pre-created /tmp/dist.
            python3 -I -S - "$script" "$package" "$XBOARD_RELEASE_MANIFEST" <<'PY'
from pathlib import Path
import sys

script, package = map(Path, sys.argv[1:3])
trusted = {0, script.stat().st_uid}
paths = [package.parent, package]
if not sys.argv[3]:
    paths.append(Path(str(package) + ".sha256"))
for path in paths:
    if path.is_symlink() or not path.exists() or path.stat().st_uid not in trusted or path.stat().st_mode & 0o002:
        sys.exit("Untrusted or incomplete dist package. Supply --rust-package from a trusted location.")
PY
        fi
    fi
    umask 077
    TMP_DIR=$(mktemp -d /var/tmp/xboard-rust.XXXXXXXX)
    if [[ -n "$package" ]]; then
        [[ "${package##*/}" == "$artifact" && -f "$package" && ! -L "$package" ]] ||
            rust_fail "Expected a regular file named $artifact"
        cp -- "$package" "$TMP_DIR/$artifact"
    else
        rust_download "$version" "$artifact"
    fi
    local XBOARD_RELEASE_PUBLIC_KEY="${XBOARD_RELEASE_PUBLIC_KEY:-}"
    local rust_key=/etc/xboard-node-rust/release-public.pem go_key=/etc/xboard-node/release-public.pem
    # A leftover Rust key must never displace the Go installation's pin
    # during the first migration. Rust updates can use a rotated Rust key.
    if [[ -z $XBOARD_RELEASE_PUBLIC_KEY && $purpose == migration &&
          ! -f /etc/xboard-node-rust/config.yml && ( -e $go_key || -L $go_key ) ]]; then
        XBOARD_RELEASE_PUBLIC_KEY=$go_key
    elif [[ -z $XBOARD_RELEASE_PUBLIC_KEY && ( -e $rust_key || -L $rust_key ) ]]; then
        XBOARD_RELEASE_PUBLIC_KEY=$rust_key
    fi
    key=${XBOARD_RELEASE_PUBLIC_KEY:-$go_key}
    if [[ -n "${XBOARD_RELEASE_PUBLIC_KEY:-}" || -e "$key" || -L "$key" ]]; then
        [[ -f "$key" && -r "$key" ]] || rust_fail "Release public key is unavailable"
    fi
    if [[ -z "$XBOARD_RELEASE_MANIFEST" ]]; then
        if [[ -n "$package" ]]; then
            XBOARD_RELEASE_MANIFEST="$package.sha256"
        else
            rust_download "$version" "$artifact.sha256"
            if [[ -f "$key" ]]; then rust_download "$version" "$artifact.sha256.sig"; fi
            XBOARD_RELEASE_MANIFEST="$TMP_DIR/$artifact.sha256"
        fi
    elif [[ "$XBOARD_RELEASE_MANIFEST" != /* ]]; then
        XBOARD_RELEASE_MANIFEST="$PWD/$XBOARD_RELEASE_MANIFEST"
    fi
    [[ -f "$XBOARD_RELEASE_MANIFEST" ]] || rust_fail "Missing release checksum manifest"
    [[ ! -f "$key" || -f "$XBOARD_RELEASE_MANIFEST.sig" ]] || rust_fail "Missing release signature"
    # Always verify even offline archives. Use the same trusted RSA policy as Go.
    verify_release_asset "$artifact" "$TMP_DIR/$artifact" rust
    unpack_rust_release "$name"
    chmod 0755 "$TMP_DIR/$name"/{bin/xbctl,bin/xboard-node,install-linux.sh,migrate-linux.sh}
    if [[ -f "$TMP_DIR/$name/upgrade-linux.sh" ]]; then
        chmod 0755 "$TMP_DIR/$name"/{upgrade-linux.sh,release-tool.sh}
    fi
    if [[ $purpose == update || ( $action != --rollback && -f /etc/xboard-node-rust/config.yml && -x /opt/xboard-node-rust/current/bin/xboard-node ) ]]; then
        [[ -f "$TMP_DIR/$name/upgrade-linux.sh" ]] || rust_fail "Use a release with the Rust updater"
        if [[ $purpose != update ]]; then
            source "$TMP_DIR/$name/upgrade-linux.sh"
            lock_operations
        fi
        apply_staged "$TMP_DIR/$name" "$version" "${action:---apply}"
        return
    fi
    log_step "Verified Rust $version for Linux $ARCH, running migration ${action:---apply}"
    "$TMP_DIR/$name/migrate-linux.sh" "${action:---apply}"
}

main() {
    if [[ "${1:-}" == upgrade && "${2:-}" == --rust ]]; then
        shift 2
        rust_upgrade "$@"
        return
    fi
    parse_args "$@"
    case "$ACTION" in
        help)
            usage
            exit 0
            ;;
        status)
            ensure_systemd
            perform_status
            exit 0
            ;;
    esac

    check_root
    if [[ -e /etc/xboard-node-rust/.go-migration ]]; then
        rust_fail "Go installation retained for rollback. Use upgrade --rust --rollback first."
    fi
    detect_arch
    detect_os
    ensure_systemd
    install_dependencies

    case "$ACTION" in
        install)
            perform_install
            ;;
        upgrade)
            perform_upgrade
            ;;
        uninstall)
            perform_uninstall
            ;;
        *)
            log_error "Unknown action: $ACTION"
            usage
            exit 1
            ;;
    esac
}

main "$@"
