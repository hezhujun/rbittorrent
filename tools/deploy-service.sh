#!/usr/bin/env bash
# Install the Rust API/DHT daemon on a Linux systemd host. Build as your normal user first.
set -euo pipefail

project_directory=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
binary="$project_directory/target/release/rbittorrent-service"
data_directory=/var/lib/rbittorrent
http_port=3000
dht_port=6881
start_service=true
dry_run=false
service_user=rbittorrent
install_directory=/opt/rbittorrent
unit_path=/etc/systemd/system/rbittorrent.service
binary_stage=
unit_stage=

usage() {
  cat <<'USAGE'
Usage: sudo bash tools/deploy-service.sh [options]
  --binary PATH        Linux release binary (default: target/release/rbittorrent-service)
  --data-dir PATH      Persistent download directory (default: /var/lib/rbittorrent)
  --http-port PORT     Loopback HTTP port, 1024..65535 (default: 3000)
  --dht-port PORT      Public DHT UDP port, 1024..65535 (default: 6881)
  --no-start           Install and reload units, without enabling/restarting the service
  --dry-run            Print the unit only; no root or Linux required, no files changed
  --help               Show this help

Build on the target Linux architecture first:
  cargo build --release --locked --bin rbittorrent-service

The installer creates a non-login rbittorrent account. Existing data must already
be owned by that account. It never deletes data or recursively changes ownership.
USAGE
}
fail() { printf 'deploy-service: %s\n' "$*" >&2; exit 1; }
need_value() { [[ $# -ge 2 && -n "$2" ]] || fail "$1 requires a value"; }
port_value() {
  [[ "$1" =~ ^[0-9]{1,5}$ ]] || fail 'ports must be decimal integers between 1024 and 65535'
  local port=$((10#$1))
  ((port >= 1024 && port <= 65535)) || fail 'ports must be between 1024 and 65535'
  printf '%s' "$port"
}
while (($#)); do
  case "$1" in
    --binary) need_value "$@"; binary=$2; shift 2 ;;
    --data-dir) need_value "$@"; data_directory=$2; shift 2 ;;
    --http-port) need_value "$@"; http_port=$(port_value "$2"); shift 2 ;;
    --dht-port) need_value "$@"; dht_port=$(port_value "$2"); shift 2 ;;
    --no-start) start_service=false; shift ;;
    --dry-run) dry_run=true; shift ;;
    --help|-h) usage; exit 0 ;;
    *) fail "unknown option: $1 (see --help)" ;;
  esac
done

# Keep generated systemd paths literal: no specifiers, variable expansion or line injection.
[[ "$data_directory" =~ ^/[a-zA-Z0-9_./-]+$ ]] || fail '--data-dir must be an absolute path using letters, digits, slash, dot, underscore or hyphen'
case "/${data_directory#/}/" in
  *'/../'*|*'/./'*|*'//'*) fail '--data-dir must be normalized (no dot components or repeated slashes)' ;;
esac
case "$data_directory" in
  /tmp|/tmp/*|/var/tmp|/var/tmp/*|/run|/run/*) fail '--data-dir must be persistent and outside private temporary directories' ;;
  /opt/rbittorrent|/opt/rbittorrent/*|/etc|/etc/*|/usr|/usr/*) fail '--data-dir must be separate from application and system files' ;;
esac

render_unit() {
  cat <<UNIT
[Unit]
Description=rbittorrent API and DHT discovery service
Wants=network-online.target
After=network-online.target
StartLimitIntervalSec=60
StartLimitBurst=3

[Service]
Type=simple
User=$service_user
Group=$service_user
WorkingDirectory=$data_directory
Environment=RUST_LOG=rbittorrent=debug,rbittorrent_service=debug
ExecStart=$install_directory/rbittorrent-service --listen 127.0.0.1:$http_port --download-directory $data_directory --dht-listen 0.0.0.0:$dht_port
Restart=on-failure
RestartSec=5
# The current service handles Ctrl-C/SIGINT for checkpoint + graceful DHT shutdown.
KillSignal=SIGINT
TimeoutStopSec=90
KillMode=control-group
UMask=0077
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=read-only
ReadWritePaths=$data_directory
RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6
StandardOutput=journal
StandardError=journal
SyslogIdentifier=rbittorrent

[Install]
WantedBy=multi-user.target
UNIT
}

if "$dry_run"; then render_unit; exit 0; fi
[[ "$(uname -s)" == Linux ]] || fail 'installation requires Linux; use --dry-run to preview elsewhere'
[[ $EUID -eq 0 ]] || fail 'run the installer with sudo after building the binary as your normal user'
[[ -d /run/systemd/system ]] || fail 'systemd must be running on this host'
for command in install mv mktemp getent useradd groupadd id stat head systemctl systemd-analyze; do
  command -v "$command" >/dev/null || fail "required command is missing: $command"
done
if "$start_service"; then command -v curl >/dev/null || fail 'curl is required for the health check'; fi
[[ -f "$binary" && -x "$binary" ]] || fail "binary not found/executable: $binary; run cargo build --release --locked --bin rbittorrent-service first"
[[ "$(head -c 4 -- "$binary")" == $'\177ELF' ]] || fail 'binary must be a Linux ELF executable built for the target host'
[[ ! -L "$install_directory" && ! -L "$install_directory/rbittorrent-service" && ! -L "$unit_path" ]] || fail 'refusing to replace symlinked application paths'
[[ ! -L "$data_directory" ]] || fail 'download directory must not be a symlink'

if ! getent group "$service_user" >/dev/null; then groupadd --system "$service_user"; fi
if ! id "$service_user" >/dev/null 2>&1; then
  nologin=$(command -v nologin || true)
  [[ -n "$nologin" ]] || fail 'nologin is required to create the service account'
  useradd --system --gid "$service_user" --home-dir "$data_directory" --no-create-home --shell "$nologin" "$service_user"
fi
service_uid=$(id -u "$service_user")
[[ "$service_uid" != 0 ]] || fail 'refusing to run the service as UID 0'
if [[ -e "$data_directory" ]]; then
  [[ -d "$data_directory" ]] || fail 'download path exists and is not a directory'
  [[ "$(stat -c %u -- "$data_directory")" == "$service_uid" ]] || fail "existing data directory must be owned by $service_user; review ownership before retrying"
else
  install -d -m 0700 -o "$service_user" -g "$service_user" -- "$data_directory"
fi
install -d -m 0755 -o root -g root -- "$install_directory"

cleanup() {
  [[ -z "$binary_stage" ]] || rm -f -- "$binary_stage"
  [[ -z "$unit_stage" ]] || rm -rf -- "$unit_stage"
}
trap cleanup EXIT
binary_stage=$(mktemp "$install_directory/.rbittorrent-service.XXXXXX")
install -m 0755 -o root -g root -- "$binary" "$binary_stage"
# rename replaces the executable atomically; existing processes keep their running image.
mv -f -- "$binary_stage" "$install_directory/rbittorrent-service"
binary_stage=
unit_stage=$(mktemp -d /etc/systemd/system/rbittorrent-deploy.XXXXXX)
render_unit > "$unit_stage/rbittorrent.service"
chmod 0644 "$unit_stage/rbittorrent.service"
systemd-analyze verify "$unit_stage/rbittorrent.service"
mv -f -- "$unit_stage/rbittorrent.service" "$unit_path"
systemctl daemon-reload

if ! "$start_service"; then
  printf 'Installed unit and binary. Existing service state unchanged. Start with: sudo systemctl enable --now rbittorrent.service\n'
  exit 0
fi
systemctl enable rbittorrent.service
systemctl restart rbittorrent.service
# Check both the unit and its HTTP endpoint; never treat an unrelated healthy URL alone as success.
for ((attempt=0; attempt<30; attempt++)); do
  if systemctl is-active --quiet rbittorrent.service &&
     curl --noproxy '*' --fail --silent --max-time 2 "http://127.0.0.1:$http_port/api/v1/health" >/dev/null; then
    sleep 1
    if systemctl is-active --quiet rbittorrent.service; then
      printf 'Deployed rbittorrent.service: HTTP 127.0.0.1:%s; DHT UDP %s; data %s\n' "$http_port" "$dht_port" "$data_directory"
      exit 0
    fi
  fi
  sleep 1
done
fail 'service did not become healthy; inspect sudo journalctl -u rbittorrent.service -n 100 --no-pager (data preserved)'
