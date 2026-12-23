# xboard-node

Node backend for [restaurant8/Xboard](https://github.com/restaurant8/Xboard). Supports `sing-box` / `xray-core` dual kernels.

> **Disclaimer**: This project is for educational and learning purposes only.

## Features

- Protocols: V2Ray family, Trojan, Shadowsocks, Hysteria2, TUIC, AnyTLS
- Sync: WebSocket push + REST polling dual channel
- User controls: speed limit, device limit, alive-IP tracking, hot update
- Deploy modes: node mode, machine mode, standalone mode
- Multi-instance: single process binding multiple panels / nodes

## Install / Upgrade

### Docker

```bash
docker run -d --restart=always --network=host \
  -e apiHost=https://panel.com -e apiKey=TOKEN -e nodeID=1 \
  ghcr.io/restaurant8/xboard-node:latest
```

### Docker Compose

```bash
git clone -b compose --depth 1 https://github.com/restaurant8/Xboard-Node.git
cd xboard-node
vim config/config.yml   # set panel.url / token / node_id
docker compose up -d
```

### Installer (Linux systemd)

No signing key setup is needed for standard releases. The installer
checks the downloaded files against the release's SHA256SUMS.

New node:

```bash
# Node mode
curl -fsSL https://raw.githubusercontent.com/restaurant8/Xboard-Node/main/install.sh | \
  sudo bash -s -- --mode node --panel https://panel.example.com --token TOKEN --node-id 1

# Machine mode
curl -fsSL https://raw.githubusercontent.com/restaurant8/Xboard-Node/main/install.sh | \
  sudo bash -s -- --mode machine --panel https://panel.example.com --token TOKEN --machine-id 1
```

Pin a specific release:

```bash
curl -fsSL https://raw.githubusercontent.com/restaurant8/Xboard-Node/main/install.sh | \
  sudo bash -s -- --mode node --panel https://panel.example.com --token TOKEN --node-id 1 --version v1.0.3
```

Existing installation:

```bash
# Recommended: keep config and only replace binaries/service file
sudo xbctl upgrade --version v1.0.3

# Or use the installer upgrade action
curl -fsSL https://raw.githubusercontent.com/restaurant8/Xboard-Node/main/install.sh | \
  sudo bash -s -- upgrade --version v1.0.3
```

The installer backs up the current binary/config/service before upgrading. Do not uninstall or purge an existing node unless you intentionally want to remove its local configuration.

## Uninstall / Purge

Choose the uninstall method that matches how the node was installed.

### Linux systemd installer

Keep local config under `/etc/xboard-node`:

```bash
curl -fsSL https://raw.githubusercontent.com/restaurant8/Xboard-Node/main/install.sh | \
  sudo bash -s -- uninstall --yes
```

Completely remove the systemd service, binaries, `xbctl`, and `/etc/xboard-node`:

```bash
curl -fsSL https://raw.githubusercontent.com/restaurant8/Xboard-Node/main/install.sh | \
  sudo bash -s -- uninstall --purge --yes
```

If you already have `install.sh` locally, this is equivalent:

```bash
sudo bash install.sh uninstall --purge --yes
```

The purge flow stops and disables `xboard-node.service`, removes
`/etc/systemd/system/xboard-node.service`, `/usr/local/bin/xboard-node`,
`/usr/local/bin/xbctl`, `/usr/bin/xbctl`, the `/usr/bin/xb` shortcut and
`/etc/xboard-node`.

Verify removal:

```bash
systemctl status xboard-node --no-pager || true
command -v xboard-node || true
command -v xbctl || true
command -v xb || true
test ! -d /etc/xboard-node && echo "config removed"
```

### Docker

Find the container created from the image, then remove it:

```bash
docker ps -a --filter ancestor=ghcr.io/restaurant8/xboard-node:latest
docker rm -f <container_id_or_name>
docker image rm ghcr.io/restaurant8/xboard-node:latest
```

### Docker Compose

From the compose project directory:

```bash
docker compose down --volumes --remove-orphans
docker image rm ghcr.io/restaurant8/xboard-node:latest
```

### Verify Installed Version

```bash
xboard-node -v
xbctl version
systemctl status xboard-node
journalctl -u xboard-node -n 80 --no-pager
journalctl -u xboard-node -n 80 --no-pager | grep "report pushed"
```

## xbctl

Run `xb` or `xbctl` in a terminal to open the Chinese management menu.
Use `sudo xb` to change settings or manage the service. Press Ctrl+C while
following logs to return to the menu. During binding, a blank token reuses
an existing credential only when the panel URL and mode match and there is
a single matching token. Uninstall requires typing `yes`.

Menu option 10 applies the selected network profile immediately on supported
hosts. The 1H1G preset also sets `gomemlimit: 450MiB` and `gogc: 75`.
Switching to high bandwidth clears memory limits of 450 MiB or less. Disabling
tuning removes the managed sysctl file and leaves live kernel values in place
until reboot.

The system service writes a local summary to `/run/xboard-node-status.json`
for read-only access by other users. It includes the version, panel origins,
instance identifiers, node or machine IDs and health ports. Configuration and
credentials stay in the private installation directory.

Use `xbctl menu` to launch the menu explicitly or `xbctl help` for command
help. With redirected input or output, invoking `xbctl` without arguments
continues to print English help.

```bash
xbctl list                          # list all instances
xbctl status                        # running status
xbctl upgrade                        # upgrade to latest GitHub Release
xbctl upgrade --version v1.0.3       # upgrade installed node to a specific release
xbctl bind add-node --panel-url URL --token TOKEN --node-id 1
xbctl bind add-machine --panel-url URL --token TOKEN --machine-id 1
xbctl bind remove-node --panel URL --node-id 1
xbctl service restart
```

## Build and Release

### Local Build

Use Docker if the local machine does not have the required Go toolchain.

```powershell
cd D:\Xboard-Node
docker run --rm -v D:\Xboard-Node:/work -w /work golang:1.26 make build-all VERSION=v1.0.3
```

Expected output files:

```text
D:\Xboard-Node\xboard-node-linux-amd64
D:\Xboard-Node\xboard-node-linux-arm64
D:\Xboard-Node\xbctl-linux-amd64
D:\Xboard-Node\xbctl-linux-arm64
```

Verify the Linux amd64 binaries:

```powershell
docker run --rm -v D:\Xboard-Node:/work -w /work debian:stable-slim ./xboard-node-linux-amd64 -v
docker run --rm -v D:\Xboard-Node:/work -w /work debian:stable-slim ./xbctl-linux-amd64 version
```

Generate SHA256 checksums:

```powershell
cd D:\Xboard-Node
$files = @('xboard-node-linux-amd64','xboard-node-linux-arm64','xbctl-linux-amd64','xbctl-linux-arm64')
$lines = foreach ($f in $files) { $h = (Get-FileHash -Algorithm SHA256 $f).Hash.ToLower(); "$h  $f" }
Set-Content -Path SHA256SUMS -Value $lines -Encoding ascii
Get-Content SHA256SUMS
```

### Manual GitHub Release Upload

Create or open the target release, for example `v1.0.3`, and upload these
files as release assets. Do not rename them and do not compress them:

```text
xboard-node-linux-amd64
xboard-node-linux-arm64
xbctl-linux-amd64
xbctl-linux-arm64
SHA256SUMS
```

The installer and `xbctl upgrade` download from URLs like:

```text
https://github.com/restaurant8/Xboard-Node/releases/latest/download/xboard-node-linux-amd64
```

### Automatic GitHub Actions Release

The workflow publishes a release when a version tag is pushed:

```powershell
cd D:\Xboard-Node
git tag -a v1.0.4 -m "v1.0.4"
git push origin v1.0.4
```

Stable version tags and automatic patch releases on the main branches publish
Docker images after the binary release succeeds. Pull requests run checks only.
The development branch publishes a nightly prerelease.

### Release verification and migration

The installer, CLI and node updater require a matching `SHA256SUMS` manifest
before executing a downloaded program. The workflow generates the manifest from
the four release assets. Checksums alone detect corruption, but cannot establish
who published the files.

Standard releases and the panel's one-click upgrades work without a
signing key. Operators who want signature verification can set the
`NODE_RELEASE_SIGNING_KEY` Actions secret to an RSA private key (PEM,
at least 2048 bits). The workflow then publishes `SHA256SUMS.sig`
alongside the manifest. Distribute the matching PEM public key through
an independent channel. Setting `XBOARD_RELEASE_PUBLIC_KEY` or installing
`/etc/xboard-node/release-public.pem` opts into strict signature checks.
A configured key requires a matching signature for every update.

For older builds without checksums, set `XBOARD_RELEASE_MANIFEST` to
an independently verified local manifest. With a public key configured,
also supply the sibling `.sig` file. Use only trusted local binaries.

## Node health and billing recovery

On the configured health port, `/healthz` reports process liveness and
`/readyz` returns HTTP 503 until all configured services and discovered
machine children are ready. A confirmed empty user set can be ready with the
kernel idle. Nodes advertise `users_pull=1` on WebSocket connections so
large lists can be fetched over HTTP without a conditional request.

Keep `kernel.config_dir` writable and persistent. Unacknowledged billing
packets in `.pending-traffic` contain the original report ID, Unix timestamp
in seconds and per-user byte totals. The node retries these packets with a
fresh device snapshot. Confirmed files are removed. Older packets are retained
with an `.expired` suffix after seven days for manual review. Reconcile them
against panel records before making any adjustments. Monitor storage errors
and restrict access to the directory. Pending traffic since the previous
report is sampled again during graceful shutdown. An abrupt process kill
can still lose bytes that have not yet been recorded.

## Traffic Diagnostics

The node reads these settings from the panel handshake:

- `traffic_stats_mode`: `off`, `privacy`, or `diagnostic`.
- `traffic_stats_interval`: aggregation interval in minutes.

When diagnostic mode is enabled, the sing-box kernel records per-user
destination details and sends them in `traffic_stats` with the normal traffic
report. The node refreshes active diagnostic settings every five minutes and
stops diagnostic collection after ten minutes without confirmation. When the
mode becomes privacy or off, queued diagnostic details are discarded while
billing totals remain available for retries. Legacy nodes that do not send `traffic_stats` remain compatible.

## Configuration

Legacy single-panel config is fully compatible. Appending bindings auto-migrates to `instances` format. See `config.yml.example`.

### Kernel Network Tuning (automatic)

At startup on a Linux host running as root outside containers, the node
configures TCP Fast Open, socket buffers, and BBR with fq when available.
It sets the listen and SYN backlogs to 8192, FIN timeout to 15 seconds and
TCP TIME_WAIT reuse to 1 where the corresponding kernel settings exist.
It writes `/etc/sysctl.d/99-xboard-node.conf` and applies the settings live.

The default `auto` profile uses 4 MiB socket buffer ceilings when
`/proc/meminfo` reports up to 1.5 GiB of RAM. Larger hosts and hosts with
unknown memory use 16 MiB. Set `sysctl_profile` to `lowmem` or `highbw`
to force 4 MiB or 16 MiB respectively. These settings affect the entire
host. In a multi-instance file, the first instance's effective runtime
settings apply to the process.

```yaml
runtime:
  sysctl_tune: true  # set to false to skip tuning at startup
  sysctl_profile: auto
```

Deleting `/etc/sysctl.d/99-xboard-node.conf` (or `xbctl uninstall`) reverts the
tuning at the next reboot.

## Extensions

- Custom routes: [docs-custom-routes.md](docs-custom-routes.md)
- Custom outbounds: [docs-custom-outbounds.md](docs-custom-outbounds.md)
- DNS providers (ACME DNS-01): [docs-dns-providers.md](docs-dns-providers.md)

## License

MPL-2.0.

## Device/connection snapshot ordering & compatibility

Upgrade the panel (including its WS worker) before upgrading nodes. New nodes
register a boot session during the authenticated handshake and send complete
HTTP/WS device and connection samples with the same `snapshot_version` string.
Boot generations survive clock rollback; sampling versions prevent a delayed
HTTP report from restoring connections after a newer WS drain. Connection-count
changes also trigger WS reports. Traffic accounting retains its separate report
ID and retry behavior.

### Minimum panel compatibility for WebSocket `report.devices`

- **Single-node WS wrapped payload**: When WebSocket is enabled, single-node
  `report.devices` messages carrying `user_conns` or a non-empty
  `snapshot_version` are encoded in the wrapped object format
  (`{"devices": {...}, "user_conns": {...}, "snapshot_version": "..."}`) rather
  than the legacy flat `{user_id: [ips]}` map. Any deployment with WebSocket
  enabled **must** run a panel (and WS worker) version that supports wrapped
  `report.devices` payloads (`devices`, `user_conns`, and `snapshot_version`).
- **Legacy panels**: Panels without boot-generation support remain usable over
  REST-only reporting (or with WS disabled). Old nodes remain accepted by the
  new panel until their instance starts sending versioned samples; full ordering
  requires both upgrades. Downgrading a node after that point requires clearing
  only that instance's panel snapshot watermark after stopping the newer
  process. See the panel's `docs/node-snapshot-ordering.md` for metadata and
  rollout notes. No database migration is required.

### `device_limit=1` behavior on Xray (strict reject-new mode)

Xray's `LimitDispatcher` enforces `device_limit` strictly across both TCP and
UDP sessions without proactively evicting existing active sessions. When all
device slots for a user are occupied, connections from any new source IP are
rejected until at least one existing source IP drains all of its active
sessions.

- **Mobile network switching (Wi-Fi ↔ 4G/5G) and dual-stack (IPv4 + IPv6)**:
  With `device_limit=1`, switching networks (changing egress IP while previous
  sockets remain half-open) or opening simultaneous IPv4 and IPv6 sessions from
  the same device will trigger rejections until the old IP's sessions close or
  reach Xray's idle timeout (`connIdle`, default `300s` in xray-core).
- **Recommended configuration**: Prefer `device_limit >= 2` for mobile or
  dual-stack users so a single device can roam across networks or use IPv4/IPv6
  concurrently. If `device_limit=1` is required, consider lowering Xray's
  `policy.levels.0.connIdle` via `kernel.custom_config` and tuning client
  keepalive / idle teardown so stale half-open sessions release their slot
  promptly.
