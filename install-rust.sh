#!/usr/bin/env bash
# Xboard Node Rust — fresh install on Linux with systemd.
# For existing active deployments use the separate upgrade/migration tool.
set +x
set -euo pipefail
umask 077
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
version=0.1.1
old=/etc/xboard-node
etc=/etc/xboard-node-rust
unit=xboard-node-rust.service
cli=/opt/xboard-node-rust/current/bin/xbctl
stage=
purge_identity=

die() { printf '%s\n' "$*" >&2; exit 1; }
cleanup() { if [[ -n $stage ]]; then rm -rf -- "$stage"; fi; }
trap cleanup EXIT

fetch_package() {
    local arch digest name url
    [[ $(uname -s) == Linux ]] || die '仅支持 Linux。'
    case "$(uname -m)" in
        x86_64|amd64) arch=amd64; digest=38d588c02025d9937a615785b30dd2187b07738821f9e80da61cc22f33f689e8 ;;
        aarch64|arm64) arch=arm64; digest=5d8a121188fc4737fd203883306c73149839c5e529fa74c2e8e3a86d88b40ad7 ;;
        *) die '仅支持 Linux amd64 和 arm64。' ;;
    esac
    name=xboard-node-rust-$version-linux-$arch
    url=https://github.com/restaurant8/Xboard-Node/releases/download/rust-v$version/$name.tar.gz
    stage=$(mktemp -d /var/tmp/xb-rust.XXXXXXXX)
    cd "$stage"
    echo "正在下载 Rust $version ($arch)，已包含自动签发和续签组件"
    curl -q --proto '=https' --proto-redir '=https' -fsSL --retry 3 --connect-timeout 15 --max-time 1200 --speed-time 60 --speed-limit 1 -o "$name.tar.gz" "$url"
    printf '%s  %s\n' "$digest" "$name.tar.gz" | sha256sum -c -
    tar xzf "$name.tar.gz"
    cd "$name"
    sha256sum -c SHA256SUMS >/dev/null
    [[ $(bin/xboard-node -v) == "xboard-node $version (Rust)" && $(bin/xbctl version) == "xbctl $version (Rust)" ]] ||
        die '程序无法运行，请核对系统架构和 /var/tmp 执行权限。'
    echo '安装包校验通过。'
}

check_go() {
    local load state
    load=$(systemctl show xboard-node.service -p LoadState --value 2>/dev/null || true)
    state=$(systemctl show xboard-node.service -p ActiveState --value 2>/dev/null || true)
    [[ $load == not-found && ( $state == inactive || $state == failed ) && ! -e /usr/local/bin/xboard-node ]] ||
        die '已有 Go 安装或无法确认状态。请先核对 xbctl list，并使用迁移流程。'
    [[ ! -L $old && ( ! -e $old || -d $old ) ]] || die '旧配置路径异常。'
    if ! awk '$5 == "/etc/xboard-node" || index($5,"/etc/xboard-node/")==1 {exit 1}' /proc/self/mountinfo; then
        die '旧目录包含挂载点，已停止。'
    fi
}

check_host() {
    local cmd path sockets
    (( EUID == 0 )) || die '请使用 root 登录或用 sudo 执行。'
    [[ -d /run/systemd/system ]] || die '需要运行中的 systemd。'
    for cmd in systemctl systemd-run getent groupadd useradd cmp flock tar sha256sum find awk stat curl; do
        command -v "$cmd" >/dev/null || die "缺少 $cmd"
    done
    exec 8>/run/xboard-node-rust-fresh.lock
    flock -n 8 || die '已有安装任务。'
    exec 9>/run/xboard-node-rust-migration.lock
    flock -n 9 || die '已有管理或迁移任务。'
    for path in "$etc" /opt/xboard-node-rust /var/lib/xboard-node-rust /etc/systemd/system/xboard-node-rust.service.d; do
        [[ ! -L $path ]] || die "拒绝操作软链接 $path"
    done
    for path in "$etc/.go-migration" "$etc/.go-state-dirs" /usr/local/bin/.xbctl-xboard-go \
        /etc/systemd/system/xboard-node.service.d/90-xboard-rust-migration.conf; do
        [[ ! -e $path && ! -L $path ]] || die '检测到迁移记录，请先处理原迁移。'
    done
    for path in "$old/release-public.pem" "$etc/release-public.pem"; do
        [[ ! -e $path && ! -L $path ]] || die '主机已固定发布公钥，请使用相应签名包。'
    done
    check_go
    for path in "$etc/config.yml" "$etc/credentials.env" /usr/local/bin/xbctl-rust; do
        if [[ $path == /usr/local/bin/xbctl-rust && -L $path && $(readlink "$path") == "$cli" ]]; then continue; fi
        [[ ! -e $path && ! -L $path ]] || die "发现 $path，已有 Rust 配置请用 xbctl-rust list 核对。"
    done
    if systemctl is-active --quiet "$unit"; then die 'Rust 服务已运行。'; fi
    if [[ -d /var/lib/xboard-node-rust ]]; then
        local data
        data=$(find /var/lib/xboard-node-rust ! -type d -print -quit)
        [[ -z $data ]] || die '已有 Rust 数据，请先核对。'
    fi
    sockets=(/proc/net/tcp)
    if [[ -e /proc/net/tcp6 ]]; then sockets+=(/proc/net/tcp6); fi
    if ! awk '$2 ~ /:FFFA$/ && $4=="0A" {exit 1}' "${sockets[@]}"; then
        die '端口 65530 已被使用，未更改原配置。'
    fi
}

remove_old_go() {
    local backup link profile
    [[ -n $purge_identity ]] || return 0
    check_go
    [[ $(stat -c '%d:%i' "$old") == "$purge_identity" ]] || die '旧目录已变化，取消清理。'
    cd "$old"
    find . ! -type d \( -name .pending-traffic -o -path '*/.pending-traffic/*' \) -print0 > "$stage/billing-files"
    if [[ -s $stage/billing-files ]]; then
        backup=$(mktemp -d /root/xb-pending.XXXXXXXX)
        tar --null --no-recursion -czf "$backup/traffic.tar.gz" -T "$stage/billing-files"
        tar -tzf "$backup/traffic.tar.gz" >/dev/null
        echo "未上报流量已归档至 $backup/traffic.tar.gz，请核账，勿重复计费。"
    fi
    cd "$stage"
    rm -rf --one-file-system -- /etc/xboard-node
    profile=/etc/sysctl.d/99-xboard-node.conf
    if [[ -f $profile && ! -L $profile ]] && grep -q '^# Managed by xboard-node (systune)' "$profile"; then
        rm -f -- "$profile"
    fi
    link=/etc/systemd/system/multi-user.target.wants/xboard-node.service
    if [[ -L $link && $(readlink "$link") == /etc/systemd/system/xboard-node.service ]]; then rm -f -- "$link"; fi
    for link in /usr/bin/xbctl /usr/bin/xb; do
        if [[ -L $link && $(readlink "$link") == /usr/local/bin/xbctl && ! -e $link ]]; then rm -f -- "$link"; fi
    done
    rm -f -- /run/xboard-node-status.json
    systemctl daemon-reload
    systemctl reset-failed xboard-node.service 2>/dev/null || true
    echo 'Go 残留已清理。面板节点记录保留。'
}

main() {
    local mode=node id='' panel='' reply ready=0 i via_stdin=0 credential=''
    while (( $# )); do
        case "$1" in
            --check) [[ $# == 1 && -z $panel && -z $id && $via_stdin == 0 ]] || die '请单独使用 --check。'; fetch_package; return ;;
            --token-stdin) via_stdin=1; shift ;;
            --panel|--panel-url) panel=${2:?请提供面板通讯地址}; shift 2 ;;
            --node-id|--machine-id)
                [[ -z $id ]] || die '只能指定一个节点或机器。'
                if [[ $1 == --machine-id ]]; then mode=machine; fi
                id=${2:?请提供 ID}; shift 2 ;;
            --help|-h) echo 'bash install-rust.sh [--check | [--panel https://域名] [--node-id ID | --machine-id ID] [--token-stdin]]'; return ;;
            *) die '参数错误，请使用 --help。令牌应在终端提示时输入。' ;;
        esac
    done
    if (( via_stdin )); then
        [[ -n $panel && -n $id ]] || die '--token-stdin 需要同时提供通讯地址和节点或机器 ID。'
        IFS= read -r credential || [[ -n $credential ]] || die '没有读取到通讯令牌。'
        [[ -n $credential && $credential != *"'"* && $credential != *\\* && ! $credential =~ [[:cntrl:]] ]] ||
            die '通讯令牌为空或包含不支持的字符。'
    fi
    check_host
    if [[ -z $panel ]]; then read -r -p '面板通讯地址（https://域名，可带端口） ' panel </dev/tty; fi
    panel=${panel%/}
    [[ $panel =~ ^https://([a-zA-Z0-9.-]+|\[[a-fA-F0-9:]+\])(:[0-9]{1,5})?$ ]] ||
        die '请使用完整 HTTPS 地址，不带路径或凭据。'
    if [[ -z $id ]]; then read -r -p '节点 ID ' id </dev/tty; fi
    [[ $id =~ ^[1-9][0-9]*$ ]] || die 'ID 应为正整数。'
    printf '将全新安装 Rust %s，绑定 %s #%s 到 %s。\n' "$version" "$mode" "$id" "$panel"
    fetch_package
    if [[ -d $old ]]; then
        echo '发现旧 Go 配置目录 /etc/xboard-node。'
        echo '  1) 清理旧目录，等 Rust 就绪后再删除'
        echo '  2) 保留旧目录，继续安装 Rust'
        echo '选 1 将永久删除旧绑定、凭据、备份和证书。请先保存所需证书。'
        echo '清理前会将待上报流量另存至 /root 供核账。'
        # Only a terminal can confirm deletion. Never interpret the token as a response.
        IFS= read -r -p '请选择 1 或 2，直接回车或其他输入取消安装：' reply </dev/tty ||
            die '需要在交互终端确认旧配置的处理方式。'
        case "$reply" in
            1) purge_identity=$(stat -c '%d:%i' "$old") ;;
            2) ;;
            *) die '已取消，旧文件保持原样。' ;;
        esac
    fi
    ./install-linux.sh </dev/null
    # xbctl owns the migration lock during validation and activation.
    local -a bind=("$cli" bind "add-$mode" --panel-url "$panel" "--$mode-id" "$id" --token-stdin)
    flock -u 9
    if (( via_stdin )); then
        printf '%s\n' "$credential" | "${bind[@]}" || die '绑定未完成，请核对地址、授权、协议和证书。'
        unset credential
    else
        echo '请输入对应的节点或机器令牌后按回车（不回显）。'
        "${bind[@]}" </dev/tty || die '绑定未完成，请核对地址、授权、协议和证书。'
    fi
    flock -n 9 || die '其他管理操作正在进行，保留原 Go 目录。'
    for i in {1..360}; do
        if systemctl is-active --quiet "$unit" && curl -q --noproxy '*' --max-time 2 -fsS http://127.0.0.1:65530/readyz >/dev/null 2>&1; then
            ready=1
            break
        fi
        sleep 1
    done
    (( ready )) || die 'Rust 未就绪，未清理 Go。请检查 journalctl -u xboard-node-rust -n 50 --no-pager'
    "$cli" health
    "$cli" list
    systemctl enable "$unit"
    systemctl is-active "$unit"
    remove_old_go
    echo 'Rust 已就绪并启用开机启动。查看绑定 xbctl-rust list，查看日志 xbctl-rust logs。'
    echo '流量限制默认关闭。可在面板「后端管理」中选择本机，设置暂停、月额度和重置日期。'
}

main "$@"
