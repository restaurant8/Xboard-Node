#!/usr/bin/env bash
# Use only temporary publisher material and never contact a release server.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
sed -n '/^verify_release_asset() {/,/^}/p' install.sh > "$work/check.sh"
source "$work/check.sh"
log_error() { echo "$*" >&2; }
resolve_download_url() { DOWNLOAD_URL="$work/$1"; }
curl() { cp "$4" "$6"; }
unset XBOARD_RELEASE_MANIFEST XBOARD_RELEASE_PUBLIC_KEY
artifact=xboard-node-linux-amd64
printf validated > "$work/$artifact"
(cd "$work" && sha256sum "$artifact" > SHA256SUMS)
openssl genrsa -out "$work/private.pem" 2048 2>/dev/null
openssl rsa -in "$work/private.pem" -pubout -out "$work/public.pem" 2>/dev/null
openssl dgst -sha256 -sign "$work/private.pem" -out "$work/SHA256SUMS.sig" "$work/SHA256SUMS"
verify() (
    TMP_DIR=$(mktemp -d "$work/test.XXXXXX")
    verify_release_asset "$artifact" "$work/$artifact" remote
)
expect_rejection() {
    if verify > "$work/result" 2>&1; then
        echo "Untrusted artifact was accepted" >&2
        exit 1
    fi
}
if [[ ! -e /etc/xboard-node/release-public.pem ]]; then
    verify
    printf damaged > "$work/$artifact"
    expect_rejection
    printf validated > "$work/$artifact"
    XBOARD_RELEASE_MANIFEST="$work/SHA256SUMS" verify
fi
export XBOARD_RELEASE_PUBLIC_KEY="$work/public.pem"
verify
printf damaged > "$work/$artifact"
expect_rejection
printf validated > "$work/$artifact"
printf changed >> "$work/SHA256SUMS"
expect_rejection
echo 'Installer verification tests passed'
