"""Advance the version and package pins of the stable installer as one commit."""
import json
from pathlib import Path
import re
import sys
import urllib.request

VERSION = r"(?:0|[1-9][0-9]{0,8})(?:\.(?:0|[1-9][0-9]{0,8})){2}"
DIGEST = r"[a-f0-9]{64}"
ARCHES = ("amd64", "arm64")
BASE = "https://github.com/restaurant8/Xboard-Node/releases/download"


def semver(value):
    return tuple(map(int, value.split(".")))


def candidate(release):
    match = re.fullmatch("rust-v(" + VERSION + ")", release.get("tag_name", ""))
    if not match or release.get("draft") is not False or release.get("prerelease") is not False:
        return None
    if not release.get("published_at"):
        return None
    version = match[1]
    assets = {a["name"]: a for a in release["assets"] if a["state"] == "uploaded" and a["size"] > 0}
    pins = {}
    for arch in ARCHES:
        name = f"xboard-node-rust-{version}-linux-{arch}.tar.gz"
        if name not in assets or name + ".sha256" not in assets:
            return None
        digest = re.fullmatch("sha256:(" + DIGEST + ")", assets[name].get("digest") or "")
        if not digest:
            return None
        pins[arch] = (name, digest[1])
    return version, pins


def checksum(version, name):
    # Only use a fixed HTTPS origin and names constructed from strict numeric
    # versions. Never execute or copy code from the tagged tree.
    with urllib.request.urlopen(f"{BASE}/rust-v{version}/{name}.sha256", timeout=30) as response:
        line = response.read(1025).decode("ascii").strip()
    match = re.fullmatch(r"(" + DIGEST + r") [ *]" + re.escape(name), line)
    if not match:
        raise ValueError(f"invalid checksum file for {name}")
    return match[1]


def render(current, releases, read=checksum):
    choices = [item for release in releases if (item := candidate(release))]
    if not choices:
        raise ValueError("no complete stable Rust release")
    version, pins = max(choices, key=lambda item: semver(item[0]))
    match = re.search(r"(?m)^version=(" + VERSION + r")$", current)
    if not match or semver(version) < semver(match[1]):
        raise ValueError("refusing an unrecognized installer or a downgrade")
    updated = current[:match.start(1)] + version + current[match.end(1):]
    for arch, (name, digest) in pins.items():
        if read(version, name) != digest:
            raise ValueError(f"checksum disagrees with the GitHub asset digest for {arch}")
        updated, n = re.subn(f"arch={arch}; digest={DIGEST}(?= ;;)", f"arch={arch}; digest={digest}", updated)
        if n != 1:
            raise ValueError(f"missing or repeated package pin for {arch}")
    if version == match[1] and updated != current:
        raise ValueError("refusing to replace the checksum of an existing version")
    return updated


if __name__ == "__main__":
    installer = Path("install-rust.sh")
    releases = [r for page in json.load(sys.stdin) for r in page]
    installer.write_text(render(installer.read_text(), releases))
