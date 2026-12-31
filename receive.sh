#!/usr/bin/env bash
# This branch receives public build products. Never merge an incoming commit.
set -euo pipefail
[[ $GITHUB_REF_NAME =~ ^incoming/([a-zA-Z0-9._-]+)/[0-9]+-[0-9]+$ ]]
version=${BASH_REMATCH[1]}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/assets"
git config user.name 'github-actions[bot]'
git config user.email '41898282+github-actions[bot]@users.noreply.github.com'
read_file() {
  local file=$1
  test -d "payload/$file"
  cat "payload/$file"/[0-9][0-9][0-9][0-9] > "$work/assets/$file"
  test -s "$work/assets/$file"
}
read_file install.sh
cp "$work/assets/install.sh" "$work/installer"
bash -n "$work/installer"
branch=main
options=(--latest)
if [[ $version =~ ^rust-v([0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9.-]+)?)$ ]]; then
  base=xboard-node-rust-${BASH_REMATCH[1]}
  branch=rust-rewrite
  options=(--prerelease --latest=false)
  for file in "$base"-{linux-amd64,linux-arm64,upgrade-linux}.tar.gz; do
    read_file "$file"
    read_file "$file.sha256"
    if [[ -d payload/$file.sha256.sig ]]; then read_file "$file.sha256.sig"; fi
    (cd "$work/assets" && sha256sum "$file" | cmp - "$file.sha256")
  done
else
  [[ $version == verify || $version == nightly || $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9.-]+)?$ ]]
  rm "$work/assets/install.sh"
  if [[ $version == nightly ]]; then branch=dev; fi
  if [[ $version == *-* || $version == nightly ]]; then options=(--prerelease --latest=false); fi
  read_file SHA256SUMS
  if [[ -d payload/SHA256SUMS.sig ]]; then read_file SHA256SUMS.sig; fi
  for file in {xboard-node,xbctl}-linux-{amd64,arm64}; do
    read_file "$file"
    (cd "$work/assets" && sha256sum "$file" | grep -Fx -f - SHA256SUMS)
  done
  test "$(wc -l < "$work/assets/SHA256SUMS")" -eq 4
fi
check_release() {
  gh api "repos/$GITHUB_REPOSITORY/releases/tags/$1" --jq '.assets[] | [.name, .digest] | @tsv' | sort > "$work/uploaded"
  (cd "$work/assets" && sha256sum * | awk '{print $2 "\tsha256:" $1}' | sort) > "$work/expected"
  diff -u "$work/expected" "$work/uploaded"
}
git fetch --no-tags origin "refs/heads/$branch"
git switch --detach FETCH_HEAD
if [[ $version == verify ]]; then
  # A round-trip test with existing, unmodified packages, no new release or tag.
  cmp install.sh "$work/installer"
  stable=$(gh api "repos/$GITHUB_REPOSITORY/releases/latest" --jq .tag_name)
  check_release "$stable"
else
  install -m 0755 "$work/installer" install.sh
  git add -- install.sh
  git commit --allow-empty -m "Publish $version"
  existing=$(git ls-remote --refs origin "refs/tags/$version" | cut -f1)
  if [[ $version == nightly && -n $existing ]]; then
    gh release upload nightly "$work/assets/"* --clobber
    check_release nightly
    git push --atomic --force-with-lease="refs/tags/nightly:$existing" origin HEAD:refs/tags/nightly HEAD:refs/heads/dev
  else
    if [[ -z $existing ]]; then
      git push origin "HEAD:refs/tags/$version"
    else
      # Resume a failed publication without replacing an immutable tag.
      git fetch --no-tags origin "refs/tags/$version"
      cmp install.sh <(git show FETCH_HEAD:install.sh)
      git switch --detach FETCH_HEAD
    fi
    if ! gh release view "$version" >/dev/null 2>&1; then
      gh release create "$version" --verify-tag "${options[@]}" --title "$version" --notes "$version" "$work/assets/"*
    fi
    check_release "$version"
    if [[ $branch == rust-rewrite || $version != *-* ]]; then
      git push origin "HEAD:refs/heads/$branch"
    fi
  fi
fi
# The producer waits for this acknowledgement.
git push origin --delete "$GITHUB_REF_NAME"
