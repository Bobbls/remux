#!/usr/bin/env bash
set -Eeuo pipefail

readonly SOURCE="/home/s/remux-server-wip"
readonly RELEASE_ROOT="/opt/slskd/releases"
readonly CURRENT="/opt/slskd/current"
readonly PREVIOUS="/opt/slskd/previous"
readonly LOCK="/run/lock/slskd-canonical-deploy.lock"

die() { printf 'slskd deploy: %s\n' "$*" >&2; exit 1; }
[[ "$(pwd -P)" == "$SOURCE" ]] || cd "$SOURCE"
[[ "$(git rev-parse --show-toplevel)" == "$SOURCE" ]] || die "wrong source checkout"
[[ -z "$(git status --porcelain=v1 --untracked-files=all)" ]] || die "commit all intended changes before deploying"

if [[ ! -e "$LOCK" ]]; then sudo install -o "$(id -un)" -g slskd -m 0660 /dev/null "$LOCK"; fi
exec 9<>"$LOCK"
flock -n 9 || die "another slskd deployment is running"

readonly COMMIT="$(git rev-parse HEAD)"
readonly BUILT_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
readonly RELEASE_NAME="${COMMIT}-progressive-${BUILT_AT//:/}"
readonly RELEASE="$RELEASE_ROOT/$RELEASE_NAME"
readonly STAGING="$RELEASE_ROOT/.staging-$RELEASE_NAME-$$"

deploy/slskd/build.sh
readonly PUBLISH_DIR="target/slskd-publish"
readonly BINARY="$PUBLISH_DIR/slskd"
readonly WEBROOT="$PUBLISH_DIR/wwwroot"
[[ -x "$BINARY" && -s "$WEBROOT/index.html" && -s "$PUBLISH_DIR/libe_sqlite3.so" ]] || die "build output is incomplete"
readonly BINARY_HASH="$(sha256sum "$BINARY" | awk '{print $1}')"
readonly WEB_HASH="$(sha256sum "$WEBROOT/index.html" | awk '{print $1}')"
readonly PATCH_HASH="$(sha256sum deploy/slskd/acquisition-concurrency.patch deploy/slskd/progressive-streaming.patch | sha256sum | awk '{print $1}')"

sudo install -d -o root -g slskd -m 0755 "$RELEASE_ROOT" "$STAGING"
sudo cp -a "$PUBLISH_DIR/." "$STAGING/"
sudo chown -R root:slskd "$STAGING"
sudo chmod -R u=rwX,g=rX,o=rX "$STAGING"
sudo tee "$STAGING/manifest.env" >/dev/null <<EOF
SOURCE_COMMIT=$COMMIT
BUILT_AT=$BUILT_AT
BINARY_SHA256=$BINARY_HASH
WEBROOT_INDEX_SHA256=$WEB_HASH
PATCH_SET_SHA256=$PATCH_HASH
EOF
sudo chown root:slskd "$STAGING/manifest.env"
sudo chmod 0644 "$STAGING/manifest.env"
[[ "$(sudo sha256sum "$STAGING/slskd" | awk '{print $1}')" == "$BINARY_HASH" ]] || die "installed executable hash mismatch"
sudo mv "$STAGING" "$RELEASE"

old_release="$(readlink -f "$CURRENT" 2>/dev/null || true)"
if [[ -n "$old_release" && "$old_release" == "$RELEASE_ROOT/"* ]]; then
  sudo ln -sfn "$old_release" "$PREVIOUS.new"
  sudo mv -Tf "$PREVIOUS.new" "$PREVIOUS"
fi
sudo ln -sfn "$RELEASE" "$CURRENT.new"
sudo mv -Tf "$CURRENT.new" "$CURRENT"
sudo systemctl restart slskd.service

ready=false
for _ in $(seq 1 30); do
  if sudo systemctl is-active --quiet slskd.service; then
    status="$(curl -sS --max-time 2 -o /dev/null -w '%{http_code}' http://127.0.0.1:5030/api/v0/application || true)"
    if [[ "$status" == 200 || "$status" == 302 || "$status" == 401 || "$status" == 403 ]]; then ready=true; break; fi
  fi
  sleep 1
done
if [[ "$ready" != true ]]; then
  if [[ -n "$old_release" && "$old_release" == "$RELEASE_ROOT/"* ]]; then
    sudo ln -sfn "$old_release" "$CURRENT.rollback"
    sudo mv -Tf "$CURRENT.rollback" "$CURRENT"
    sudo systemctl restart slskd.service
  fi
  die "slskd did not become ready; previous release restored when available"
fi

printf 'DEPLOYED_COMMIT=%s\nDEPLOYED_RELEASE=%s\nBINARY_SHA256=%s\n' "$COMMIT" "$RELEASE" "$BINARY_HASH"
