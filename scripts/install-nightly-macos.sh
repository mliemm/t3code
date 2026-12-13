#!/bin/sh
# Build a nightly DMG and install it through install-local-macos.sh, so the
# installed app keeps one TCC identity across nightlies.
#
# Installing straight from the DMG is what broke privacy grants: the DMG holds
# an ad-hoc signed app, so every nightly replaced the bundle with a new cdhash
# and macOS treated it as a new app. Screen Recording, Accessibility and Full
# Disk Access then asked again while System Settings still showed the old
# toggle on.
#
#   scripts/install-nightly-macos.sh [path-to.dmg]
#
# With no argument it builds the DMG first, into T3CODE_DESKTOP_OUTPUT_DIR
# (default: release/).
#
# Environment:
#   T3CODE_LOCAL_SIGNING_IDENTITY  codesigning identity (default: T3 Code Local Signing)
#   T3CODE_APP_DEST                install directory (default: /Applications)
#   T3CODE_NO_RELAUNCH             set to 1 to skip the relaunch
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
dest_dir=${T3CODE_APP_DEST:-/Applications}
output_dir=${T3CODE_DESKTOP_OUTPUT_DIR:-$repo_root/release}
app_name="T3 Code (Nightly).app"

fail() {
  printf '\nt3 nightly install: %s\n' "$1" >&2
  exit 1
}

dmg=${1:-}
if [ -z "$dmg" ]; then
  printf 'building the nightly DMG...\n'
  ( cd "$repo_root" && T3CODE_DESKTOP_OUTPUT_DIR="$output_dir" \
      node scripts/build-desktop-artifact.ts --platform mac --target dmg --arch arm64 ) ||
    fail "the DMG build failed"
  dmg=$(ls -t "$output_dir"/T3-Code-*-arm64.dmg 2>/dev/null | head -1)
  [ -n "$dmg" ] || fail "no DMG in $output_dir"
fi
[ -f "$dmg" ] || fail "no DMG at $dmg"

mount_point=$(mktemp -d "${TMPDIR:-/tmp}/t3-nightly-mount.XXXXXX")
attached=0
cleanup() {
  status=$?
  trap - EXIT HUP INT TERM
  [ "$attached" -eq 0 ] || hdiutil detach "$mount_point" -quiet >/dev/null 2>&1 || :
  rm -rf "$mount_point"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

hdiutil attach "$dmg" -nobrowse -readonly -mountpoint "$mount_point" -quiet ||
  fail "could not mount $dmg"
attached=1

[ -d "$mount_point/$app_name" ] || fail "no $app_name inside $dmg"

# Without the Clerk key every remote environment stays on "reconnecting".
grep -qaE 'pk_(live|test)_[A-Za-z0-9]{10,}' "$mount_point/$app_name/Contents/Resources/app.asar" ||
  fail "$dmg has no Clerk key: build it from a checkout with .env"

# install-local-macos.sh signs inside out, verifies the signature, refuses a
# cdhash requirement, and swaps the bundle in with a rename.
"$repo_root/scripts/install-local-macos.sh" "$mount_point/$app_name" ||
  fail "install failed"

hdiutil detach "$mount_point" -quiet >/dev/null 2>&1 || :
attached=0

if [ "${T3CODE_NO_RELAUNCH:-0}" != 1 ]; then
  # `open` only activates a running instance, which keeps the old bundle live.
  # Detached in its own session: quitting T3 ends a script that T3 started.
  nohup perl -e 'use POSIX; setsid; exec @ARGV' env -i HOME="$HOME" PATH=/usr/bin:/bin sh -c '
    running() { ps -axo comm= | grep -qxF "$1/Contents/MacOS/T3 Code (Nightly)"; }
    if running "$1"; then osascript -e "quit app \"$1\""; fi
    i=0
    while running "$1" && [ "$i" -lt 60 ]; do sleep 1; i=$((i + 1)); done
    open "$1"
  ' relaunch "$dest_dir/$app_name" >/dev/null 2>&1 &
fi

printf 'installed %s from %s\n' "$dest_dir/$app_name" "$(basename "$dmg")"
