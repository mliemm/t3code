#!/bin/sh
# Signs a locally built macOS app with a fixed identity and installs it to
# /Applications, so macOS keeps one TCC identity across rebuilds.
#
# An ad-hoc signature makes the designated requirement the build's cdhash, so
# every rebuild looks like a different app to TCC. Screen Recording,
# Accessibility and Full Disk Access grants then stop applying while System
# Settings still shows the toggle on, because that row belongs to the previous
# build. Signing with a fixed certificate makes the requirement
# `identifier "com.t3tools.t3code" and certificate root = H"..."`, which
# survives rebuilds.
#
#   scripts/install-local-macos.sh ["release/mac-arm64/T3 Code (Nightly).app"]
#
# Environment:
#   T3CODE_LOCAL_SIGNING_IDENTITY  codesigning identity (default: T3 Code Local Signing)
#   T3CODE_APP_DEST                install directory (default: /Applications)
#
# Create the identity once. In Keychain Access: Certificate Assistant, Create a
# Certificate, Identity Type "Self Signed Root", Certificate Type "Code
# Signing"; Keychain Access trusts it for code signing as it creates it.
#
# Or from the command line, then trust the certificate for code signing:
#
#   openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
#     -keyout key.pem -out cert.pem -subj "/CN=T3 Code Local Signing" \
#     -addext "keyUsage=critical,digitalSignature" \
#     -addext "extendedKeyUsage=critical,codeSigning"
#   openssl pkcs12 -export -inkey key.pem -in cert.pem -out identity.p12 -passout pass:
#   security import identity.p12 -k "$HOME/Library/Keychains/login.keychain-db" -P "" -A
#   security add-trusted-cert -r trustRoot -p codeSign \
#     -k "$HOME/Library/Keychains/login.keychain-db" cert.pem
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
identity=${T3CODE_LOCAL_SIGNING_IDENTITY:-T3 Code Local Signing}
dest_dir=${T3CODE_APP_DEST:-/Applications}
source_app=${1:-"$repo_root/release/mac-arm64/T3 Code (Nightly).app"}

fail() {
  printf '\nt3 local install: %s\n' "$1" >&2
  exit 1
}

[ -d "$source_app" ] || fail "no app at $source_app; build one with npm run dist:desktop:artifact"
security find-identity -v -p codesigning | grep -qF "\"$identity\"" ||
  fail "no valid codesigning identity named \"$identity\"; see the header for how to create one"
[ -w "$dest_dir" ] || fail "$dest_dir is not writable"

app_name=$(basename "$source_app")
# Stage inside the destination so the swap is a rename, not a cross-device copy.
stage=$(mktemp -d "$dest_dir/.t3-local-install.XXXXXX")
trap 'rm -rf "$stage"' EXIT INT TERM

# Sign a copy: an app already running from the destination keeps its inode and
# picks up the new signature on its next launch.
ditto "$source_app" "$stage/$app_name"
codesign --force --deep --sign "$identity" "$stage/$app_name"
codesign --verify --deep --strict "$stage/$app_name"

if [ -e "$dest_dir/$app_name" ]; then
  mv "$dest_dir/$app_name" "$stage/previous.app"
fi
if ! mv "$stage/$app_name" "$dest_dir/$app_name"; then
  [ -e "$stage/previous.app" ] && mv "$stage/previous.app" "$dest_dir/$app_name"
  fail "could not move the signed app into $dest_dir"
fi

# Keep one launchable copy: the build output would otherwise be a second bundle
# with the same identifier and a different signature.
case "$source_app" in
  "$repo_root"/release/*) rm -rf "$source_app" ;;
esac

printf 'installed %s\n' "$dest_dir/$app_name"
codesign -d -r- "$dest_dir/$app_name" 2>&1 | sed -n 's/^designated => /  /p'
