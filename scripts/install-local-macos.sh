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

# Re-signing drops entitlements and the hardened runtime flag unless they are
# carried over explicitly, and a dropped entitlement is a silent permission
# failure later.
sign_one() {
  target=$1
  entitlements="$stage/entitlements.plist"
  rm -f "$entitlements"
  # The identity name contains spaces, so build the argument list rather than a
  # string that would split on them.
  set -- --force --sign "$identity"
  if codesign -d --entitlements :- "$target" >"$entitlements" 2>/dev/null && [ -s "$entitlements" ]; then
    set -- "$@" --entitlements "$entitlements"
  fi
  if codesign -dv "$target" 2>&1 | grep -q 'flags=.*runtime'; then
    set -- "$@" --options runtime
  fi
  codesign "$@" "$target" >/dev/null 2>&1 || fail "codesign failed for $target"
}

# Inside out: nested code first, the bundle last. Deepest paths first, because a
# framework that contains an app must be signed after that app. The list goes
# through a file so the loop runs in this shell and a failure stops the install.
find "$stage/$app_name" -mindepth 1 \
  \( -name '*.framework' -o -name '*.app' -o -name '*.xpc' -o -name '*.bundle' -o -name '*.dylib' \) \
  2>/dev/null |
  awk -F/ '{print NF "\t" $0}' | sort -rn | cut -f2- >"$stage/nested.txt"
while IFS= read -r nested; do
  [ -n "$nested" ] || continue
  sign_one "$nested"
done <"$stage/nested.txt"
sign_one "$stage/$app_name"
rm -f "$stage/entitlements.plist" "$stage/nested.txt"

codesign --verify --deep --strict "$stage/$app_name" || fail "signature does not verify after signing"

# The point of signing at all: refuse to install a build whose identity will
# change on the next rebuild.
requirement=$(codesign -d -r- "$stage/$app_name" 2>&1 | sed -n 's/^#* *designated => //p')
case $requirement in
  *'certificate root = H"'*) ;;
  *) fail "designated requirement is not certificate based: $requirement" ;;
esac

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
