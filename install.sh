#!/bin/bash

set -euo pipefail

repo="${SOLVEBRIDGE_INSTALL_REPO:-AnswerDotAI/solvebridge}"
tag="${SOLVEBRIDGE_INSTALL_TAG:-}"
version="${SOLVEBRIDGE_INSTALL_VERSION:-}"
arch="${SOLVEBRIDGE_INSTALL_ARCH:-$(uname -m)}"
os="${SOLVEBRIDGE_INSTALL_OS:-$(uname -s)}"

dief() {
    echo "install.sh: $*" >&2
    exit 1
}

normalize_tag() {
    case "$1" in
        v*) printf '%s\n' "$1" ;;
        *) printf 'v%s\n' "$1" ;;
    esac
}

case "$os" in
    Darwin)
        platform="macos"
        [ "$arch" = "arm64" ] || dief "macOS builds currently support Apple Silicon (arm64) only"
        ;;
    Linux)
        platform="linux"
        case "$arch" in
            x86_64|aarch64) ;;
            arm64) arch="aarch64" ;;
            *) dief "unsupported Linux architecture: ${arch}" ;;
        esac
        ;;
    *)
        dief "unsupported operating system: ${os}"
        ;;
esac

if [ -n "$version" ]; then
    tag="$(normalize_tag "$version")"
fi

if [ -z "$tag" ]; then
    endpoint="${SOLVEBRIDGE_INSTALL_LATEST_URL_ENDPOINT:-https://github.com/${repo}/releases/latest}"
    final_url="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "$endpoint")"
    case "$final_url" in
        */releases/tag/*) tag="${final_url##*/releases/tag/}" ;;
        *) dief "could not determine latest release tag from ${endpoint} (resolved: ${final_url})" ;;
    esac
fi

asset="solvebridge-${tag}-${platform}-${arch}.tar.gz"
base_url="${SOLVEBRIDGE_INSTALL_BASE_URL:-https://github.com/${repo}/releases/download/${tag}}"
base_url="${base_url%/}"
asset_url="${base_url}/${asset}"

tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/solvebridge-install.XXXXXX")"
trap 'rm -rf "$tmpdir"' EXIT

curl -fsSL "${asset_url}" -o "${tmpdir}/${asset}"
curl -fsSL "${base_url}/SHA256SUMS" -o "${tmpdir}/SHA256SUMS"

expected_sha="$(awk -v asset="$asset" '$2 == asset { print $1; exit }' "${tmpdir}/SHA256SUMS")"
[ -n "$expected_sha" ] || dief "could not find ${asset} in SHA256SUMS"
if command -v shasum >/dev/null 2>&1; then
    actual_sha="$(shasum -a 256 "${tmpdir}/${asset}" | awk '{print $1}')"
else
    actual_sha="$(sha256sum "${tmpdir}/${asset}" | awk '{print $1}')"
fi
[ "$actual_sha" = "$expected_sha" ] || dief "checksum mismatch for ${asset}"

mkdir -p "${tmpdir}/pkg"
tar -C "${tmpdir}/pkg" -xzf "${tmpdir}/${asset}"

bindir="${BINDIR:-${HOME}/.local/bin}"
mkdir -p "$bindir"

if [ "$platform" = "macos" ]; then
    [ -d "${tmpdir}/pkg/Solvebridge.app" ] || dief "release archive is missing Solvebridge.app"
    appdir="${APPDIR:-${HOME}/Applications}"
    mkdir -p "$appdir"
    rm -rf "${appdir}/Solvebridge.app"
    cp -R "${tmpdir}/pkg/Solvebridge.app" "${appdir}/Solvebridge.app"
    ln -sf "${appdir}/Solvebridge.app/Contents/MacOS/solvebridge" "${bindir}/solvebridge"
    printf 'Installed %s/Solvebridge.app and linked %s/solvebridge\n' "$appdir" "$bindir"
else
    [ -f "${tmpdir}/pkg/solvebridge" ] || dief "release archive is missing solvebridge"
    install -m 0755 "${tmpdir}/pkg/solvebridge" "${bindir}/solvebridge"
    printf 'Installed %s to %s/solvebridge\n' "$asset" "$bindir"
fi
