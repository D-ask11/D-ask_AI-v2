#!/bin/sh
# Build poppler 22.02.0 (pdftotext) for macOS into a permanent, user-owned prefix.
#
# Why: the P0 parser requires exactly `pdftotext 22.02.0` (the byte-preserved Pilot corpus
# and the frozen C0 chunks were produced by it). Homebrew ships a newer poppler. This script
# builds the pinned version beside it and touches nothing system-wide.
#
#   deploy/macos/build_poppler.sh            # installs under $DASK_POPPLER_PREFIX
#   DASK_PDFTOTEXT_PATH=$DASK_POPPLER_PREFIX/bin/pdftotext
#
# Needs Homebrew packages: freetype fontconfig jpeg-turbo libpng libtiff pkgconf (all already
# present on a machine that runs the service). cmake and ninja are installed into a throwaway
# virtualenv, not into Homebrew.
set -eu

VERSION=22.02.0
URL="https://poppler.freedesktop.org/poppler-${VERSION}.tar.xz"
# Recorded from the tarball downloaded on 2026-12-22. It is a pin against the file changing
# later, NOT a value checked against an upstream-published checksum or signature.
SHA256=e390c8b806f6c9f0e35c8462033e0a738bb2460ebd660bdb8b6dca01556193e1

PREFIX="${DASK_POPPLER_PREFIX:-$HOME/.local/opt/poppler-${VERSION}}"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/dask-poppler.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

command -v python3 >/dev/null || { echo "python3 is required" >&2; exit 1; }
BREW_PREFIX="$(brew --prefix 2>/dev/null || echo /opt/homebrew)"

echo "downloading $URL"
curl -fsSL -m 300 -o "$WORK/poppler.tar.xz" "$URL"
echo "$SHA256  $WORK/poppler.tar.xz" | shasum -a 256 -c - >/dev/null \
  || { echo "checksum mismatch for poppler-${VERSION}.tar.xz" >&2; exit 1; }

python3 -m venv "$WORK/tools"
"$WORK/tools/bin/pip" install -q cmake ninja
PATH="$WORK/tools/bin:$PATH"

mkdir "$WORK/src"
tar -xf "$WORK/poppler.tar.xz" -C "$WORK/src"

# CMAKE_POLICY_VERSION_MINIMUM: poppler 22.02.0 declares an old cmake minimum that cmake 4 refuses.
# Only the command line utilities are built; JPX (openjpeg) and boost are off, which does not
# affect text extraction.
cmake -S "$WORK/src/poppler-${VERSION}" -B "$WORK/build" -G Ninja \
  -DCMAKE_BUILD_TYPE=release \
  -DCMAKE_INSTALL_PREFIX="$PREFIX" \
  -DCMAKE_INSTALL_RPATH="$PREFIX/lib" \
  -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
  -DCMAKE_PREFIX_PATH="$BREW_PREFIX" \
  -DENABLE_UTILS=ON -DENABLE_QT5=OFF -DENABLE_QT6=OFF -DENABLE_GLIB=OFF -DENABLE_CPP=OFF \
  -DENABLE_BOOST=OFF -DENABLE_LIBCURL=OFF -DENABLE_NSS3=OFF -DENABLE_LIBOPENJPEG=none \
  -DBUILD_GTK_TESTS=OFF -DBUILD_QT5_TESTS=OFF -DBUILD_CPP_TESTS=OFF -DBUILD_MANUAL_TESTS=OFF
cmake --build "$WORK/build"
cmake --install "$WORK/build"

# Apple Silicon refuses an unsigned or modified binary; sign ad hoc.
codesign -f -s - "$PREFIX/bin/pdftotext" 2>/dev/null || true

FOUND="$("$PREFIX/bin/pdftotext" -v 2>&1 | sed -n 's/^pdftotext version //p')"
[ "$FOUND" = "$VERSION" ] || { echo "installed version is '$FOUND', expected $VERSION" >&2; exit 1; }
echo "installed: $PREFIX/bin/pdftotext ($FOUND)"
