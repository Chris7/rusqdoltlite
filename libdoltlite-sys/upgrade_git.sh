#!/bin/sh -e

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
echo "$SCRIPT_DIR"
cd "$SCRIPT_DIR" || { echo "fatal error" >&2; exit 1; }
cargo clean -p libdoltlite-sys
TARGET_DIR="${CARGO_TARGET_DIR:-$SCRIPT_DIR/../target}"
export DOLTLITE_LIB_DIR="$SCRIPT_DIR/doltlite"
export DOLTLITE_INCLUDE_DIR="$SCRIPT_DIR/doltlite"
mkdir -p "$TARGET_DIR" "$DOLTLITE_LIB_DIR"

# DoltLite master snapshot pinned on 2026-12-10 so regeneration stays reproducible.
DOLTLITE_GIT_REF=d6f72cc59ed840e213da59010f1b639e19848956

# Build pristine upstream artifacts from the configured Git ref. RusqDoltLite
# behavior is maintained separately in patches/ and applied only to Cargo's
# OUT_DIR by the build script. Never apply those patches to doltlite/doltlite.c
# here.
WORK_DIR=$(mktemp -d "${TMPDIR:-/tmp}/rusqdoltlite-doltlite.XXXXXX")
cleanup() {
  if [ -n "${WORK_DIR:-}" ] && [ -d "$WORK_DIR" ]; then
    rm -rf "$WORK_DIR"
  fi
}
trap cleanup 0 1 2 15

SOURCE_DIR="$WORK_DIR/doltlite"
BUILD_DIR="$SOURCE_DIR/build"
git init --quiet "$SOURCE_DIR"
git -C "$SOURCE_DIR" remote add origin \
  https://github.com/dolthub/doltlite.git
git -C "$SOURCE_DIR" fetch --depth 1 origin "$DOLTLITE_GIT_REF"
git -C "$SOURCE_DIR" checkout --quiet --detach FETCH_HEAD
DOLTLITE_REVISION=$(git -C "$SOURCE_DIR" rev-parse HEAD)
if [ "${#DOLTLITE_GIT_REF}" -eq 40 ] \
  && [ "$DOLTLITE_REVISION" != "$DOLTLITE_GIT_REF" ]; then
  printf 'Expected DoltLite commit %s, got %s\n' \
    "$DOLTLITE_GIT_REF" "$DOLTLITE_REVISION" >&2
  exit 1
fi
printf 'Building DoltLite ref %s at %s\n' \
  "$DOLTLITE_GIT_REF" "$DOLTLITE_REVISION"

mkdir -p "$BUILD_DIR"
(
  cd "$BUILD_DIR" || exit 1
  ../configure
  make sqlite3.c sqlite3.h sqlite3ext.h
)

cp "$BUILD_DIR/sqlite3.c" "$DOLTLITE_LIB_DIR/doltlite.c"
cp "$BUILD_DIR/sqlite3.h" "$DOLTLITE_LIB_DIR/doltlite.h"
sed 's/#include "sqlite3.h"/#include "doltlite.h"/' \
  "$BUILD_DIR/sqlite3ext.h" > "$DOLTLITE_LIB_DIR/doltliteext.h"

# The amalgamation embeds the HTTP remote client, credentials, and client TLS.
# Cargo still needs the matching server sources, server-side TLS, and crypto
# dependencies as sidecars for the `remote` feature.
rm -rf "$DOLTLITE_LIB_DIR/remote"
mkdir -p "$DOLTLITE_LIB_DIR/remote/ed25519" \
  "$DOLTLITE_LIB_DIR/remote/mbedtls"
cp "$SOURCE_DIR/src/doltlite_creds.c" \
  "$SOURCE_DIR/src/doltlite_creds.h" \
  "$SOURCE_DIR/src/doltlite_tls.c" \
  "$SOURCE_DIR/src/doltlite_tls.h" \
  "$SOURCE_DIR/src/doltlite_net.h" \
  "$SOURCE_DIR/src/doltlite_remotesrv.c" \
  "$SOURCE_DIR/src/doltlite_remotesrv.h" \
  "$SOURCE_DIR/src/doltlite_remotesrv_int.h" \
  "$SOURCE_DIR/src/doltlite_remotesrv_http.c" \
  "$DOLTLITE_LIB_DIR/remote/"
# Newer credential sources share strict decimal parsing with the amalgamation
# through this private header. Older tags do not need or provide it.
if [ -f "$SOURCE_DIR/src/doltlite_parse.h" ]; then
  cp "$SOURCE_DIR/src/doltlite_parse.h" "$DOLTLITE_LIB_DIR/remote/"
fi
cp -R "$SOURCE_DIR/ext/ed25519/." "$DOLTLITE_LIB_DIR/remote/ed25519/"
cp "$SOURCE_DIR/ext/mbedtls/LICENSE" "$DOLTLITE_LIB_DIR/remote/mbedtls/"
cp -R "$SOURCE_DIR/ext/mbedtls/include" \
  "$SOURCE_DIR/ext/mbedtls/library" \
  "$DOLTLITE_LIB_DIR/remote/mbedtls/"

# Fail early if upstream master has moved beyond the local patch context. The
# bundled Cargo builds below apply the same patch series to an OUT_DIR copy.
PATCH_CHECK_DIR="$WORK_DIR/patch-check"
mkdir -p "$PATCH_CHECK_DIR/mbedtls/library"
cp "$DOLTLITE_LIB_DIR/doltlite.c" "$PATCH_CHECK_DIR/doltlite.c"
cp "$DOLTLITE_LIB_DIR/remote/doltlite_remotesrv.c" \
  "$DOLTLITE_LIB_DIR/remote/doltlite_remotesrv.h" \
  "$DOLTLITE_LIB_DIR/remote/doltlite_remotesrv_int.h" \
  "$DOLTLITE_LIB_DIR/remote/doltlite_remotesrv_http.c" \
  "$DOLTLITE_LIB_DIR/remote/doltlite_tls.c" \
  "$DOLTLITE_LIB_DIR/remote/doltlite_tls.h" \
  "$DOLTLITE_LIB_DIR/remote/doltlite_net.h" \
  "$PATCH_CHECK_DIR/"
cp "$DOLTLITE_LIB_DIR/remote/mbedtls/library/net_sockets.c" \
  "$PATCH_CHECK_DIR/mbedtls/library/net_sockets.c"
(
  cd "$PATCH_CHECK_DIR" || exit 1
  for PATCH_FILE in "$SCRIPT_DIR"/patches/*.patch; do
    git apply --check "$PATCH_FILE"
    git apply "$PATCH_FILE"
  done
)

# Regenerate bindgen file for doltlite.h
rm -f "$DOLTLITE_LIB_DIR/bindgen_bundled_version.rs"
# Just to make sure there is only one bindgen.rs file in target dir
find "$TARGET_DIR" -type f -name bindgen.rs -exec rm {} \;
env LIBDOLTLITE_SYS_BUNDLING=1 cargo build --features "buildtime_bindgen session" --no-default-features
find "$TARGET_DIR" -type f -name bindgen.rs -exec mv {} "$DOLTLITE_LIB_DIR/bindgen_bundled_version.rs" \;

# Regenerate bindgen file for doltliteext.h
# some sqlite3_api_routines fields are function pointers with va_list arg but currently stable Rust doesn't support this type.
# FIXME how to generate portable bindings without :
sed -i.bk -e 's/va_list/void*/' "$DOLTLITE_LIB_DIR/doltliteext.h"
cp "$DOLTLITE_LIB_DIR/doltliteext.h" "$DOLTLITE_LIB_DIR/sqlite3ext.h"
rm -f "$DOLTLITE_LIB_DIR/bindgen_bundled_version_ext.rs"
find "$TARGET_DIR" -type f -name bindgen.rs -exec rm {} \;
env LIBDOLTLITE_SYS_BUNDLING=1 cargo build --features "buildtime_bindgen loadable_extension" --no-default-features
find "$TARGET_DIR" -type f -name bindgen.rs -exec mv {} "$DOLTLITE_LIB_DIR/bindgen_bundled_version_ext.rs" \;
mv "$DOLTLITE_LIB_DIR/doltliteext.h.bk" "$DOLTLITE_LIB_DIR/doltliteext.h"
rm -f "$DOLTLITE_LIB_DIR/sqlite3ext.h"

# Sanity checks
cd "$SCRIPT_DIR/.." || { echo "fatal error" >&2; exit 1; }
cargo test --features "backup blob chrono functions limits load_extension serde_json trace vtab bundled"
printf '    \e[35;1mFinished\e[0m bundled DoltLite tests\n'
cargo test --features "bundled remote" --test remote_server
printf '    \e[35;1mFinished\e[0m bundled DoltLite remote-server tests\n'
