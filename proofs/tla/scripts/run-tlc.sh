#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TLA_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <MCConfig.cfg>" >&2
  exit 1
fi

CFG="$1"
[[ "$CFG" == *.cfg ]] || CFG="${CFG}.cfg"
MOD="${CFG%.cfg}.tla"

JAVA_BIN="$(python3 -c "import sys; sys.path.insert(0, '$SCRIPT_DIR'); import tla_check; print(tla_check.find_java())")"
JAR_PATH="$(python3 -c "import sys; sys.path.insert(0, '$SCRIPT_DIR'); import tla_check; print(tla_check.ensure_tla2tools())")"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

cd "$TLA_DIR"
exec "$JAVA_BIN" -Xss16m -XX:+UseParallelGC \
  -Djava.io.tmpdir="$TMP_DIR" \
  -DTLA-Library="$TLA_DIR/generated" \
  -cp "$JAR_PATH" tlc2.TLC \
  -workers 1 -fp 0 -metadir "$TMP_DIR" \
  -config "$CFG" "$MOD"
