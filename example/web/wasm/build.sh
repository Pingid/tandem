#!/usr/bin/env bash
# Builds the example app's wasm client into pkg/: `open` + the `JsClient` class
# from tandem::wasm. (ops.gen.ts is written by the server on start.)
# Pass --release for an optimised build; the default is --dev.
#
# Needs: wasm-pack, zig (C compiler for SQLite; see ../../../.cargo/config.toml).
set -euo pipefail
cd "$(dirname "$0")"
wasm-pack build --target web --out-dir pkg --no-pack "${1:---dev}"
echo "built — run: cargo run -p tandem-example"
