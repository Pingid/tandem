#!/usr/bin/env bash
# Builds the example app's wasm client into pkg/: `open` + the `JsClient` class
# from tandem::wasm. Also bundles ../tandem/client.ts into tandem.js for the
# no-bundler page (index.html). (../tandem/ is written by the server on start.)
# Pass --release for an optimised build; the default is --dev.
#
# Needs: wasm-pack, bun, zig (C compiler for SQLite; see ../../../.cargo/config.toml).
set -euo pipefail
cd "$(dirname "$0")"
wasm-pack build --target web --out-dir pkg --no-pack "${1:---dev}"
bun build ../tandem/client.ts --target browser --format esm --outfile tandem.js
echo "built — run: cargo run -p tandem-example"
