[default]
[private]
help:
    @'{{ just_executable() }}' --justfile '{{ justfile() }}' --list

# The demo: server on :3001, Solid app on http://localhost:5181/?user=alice
[parallel]
example: example-server example-client

# Writes api.gen.ts, then serves /rpc on :3001
example-server:
    cargo run -p tandem-example

example-client: example-wasm
    bun install --cwd ./example/web
    bun run --cwd ./example/web dev:client

# The example's wasm client (needs wasm-pack and zig)
example-wasm:
    ./example/web/wasm/build.sh

test:
    cargo test --workspace

# Type-check the JS client (crates/core/ts) and the demo that uses it
ts-check:
    bun --bun example/web/node_modules/.bin/tsc -p crates/core/ts
    bun --bun example/web/node_modules/.bin/tsc -p example/web --noEmit
