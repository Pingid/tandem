import solid from "@solidjs/vite-plugin";
import tailwind from "@tailwindcss/vite";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [solid(), tailwind()],
  server: {
    // The example server (`cargo run -p tandem-example`).
    proxy: {
      "/rpc": "http://127.0.0.1:3001",
      "/ws": { target: "ws://127.0.0.1:3001", ws: true },
    },
    // The wasm pkg lives in ./wasm; tandem/ (generated) and src/ import it.
    fs: { allow: ["../.."] },
  },
});
