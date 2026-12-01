import { defineConfig } from "vite";

// The Vite dev server serves the UI from frontend/ and proxies /api to the
// log server, so the browser can call the API with relative URLs (no CORS).
export default defineConfig({
  root: "frontend",
  server: {
    // 3801 is reserved for this project's UI. Do NOT use 517X — those are wicho's.
    port: 3801,
    strictPort: true,
    host: "0.0.0.0",
    proxy: {
      "/api": {
        target: "http://localhost:3800",
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: "../dist",
  },
});
