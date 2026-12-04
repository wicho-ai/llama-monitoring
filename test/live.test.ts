// Runtime test for the Models page feed (/api/live/stream).
//
// A small fake llama.cpp router serves /v1/models (and /models), /models/sse
// and /metrics?model=. The real monitor is started against it with a short
// metrics interval, and a raw socket reads /api/live/stream. The test pushes
// router events and checks what the monitor sends on:
//   - the model list on connect
//   - metrics with numbers parsed from the router's Prometheus text
//   - progress for loading and for downloads (summed over files), then null
//   - `removed` for a removed model, which then drops out of metrics
//   - a fresh model list after models_reload
//   - no more /metrics requests (and no router feed) once the browser leaves
//
//   npx tsx test/live.test.ts
import http from "node:http";
import net from "node:net";
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";

let failures = 0;
let checks = 0;
function ok(cond: boolean, label: string, extra?: unknown) {
  checks += 1;
  if (cond) {
    console.log(`  ok  ${label}`);
  } else {
    failures += 1;
    console.log(`FAIL  ${label}${extra != null ? `  -> ${JSON.stringify(extra)}` : ""}`);
  }
}

const PORT = 3898;
const INTERVAL_MS = 200;
const WORK = mkdtempSync(join(tmpdir(), "llama-live-"));

function wait(ms: number) {
  return new Promise((r) => setTimeout(r, ms));
}

// ---------------------------------------------------------------------------
// Fake router
// ---------------------------------------------------------------------------

type FakeModel = { id: string; status: { value: string } };

const router = {
  models: [
    { id: "alpha", status: { value: "loaded" } },
    { id: "beta", status: { value: "unloaded" } },
  ] as FakeModel[],
  feeds: new Set<http.ServerResponse>(),
  metricsRequests: [] as string[],
  modelsRequests: 0,
};

const METRICS = (model: string) =>
  [
    "# HELP llamacpp:predicted_tokens_seconds Average generation throughput",
    "# TYPE llamacpp:predicted_tokens_seconds gauge",
    `llamacpp:predicted_tokens_seconds ${model === "alpha" ? 42.5 : 10}`,
    "llamacpp:prompt_tokens_seconds 812.25",
    "llamacpp:n_tokens_max 4096",
    "llamacpp:requests_processing 1",
    "llamacpp:requests_deferred 0",
    "llamacpp:spec_decode_num_draft_tokens_total 200",
    "llamacpp:spec_decode_num_accepted_tokens_total 150",
    "",
  ].join("\n");

const fakeRouter = http.createServer((req, res) => {
  const url = new URL(req.url ?? "/", "http://x");
  if (url.pathname === "/v1/models" || url.pathname === "/models") {
    router.modelsRequests += 1;
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ object: "list", data: router.models }));
  } else if (url.pathname === "/models/sse") {
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
    res.write(": hello\n\n");
    router.feeds.add(res);
    res.on("close", () => router.feeds.delete(res));
  } else if (url.pathname === "/metrics") {
    const model = url.searchParams.get("model");
    if (!model) {
      res.writeHead(400, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "model is required" }));
      return;
    }
    router.metricsRequests.push(model);
    res.writeHead(200, { "content-type": "text/plain" });
    res.end(METRICS(model));
  } else {
    res.writeHead(404);
    res.end();
  }
});

/** Push one router event, shaped like llama.cpp's /models/sse. */
function push(event: string, model: string, data: unknown) {
  const frame = `event: ${event}\ndata: ${JSON.stringify({ model, event, data })}\n\n`;
  for (const res of router.feeds) res.write(frame);
}

// ---------------------------------------------------------------------------
// Browser side: a raw socket on /api/live/stream
// ---------------------------------------------------------------------------

type Evt = { event: string; data: any };

function openStream() {
  const events: Evt[] = [];
  // HTTP/1.0 so the reply is not chunked and frames can be split on blank lines.
  const sock = net.connect(PORT, "127.0.0.1", () => {
    sock.write("GET /api/live/stream HTTP/1.0\r\nhost: 127.0.0.1\r\naccept: text/event-stream\r\n\r\n");
  });
  let buf = "";
  let headersDone = false;
  sock.on("data", (d) => {
    buf += d.toString();
    if (!headersDone) {
      const h = buf.indexOf("\r\n\r\n");
      if (h === -1) return;
      buf = buf.slice(h + 4);
      headersDone = true;
    }
    let idx;
    while ((idx = buf.indexOf("\n\n")) !== -1) {
      const frame = buf.slice(0, idx);
      buf = buf.slice(idx + 2);
      let event = "message";
      const data: string[] = [];
      for (const line of frame.split("\n")) {
        if (line.startsWith("event: ")) event = line.slice(7);
        else if (line.startsWith("data: ")) data.push(line.slice(6));
      }
      if (!data.length) continue;
      try {
        events.push({ event, data: JSON.parse(data.join("\n")) });
      } catch {
        events.push({ event, data: data.join("\n") });
      }
    }
  });
  sock.on("error", () => {});

  /** Wait for the first event after `from` that matches; null on timeout. */
  async function waitFor(pred: (e: Evt) => boolean, from = 0, ms = 3000): Promise<Evt | null> {
    const end = Date.now() + ms;
    while (Date.now() < end) {
      const hit = events.slice(from).find(pred);
      if (hit) return hit;
      await wait(20);
    }
    return null;
  }

  return { events, waitFor, close: () => sock.destroy() };
}

// ---------------------------------------------------------------------------

async function main() {
  await new Promise<void>((r) => fakeRouter.listen(0, "127.0.0.1", () => r()));
  const routerPort = (fakeRouter.address() as AddressInfo).port;

  // An empty log folder so the log side has nothing to copy.
  const logDir = join(WORK, "logs");
  mkdirSync(logDir, { recursive: true });
  writeFileSync(join(logDir, "test.jsonl"), "");

  const { spawn } = await import("node:child_process");
  const server = spawn(
    process.execPath,
    [
      "--import", "tsx", "backend/index.ts",
      "--host", "127.0.0.1",
      "--port", String(PORT),
      "--llama-log-file", logDir,
      "--shard-dir", join(WORK, "shards"),
      "--llama-server", `http://127.0.0.1:${routerPort}`,
      "--live-interval-ms", String(INTERVAL_MS),
    ],
    { cwd: process.cwd(), stdio: ["ignore", "pipe", "pipe"] },
  );
  let serverLog = "";
  server.stdout?.on("data", (d) => (serverLog += d.toString()));
  server.stderr?.on("data", (d) => (serverLog += d.toString()));

  try {
    let up = false;
    for (let i = 0; i < 50 && !up; i++) {
      await wait(100);
      try {
        up = (await fetch(`http://127.0.0.1:${PORT}/api/health`)).ok;
      } catch {
        // not up yet
      }
    }
    ok(up, "monitor is up", serverLog);

    // Nobody watching yet: the monitor must not poll the router.
    await wait(INTERVAL_MS * 2);
    ok(router.metricsRequests.length === 0 && router.feeds.size === 0, "no router traffic before a browser connects", {
      metrics: router.metricsRequests.length,
      feeds: router.feeds.size,
    });

    const s = openStream();

    // 1. Router state and the model list on connect.
    const routerOk = await s.waitFor((e) => e.event === "router");
    ok(routerOk?.data?.ok === true, "router {ok:true} on connect", routerOk);
    const models = await s.waitFor((e) => e.event === "models");
    const ids = (models?.data?.models ?? []).map((m: any) => m.id);
    ok(JSON.stringify(ids) === JSON.stringify(["alpha", "beta"]), "models on connect", models);

    // 2. Metrics with numbers parsed from Prometheus text, loaded models only.
    const metrics = await s.waitFor((e) => e.event === "metrics");
    const a = metrics?.data?.models?.alpha;
    ok(
      a?.gen === 42.5 && a?.prompt === 812.25 && a?.ctxMax === 4096 && a?.processing === 1 && a?.deferred === 0 && a?.draft === 0.75,
      "metrics carry parsed numbers for alpha",
      metrics,
    );
    ok(typeof metrics?.data?.at === "number", "metrics carry a time", metrics);
    ok(metrics != null && !("beta" in metrics.data.models), "unloaded beta has no metrics", metrics);
    ok(!router.metricsRequests.includes("beta"), "beta's metrics were never asked for", router.metricsRequests);

    // 3. Loading progress for beta.
    let mark = s.events.length;
    router.models = router.models.map((m) => (m.id === "beta" ? { ...m, status: { value: "loading" } } : m));
    push("model_status", "beta", {
      status: "loading",
      progress: { stages: ["text_model", "mmproj"], current: "text_model", value: 0.5 },
    });
    const loading = await s.waitFor((e) => e.event === "progress" && e.data?.model === "beta", mark);
    const lp = loading?.data?.progress;
    ok(
      lp?.kind === "loading" && lp?.value === 0.5 && lp?.current === "text_model" && lp?.stages?.length === 2,
      "loading progress for beta",
      loading,
    );

    // 4. Download progress for a new model, summed over its files.
    mark = s.events.length;
    push("download_progress", "gamma", {
      "https://example/a.gguf": { done: 100, total: 200 },
      "https://example/b.gguf": { done: 5, total: 10 },
    });
    const dl1 = await s.waitFor((e) => e.event === "progress" && e.data?.model === "gamma", mark);
    ok(
      dl1?.data?.progress?.kind === "downloading" && dl1.data.progress.done === 105 && dl1.data.progress.total === 210,
      "download progress summed over two files",
      dl1,
    );
    mark = s.events.length;
    push("download_progress", "gamma", { "https://example/a.gguf": { done: 150, total: 200 } });
    const dl2 = await s.waitFor((e) => e.event === "progress" && e.data?.model === "gamma", mark);
    ok(dl2?.data?.progress?.done === 155 && dl2.data.progress.total === 210, "a partial update keeps the other file's bytes", dl2);

    // A second browser joining now is caught up on what is in progress.
    const late = openStream();
    const lateBeta = await late.waitFor((e) => e.event === "progress" && e.data?.model === "beta");
    const lateGamma = await late.waitFor((e) => e.event === "progress" && e.data?.model === "gamma");
    ok(lateBeta?.data?.progress?.kind === "loading" && lateGamma?.data?.progress?.done === 155, "a late browser gets current progress", {
      lateBeta,
      lateGamma,
    });
    late.close();

    // 5. beta finishes loading: progress clears and the list is re-fetched.
    mark = s.events.length;
    router.models = router.models.map((m) => (m.id === "beta" ? { ...m, status: { value: "loaded" } } : m));
    push("model_status", "beta", { status: "loaded" });
    const cleared = await s.waitFor((e) => e.event === "progress" && e.data?.model === "beta", mark);
    ok(cleared != null && cleared.data.progress === null, "beta's progress clears once loaded", cleared);
    const relisted = await s.waitFor(
      (e) => e.event === "models" && e.data.models.some((m: any) => m.id === "beta" && m.status?.value === "loaded"),
      mark,
    );
    ok(relisted != null, "model list re-fetched after the status change", relisted);
    const betaMetrics = await s.waitFor((e) => e.event === "metrics" && e.data.models.beta != null, mark);
    ok(betaMetrics?.data?.models?.beta?.gen === 10, "beta gets metrics once loaded", betaMetrics);

    // 6. alpha is removed: `removed` arrives, and alpha drops out of metrics.
    mark = s.events.length;
    router.models = router.models.filter((m) => m.id !== "alpha");
    push("model_remove", "alpha", {});
    const removed = await s.waitFor((e) => e.event === "removed", mark);
    ok(removed?.data?.model === "alpha", "removed {model:alpha}", removed);
    const removedAt = s.events.indexOf(removed as Evt) + 1;
    // Let one metrics pass that may have started before the removal finish.
    await wait(INTERVAL_MS * 2);
    const after = s.events.slice(removedAt + 0).filter((e) => e.event === "metrics");
    ok(after.length > 0 && after.every((e) => !("alpha" in e.data.models)), "alpha is gone from later metrics", after.slice(-1));

    // 7. models_reload: the whole list is fetched again.
    mark = s.events.length;
    router.models = [...router.models, { id: "delta", status: { value: "unloaded" } }];
    push("models_reload", "*", {});
    const reloaded = await s.waitFor((e) => e.event === "models" && e.data.models.some((m: any) => m.id === "delta"), mark);
    const reloadedIds = (reloaded?.data?.models ?? []).map((m: any) => m.id);
    ok(JSON.stringify(reloadedIds) === JSON.stringify(["beta", "delta"]), "new list after models_reload", reloaded);

    // 8. Unknown router events are ignored and the stream keeps going.
    mark = s.events.length;
    push("model_memory", "beta", { used: 123 });
    await wait(INTERVAL_MS * 2);
    const leaked = s.events.slice(mark).filter((e) => !["metrics", "models"].includes(e.event));
    ok(leaked.length === 0, "model_memory is not passed on", leaked);

    // 9. The browser leaves: polling and the router feed stop.
    s.close();
    await wait(INTERVAL_MS * 2); // let the close land and any running pass end
    const countAtLeave = router.metricsRequests.length;
    await wait(INTERVAL_MS * 5);
    ok(router.metricsRequests.length === countAtLeave, "no /metrics requests after the browser leaves", {
      before: countAtLeave,
      after: router.metricsRequests.length,
    });
    ok(router.feeds.size === 0, "router feed closed after the browser leaves", router.feeds.size);
  } finally {
    server.kill();
    await wait(100);
    for (const res of router.feeds) res.destroy();
    fakeRouter.close();
    rmSync(WORK, { recursive: true, force: true });
  }
}

main().then(
  () => {
    console.log(`\n${checks} checks, ${failures} failures.`);
    process.exit(failures ? 1 : 0);
  },
  (err) => {
    console.error(err);
    process.exit(1);
  },
);
