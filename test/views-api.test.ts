// Runtime test for the server-side views: /api/overview, /api/requests,
// /api/events and the notify mode of /api/stream.
//
// It seeds a live log from the committed fixture plus generated requests on
// two models, starts the real monitor on it (shards in a temp folder), then
// checks:
//   - /api/overview equals the shared views run directly over the same lines,
//     for every model and for one model
//   - /api/requests and /api/events come newest first, and paging with
//     before= walks the whole list with no gap and no duplicate
//   - the kind and model filters keep only matching entries
//   - after a line is appended, ?mode=notify sends `changed` (and no lines),
//     and after= returns the new entry
//
//   npx tsx test/views-api.test.ts
import { mkdtempSync, mkdirSync, writeFileSync, appendFileSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import net from "node:net";
import { spawn } from "node:child_process";
import { parse, type LogEvent } from "../shared/parser.js";
import {
  distinctModels,
  filterByPorts,
  perfSeries,
  cacheSeries,
  requestSeries,
  cacheStateSeries,
  prefixReuse,
  statusNumbers,
  requestRows,
  requestSummary,
  logSummary,
  lastMemory,
  median,
  issueLevel,
  summarize,
} from "../shared/views.js";

let failures = 0;
let checks = 0;
function ok(cond: boolean, label: string, extra?: unknown) {
  checks += 1;
  if (cond) {
    console.log(`  ok  ${label}`);
  } else {
    failures += 1;
    console.log(`FAIL  ${label}${extra != null ? `  -> ${JSON.stringify(extra).slice(0, 600)}` : ""}`);
  }
}
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

const PORT = 3899;
const URL_BASE = `http://127.0.0.1:${PORT}`;
const BASE = "views.jsonl";
const HERE = dirname(fileURLToPath(import.meta.url));
const WORK = mkdtempSync(join(tmpdir(), "llama-views-"));
const LIVE_DIR = join(WORK, "live");
const LIVE_PATH = join(LIVE_DIR, BASE);
const SHARD_DIR = join(WORK, "shards");

const MAIN_MODEL = "unsloth/Qwen3.8-27B-GGUF:Q4_K_M"; // spawned on 55047 in the fixture
const OTHER_MODEL = "other/Small-GGUF:Q8_0";
const OTHER_PORT = 60001;

// A line from a model instance, wrapped the way router mode writes it.
function wrapped(port: number, time: number, msg: string, level = "info"): string {
  const inner = JSON.stringify({ type: "log", time, level, msg: msg + "\n" });
  return JSON.stringify({ type: "log", time: time + 1000, level: "none", msg: `[${port}] ${inner}\r\n` });
}

// One finished request: new prompt, prompt and generation timings, release.
function requestLines(port: number, task: number, t: number): string[] {
  const prompt = 1000 + task * 37;
  return [
    wrapped(port, t, `slot operator (): id  0 | task ${task} | new prompt, n_ctx_slot = 32768, n_keep = 0, task.n_tokens = ${prompt}`),
    wrapped(port, t + 100_000, `slot print_timing: id  0 | task ${task} | prompt eval time =     ${100 + task}.00 ms /  ${prompt} tokens (    0.10 ms per token,  ${200 + task}.50 tokens per second)`),
    wrapped(port, t + 200_000, `slot print_timing: id  0 | task ${task} |        eval time =    ${2000 + task}.00 ms /   ${150 + task} tokens (   13.00 ms per token,    ${60 + task}.25 tokens per second)`),
    wrapped(port, t + 300_000, `slot      release: id  0 | task ${task} | stop processing: n_tokens = ${prompt + 150 + task}, truncated = ${task % 5 === 0 ? 1 : 0}`),
  ];
}

function seedLines(): string[] {
  const lines = readFileSync(join(HERE, "fixtures", "sample.jsonl"), "utf8").split("\n").filter((l) => l.trim());
  lines.push(JSON.stringify({ type: "log", time: 500_000, level: "info", msg: `srv          load: spawning server instance with name=${OTHER_MODEL} on port ${OTHER_PORT}\n` }));
  for (let k = 1; k <= 30; k++) {
    lines.push(...requestLines(k % 2 ? 55047 : OTHER_PORT, k, 300_000_000 + k * 1_000_000));
  }
  // A few more errors so the error filter has something to page through.
  lines.push(wrapped(OTHER_PORT, 400_000_000, "ggml_backend_cuda_buffer_type_alloc_buffer: allocating 512.00 MiB on device 0: cudaMalloc failed: out of memory", "error"));
  lines.push(wrapped(55047, 401_000_000, "srv   operator (): http client error: Failed to read connection", "error"));
  return lines;
}

// The events the monitor's index holds: same path (parse the line object
// re-serialised), each tagged with its 1-based line number.
function indexLines(lines: string[], firstLine = 1): (LogEvent & { line: number })[] {
  const out: (LogEvent & { line: number })[] = [];
  lines.forEach((l, i) => {
    const ev = parse(JSON.stringify(JSON.parse(l)));
    if (ev) out.push(Object.assign(ev, { line: firstLine + i }));
  });
  return out;
}

// What /api/overview should answer, worked out directly with the shared views.
function expectedOverview(all: LogEvent[], modelKey: string | null) {
  const models = distinctModels(all);
  const group = modelKey ? models.find((m) => m.key === modelKey) : undefined;
  const evs = filterByPorts(all, group ? new Set(group.ports) : null);
  const perf = perfSeries(evs);
  const cache = cacheSeries(evs);
  const reqs = requestSeries(evs);
  const reuse = prefixReuse(evs);
  const cs = cacheStateSeries(evs);
  const cacheTotal = cache.created + cache.restored;
  const reuseTotal = reuse.lcp + reuse.lru;
  return {
    model: group ? group.key : null,
    models,
    status: statusNumbers(evs),
    perf: { data: perf.data, points: perf.points },
    cache: { data: cache.data, created: cache.created, restored: cache.restored, hitRate: cacheTotal > 0 ? (cache.restored / cacheTotal) * 100 : 0 },
    requests: {
      data: reqs.data,
      total: reqs.total,
      promptMedian: median(reqs.promptTokens) ?? null,
      firstTime: requestRows(evs)[0]?.time ?? null,
      prefixReuse: { lcp: reuse.lcp, lru: reuse.lru, rate: reuseTotal > 0 ? (reuse.lcp / reuseTotal) * 100 : null },
    },
    cacheState: { data: cs.data, now: cs.now ?? null, peak: cs.peak ?? null, limit: cs.limit ?? null },
    requestSummary: requestSummary(requestRows(evs)),
    logSummary: logSummary(evs),
    memory: lastMemory(evs) ?? null,
  };
}

async function getJson(path: string): Promise<any> {
  const r = await fetch(URL_BASE + path);
  return r.json();
}

const q = (params: Record<string, string | number | undefined>) =>
  "?" +
  Object.entries(params)
    .filter(([, v]) => v !== undefined)
    .map(([k, v]) => `${k}=${encodeURIComponent(String(v))}`)
    .join("&");

// Page through an endpoint with before= until `more` is false.
async function pageAll(
  path: string,
  params: Record<string, string | number | undefined>,
  listKey: "rows" | "entries",
  cursorKey: "index" | "line",
): Promise<{ items: any[]; pages: number; moreOk: boolean }> {
  const items: any[] = [];
  let before: number | undefined;
  let pages = 0;
  let moreOk = true;
  for (;;) {
    const body = await getJson(path + q({ ...params, before }));
    const list = body[listKey] as any[];
    pages++;
    items.push(...list);
    if (!body.more) break;
    if (list.length === 0) {
      moreOk = false; // `more` said there was more but the page was empty
      break;
    }
    before = list[list.length - 1][cursorKey];
    if (pages > 100) break;
  }
  return { items, pages, moreOk };
}

// Open /api/stream in notify mode and collect event names and data for `ms`.
function collectNotify(ms: number): Promise<{ event: string; data: any }[]> {
  return new Promise((resolve) => {
    const got: { event: string; data: any }[] = [];
    const sock = net.connect(PORT, "127.0.0.1", () => {
      sock.write(`GET /api/stream?name=${encodeURIComponent(BASE)}&mode=notify HTTP/1.1\r\nhost: 127.0.0.1\r\naccept: text/event-stream\r\n\r\n`);
    });
    let buf = "";
    sock.on("data", (d) => {
      buf += d.toString();
      let i;
      while ((i = buf.indexOf("\n\n")) !== -1) {
        const block = buf.slice(0, i);
        buf = buf.slice(i + 2);
        const ev = block.split("\n").find((l) => l.startsWith("event: "));
        const data = block.split("\n").find((l) => l.startsWith("data: "));
        if (ev && data) {
          try {
            got.push({ event: ev.slice(7), data: JSON.parse(data.slice(6)) });
          } catch {
            // ignore
          }
        }
      }
    });
    sock.on("error", () => {});
    setTimeout(() => {
      sock.destroy();
      resolve(got);
    }, ms);
  });
}

async function main() {
  mkdirSync(LIVE_DIR, { recursive: true });
  writeFileSync(LIVE_PATH, "");
  const seed = seedLines();

  const server = spawn(
    process.execPath,
    [
      "--import", "tsx", "backend/index.ts",
      "--host", "127.0.0.1",
      "--port", String(PORT),
      "--llama-log-file", LIVE_PATH,
      "--shard-dir", SHARD_DIR,
      "--llama-server", "http://127.0.0.1:1",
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
        up = (await fetch(`${URL_BASE}/api/health`)).ok;
      } catch {
        // not up yet
      }
    }
    ok(up, "server is up", serverLog);

    appendFileSync(LIVE_PATH, seed.join("\n") + "\n");
    // Wait until the monitor has copied every seeded line into its shards.
    let overview: any = null;
    for (let i = 0; i < 50; i++) {
      await wait(200);
      const r = await fetch(`${URL_BASE}/api/overview${q({ name: BASE })}`);
      if (r.ok) {
        overview = await r.json();
        if (overview.line >= seed.length) break;
      }
    }
    ok(overview?.line === seed.length, `overview counts all ${seed.length} seeded lines`, overview?.line);

    const indexed = indexLines(seed);
    const models = distinctModels(indexed);
    ok(models.some((m) => m.key === MAIN_MODEL) && models.some((m) => m.key === OTHER_MODEL), "the seed has both models", models);

    // ---- /api/overview equals the shared views over the same lines ----
    console.log("\n/api/overview");
    for (const modelKey of [null, MAIN_MODEL, OTHER_MODEL]) {
      const got = modelKey === null ? overview : await getJson(`/api/overview${q({ name: BASE, model: modelKey })}`);
      const want = expectedOverview(indexed, modelKey);
      const label = modelKey ?? "all models";
      for (const key of Object.keys(want) as (keyof typeof want)[]) {
        ok(same(got[key], want[key]), `${label}: ${key} matches`, { got: got[key], want: want[key] });
      }
    }
    const unknown = await getJson(`/api/overview${q({ name: BASE, model: "no-such-model", future: "x" })}`);
    ok(unknown.model === null && same(unknown.status, overview.status), "unknown model and unknown params fall back to every model");
    ok((await fetch(`${URL_BASE}/api/overview${q({ name: "missing.jsonl" })}`)).status === 404, "unknown log answers 404");

    // ---- /api/requests ----
    console.log("\n/api/requests");
    const allRows = requestRows(indexed);
    const first = await getJson(`/api/requests${q({ name: BASE, limit: 7 })}`);
    ok(same(first.rows, allRows.slice(-7).reverse()), "first page is the newest 7 rows, newest first", first.rows.map((r: any) => r.index));
    ok(first.more === true && first.newest === allRows.length, "first page says more and gives the newest index", { more: first.more, newest: first.newest });
    const rPaged = await pageAll("/api/requests", { name: BASE, limit: 7 }, "rows", "index");
    ok(rPaged.moreOk, "requests: no empty page while more was true");
    ok(same(rPaged.items.map((r) => r.index), allRows.map((r) => r.index).reverse()), `requests: before= pages cover all ${allRows.length} rows with no gap or duplicate`, rPaged.items.map((r) => r.index));
    ok(same(rPaged.items, [...allRows].reverse()), "requests: rows equal the shared requestRows output");
    const newer = await getJson(`/api/requests${q({ name: BASE, after: allRows.length - 3 })}`);
    ok(same(newer.rows.map((r: any) => r.index), [allRows.length, allRows.length - 1, allRows.length - 2]), "requests: after= returns only newer rows, newest first", newer.rows.map((r: any) => r.index));

    const mainGroup = models.find((m) => m.key === MAIN_MODEL)!;
    const mainRows = requestRows(filterByPorts(indexed, new Set(mainGroup.ports)));
    const mPaged = await pageAll("/api/requests", { name: BASE, model: MAIN_MODEL, limit: 4 }, "rows", "index");
    ok(mainRows.length > 0 && mainRows.length < allRows.length, "model filter leaves some but not all requests", { main: mainRows.length, all: allRows.length });
    ok(same(mPaged.items, [...mainRows].reverse()), "requests: model filter pages through that model's rows only");

    // ---- /api/events ----
    console.log("\n/api/events");
    const entryOf = (ev: LogEvent & { line: number }) => ({ line: ev.line, time: ev.time, kind: ev.kind, level: issueLevel(ev), summary: summarize(ev) });
    const allEntries = [...indexed].reverse().map(entryOf);
    const eFirst = await getJson(`/api/events${q({ name: BASE, kind: "all", limit: 9 })}`);
    ok(same(eFirst.entries, allEntries.slice(0, 9)), "first page is the newest 9 entries, newest first", eFirst.entries.map((e: any) => e.line));
    const ePaged = await pageAll("/api/events", { name: BASE, kind: "all", limit: 9 }, "entries", "line");
    ok(ePaged.moreOk, "events: no empty page while more was true");
    ok(same(ePaged.items, allEntries), `events: before= pages cover all ${allEntries.length} entries with no gap or duplicate`, ePaged.items.map((e) => e.line));

    const errEntries = allEntries.filter((e) => e.kind === "error");
    const errPaged = await pageAll("/api/events", { name: BASE, kind: "error", limit: 2 }, "entries", "line");
    ok(errEntries.length >= 3, "the seed has several errors", errEntries.length);
    ok(same(errPaged.items, errEntries), "events: kind=error pages through errors only", errPaged.items);

    const otherGroup = models.find((m) => m.key === OTHER_MODEL)!;
    const otherEntries = [...filterByPorts(indexed, new Set(otherGroup.ports))].reverse().map((ev) => entryOf(ev as LogEvent & { line: number }));
    const oPaged = await pageAll("/api/events", { name: BASE, model: OTHER_MODEL, limit: 10 }, "entries", "line");
    ok(otherEntries.length > 0 && same(oPaged.items, otherEntries), "events: model filter keeps that model's lines only", { got: oPaged.items.length, want: otherEntries.length });
    const eAfter = await getJson(`/api/events${q({ name: BASE, after: seed.length - 2 })}`);
    ok(same(eAfter.entries.map((e: any) => e.line), [seed.length, seed.length - 1]), "events: after= returns only newer lines", eAfter.entries.map((e: any) => e.line));

    // ---- notify stream and live catch-up ----
    console.log("\n/api/stream?mode=notify");
    const prevLine = overview.line;
    const prevNewest = first.newest;
    const stream = collectNotify(3500);
    await wait(300); // let the socket connect and baseline
    const extra = requestLines(OTHER_PORT, 99, 500_000_000)[0]; // one new prompt, still open
    appendFileSync(LIVE_PATH, extra + "\n");
    const got = await stream;
    const changed = got.filter((e) => e.event === "changed");
    ok(changed.length >= 1, "notify mode sends `changed` after a line lands", got);
    ok(changed.length > 0 && changed[changed.length - 1].data.line === prevLine + 1, "`changed` carries the newest line number", changed);
    ok(!got.some((e) => e.event === "line"), "notify mode sends no `line` events", got);

    const liveEvents = await getJson(`/api/events${q({ name: BASE, after: prevLine })}`);
    const wantNew = entryOf(indexLines([extra], prevLine + 1)[0]);
    ok(same(liveEvents.entries, [wantNew]), "events after= returns the new entry", liveEvents.entries);
    const liveRows = await getJson(`/api/requests${q({ name: BASE, after: prevNewest })}`);
    ok(liveRows.rows.length === 1 && liveRows.rows[0].index === prevNewest + 1 && liveRows.rows[0].done === false, "requests after= returns the new, still-open row", liveRows.rows);
    const liveOverview = await getJson(`/api/overview${q({ name: BASE })}`);
    ok(liveOverview.line === prevLine + 1, "overview catches up to the new line", liveOverview.line);
    ok(same(liveOverview.requestSummary, expectedOverview(indexLines([...seed, extra]), null).requestSummary), "overview request summary includes the new request");
  } finally {
    server.kill();
    await wait(100);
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
