// llama-monitoring dashboard.
//
// Talks to the log server through the small API shape:
//   GET /api/files            -> pick a file
//   GET /api/file?offset=&limit=  -> page through the file (no polling)
//   GET /api/stream?name=     -> SSE, pushes appended lines live
//
// Every line goes through parse() from ../shared/parser.ts; the panels below
// are pure functions of the resulting event list, so a live line and a paged
// line are indistinguishable to the UI.

import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";
import { parse, type LogEvent, type MemoryBreakdown } from "../shared/parser.js";

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

type FileEntry = { name: string; size: number; mtime: number };
type RawLine = { type?: string; time?: number; level?: string; msg?: string; data?: unknown };

const state = {
  files: [] as FileEntry[],
  file: null as string | null,
  events: [] as LogEvent[],
  lastStreamLine: 0,
  loading: false,
  done: false,
};

let loadToken = 0; // guards against a slow load racing a newer one

let dirty = false;
let stream: EventSource | null = null;

// Model filter: null = all models, otherwise a set of ports that share the
// same model name. Every metric reads state through events().
let activePorts: Set<number> | null = null;

function events(): LogEvent[] {
  if (activePorts == null) return state.events;
  return state.events.filter((e) => e.port != null && activePorts!.has(e.port));
}

// The distinct models in the loaded file. Ports that share a model name are
// grouped together; ports without a name are shown individually.
function distinctModels(): { key: string; label: string; ports: number[] }[] {
  const byPort = new Map<number, string>();
  for (const ev of state.events) {
    if (ev.kind !== "model" || (ev.action !== "spawn" && ev.action !== "loaded")) continue;
    const port = ev.port ?? ev.portSpawn;
    if (port == null) continue;
    if (ev.name) byPort.set(port, ev.name);
    else byPort.set(port, byPort.get(port) ?? "");
  }
  // Group by name; unnamed ports get their own group keyed by port.
  const groups = new Map<string, { label: string; ports: number[] }>();
  for (const [port, name] of [...byPort.entries()].sort((a, b) => a[0] - b[0])) {
    const key = name || `port-${port}`;
    if (!groups.has(key)) groups.set(key, { label: name || `port ${port}`, ports: [] });
    groups.get(key)!.ports.push(port);
  }
  return [...groups.entries()].map(([key, g]) => ({ key, ...g }));
}

// Rebuild the model selector from the loaded file: "all models" first, then
// one option per distinct model (grouped by name).
function populateModelSelect() {
  const sel = $("model-select") as HTMLSelectElement;
  sel.innerHTML =
    `<option value="">all models</option>` +
    distinctModels()
      .map((m) => `<option value="${m.key}">${m.label}</option>`)
      .join("");
  activePorts = null;
  sel.value = "";
}

// ---------------------------------------------------------------------------
// API
// ---------------------------------------------------------------------------

async function apiFiles(): Promise<FileEntry[]> {
  const res = await fetch("/api/files");
  if (!res.ok) throw new Error(`GET /api/files -> ${res.status}`);
  return res.json();
}

async function apiChunk(name: string, offset: number, limit: number): Promise<{ offset: number; lines: RawLine[] }> {
  const res = await fetch(`/api/file?name=${encodeURIComponent(name)}&offset=${offset}&limit=${limit}`);
  if (!res.ok) throw new Error(`GET /api/file -> ${res.status}`);
  return res.json();
}

function openStream(name: string) {
  closeStream();
  const es = new EventSource(`/api/stream?name=${encodeURIComponent(name)}`);
  es.addEventListener("line", (e) => {
    try {
      const payload = JSON.parse((e as MessageEvent).data) as { line: number } & RawLine;
      if (payload.line <= state.lastStreamLine) return;
      state.lastStreamLine = payload.line;
      const ev = parse(JSON.stringify(payload));
      if (ev) state.events.push(ev);
      markDirty();
    } catch {
      // malformed event: skip
    }
  });
  es.onerror = () => {
    // EventSource retries on its own; nothing to do.
  };
  stream = es;
}

function closeStream() {
  if (stream) {
    stream.close();
    stream = null;
  }
}

// ---------------------------------------------------------------------------
// Load a file: page through to the end, then attach the stream.
// ---------------------------------------------------------------------------

const PAGE = 5000;

async function loadFile(name: string) {
  const token = ++loadToken;
  closeStream();
  state.file = name;
  state.events = [];
  state.lastStreamLine = 0;
  state.loading = true;
  state.done = false;
  markDirty();

  try {
    let offset = 0;
    for (;;) {
      if (token !== loadToken) return;
      const chunk = await apiChunk(name, offset, PAGE);
      if (token !== loadToken) return;
      for (const line of chunk.lines) {
        const ev = parse(JSON.stringify(line));
        if (ev) state.events.push(ev);
      }
      offset = chunk.offset;
      if (chunk.lines.length < PAGE) {
        state.done = true;
        break;
      }
      markDirty(); // progress
    }
    openStream(name);
  } catch (err) {
    console.error(err);
  } finally {
    if (token === loadToken) {
      state.loading = false;
      populateModelSelect();
      markDirty();
    }
  }
}

// ---------------------------------------------------------------------------
// Derived data
// ---------------------------------------------------------------------------

function fmtBytes(n: number): string {
  if (n >= 1 << 30) return (n / (1 << 30)).toFixed(1) + " GiB";
  if (n >= 1 << 20) return (n / (1 << 20)).toFixed(1) + " MiB";
  if (n >= 1 << 10) return (n / (1 << 10)).toFixed(0) + " KiB";
  return n + " B";
}

function fmtUptime(ms: number): string {
  const s = Math.max(0, Math.floor(ms / 1000));
  const d = Math.floor(s / 86400);
  const h = Math.floor((s % 86400) / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  if (d > 0) return `${d}d ${h}h ${m}m`;
  if (h > 0) return `${h}h ${m}m ${sec}s`;
  if (m > 0) return `${m}m ${sec}s`;
  return `${sec}s`;
}

function fmtClock(ms: number): string {
  const s = Math.floor(ms / 1000);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  const p = (n: number) => String(n).padStart(2, "0");
  return `${p(h)}:${p(m)}:${p(sec)}`;
}

function fmtNum(n: number): string {
  return n.toLocaleString("en-US");
}



/**
 * Bin timing events into at most ~600 buckets and return uPlot aligned data:
 * [times[], genTps[], promptTps[]] where each series has the same length as
 * times. Missing values are null so the line has gaps rather than fake zeros.
 */
function perfSeries(): { data: (number | null)[][]; points: number } {
  const tps = events().filter(
    (e): e is Extract<LogEvent, { kind: "timing" }> => e.kind === "timing" && (e.genTps != null || e.promptTps != null)
  );
  if (tps.length === 0) return { data: [[0], [null], [null]], points: 0 };

  const t0 = tps[0].time;
  const t1 = tps[tps.length - 1].time;
  const span = Math.max(1, t1 - t0);
  const N = Math.min(600, tps.length);
  const binW = span / N;

  const times: number[] = [];
  const gen: (number | null)[] = [];
  const prompt: (number | null)[] = [];

  for (let b = 0; b < N; b++) {
    const lo = t0 + b * binW;
    const hi = t0 + (b + 1) * binW;
    let gSum = 0, gN = 0, pSum = 0, pN = 0;
    for (const ev of tps) {
      if (ev.time < lo) continue;
      if (ev.time >= hi) break;
      if (ev.genTps != null) { gSum += ev.genTps; gN++; }
      if (ev.promptTps != null) { pSum += ev.promptTps; pN++; }
    }
    times.push((lo + hi) / 2 / 1000);
    gen.push(gN ? gSum / gN : null);
    prompt.push(pN ? pSum / pN : null);
  }
  return { data: [times, gen, prompt], points: N };
}

/**
 * uPlot aligned data for the cache chart: cumulative created and restored
 * checkpoints over time, binned to at most ~600 points.
 */
function cacheSeries(): { data: (number | null)[][]; created: number; restored: number } {
  const cps = events().filter((e) => e.kind === "checkpoint");
  if (cps.length === 0) return { data: [[0], [null], [null]], created: 0, restored: 0 };

  const t0 = cps[0].time;
  const t1 = cps[cps.length - 1].time;
  const span = Math.max(1, t1 - t0);
  const N = Math.min(600, cps.length);
  const binW = span / N;

  const times: number[] = [];
  const created: (number | null)[] = [];
  const restored: (number | null)[] = [];
  let c = 0, r = 0;

  for (let b = 0; b < N; b++) {
    const lo = t0 + b * binW;
    // Last bin is inclusive on the upper end so the final event (at t1) is counted.
    const hi = b === N - 1 ? t1 + 1 : t0 + (b + 1) * binW;
    for (const ev of cps) {
      if (ev.time < lo) continue;
      if (ev.time >= hi) break;
      if (ev.action === "created") c++;
      else r++;
    }
    times.push((lo + hi) / 2 / 1000);
    created.push(c);
    restored.push(r);
  }
  return { data: [times, created, restored], created: c, restored: r };
}

/**
 * uPlot aligned data for the requests chart: cumulative request count (left
 * axis) and average prompt tokens per request (right axis) over time, binned
 * to at most ~600 points. Also returns every prompt size seen, for the median.
 */
function requestSeries(): { data: (number | null)[][]; total: number; promptTokens: number[] } {
  const reqs = events().filter(
    (e): e is Extract<LogEvent, { kind: "request" }> => e.kind === "request"
  );
  if (reqs.length === 0) return { data: [[0], [null], [null]], total: 0, promptTokens: [] };

  const t0 = reqs[0].time;
  const t1 = reqs[reqs.length - 1].time;
  const span = Math.max(1, t1 - t0);
  const N = Math.min(600, reqs.length);
  const binW = span / N;

  const times: number[] = [];
  const count: (number | null)[] = [];
  const tokens: (number | null)[] = [];
  let c = 0;

  for (let b = 0; b < N; b++) {
    const lo = t0 + b * binW;
    const hi = t0 + (b + 1) * binW;
    const lastBin = b === N - 1;
    let tokSum = 0, tokN = 0;
    for (const ev of reqs) {
      if (ev.time < lo) continue;
      // The last bin is inclusive of its right edge: the newest request sits
      // exactly at t1 (the right edge) and [lo, hi) would drop it.
      if (lastBin ? ev.time > hi : ev.time >= hi) break;
      c++;
      if (ev.promptTokens != null) { tokSum += ev.promptTokens; tokN++; }
    }
    times.push((lo + hi) / 2 / 1000);
    count.push(c);
    tokens.push(tokN ? tokSum / tokN : null);
  }
  return {
    data: [times, count, tokens],
    total: c,
    promptTokens: reqs.map((r) => r.promptTokens).filter((t): t is number => t != null),
  };
}

// One row in the per-request table: a "new prompt" line opens a request, the
// timing lines that follow it (prompt eval / eval / total time / draft
// acceptance) fill in the numbers, and the "stop processing" line closes it.
// The task id is not a reliable key (it resets to 0 in single-slot runs), so
// requests are stitched in file order: each request takes the timing events
// between its "new prompt" and its "stop processing".
type RequestRow = {
  index: number;
  time: number;
  promptTokens?: number;
  nCtxSlot?: number;
  prefillTps?: number;
  prefillMs?: number;
  genTps?: number;
  genTokens?: number;
  totalMs?: number;
  draftAcceptance?: number;
  done: boolean;
  truncated: boolean;
};

function requestRows(): RequestRow[] {
  const evs = events();
  const N = evs.length;
  const rows: RequestRow[] = [];
  let cur: RequestRow | null = null;
  let i = 0;
  let idx = 0;
  while (i < N) {
    const ev = evs[i];
    if (ev.kind === "request") {
      cur = {
        index: ++idx,
        time: ev.time,
        promptTokens: ev.promptTokens,
        nCtxSlot: ev.nCtxSlot,
        done: false,
        truncated: false,
      };
      rows.push(cur);
      i++;
      continue;
    }
    if (ev.kind === "timing" && cur) {
      if (ev.promptTps != null) { cur.prefillTps = ev.promptTps; }
      if (ev.genTps != null) { cur.genTps = ev.genTps; cur.genTokens = ev.nTokens; }
      if (ev.totalMs != null) { cur.totalMs = ev.totalMs; }
      if (ev.draftAcceptance != null) { cur.draftAcceptance = ev.draftAcceptance; }
      i++;
      continue;
    }
    if (ev.kind === "requestDone" && cur) {
      cur.done = true;
      cur.truncated = ev.truncated;
      cur = null;
      i++;
      continue;
    }
    i++;
  }
  return rows;
}

/**
 * Summary of the per-request rows: counts and medians of the numeric columns.
 * Medians are taken over the rows that actually have a value for that column
 * (a request with no closing timing block contributes nothing to it).
 */
function requestSummary(rows: RequestRow[]): {
  total: number;
  done: number;
  truncated: number;
  promptMedian?: number;
  prefillMedian?: number;
  genMedian?: number;
  draftMedian?: number;
  totalMedian?: number;
} {
  const med = (vals: number[]) => median(vals);
  return {
    total: rows.length,
    done: rows.filter((r) => r.done).length,
    truncated: rows.filter((r) => r.truncated).length,
    promptMedian: med(rows.map((r) => r.promptTokens).filter((v): v is number => v != null)),
    prefillMedian: med(rows.map((r) => r.prefillTps).filter((v): v is number => v != null)),
    genMedian: med(rows.map((r) => r.genTps).filter((v): v is number => v != null)),
    draftMedian: med(rows.map((r) => r.draftAcceptance).filter((v): v is number => v != null)),
    totalMedian: med(rows.map((r) => r.totalMs).filter((v): v is number => v != null)),
  };
}

/**
 * uPlot aligned data for the prompt cache chart: MiB used over time (step
 * line: the last reported value in each bin), binned to at most ~600 points.
 * Also returns the latest value, the peak and the limit from the state lines.
 */
function cacheStateSeries(): { data: (number | null)[][]; now?: number; peak?: number; limit?: number } {
  const cs = events().filter(
    (e): e is Extract<LogEvent, { kind: "cacheState" }> => e.kind === "cacheState"
  );
  if (cs.length === 0) return { data: [[0], [null]] };

  let now: number | undefined;
  let peak: number | undefined;
  let limit: number | undefined;
  for (const ev of cs) {
    now = ev.usedMib;
    if (peak == null || ev.usedMib > peak) peak = ev.usedMib;
    if (ev.limitMib != null) limit = ev.limitMib;
  }

  const t0 = cs[0].time;
  const t1 = cs[cs.length - 1].time;
  const span = Math.max(1, t1 - t0);
  const N = Math.min(600, cs.length);
  const binW = span / N;

  const times: number[] = [];
  const used: (number | null)[] = [];
  for (let b = 0; b < N; b++) {
    const lo = t0 + b * binW;
    const hi = t0 + (b + 1) * binW;
    let last: number | null = null;
    for (const ev of cs) {
      if (ev.time < lo) continue;
      if (ev.time >= hi) break;
      last = ev.usedMib;
    }
    times.push((lo + hi) / 2 / 1000);
    used.push(last);
  }
  return { data: [times, used], now, peak, limit };
}

function median(nums: number[]): number | undefined {
  if (nums.length === 0) return undefined;
  const s = [...nums].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return s.length % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2;
}

function lastMemory(): MemoryBreakdown | undefined {
  const evs = events();
  for (let i = evs.length - 1; i >= 0; i--) {
    const ev = evs[i];
    if (ev.kind === "memory") return ev.breakdown;
  }
  return undefined;
}

type Issue = { ev: LogEvent; time: number; kind: LogEvent["kind"]; level: "error" | "warning" | "neutral"; summary: string };

/** One-line summary of an event's content: the message for errors/warnings,
 *  the key numbers for everything else. */
function summarize(ev: LogEvent): string {
  switch (ev.kind) {
    case "error":
    case "warning":
      return ev.message;
    case "timing": {
      const parts: string[] = [];
      if (ev.genTps != null) parts.push(`${ev.genTps.toFixed(1)} gen t/s`);
      if (ev.promptTps != null) parts.push(`${ev.promptTps.toFixed(0)} prompt t/s`);
      if (ev.totalMs != null) parts.push(`${ev.totalMs.toFixed(0)} ms total`);
      if (ev.draftAcceptance != null) parts.push(`draft ${(ev.draftAcceptance * 100).toFixed(0)}%`);
      if (ev.tg != null) parts.push(`${ev.tg.toFixed(1)} t/s`);
      if (ev.nTokens != null) parts.push(`${ev.nTokens} tok`);
      return parts.join(" · ") || "timing";
    }
    case "checkpoint":
      return `${ev.action} checkpoint${ev.index != null ? ` ${ev.index}/${ev.maxIndex ?? "?"}` : ""}` +
        (ev.nTokens != null ? ` · ${ev.nTokens} tok` : "") +
        (ev.sizeMib != null ? ` · ${ev.sizeMib} MiB` : "");
    case "memory": {
      const devices = ev.breakdown.rows.filter((r) => r.kind === "device").length;
      return `memory breakdown · ${ev.breakdown.unit} · ${devices} device(s)`;
    }
    case "model":
      return ev.action === "spawn"
        ? `spawn ${ev.name ?? ""}${ev.portSpawn != null ? ` on :${ev.portSpawn}` : ""}`
        : ev.action;
    case "request":
      return `slot ${ev.slotId ?? "?"} · task ${ev.taskId ?? "?"}` +
        (ev.nCtxSlot != null ? ` · ctx ${ev.nCtxSlot}` : "") +
        (ev.promptTokens != null ? ` · ${ev.promptTokens} prompt tok` : "");
    case "cacheState":
      return `${ev.prompts} prompts · ${ev.usedMib} MiB` +
        (ev.limitMib != null ? ` / ${ev.limitMib} MiB limit` : "");
    case "cacheEntry":
      return `${ev.address} · ${ev.tokens} tok · ${ev.checkpoints} ckpt · ${ev.sizeMib} MiB`;
    case "slotSelect":
      return `slot ${ev.slotId ?? "?"} by ${ev.by}` +
        (ev.fSimBest != null ? ` · sim ${ev.fSimBest.toFixed(3)}` : "") +
        (ev.fKeep != null ? ` · keep ${ev.fKeep.toFixed(3)}` : "") +
        (ev.nTokens != null ? ` · ${ev.nTokens} tok` : "");
    case "fullReprocess":
      return `slot ${ev.slotId ?? "?"} · task ${ev.taskId ?? "?"} · full re-process`;
    case "requestDone":
      return `stop processing${ev.nTokens != null ? ` · ${ev.nTokens} tok` : ""}` +
        (ev.truncated ? " · truncated" : "");
    case "startup":
    case "shutdown":
      return ev.detail;
  }
}

function issues(): Issue[] {
  const out: Issue[] = [];
  for (const ev of state.events) {
    out.push({
      ev,
      time: ev.time,
      kind: ev.kind,
      level: ev.kind === "error" ? "error" : ev.kind === "warning" ? "warning" : "neutral",
      summary: summarize(ev),
    });
  }
  return out;
}

// ---------------------------------------------------------------------------
// Charts
// ---------------------------------------------------------------------------

function timeFmt(sec: number): string {
  const s = Math.floor(sec);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const p = (n: number) => String(n).padStart(2, "0");
  return h > 0 ? `${h}:${p(m)}` : `${p(m)}:${p(s % 60)}`;
}

/** uPlot AlignedData: each series is a Float64Array of the same length as times. */
function aligned(series: (number | null)[][]): Float64Array[] {
  return series.map((s) => Float64Array.from(s, (v) => (v == null ? NaN : v)));
}

function measureChart(el: HTMLElement): { width: number; height: number } {
  return {
    width: Math.max(120, el.clientWidth - 4),
    height: Math.max(160, el.clientHeight - 10),
  };
}

type SeriesDef = {
  label: string;
  stroke?: string;
  width?: number;
  fill?: string;
  points?: { size?: number };
  scale?: "left" | "right";
};

type ChartOptions = {
  scales?: uPlot.Options["scales"];
  leftStroke?: string;
  rightStroke?: string;
};

/** Shared uPlot config: time axis, left axis, optional right axis, legend, cursor. */
function makeChart(el: HTMLElement, series: SeriesDef[], opts: ChartOptions = {}): ChartItem {
  const { width, height } = measureChart(el);
  const axes: uPlot.Options["axes"] = [
    {
      space: 60,
      values: (self, splits) => splits.map((v) => timeFmt(v)),
      grid: { stroke: "#232a3d", width: 1 },
      ticks: { stroke: "#232a3d" },
      font: "11px ui-monospace, monospace",
      stroke: "#8b93a7",
    },
    {
      space: 44,
      grid: { stroke: "#232a3d", width: 1 },
      ticks: { stroke: "#232a3d" },
      font: "11px ui-monospace, monospace",
      stroke: opts.leftStroke ?? "#8b93a7",
    },
  ];
  if (opts.rightStroke) {
    axes.push({
      // 56 instead of 44: uPlot reserves exactly the widest label's width,
      // but not the gap between the axis line and the label, so wide
      // values overflow the card edge and get clipped.
      space: 56,
      scale: "right",
      side: 3,
      grid: { show: false },
      ticks: { stroke: "#232a3d" },
      font: "11px ui-monospace, monospace",
      stroke: opts.rightStroke,
    });
  }
  return {
    chart: new uPlot(
      {
        width,
        height,
        series,
        scales: opts.scales,
        axes,
        legend: { show: true },
        cursor: { drag: { x: true, y: false } },
      },
      aligned([[0], ...series.map(() => [null])]),
      el
    ),
    el,
  };
}

/** Resize every chart to its container's current size. */
function resizeCharts() {
  for (const { chart, el } of charts) chart.setSize(measureChart(el));
}

type ChartItem = { chart: uPlot; el: HTMLElement };
let charts: ChartItem[] = [];

/** Right scale pinned to zero: the range is [0, max*1.1]. */
const rightScaleFromZero = {
  auto: true,
  range: (self: uPlot, min: number, max: number): [number, number] => [0, (max - min) * 1.1 + min],
};

function makeCharts() {
  charts = [
    makeChart(
      $("perf-chart"),
      [
        { label: "t" },
        { label: "gen t/s", stroke: "#5eead4", width: 1.5, fill: "rgba(94,234,212,0.08)", points: { size: 0 }, scale: "left" },
        { label: "prompt t/s", stroke: "#818cf8", width: 1.5, points: { size: 0 }, scale: "right" },
      ],
      { scales: { left: { auto: true }, right: rightScaleFromZero }, leftStroke: "#5eead4", rightStroke: "#818cf8" }
    ),
    makeChart(
      $("cache-chart"),
      [
        { label: "t" },
        { label: "created", stroke: "#5eead4", width: 1.5, points: { size: 0 } },
        { label: "restored", stroke: "#f59e0b", width: 1.5, points: { size: 0 } },
      ]
    ),
    makeChart(
      $("requests-chart"),
      [
        { label: "t" },
        { label: "requests", stroke: "#5eead4", width: 1.5, points: { size: 0 }, scale: "left" },
        { label: "prompt tokens (avg)", stroke: "#818cf8", width: 1.5, points: { size: 0 }, scale: "right" },
      ],
      { scales: { left: { auto: true }, right: rightScaleFromZero }, leftStroke: "#5eead4", rightStroke: "#818cf8" }
    ),
    makeChart(
      $("requests-cache-chart"),
      [
        { label: "t" },
        { label: "MiB used", stroke: "#f59e0b", width: 1.5, points: { size: 0 } },
      ],
      { leftStroke: "#f59e0b" }
    ),
  ];
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

const $ = (id: string) => document.getElementById(id) as HTMLElement;

let errorFilter: "all" | LogEvent["kind"] = "all";

function renderStatus() {
  const gpus = new Map<string, number>();
  let genSum = 0, genN = 0;
  let promptSum = 0, promptN = 0;
  let draftSum = 0, draftN = 0;
  let cacheCreated = 0;
  let cacheRestored = 0;
  let peakBreakdown: MemoryBreakdown | undefined;

  for (const ev of events()) {
    switch (ev.kind) {
      case "memory":
        // Use the breakdown with the highest total self (model loaded), not
        // just the last one — a later breakdown may be from an unloaded state.
        const total = ev.breakdown.rows.reduce((s, r) => s + r.self, 0);
        if (!peakBreakdown || total > peakBreakdown.rows.reduce((s, r) => s + r.self, 0)) {
          peakBreakdown = ev.breakdown;
        }
        break;
      case "timing":
        if (ev.genTps != null) { genSum += ev.genTps; genN++; }
        if (ev.promptTps != null) { promptSum += ev.promptTps; promptN++; }
        if (ev.draftAcceptance != null) { draftSum += ev.draftAcceptance; draftN++; }
        break;
      case "checkpoint":
        if (ev.action === "created") cacheCreated++;
        else cacheRestored++;
        break;
      default:
        break;
    }
  }
  const genTps = genN > 0 ? genSum / genN : undefined;
  const promptTps = promptN > 0 ? promptSum / promptN : undefined;
  const draft = draftN > 0 ? draftSum / draftN : undefined;

  const cacheTotal = cacheCreated + cacheRestored;
  const cacheHitRate = cacheTotal > 0 ? (cacheRestored / cacheTotal) * 100 : 0;
  const cacheMissRate = cacheTotal > 0 ? (cacheCreated / cacheTotal) * 100 : 0;

  // GPUS and mem used come from the peak breakdown (model loaded).
  let memUsed = 0;
  for (const row of peakBreakdown?.rows ?? []) {
    if (row.kind === "device") {
      const name = row.description ?? row.name;
      gpus.set(name, (gpus.get(name) ?? 0) + 1);
    }
    // self = model + context + compute + anything else the device holds.
    memUsed += row.self;
  }

  $("st-gpus").textContent = gpus.size
    ? [...gpus].map(([name, count]) => (count > 1 ? `${count} × ${name}` : name)).join(" · ")
    : "—";
  $("st-gen").textContent = genTps != null ? genTps.toFixed(1) : "—";
  $("st-prompt").textContent = promptTps != null ? promptTps.toFixed(0) : "—";
  $("st-draft").textContent = draft != null ? (draft * 100).toFixed(1) + "%" : "—";
  $("st-cache-hit").textContent = cacheTotal > 0 ? cacheHitRate.toFixed(1) + "%" : "—";
  $("st-cache-miss").textContent = cacheTotal > 0 ? cacheMissRate.toFixed(1) + "%" : "—";
  $("st-mem").textContent = memUsed > 0 ? fmtBytes(memUsed * 1024 * 1024) : "—";
}

function render() {
  dirty = false;

  // Status card (performance page).
  renderStatus();

  // Performance chart.
  const perf = perfSeries();
  if (charts[0]) charts[0].chart.setData(aligned(perf.data));
  $("perf-meta").textContent = state.file == null ? "— no file loaded —" : `${fmtNum(perf.points)} points`;

  // Cache chart.
  const cache = cacheSeries();
  if (charts[1]) charts[1].chart.setData(aligned(cache.data));
  const hitRate = cache.created + cache.restored > 0 ? (cache.restored / (cache.created + cache.restored)) * 100 : 0;
  $("cache-meta").textContent =
    state.file == null
      ? "— no file loaded —"
      : `${fmtNum(cache.created)} created · ${fmtNum(cache.restored)} restored · hit rate ${hitRate.toFixed(1)}%`;

  // Requests chart + meta.
  const reqs = requestSeries();
  if (charts[2]) charts[2].chart.setData(aligned(reqs.data));
  const lcp = events().filter((e) => e.kind === "slotSelect" && e.by === "lcp").length;
  const lru = events().filter((e) => e.kind === "slotSelect" && e.by === "lru").length;
  const reuseTotal = lcp + lru;
  const med = median(reqs.promptTokens);
  $("requests-meta").textContent =
    state.file == null
      ? "— no file loaded —"
      : `${fmtNum(reqs.total)} requests · median prompt ${med != null ? fmtNum(Math.round(med)) : "—"} tok` +
        (reuseTotal > 0 ? ` · prefix reuse ${((lcp / reuseTotal) * 100).toFixed(1)}%` : "");

  // Per-request table.
  renderRequestTable();

  // Prompt cache chart + meta.
  const cs = cacheStateSeries();
  if (charts[3]) charts[3].chart.setData(aligned(cs.data));
  $("requests-cache-meta").textContent =
    state.file == null
      ? "— no file loaded —"
      : cs.now != null
        ? `now ${fmtNum(Math.round(cs.now))} MiB · peak ${cs.peak != null ? fmtNum(Math.round(cs.peak)) : "—"} MiB` +
          (cs.limit != null ? ` · limit ${fmtNum(Math.round(cs.limit))} MiB` : "")
        : "no cache state lines in this file";

  // Memory table.
  const mem = lastMemory();
  const memBody = $("mem-body") as HTMLTableSectionElement;
  if (!mem) {
    memBody.innerHTML = `<tr><td colspan="6" class="empty">no fit_memory_breakdown in this file yet</td></tr>`;
  } else {
    memBody.innerHTML = mem.rows
      .map(
        (r) => `<tr>
          <td>${r.kind === "device" ? r.name : r.name}</td>
          <td>${r.description ?? "—"}</td>
          <td class="num">${r.model.toLocaleString("en-US")}</td>
          <td class="num">${r.context.toLocaleString("en-US")}</td>
          <td class="num">${r.compute.toLocaleString("en-US")}</td>
          <td class="num">${r.unaccounted != null ? r.unaccounted.toLocaleString("en-US") : "—"}</td>
        </tr>`
      )
      .join("");
    $("mem-meta").textContent = `unit: ${mem.unit} · ${mem.rows.filter((r) => r.kind === "device").length} devices + host`;
  }

  // Errors / warnings.
  renderIssues();

  // Logs summary strip.
  renderLogSummary();
}

const KIND_ORDER: LogEvent["kind"][] = [
  "timing",
  "checkpoint",
  "memory",
  "model",
  "request",
  "requestDone",
  "cacheState",
  "cacheEntry",
  "slotSelect",
  "fullReprocess",
  "startup",
  "shutdown",
  "error",
  "warning",
];

const KIND_LABEL: Record<LogEvent["kind"], string> = {
  timing: "timing",
  checkpoint: "ckpt",
  memory: "memory",
  model: "model",
  request: "req",
  requestDone: "done",
  cacheState: "cache stats",
  cacheEntry: "cache hit",
  slotSelect: "slot",
  fullReprocess: "reproc",
  startup: "start",
  shutdown: "stop",
  error: "error",
  warning: "warn",
};

// ---------------------------------------------------------------------------
// Scroll loader: show the newest batch of entries, append older batches as the
// user scrolls near the bottom, and end with a "start of log" marker. One
// instance per container; call setData() whenever the data or filter changes to
// reset back to the newest batch. Works for both the requests table (append rows
// into the tbody, listen to the table's scroll) and the logs list (append into
// the list itself).
// ---------------------------------------------------------------------------

const SCROLL_BATCH = 200;

function makeScrollLoader(
  scrollEl: HTMLElement,
  appendEl: HTMLElement,
  renderMarker: () => string,
) {
  let entries: unknown[] = [];
  let renderBatch: (batch: unknown[]) => string = () => "";
  let shown = 0;
  let attached = false;

  const nearBottom = () =>
    scrollEl.scrollTop + scrollEl.clientHeight >= scrollEl.scrollHeight - 80;

  const appendNext = () => {
    if (shown >= entries.length) return;
    const end = Math.min(shown + SCROLL_BATCH, entries.length);
    appendEl.insertAdjacentHTML("beforeend", renderBatch(entries.slice(shown, end)));
    shown = end;
    if (shown >= entries.length) {
      appendEl.insertAdjacentHTML("beforeend", renderMarker());
    }
  };

  // Keep appending while the container is still short and more entries remain,
  // so a short first batch fills the viewport before waiting for a scroll.
  const handleScroll = () => {
    while (shown < entries.length && nearBottom()) appendNext();
  };

  const setData = (
    nextEntries: unknown[],
    nextRenderBatch: (batch: unknown[]) => string,
  ) => {
    entries = nextEntries;
    renderBatch = nextRenderBatch;
    if (!attached) {
      scrollEl.addEventListener("scroll", handleScroll, { passive: true });
      attached = true;
    }
    shown = 0;
    appendEl.innerHTML = "";
    if (entries.length === 0) return;
    appendNext();
    handleScroll();
  };

  return { setData };
}

function renderIssues() {
  const all = issues();
  const filtered = errorFilter === "all" ? all : all.filter((i) => i.kind === errorFilter);

  // Filter buttons (counts now live in the summary strip above).
  for (const kind of ["all", ...KIND_ORDER] as const) {
    const btn = document.getElementById(`f-${kind}`);
    if (btn) {
      btn.textContent = kind === "all" ? "all" : KIND_LABEL[kind];
      btn.classList.toggle("active", errorFilter === kind);
    }
  }

  const list = $("issue-list");
  if (filtered.length === 0) {
    list.innerHTML = `<div class="empty">${state.file == null ? "no file loaded" : "nothing matches this filter"}</div>`;
    return;
  }
  // Newest first: the newest entries lead, and scrolling down appends older
  // batches until the whole filtered set is shown. The filter buttons and the
  // summary strip above are computed over the full filtered set regardless of
  // how many entries are visible.
  const newestFirst = [...filtered].reverse();
  const entryHtml = (i: Issue) => `<div class="issue ${i.level}">
          <span class="issue-time">${fmtClock(i.time)}</span>
          <span class="issue-cat kind-${i.kind}">${KIND_LABEL[i.kind]}</span>
          <span class="issue-msg">${escapeHtml(i.summary)}</span>
        </div>`;
  // Re-armed on every render (file load, live line, filter change), which
  // resets the list back to the newest batch.
  getIssueScroll().setData(newestFirst, (batch) =>
    (batch as Issue[]).map(entryHtml).join(""),
  );
}

// The list (div#issue-list) is what scrolls (flex + overflow-y), so the loader
// listens to it and appends entries into it directly. Created lazily because
// the $() helper is defined later in the module.
let issueScroll: ReturnType<typeof makeScrollLoader> | null = null;
function getIssueScroll() {
  if (!issueScroll) {
    const list = $("issue-list");
    issueScroll = makeScrollLoader(list, list, () => `<div class="log-start">start of log</div>`);
  }
  return issueScroll;
}

// The table (table.req) is what scrolls (max-height + overflow-y), so the
// loader listens to the table and appends rows into its tbody. Created lazily
// because the $() helper is defined later in the module.
let reqScroll: ReturnType<typeof makeScrollLoader> | null = null;
function getReqScroll() {
  if (!reqScroll) {
    const body = $("req-body");
    const table = body.closest("table") as HTMLElement;
    reqScroll = makeScrollLoader(table, body, () => `<tr class="req-start"><td colspan="8">start of log</td></tr>`);
  }
  return reqScroll;
}

function renderRequestTable() {
  const body = $("req-body") as HTMLTableSectionElement;
  const meta = $("req-table-meta");
  if (state.file == null) {
    body.innerHTML = `<tr><td colspan="8" class="empty">no file loaded</td></tr>`;
    meta.textContent = "";
    renderRequestSummary(null);
    return;
  }
  const rows = requestRows();
  // The log's `time` is ms since the instance started, so the first request's
  // time is the offset to subtract to show "elapsed since log start".
  const t0 = rows.length > 0 ? rows[0].time : 0;
  if (rows.length === 0) {
    body.innerHTML = `<tr><td colspan="8" class="empty">no requests in this file</td></tr>`;
    meta.textContent = "";
    renderRequestSummary(null);
    return;
  }
  const s = requestSummary(rows);
  meta.textContent = `${fmtNum(s.total)} requests · ${fmtNum(s.done)} completed` +
    (s.truncated > 0 ? ` · ${fmtNum(s.truncated)} truncated` : "");
  renderRequestSummary(s);

  // Newest first: the newest requests lead, and scrolling down appends older
  // batches until the whole set is shown. The summary above is computed over
  // all rows regardless of how many are visible.
  const cell = (v: string | number | null | undefined, cls = "") =>
    v == null ? `<td class="num ${cls}">—</td>` : `<td class="num ${cls}">${v}</td>`;
  const rowHtml = (r: RequestRow) => {
    const prefill = r.prefillTps != null ? Math.round(r.prefillTps).toLocaleString("en-US") : null;
    const gen = r.genTps != null ? r.genTps.toFixed(1) : null;
    const total = r.totalMs != null ? Math.round(r.totalMs / 1000).toLocaleString("en-US") : null;
    const draft = r.draftAcceptance != null ? (r.draftAcceptance * 100).toFixed(0) + "%" : null;
    const status = r.truncated ? "truncated" : r.done ? "done" : "running";
    return `<tr class="${status}">
        <td class="num">${r.index}</td>
        <td>${fmtClock(r.time - t0)}</td>
        ${cell(r.promptTokens != null ? r.promptTokens.toLocaleString("en-US") : null)}
        ${cell(prefill)}
        ${cell(gen)}
        ${cell(total)}
        ${cell(draft)}
        <td class="status ${status}">${status}</td>
      </tr>`;
  };
  getReqScroll().setData([...rows].reverse(), (batch) =>
    (batch as RequestRow[]).map(rowHtml).join(""),
  );
}

function renderRequestSummary(s: ReturnType<typeof requestSummary> | null) {
  const set = (id: string, v: string) => { $(id).textContent = v; };
  if (!s) {
    for (const id of ["rs-total", "rs-prompt", "rs-prefill", "rs-gen", "rs-draft", "rs-totaltime", "rs-trunc"])
      set(id, "—");
    set("rs-total-sub", "in this file");
    return;
  }
  set("rs-total", fmtNum(s.total));
  const donePct = s.total > 0 ? Math.round((s.done / s.total) * 100) : 0;
  const parts = [`${fmtNum(s.done)} finished`];
  if (s.truncated > 0) parts.push(`${fmtNum(s.truncated)} truncated`);
  set("rs-total-sub", parts.join(" · "));
  set("rs-prompt", s.promptMedian != null ? fmtNum(Math.round(s.promptMedian)) : "—");
  set("rs-prefill", s.prefillMedian != null ? fmtNum(Math.round(s.prefillMedian)) : "—");
  set("rs-gen", s.genMedian != null ? s.genMedian.toFixed(1) : "—");
  set("rs-draft", s.draftMedian != null ? (s.draftMedian * 100).toFixed(0) + "%" : "—");
  set("rs-totaltime", s.totalMedian != null ? fmtNum(Math.round(s.totalMedian / 1000)) + "s" : "—");
  set("rs-trunc", s.truncated > 0 ? fmtNum(s.truncated) : "0");
}

function renderLogSummary() {
  const set = (id: string, v: string) => { $(id).textContent = v; };
  if (state.file == null) {
    for (const id of ["ls-errors", "ls-warnings", "ls-ooms", "ls-restarts", "ls-cache", "ls-total"])
      set(id, "—");
    $("ls-cache-sub").textContent = "restored / all checkpoints";
    return;
  }
  const evs = events();

  let errors = 0;
  let warnings = 0;
  let ooms = 0;
  let restarts = 0;
  let cacheCreated = 0;
  let cacheRestored = 0;
  let requests = 0;
  for (const ev of evs) {
    if (ev.kind === "error") {
      errors++;
      if (ev.category === "oom") ooms++;
    } else if (ev.kind === "warning") {
      warnings++;
      if (ev.category === "oom") ooms++;
    } else if (ev.kind === "model" && ev.action === "spawn") {
      restarts++;
    } else if (ev.kind === "checkpoint") {
      if (ev.action === "created") cacheCreated++;
      else cacheRestored++;
    } else if (ev.kind === "request") {
      requests++;
    }
  }
  const cacheTotal = cacheCreated + cacheRestored;
  set("ls-errors", fmtNum(errors));
  set("ls-warnings", fmtNum(warnings));
  set("ls-ooms", fmtNum(ooms));
  set("ls-restarts", fmtNum(restarts));
  set("ls-cache", cacheRestored > 0 ? fmtNum(cacheRestored) : "—");
  $("ls-cache-sub").textContent = cacheTotal > 0
    ? `restored / ${fmtNum(cacheTotal)} checkpoints`
    : "restored / all checkpoints";
  set("ls-total", fmtNum(evs.length));
}

function escapeHtml(s: string): string {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

function markDirty() {
  if (dirty) return;
  dirty = true;
  requestAnimationFrame(render);
}

// ---------------------------------------------------------------------------
// Live page: the model LIST arrives over the router's status stream
// (SSE, /api/live/models-sse); each status event triggers one re-fetch of
// /api/live/models for the authoritative list. The per-model NUMBERS are
// still fetched on a timer, because they are live gauges, not events.
// The router may be down or not configured at all; both are shown as a
// plain message instead of an error, and the connection keeps retrying.
// ---------------------------------------------------------------------------

type LiveModel = {
  id: string;
  status?: {
    value?: string;
    failed?: boolean;
    exit_code?: number;
    args?: string[];
    preset?: string;
  };
  architecture?: { input_modalities?: string[]; output_modalities?: string[] };
  meta?: { n_params?: number; size?: number; ftype?: string; n_ctx?: number };
};

type LiveDetail = {
  gen: number | null;
  prompt: number | null;
  draft: number | null;
  ctxMax: number | null;
  processing: number | null;
  deferred: number | null;
};

const liveState = {
  models: [] as LiveModel[],
  detail: new Map<string, LiveDetail>(),
  error: null as string | null,
  // Model ids whose args detail row is expanded. Kept across re-renders so
  // the 5s metrics refresh doesn't collapse a row the user opened.
  openArgs: new Set<string>(),
};

// The proxy answers 503 {error:"not configured"} when --llama-server is unset
// and 502 {error:"router not reachable: ..."} when the router is down or slow.
// Both are states to display, not exceptions to log.
class LiveApiError extends Error {}

async function liveFetch(url: string, kind: "json" | "text"): Promise<unknown> {
  const res = await fetch(url);
  if (!res.ok) {
    const body = (await res.json().catch(() => null)) as { error?: string } | null;
    const message = body?.error ?? `GET ${url} -> ${res.status}`;
    if (res.status === 503 || res.status === 502) throw new LiveApiError(message);
    throw new Error(message);
  }
  return kind === "text" ? (await res.text()) : (await res.json());
}

/** Parse Prometheus text into name -> value, ignoring HELP/TYPE and labels. */
function parsePrometheus(text: string): Record<string, number> {
  const out: Record<string, number> = {};
  for (const line of text.split("\n")) {
    if (!line || line.startsWith("#")) continue;
    const m = line.match(/^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^}]*\})?\s+(-?[0-9.eE+]+)\s*$/);
    if (!m) continue;
    const v = Number(m[2]);
    if (Number.isFinite(v)) out[m[1]] = v;
  }
  return out;
}

function liveDetailFrom(model: LiveModel, metricsText: string): LiveDetail {
  const m = parsePrometheus(metricsText);
  // The router namespaces every metric with "llamacpp:", so the parsed keys
  // carry that prefix; look them up by the full name.
  const draft = m["llamacpp:spec_decode_num_draft_tokens_total"] ?? 0;
  const accepted = m["llamacpp:spec_decode_num_accepted_tokens_total"] ?? 0;
  return {
    gen: m["llamacpp:predicted_tokens_seconds"] ?? null,
    prompt: m["llamacpp:prompt_tokens_seconds"] ?? null,
    draft: draft > 0 ? accepted / draft : null,
    ctxMax: m["llamacpp:n_tokens_max"] ?? null,
    processing: m["llamacpp:requests_processing"] ?? null,
    deferred: m["llamacpp:requests_deferred"] ?? null,
  };
}

function isLiveFailed(m: LiveModel): boolean {
  return m.status?.failed === true || m.status?.value === "failed";
}

// The model list arrives over SSE, but the per-model numbers (metrics) are
// live gauges, so they stay on a timer.
const LIVE_METRICS_MS = 5000;
const LIVE_SSE_RETRY_MS = 3000;
let liveTimer: number | null = null; // metrics timer
let liveBusy = false; // a slow metrics pass is still running; skip this tick
let liveSource: EventSource | null = null;
let liveSseRetry: number | null = null;
let liveListPending = false; // a list re-fetch is already running
let liveListQueued = false; // an event arrived while that re-fetch ran

/** Fetch the authoritative model list and re-render. */
async function liveFetchModels() {
  try {
    const body = (await liveFetch("/api/live/models", "json")) as { models?: LiveModel[] };
    liveState.models = body.models ?? [];
    liveState.error = null;
  } catch (err) {
    liveState.error = err instanceof Error ? err.message : String(err);
    liveState.models = [];
    liveState.detail.clear();
  }
  renderLive();
}

/** Refresh the per-model numbers for every loaded model. */
async function liveRefreshMetrics() {
  if (liveBusy || liveState.error) return;
  liveBusy = true;
  try {
    const loaded = liveState.models.filter((m) => m.status?.value === "loaded");
    await Promise.all(
      loaded.map(async (m) => {
        const q = encodeURIComponent(m.id);
        try {
          // The router 400s /metrics and /slots without the model name, so
          // both are fetched per model; a failure here keeps the previous
          // numbers (or shows "—") rather than blanking the whole page.
          const metricsText = (await liveFetch(`/api/live/metrics?model=${q}`, "text")) as string;
          liveState.detail.set(m.id, liveDetailFrom(m, metricsText));
        } catch {
          // keep whatever we had last time
        }
      })
    );
    for (const id of [...liveState.detail.keys()]) {
      if (!loaded.some((m) => m.id === id)) liveState.detail.delete(id);
    }
  } finally {
    liveBusy = false;
    renderLive();
  }
}

/**
 * A status event means the list may have changed, so re-fetch it once.
 * Events can arrive in bursts (the router pushes one per model on startup),
 * so while a re-fetch is running, extra events just set a flag and a single
 * follow-up re-fetch happens when the current one finishes.
 */
function liveOnStatusEvent() {
  if (liveListPending) {
    liveListQueued = true;
    return;
  }
  liveListPending = true;
  void (async () => {
    try {
      await liveFetchModels();
    } finally {
      liveListPending = false;
      if (liveListQueued) {
        liveListQueued = false;
        void liveOnStatusEvent();
      }
    }
  })();
}

function closeLiveSource() {
  if (liveSource) {
    liveSource.close();
    liveSource = null;
  }
}

function startLiveSse() {
  closeLiveSource();
  if (liveSseRetry != null) {
    clearTimeout(liveSseRetry);
    liveSseRetry = null;
  }
  const source = new EventSource("/api/live/models-sse");
  liveSource = source;
  source.addEventListener("model_status", liveOnStatusEvent);
  source.onopen = () => {
    // The stream is (re)established. The router is quiet while the fleet is
    // stable, so after a reconnect no event may ever come: clear the
    // reconnect banner and re-sync the list ourselves.
    if (liveState.error) {
      liveState.error = null;
      void liveFetchModels();
    }
  };
  source.onerror = () => {
    // EventSource reconnects by itself, but the proxy ends the stream when
    // the router is down, so it would sit silent; close it and retry on our
    // own so the banner reflects reality and the retry is predictable.
    closeLiveSource();
    liveState.error = "router status stream lost — reconnecting";
    renderLive();
    liveSseRetry = window.setTimeout(startLiveSse, LIVE_SSE_RETRY_MS);
  };
}

function startLivePolling() {
  stopLivePolling();
  startLiveSse();
  void liveFetchModels(); // initial list, don't wait for the first event
  liveRefreshMetrics();
  liveTimer = window.setInterval(liveRefreshMetrics, LIVE_METRICS_MS);
}

function stopLivePolling() {
  if (liveTimer != null) {
    clearInterval(liveTimer);
    liveTimer = null;
  }
  if (liveSseRetry != null) {
    clearTimeout(liveSseRetry);
    liveSseRetry = null;
  }
  closeLiveSource();
}

// Split the raw argv into readable entries. The first token is the binary
// path; the rest are flags, each optionally followed by a value (a value is
// any next token that doesn't start with "-"). Bare switches (like
// --log-jsonl) have no value.
type ArgEntry = { flag: string; value: string | null; kind: "binary" | "flag" | "positional" };

// The router hands back one flat argv per model, but llama.cpp splits it into
// two layers: settings that are global to the whole server (every model
// inherits them) and settings that are configurable per model (from the
// preset). We classify each flag so the UI can show the two groups separately.
//
// Global / server-level: host, port, the logging flags, metrics, image
// tokens, slots, and the hardware layout (GPU offload, threads, tensor split).
// These are identical across the fleet because they come from one shared
// preset.
const GLOBAL_ARG_FLAGS = new Set([
  "--host",
  "--port",
  "--log-jsonl",
  "--log-verbosity",
  "--log-colors",
  "--metrics",
  "--image-min-tokens",
  "--slots",
  "--n-gpu-layers",
  "--threads",
  "--tensor-split",
]);

// Per-model: the model identity (router-owned) plus the preset settings that
// can differ between models. Anything not in either set is treated as
// per-model, so a flag added to the preset later still shows up.
const MODEL_ARG_FLAGS = new Set([
  "--hf-repo",
  "--alias",
  "--ctx-size",
  "--cache-type-k",
  "--cache-type-v",
  "--flash-attn",
  "--parallel",
  "--temperature",
  "--spec-type",
  "--spec-draft-n-max",
]);

function parseArgsEntries(args: string[]): ArgEntry[] {
  const [bin, ...rest] = args;
  const entries: ArgEntry[] = [];
  if (bin) entries.push({ flag: bin, value: null, kind: "binary" });
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (a.startsWith("-")) {
      const next = rest[i + 1];
      if (next != null && !next.startsWith("-")) {
        entries.push({ flag: a, value: next, kind: "flag" });
        i++;
      } else {
        entries.push({ flag: a, value: null, kind: "flag" });
      }
    } else {
      // A bare positional (e.g. the "serve" subcommand) — its own line, no value.
      entries.push({ flag: a, value: null, kind: "positional" });
    }
  }
  return entries;
}

/** Map flag -> value (or true for a bare switch), from the raw argv. */
function argFlagMap(args: string[]): Map<string, string | true> {
  const flags = new Map<string, string | true>();
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (!a.startsWith("-")) continue;
    const next = args[i + 1];
    if (next != null && !next.startsWith("-")) {
      flags.set(a, next);
      i++;
    } else {
      flags.set(a, true);
    }
  }
  return flags;
}

/** One flag as a line: flag on the left, value (or "on") on the right. */
function argLine(e: ArgEntry): string {
  const val = e.value != null
    ? `<span class="lv-arg-value">${escapeHtml(e.value)}</span>`
    : `<span class="lv-arg-on">on</span>`;
  return `<div class="lv-arg-line"><span class="lv-arg-flag">${escapeHtml(e.flag)}</span>${val}</div>`;
}

/**
 * Render the args as a flat list, optionally filtered to one layer. The
 * binary path and the "serve" subcommand are omitted — they're the same for
 * every model and add nothing here. `layer` picks which flags to show:
 * "global" for the server-wide flags (used by the server setup card) and
 * "model" for the per-model config (used by the per-row expand).
 */
function renderArgList(args: string[], layer: "global" | "model"): string {
  const entries = parseArgsEntries(args).filter((e) => e.kind === "flag");
  const lines = entries
    .filter((e) => (layer === "global" ? GLOBAL_ARG_FLAGS.has(e.flag) : !GLOBAL_ARG_FLAGS.has(e.flag)))
    .map(argLine)
    .join("");
  return `<div class="lv-args-list">${lines}</div>`;
}

// The startup args are one shared preset across the whole fleet (only
// --alias/--hf-repo/--port differ per model), so the log setup is checked
// off a single model: the loaded one, else the first with args.
function liveSetupSource(): LiveModel | null {
  const withArgs = liveState.models.filter((m) => (m.status?.args?.length ?? 0) > 0);
  if (withArgs.length === 0) return null;
  return withArgs.find((m) => m.status?.value === "loaded") ?? withArgs[0];
}

/** One check line: ok (green ✓) or warn (amber !), plus a note on warn. */
function setupLine(ok: boolean, label: string, value: string, warnNote: string): string {
  return `<div class="lv-setup-line ${ok ? "ok" : "warn"}">
    <span class="lv-setup-label">${escapeHtml(label)}</span>
    <span class="lv-setup-value">${escapeHtml(value)}</span>
    ${ok ? `<span class="lv-setup-mark">✓</span>` : `<span class="lv-setup-mark">!</span><span class="lv-setup-note">${escapeHtml(warnNote)}</span>`}
  </div>`;
}

function renderLiveSetup() {
  const card = $("live-setup");
  const body = $("live-setup-body");
  const argsBox = $("live-setup-args");
  const src = liveSetupSource();
  if (!src) {
    card.hidden = true;
    return;
  }
  card.hidden = false;
  const args = src.status!.args!;
  const flags = argFlagMap(args);
  const jsonl = flags.has("--log-jsonl");
  const verbosity = flags.get("--log-verbosity");
  const metrics = flags.has("--metrics");
  // These settings are global to the whole server — every model inherits them
  // from the one shared preset — so the card is labelled as such and never
  // points at a single model.
  const n = liveState.models.length;
  $("live-setup-meta").textContent = `shared preset · ${n} model${n === 1 ? "" : "s"}`;
  body.innerHTML =
    setupLine(
      jsonl,
      "log format",
      jsonl ? "JSONL" : "plain text",
      jsonl ? "" : "log-jsonl is off — the log file won't parse",
    ) +
    setupLine(
      verbosity != null,
      "log level",
      verbosity != null && verbosity !== true ? String(verbosity) : "default",
      "log-verbosity is not set — level is the llama.cpp default",
    ) +
    setupLine(
      metrics,
      "metrics",
      metrics ? "on" : "off",
      "metrics is off — the per-model numbers won't update",
    );
  // The full server-wide flag list, collapsed, for reference.
  argsBox.innerHTML =
    `<details class="lv-args-preset"><summary>server-wide flags</summary>` +
    `${renderArgList(args, "global")}` +
    `</details>`;
}

function renderLive() {
  const offline = $("live-offline");
  const summary = $("live-summary");
  const fleetCard = $("live-fleet-body").closest("section") as HTMLElement;
  const setupCard = $("live-setup");
  const modelsWrap = $("live-models");

  if (liveState.error) {
    $("live-offline-msg").textContent = liveState.error;
    offline.hidden = false;
    summary.hidden = true;
    fleetCard.hidden = true;
    setupCard.hidden = true;
    modelsWrap.innerHTML = "";
    return;
  }
  offline.hidden = true;
  summary.hidden = false;
  fleetCard.hidden = false;
  renderLiveSetup();

  const models = liveState.models;
  const loaded = models.filter((m) => m.status?.value === "loaded").length;
  const failed = models.filter(isLiveFailed).length;
  $("lv-total").textContent = fmtNum(models.length);
  $("lv-loaded").textContent = fmtNum(loaded);
  $("lv-unloaded").textContent = fmtNum(models.length - loaded - failed);
  $("lv-failed").textContent = fmtNum(failed);
  $("live-fleet-meta").textContent =
    `${fmtNum(models.length)} models · updated ${fmtClock(Date.now())}`;

  const body = $("live-fleet-body") as HTMLTableSectionElement;
  if (models.length === 0) {
    body.innerHTML = `<tr><td colspan="7" class="empty">no models in the router</td></tr>`;
  } else {
    body.innerHTML = models
      .map((m) => {
        const failed = isLiveFailed(m);
        const value = m.status?.value ?? "unknown";
        const cls = failed ? "failed" : value === "loaded" ? "loaded" : "unloaded";
        const label = failed
          ? `failed${m.status?.exit_code != null ? ` (exit ${m.status.exit_code})` : ""}`
          : value;
        const args = m.status?.args ?? [];
        const open = liveState.openArgs.has(m.id);
        // The per-row expand shows only this model's own config. The
        // server-wide flags are identical for every model and live in the
        // "server setup" card, so they aren't repeated here.
        const hasArgs = args.length > 0;
        const perModelArgs = hasArgs
          ? renderArgList(args, "model")
          : "";
        // The whole row is tappable to expand the args, so the indicator lives
        // in the first (model) column where it's visible without scrolling.
        const expandIcon = hasArgs
          ? `<span class="lv-expand" aria-hidden="true">${open ? "▾" : "▸"}</span>`
          : "";
        const detailRow = hasArgs
          ? `<tr class="lv-args-row"${open ? "" : " hidden"}>
              <td class="lv-args-cell" colspan="7">
                <div class="lv-args">
                  ${perModelArgs}
                </div>
              </td>
            </tr>`
          : "";
        const rowCls = [failed ? "failed" : "", hasArgs ? "lv-has-args" : ""].filter(Boolean).join(" ");
        return `<tr${rowCls ? ` class="${rowCls}"` : ""} data-model="${escapeHtml(m.id)}" ${hasArgs ? 'tabindex="0" role="button" aria-expanded="' + open + '"' : ""}>
          <td class="lv-model-cell">${expandIcon}<span class="lv-model-id">${escapeHtml(m.id)}</span></td>
          <td class="status ${cls}">${label}</td>
          <td>${m.architecture?.input_modalities?.join(", ") ?? "—"}</td>
          <td>${m.architecture?.output_modalities?.join(", ") ?? "—"}</td>
          <td class="num">${m.meta?.n_params != null ? fmtNum(m.meta.n_params) : "—"}</td>
          <td class="num">${m.meta?.size != null ? fmtBytes(m.meta.size) : "—"}</td>
          <td class="num">${m.meta?.n_ctx != null ? fmtNum(m.meta.n_ctx) : "—"}</td>
        </tr>${detailRow}`;
      })
      .join("");
  }

  const tpl = $("live-model-card") as HTMLTemplateElement;
  modelsWrap.innerHTML = "";
  for (const m of models.filter((x) => x.status?.value === "loaded")) {
    const card = tpl.content.cloneNode(true) as DocumentFragment;
    const d = liveState.detail.get(m.id);
    card.querySelector(".lv-model-name")!.textContent = m.id;
    const metaBits: string[] = [];
    if (m.meta?.ftype) metaBits.push(m.meta.ftype);
    if (m.meta?.n_ctx != null) metaBits.push(`ctx ${fmtNum(m.meta.n_ctx)}`);
    card.querySelector(".lv-model-meta")!.textContent = metaBits.join(" · ");
    card.querySelector(".lv-gen")!.textContent = d?.gen != null ? d.gen.toFixed(1) : "—";
    card.querySelector(".lv-prompt")!.textContent =
      d?.prompt != null ? Math.round(d.prompt).toLocaleString("en-US") : "—";
    card.querySelector(".lv-draft")!.textContent = d?.draft != null ? (d.draft * 100).toFixed(0) + "%" : "—";
    card.querySelector(".lv-ctx")!.textContent =
      d?.ctxMax != null
        ? fmtNum(d.ctxMax) + (m.meta?.n_ctx != null ? ` / ${fmtNum(m.meta.n_ctx)}` : "")
        : "—";
    card.querySelector(".lv-req")!.textContent =
      d?.processing != null ? `${d.processing} / ${d.deferred ?? 0}` : "—";
    modelsWrap.appendChild(card);
  }
}

// ---------------------------------------------------------------------------
// Wiring
// ---------------------------------------------------------------------------

async function init() {
  const modelSel = $("model-select") as HTMLSelectElement;
  modelSel.addEventListener("change", () => {
    const key = modelSel.value;
    if (!key) {
      activePorts = null;
    } else {
      const model = distinctModels().find((m) => m.key === key);
      activePorts = model ? new Set(model.ports) : null;
    }
    markDirty();
  });

  for (const kind of ["all", ...KIND_ORDER] as const) {
    const btn = document.getElementById(`f-${kind}`);
    btn?.addEventListener("click", () => {
      errorFilter = kind;
      renderIssues();
    });
  }

  // Left nav: switch between Performance, Requests and Logs pages.
  const navItems = document.querySelectorAll<HTMLElement>(".nav-item");
  const pages: Record<string, HTMLElement> = {
    performance: document.getElementById("page-performance") as HTMLElement,
    requests: document.getElementById("page-requests") as HTMLElement,
    logs: document.getElementById("page-logs") as HTMLElement,
    live: document.getElementById("page-live") as HTMLElement,
  };
  navItems.forEach((item) => {
    item.addEventListener("click", () => {
      const page = item.dataset.page;
      if (!page || !pages[page]) return;
      navItems.forEach((n) => n.classList.toggle("active", n === item));
      for (const [name, el] of Object.entries(pages)) el.hidden = name !== page;
      // Resize charts when the performance page becomes visible.
      if (page === "performance") resizeCharts();
      // The Live page polls the router; poll only while it is the visible
      // page, so a hidden page costs nothing.
      if (page === "live") startLivePolling();
      else stopLivePolling();
    });
  });

  // The whole fleet row is the expand/collapse target (so it works without
  // scrolling to a last column). The table is re-rendered every 5s, so the
  // handler is delegated on the table body, which persists across re-renders.
  $("live-fleet-body").addEventListener("click", (e) => {
    const row = (e.target as HTMLElement).closest<HTMLElement>("tr.lv-has-args");
    if (!row) return;
    const id = row.dataset.model!;
    if (liveState.openArgs.has(id)) liveState.openArgs.delete(id);
    else liveState.openArgs.add(id);
    renderLive();
  });
  // Keyboard: Enter/Space on a focused row toggles it too.
  $("live-fleet-body").addEventListener("keydown", (e) => {
    if (e.key !== "Enter" && e.key !== " ") return;
    const row = (e.target as HTMLElement).closest<HTMLElement>("tr.lv-has-args");
    if (!row) return;
    e.preventDefault();
    const id = row.dataset.model!;
    if (liveState.openArgs.has(id)) liveState.openArgs.delete(id);
    else liveState.openArgs.add(id);
    renderLive();
  });

  makeCharts();
  resizeCharts();
  window.addEventListener("resize", resizeCharts);

  // The Models page is the default tab, so start its router polling on load.
  // (Switching away from it stops the polling, as before.)
  startLivePolling();

  try {
    state.files = await apiFiles();
  } catch (err) {
    console.error(err);
    return;
  }

  // Default to the most recent file (the API sorts by mtime desc).
  if (state.files.length > 0) {
    loadFile(state.files[0].name);
  }
}

init();
