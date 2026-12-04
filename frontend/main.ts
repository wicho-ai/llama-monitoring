// llama-monitoring dashboard.
//
// Talks to the log server through the small API shape:
//   GET /api/files                  -> pick a file
//   GET /api/overview?name=&model=  -> status tiles, charts, summaries, model list
//   GET /api/requests?name=&model=  -> one page of the Requests table
//   GET /api/events?name=&model=&kind= -> one page of the Logs list
//   GET /api/stream?name=&mode=notify  -> SSE, `changed` when new lines land
//   GET /api/live/stream            -> SSE, the Models page's live router feed
//
// The monitor parses the log and works out every number; the page holds only
// what it shows (the overview and the table rows on screen), never the log.

import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";
import type { LogEvent, MemoryBreakdown } from "../shared/parser.js";
import type {
  ModelGroup,
  RequestRow,
  RequestSummary,
  StatusNumbers,
  LogSummary,
  IssueLevel,
} from "../shared/views.js";
import type { LiveDetail, LiveModel } from "../shared/live.js";

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

type FileEntry = { name: string; size: number; mtime: number };

/** What GET /api/overview answers (see backend/index.ts). Fields the page
 *  does not know are ignored. */
type Series = (number | null)[][];
type Overview = {
  name: string;
  line: number;
  model: string | null;
  models: ModelGroup[];
  status: StatusNumbers;
  perf: { data: Series; points: number };
  cache: { data: Series; created: number; restored: number; hitRate: number };
  requests: {
    data: Series;
    total: number;
    promptMedian: number | null;
    firstTime?: number | null;
    prefixReuse: { lcp: number; lru: number; rate: number | null };
  };
  cacheState: { data: Series; now: number | null; peak: number | null; limit: number | null };
  requestSummary: RequestSummary;
  logSummary: LogSummary;
  memory: MemoryBreakdown | null;
};

/** One Logs list entry, as GET /api/events answers it. */
type LogEntry = { line: number; time: number; kind: LogEvent["kind"]; level: IssueLevel; summary: string };

const state = {
  files: [] as FileEntry[],
  file: null as string | null,
  // Model filter: "" = all models, otherwise a key from the overview's models.
  model: "",
  overview: null as Overview | null,
};

let dirty = false;
let stream: EventSource | null = null;

// Rebuild the model selector from the overview's model list: "all models"
// first, then one option per distinct model. Left alone when the list has not
// changed, so a live refresh doesn't disturb an open selector.
let modelOptionsKey = "";
function populateModelSelect(models: ModelGroup[]) {
  const sel = $("model-select") as HTMLSelectElement;
  const key = JSON.stringify(models.map((m) => [m.key, m.label]));
  if (key !== modelOptionsKey) {
    modelOptionsKey = key;
    sel.innerHTML =
      `<option value="">all models</option>` +
      models.map((m) => `<option value="${escapeHtml(m.key)}">${escapeHtml(m.label)}</option>`).join("");
  }
  sel.value = state.model;
}

// ---------------------------------------------------------------------------
// API
// ---------------------------------------------------------------------------

async function apiFiles(): Promise<FileEntry[]> {
  const res = await fetch("/api/files");
  if (!res.ok) throw new Error(`GET /api/files -> ${res.status}`);
  return res.json();
}

/** GET a JSON view of the current file; `params` are added to name (and model). */
async function apiView<T>(path: string, params: Record<string, string | number> = {}): Promise<T> {
  const q = new URLSearchParams({ name: state.file ?? "" });
  if (state.model) q.set("model", state.model);
  for (const [k, v] of Object.entries(params)) q.set(k, String(v));
  const res = await fetch(`${path}?${q}`);
  if (!res.ok) throw new Error(`GET ${path} -> ${res.status}`);
  return res.json();
}

// Newest overview request wins: an older answer arriving late is dropped.
let overviewSeq = 0;

async function fetchOverview() {
  if (state.file == null) return;
  const seq = ++overviewSeq;
  try {
    const ov = await apiView<Overview>("/api/overview");
    if (seq !== overviewSeq) return;
    state.overview = ov;
    // An unknown model (gone from the log) comes back as null: all models.
    state.model = ov.model ?? "";
    populateModelSelect(ov.models);
    markDirty();
  } catch (err) {
    console.error(err);
  }
}

// Live refresh: at most one overview request (and one "what's newer" request
// per table) per second, however many `changed` events arrive.
const OVERVIEW_MIN_GAP_MS = 1000;
let overviewTimer: number | null = null;
let overviewLastAt = 0;

function scheduleOverview() {
  if (overviewTimer != null) return;
  const wait = Math.max(0, overviewLastAt + OVERVIEW_MIN_GAP_MS - Date.now());
  overviewTimer = window.setTimeout(() => {
    overviewTimer = null;
    overviewLastAt = Date.now();
    void fetchOverview();
    refreshTables();
  }, wait);
}

function cancelScheduledOverview() {
  if (overviewTimer != null) {
    clearTimeout(overviewTimer);
    overviewTimer = null;
  }
}

function openStream(name: string) {
  closeStream();
  // Notify mode: the monitor sends no lines, only `changed` {line} at most
  // once per second when new lines have landed.
  const es = new EventSource(`/api/stream?name=${encodeURIComponent(name)}&mode=notify`);
  es.addEventListener("changed", (e) => {
    let line = 0;
    try {
      line = (JSON.parse((e as MessageEvent).data) as { line?: number }).line ?? 0;
    } catch {
      // malformed event: refresh anyway
    }
    if (state.overview && line > 0 && line <= state.overview.line) return;
    scheduleOverview();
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
// Load a file: fetch its overview and the newest table pages, then listen
// for changes.
// ---------------------------------------------------------------------------

async function loadFile(name: string) {
  closeStream();
  cancelScheduledOverview();
  state.file = name;
  state.model = "";
  state.overview = null;
  modelOptionsKey = "";
  populateModelSelect([]);
  markDirty();
  await fetchOverview();
  if (state.file !== name) return; // another file was picked meanwhile
  loadTables();
  openStream(name);
}

/** The model filter changed: refetch the overview and the tables. */
async function selectModel(key: string) {
  state.model = key;
  cancelScheduledOverview();
  await fetchOverview();
  loadTables();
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
        { label: "decode t/s", stroke: "#5eead4", width: 1.5, fill: "rgba(94,234,212,0.08)", points: { size: 0 }, scale: "left" },
        { label: "prefill t/s", stroke: "#818cf8", width: 1.5, points: { size: 0 }, scale: "right" },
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
  const ov = state.overview;
  const set = (id: string, v: string) => { $(id).textContent = v; };
  if (!ov) {
    for (const id of ["st-gen", "st-prompt", "st-draft", "st-cache-hit", "st-cache-miss", "st-mem"]) set(id, "—");
    return;
  }
  const { genTps, promptTps, draft, cacheTotal, cacheHitRate, cacheMissRate, memUsedMib: memUsed } = ov.status;

  set("st-gen", genTps != null ? genTps.toFixed(1) : "—");
  set("st-prompt", promptTps != null ? promptTps.toFixed(0) : "—");
  set("st-draft", draft != null ? (draft * 100).toFixed(1) + "%" : "—");
  set("st-cache-hit", cacheTotal > 0 ? cacheHitRate.toFixed(1) + "%" : "—");
  set("st-cache-miss", cacheTotal > 0 ? cacheMissRate.toFixed(1) + "%" : "—");
  set("st-mem", memUsed > 0 ? fmtBytes(memUsed * 1024 * 1024) : "—");
}

/** Everything drawn from the overview: tiles, charts, captions, memory, summaries. */
function render() {
  dirty = false;
  const ov = state.overview;
  // Caption shown while there is nothing to draw yet.
  const waiting = state.file == null ? "— no file loaded —" : "loading…";

  // Status card (performance page).
  renderStatus();

  const empty: Series = [[0], [null], [null]];

  // Performance chart.
  if (charts[0]) charts[0].chart.setData(aligned(ov?.perf.data ?? empty));
  $("perf-meta").textContent = ov ? `${fmtNum(ov.perf.points)} points` : waiting;

  // Cache chart.
  if (charts[1]) charts[1].chart.setData(aligned(ov?.cache.data ?? empty));
  $("cache-meta").textContent = ov
    ? `${fmtNum(ov.cache.created)} created · ${fmtNum(ov.cache.restored)} restored · hit rate ${ov.cache.hitRate.toFixed(1)}%`
    : waiting;

  // Requests chart + meta.
  if (charts[2]) charts[2].chart.setData(aligned(ov?.requests.data ?? empty));
  if (ov) {
    const med = ov.requests.promptMedian;
    const rate = ov.requests.prefixReuse.rate;
    $("requests-meta").textContent =
      `${fmtNum(ov.requests.total)} requests · median prompt ${med != null ? fmtNum(Math.round(med)) : "—"} tok` +
      (rate != null ? ` · prefix reuse ${rate.toFixed(1)}%` : "");
  } else {
    $("requests-meta").textContent = waiting;
  }

  // Request table caption + summary tiles (the rows are paged separately).
  renderRequestMeta();

  // Prompt cache chart + meta.
  if (charts[3]) charts[3].chart.setData(aligned(ov?.cacheState.data ?? [[0], [null]]));
  const cs = ov?.cacheState;
  $("requests-cache-meta").textContent = !cs
    ? waiting
    : cs.now != null
      ? `now ${fmtNum(Math.round(cs.now))} MiB · peak ${cs.peak != null ? fmtNum(Math.round(cs.peak)) : "—"} MiB` +
        (cs.limit != null ? ` · limit ${fmtNum(Math.round(cs.limit))} MiB` : "")
      : "no cache state lines in this file";

  // Memory table.
  const mem = ov?.memory;
  const memBody = $("mem-body") as HTMLTableSectionElement;
  if (!mem) {
    memBody.innerHTML = `<tr><td colspan="6" class="empty">no fit_memory_breakdown in this file yet</td></tr>`;
  } else {
    memBody.innerHTML = mem.rows
      .map(
        (r) => `<tr>
          <td>${r.name}</td>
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
// Paged loader: shows the newest page of a list fetched from the monitor,
// fetches the next older page when the user scrolls near the bottom, and ends
// with a "start of log" marker once the monitor says nothing older remains.
// On a live change it fetches only what is newer than the newest item shown
// and puts it on top, keeping the user's scroll position. The page holds only
// the rows on screen. One instance per container; reset() starts over from
// the newest page (file, model or filter changed). Works for both the
// requests table (rows go into the tbody, the table scrolls) and the logs
// list (entries go into the list, which scrolls itself). Each item's HTML
// carries data-k="<key>" so an updated item can replace its old copy.
// ---------------------------------------------------------------------------

const SCROLL_BATCH = 200;

type Page<T> = { items: T[]; more: boolean };
type Cursor = { before?: number; after?: number };

function makePagedLoader<T>(opts: {
  scrollEl: () => HTMLElement;
  appendEl: () => HTMLElement;
  /** HTML put after the oldest item when nothing older remains. */
  marker: string;
  /** HTML shown when the first page is empty. */
  emptyHtml: () => string;
  /** HTML shown when no file is loaded. */
  noFileHtml: string;
  /** The item's cursor value (request index or line number). */
  key: (item: T) => number;
  html: (item: T) => string;
  fetchPage: (cursor: Cursor) => Promise<Page<T>>;
  /** Cursor for live updates given the newest item shown (default: its key). */
  afterCursor?: (newest: T) => number;
}) {
  let gen = 0; // bumped by reset(); answers for an older generation are dropped
  let attached = false;
  let loaded = false; // the first page of this generation has arrived
  let newest: T | null = null;
  let oldestKey: number | null = null;
  let more = false;
  let loadingOlder = false;
  let refreshing = false;
  let refreshPending = false;

  const nearBottom = () => {
    const el = opts.scrollEl();
    // A hidden page has no height; don't page through the log behind it.
    if (el.clientHeight === 0) return false;
    return el.scrollTop + el.clientHeight >= el.scrollHeight - 80;
  };

  const appendPage = (page: Page<T>) => {
    const el = opts.appendEl();
    if (page.items.length > 0) {
      el.insertAdjacentHTML("beforeend", page.items.map(opts.html).join(""));
      oldestKey = opts.key(page.items[page.items.length - 1]);
    }
    more = page.more;
    if (!more) el.insertAdjacentHTML("beforeend", opts.marker);
  };

  const loadOlder = async () => {
    if (loadingOlder || !more || oldestKey == null) return;
    const g = gen;
    loadingOlder = true;
    let page: Page<T>;
    try {
      page = await opts.fetchPage({ before: oldestKey });
    } catch (err) {
      console.error(err);
      if (g === gen) loadingOlder = false;
      return;
    }
    if (g !== gen) return;
    loadingOlder = false;
    appendPage(page);
    // Still near the bottom (a short page): keep going.
    fill();
  };

  /** Fetch older pages while the list is too short to scroll. */
  const fill = () => {
    if (loaded && more && !loadingOlder && nearBottom()) void loadOlder();
  };

  const reset = async () => {
    const g = ++gen;
    if (!attached) {
      opts.scrollEl().addEventListener("scroll", fill, { passive: true });
      attached = true;
    }
    loaded = false;
    newest = null;
    oldestKey = null;
    more = false;
    loadingOlder = false;
    refreshing = false;
    refreshPending = false;
    if (state.file == null) {
      opts.appendEl().innerHTML = opts.noFileHtml;
      return;
    }
    let page: Page<T>;
    try {
      page = await opts.fetchPage({});
    } catch (err) {
      console.error(err);
      return;
    }
    if (g !== gen) return;
    loaded = true;
    const el = opts.appendEl();
    el.innerHTML = "";
    opts.scrollEl().scrollTop = 0;
    if (page.items.length === 0) {
      el.innerHTML = opts.emptyHtml();
      return;
    }
    newest = page.items[0];
    appendPage(page);
    fill();
  };

  /** Put items newer than the newest shown on top; replace ones already shown. */
  const prepend = (items: T[]) => {
    if (items.length === 0) return;
    const el = opts.appendEl();
    const sc = opts.scrollEl();
    const prevTop = sc.scrollTop;
    const prevHeight = sc.scrollHeight;
    const fresh: T[] = [];
    for (const it of items) {
      const old = el.querySelector(`[data-k="${opts.key(it)}"]`);
      if (old) old.outerHTML = opts.html(it);
      else fresh.push(it);
    }
    if (fresh.length > 0) el.insertAdjacentHTML("afterbegin", fresh.map(opts.html).join(""));
    newest = items[0];
    // Someone reading further down keeps their place; at the top, the new
    // rows simply appear.
    if (prevTop > 0) sc.scrollTop = prevTop + (sc.scrollHeight - prevHeight);
  };

  /** New lines landed: fetch what is newer than the newest item shown. */
  const refresh = async (): Promise<void> => {
    if (!loaded) return; // the first page is still on its way and will include them
    if (newest == null) return void reset(); // the list was empty: just load it
    if (refreshing) {
      refreshPending = true;
      return;
    }
    const g = gen;
    refreshing = true;
    let page: Page<T>;
    try {
      page = await opts.fetchPage({ after: opts.afterCursor ? opts.afterCursor(newest) : opts.key(newest) });
    } catch (err) {
      console.error(err);
      if (g === gen) refreshing = false;
      return;
    }
    if (g !== gen) return;
    refreshing = false;
    // A full page may leave a gap below it: start over from the newest page.
    if (page.items.length >= SCROLL_BATCH) return void reset();
    prepend(page.items);
    if (refreshPending) {
      refreshPending = false;
      void refresh();
    }
  };

  return { reset, refresh, fill };
}

/** Mark the active filter button. */
function renderFilterButtons() {
  for (const kind of ["all", ...KIND_ORDER] as const) {
    const btn = document.getElementById(`f-${kind}`);
    if (btn) {
      btn.textContent = kind === "all" ? "all" : KIND_LABEL[kind];
      btn.classList.toggle("active", errorFilter === kind);
    }
  }
}

/** The newest table pages, for the current file, model and filter. */
function loadTables() {
  void loadRequestTable();
  void loadIssues();
}

/** New lines landed: put newer rows on top of both lists. */
function refreshTables() {
  void reqLoader.refresh();
  void issueLoader.refresh();
}

/** A page became visible: fetch older pages if its list is too short to scroll. */
function fillTables() {
  reqLoader.fill();
  issueLoader.fill();
}

/** Fetch the newest page of the Logs list (current model and kind filter) and show it. */
async function loadIssues() {
  renderFilterButtons();
  await issueLoader.reset();
}

// The Logs list (div#issue-list) is what scrolls (flex + overflow-y), so the
// loader listens to it and puts entries into it directly. Entries are keyed by
// their line number, newest first, as the monitor sends them.
const issueLoader = makePagedLoader<LogEntry>({
  scrollEl: () => $("issue-list"),
  appendEl: () => $("issue-list"),
  marker: `<div class="log-start">start of log</div>`,
  emptyHtml: () => `<div class="empty">nothing matches this filter</div>`,
  noFileHtml: `<div class="empty">no file loaded</div>`,
  key: (e) => e.line,
  html: (i) => `<div class="issue ${i.level}" data-k="${i.line}">
          <span class="issue-time">${fmtClock(i.time)}</span>
          <span class="issue-cat kind-${i.kind}">${KIND_LABEL[i.kind] ?? i.kind}</span>
          <span class="issue-msg">${escapeHtml(i.summary)}</span>
        </div>`,
  fetchPage: async (cursor) => {
    const page = await apiView<{ more: boolean; entries: LogEntry[] }>("/api/events", {
      kind: errorFilter,
      limit: SCROLL_BATCH,
      ...cursor,
    });
    return { items: page.entries, more: page.more };
  },
});

/** The Requests table caption and summary tiles, from the overview. */
function renderRequestMeta() {
  const meta = $("req-table-meta");
  const s = state.overview?.requestSummary;
  if (!s || s.total === 0) {
    meta.textContent = "";
    renderRequestSummary(null);
    return;
  }
  meta.textContent = `${fmtNum(s.total)} requests · ${fmtNum(s.done)} completed` +
    (s.truncated > 0 ? ` · ${fmtNum(s.truncated)} truncated` : "");
  renderRequestSummary(s);
}

/** Fetch the newest page of the Requests table (current model) and show it. */
async function loadRequestTable() {
  reqT0 = null;
  await reqLoader.reset();
}

// The log's `time` is ms since the instance started, so the first request's
// time (from the overview, or else the oldest row of the first page) is the
// offset to subtract to show "elapsed since log start". Fixed per load, so
// rows added later line up with the ones already shown.
let reqT0: number | null = null;

const reqCell = (v: string | number | null | undefined, cls = "") =>
  v == null ? `<td class="num ${cls}">—</td>` : `<td class="num ${cls}">${v}</td>`;

function requestRowHtml(r: RequestRow): string {
  const prefill = r.prefillTps != null ? Math.round(r.prefillTps).toLocaleString("en-US") : null;
  const gen = r.genTps != null ? r.genTps.toFixed(1) : null;
  const total = r.totalMs != null ? Math.round(r.totalMs / 1000).toLocaleString("en-US") : null;
  const draft = r.draftAcceptance != null ? (r.draftAcceptance * 100).toFixed(0) + "%" : null;
  const status = r.truncated ? "truncated" : r.done ? "done" : "running";
  return `<tr class="${status}" data-k="${r.index}">
        <td class="num">${r.index}</td>
        <td>${fmtClock(r.time - (reqT0 ?? r.time))}</td>
        ${reqCell(r.promptTokens != null ? r.promptTokens.toLocaleString("en-US") : null)}
        ${reqCell(prefill)}
        ${reqCell(gen)}
        ${reqCell(total)}
        ${reqCell(draft)}
        <td class="status ${status}">${status}</td>
      </tr>`;
}

// The table (table.req) is what scrolls (max-height + overflow-y), so the
// loader listens to the table and puts rows into its tbody. Rows are keyed by
// their request number, newest first, as the monitor sends them. Only the
// newest request can still be open, so a live update asks again from just
// below it while it runs, and its row is replaced with the final numbers.
const reqLoader = makePagedLoader<RequestRow>({
  scrollEl: () => $("req-body").closest("table") as HTMLElement,
  appendEl: () => $("req-body"),
  marker: `<tr class="req-start"><td colspan="8">start of log</td></tr>`,
  emptyHtml: () => `<tr><td colspan="8" class="empty">no requests in this file</td></tr>`,
  noFileHtml: `<tr><td colspan="8" class="empty">no file loaded</td></tr>`,
  key: (r) => r.index,
  html: requestRowHtml,
  afterCursor: (r) => (r.done ? r.index : r.index - 1),
  fetchPage: async (cursor) => {
    const page = await apiView<{ more: boolean; rows: RequestRow[] }>("/api/requests", {
      limit: SCROLL_BATCH,
      ...cursor,
    });
    if (reqT0 == null && cursor.before == null && cursor.after == null && page.rows.length > 0) {
      reqT0 = state.overview?.requests.firstTime ?? page.rows[page.rows.length - 1].time;
    }
    return { items: page.rows, more: page.more };
  },
});

function renderRequestSummary(s: RequestSummary | null) {
  const set = (id: string, v: string) => { $(id).textContent = v; };
  if (!s) {
    for (const id of ["rs-total", "rs-prompt", "rs-prefill", "rs-gen", "rs-draft", "rs-totaltime", "rs-trunc"])
      set(id, "—");
    set("rs-total-sub", "in this file");
    return;
  }
  set("rs-total", fmtNum(s.total));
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
  const ls = state.overview?.logSummary;
  if (!ls) {
    for (const id of ["ls-errors", "ls-warnings", "ls-ooms", "ls-restarts", "ls-cache", "ls-total"])
      set(id, "—");
    $("ls-cache-sub").textContent = "restored / all checkpoints";
    return;
  }
  const { errors, warnings, ooms, restarts, cacheCreated, cacheRestored, total } = ls;
  const cacheTotal = cacheCreated + cacheRestored;
  set("ls-errors", fmtNum(errors));
  set("ls-warnings", fmtNum(warnings));
  set("ls-ooms", fmtNum(ooms));
  set("ls-restarts", fmtNum(restarts));
  set("ls-cache", cacheRestored > 0 ? fmtNum(cacheRestored) : "—");
  $("ls-cache-sub").textContent = cacheTotal > 0
    ? `restored / ${fmtNum(cacheTotal)} checkpoints`
    : "restored / all checkpoints";
  set("ls-total", fmtNum(total));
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
// Live page: everything arrives over one stream from the monitor
// (SSE, /api/live/stream). The monitor talks to the router and reads its
// numbers on its own timer; the page only listens:
//   `models`  {models, at}       the whole list; the page redraws the list
//   `metrics` {at, models:{id: detail}}  numbers, written into the existing
//                                model cards in place (nothing is rebuilt)
//   `router`  {ok:true}|{error}  shows / clears the offline banner
//   `progress` {model, progress|null}  download / load progress, written into
//                                that model's fleet status cell in place
//   `removed` {model}            that model's row, args row and card go away
// Event names the page does not know are ignored, so the monitor can add
// new ones without breaking an open page.
// The router may be down or not configured at all; both are shown as a
// plain message instead of an error, and the connection keeps retrying.
// ---------------------------------------------------------------------------

/** What a model is busy with, as the monitor pushes it in `progress`. */
type LiveProgress =
  | { kind: "loading"; current: unknown; stages: unknown[]; value: number }
  | { kind: "downloading"; done: number; total: number };

const liveState = {
  models: [] as LiveModel[],
  detail: new Map<string, LiveDetail>(),
  // Per model: the latest progress; absent once it has settled.
  progress: new Map<string, LiveProgress>(),
  error: null as string | null,
  // Model ids whose args detail row is expanded. Kept so a new model list
  // (which redraws the table) doesn't collapse a row the user opened.
  openArgs: new Set<string>(),
};

function isLiveFailed(m: LiveModel): boolean {
  return m.status?.failed === true || m.status?.value === "failed";
}

const LIVE_STREAM_RETRY_MS = 3000;
let liveSource: EventSource | null = null;
let liveRetry: number | null = null;
let liveUpdatedAt: number | null = null; // monitor time of the latest list or numbers

/** Read one SSE message's JSON body; a malformed one is ignored (null). */
function liveData<T>(e: Event): T | null {
  try {
    return JSON.parse((e as MessageEvent<string>).data) as T;
  } catch {
    return null;
  }
}

/** A new model list: redraw the list (open rows stay open via openArgs). */
function liveOnModels(e: Event) {
  const body = liveData<{ models?: LiveModel[]; at?: number }>(e);
  if (!body) return;
  liveState.models = body.models ?? [];
  liveState.error = null;
  // Numbers for models that are no longer loaded would never be refreshed.
  const loaded = new Set(liveState.models.filter((m) => m.status?.value === "loaded").map((m) => m.id));
  for (const id of [...liveState.detail.keys()]) if (!loaded.has(id)) liveState.detail.delete(id);
  const known = new Set(liveState.models.map((m) => m.id));
  for (const id of [...liveState.progress.keys()]) if (!known.has(id)) liveState.progress.delete(id);
  liveUpdatedAt = body.at ?? Date.now();
  renderLive();
}

/** The fleet row (and its args row) for one model, or null. */
function liveFleetRow(id: string): HTMLElement | null {
  for (const row of document.querySelectorAll<HTMLElement>("#live-fleet-body tr[data-model]")) {
    if (row.dataset.model === id) return row;
  }
  return null;
}

/** Progress for one model: rewrite only its status cell, nothing else. */
function liveOnProgress(e: Event) {
  const body = liveData<{ model?: string; progress?: LiveProgress | null }>(e);
  if (!body?.model) return;
  if (body.progress) liveState.progress.set(body.model, body.progress);
  else liveState.progress.delete(body.model);
  if (liveState.error) return;
  const m = liveState.models.find((x) => x.id === body.model);
  const cell = liveFleetRow(body.model)?.querySelector<HTMLElement>("td.status");
  if (!m || !cell) return; // not in the list yet; the next `models` draws it
  const { cls, label } = liveStatusOf(m);
  cell.className = `status ${cls}`;
  cell.textContent = label;
}

/** A model left the router: drop its row, args row and card right away. */
function liveOnRemoved(e: Event) {
  const body = liveData<{ model?: string }>(e);
  if (!body?.model) return;
  const id = body.model;
  liveState.models = liveState.models.filter((m) => m.id !== id);
  liveState.detail.delete(id);
  liveState.progress.delete(id);
  liveState.openArgs.delete(id);
  if (liveState.error) return;
  const row = liveFleetRow(id);
  if (row) {
    const next = row.nextElementSibling;
    if (next?.classList.contains("lv-args-row")) next.remove();
    row.remove();
  }
  for (const card of document.querySelectorAll<HTMLElement>("#live-models [data-model]")) {
    if (card.dataset.model === id) card.remove();
  }
  if (liveState.models.length === 0) {
    $("live-fleet-body").innerHTML = `<tr><td colspan="7" class="empty">no models in the router</td></tr>`;
  }
  liveSetCounts();
  // The setup card is read off one model; redraw it only if none is left to
  // read, otherwise just correct its model count (so an open flags list stays).
  if (!liveSetupSource()) renderLiveSetup();
  else {
    const n = liveState.models.length;
    $("live-setup-meta").textContent = `shared preset · ${n} model${n === 1 ? "" : "s"}`;
  }
}

/** New numbers: write them into the existing model cards, nothing else. */
function liveOnMetrics(e: Event) {
  const body = liveData<{ at?: number; models?: Record<string, LiveDetail> }>(e);
  if (!body) return;
  liveState.detail = new Map(Object.entries(body.models ?? {}));
  if (liveState.error) return; // the banner is up; nothing to write into
  for (const card of document.querySelectorAll<HTMLElement>("#live-models [data-model]")) {
    const m = liveState.models.find((x) => x.id === card.dataset.model);
    if (m) fillLiveCard(card, m);
  }
  liveSetUpdated(body.at ?? Date.now());
}

/** Router state: an error shows the offline banner, ok clears it. */
function liveOnRouter(e: Event) {
  const body = liveData<{ ok?: boolean; error?: string }>(e);
  if (!body) return;
  if (body.error) {
    liveState.error = body.error;
    renderLive();
  } else if (liveState.error) {
    // The monitor follows `router` {ok} with a fresh `models`, which redraws.
    liveState.error = null;
  }
}

function closeLiveSource() {
  if (liveSource) {
    liveSource.close();
    liveSource = null;
  }
}

function startLiveStream() {
  stopLiveStream();
  const source = new EventSource("/api/live/stream");
  liveSource = source;
  let opened = false;
  // Only these names are listened for; any other event is ignored.
  source.addEventListener("models", liveOnModels);
  source.addEventListener("metrics", liveOnMetrics);
  source.addEventListener("router", liveOnRouter);
  source.addEventListener("progress", liveOnProgress);
  source.addEventListener("removed", liveOnRemoved);
  // The monitor resends every current progress on connect; a model that
  // settled while the page was disconnected must not keep its old one.
  liveState.progress.clear();
  source.onopen = () => {
    opened = true;
    // The monitor sends the current router state, list and numbers on
    // connect, so the banner only needs clearing here.
    if (liveState.error) {
      liveState.error = null;
      renderLive();
    }
  };
  source.onerror = () => {
    // EventSource would retry on its own, but on its own schedule and
    // silently; close it and retry every few seconds with the banner up.
    if (liveSource !== source) return;
    closeLiveSource();
    liveState.error = "monitor live stream lost — reconnecting";
    renderLive();
    if (!opened) void liveExplainRefusal();
    liveRetry = window.setTimeout(startLiveStream, LIVE_STREAM_RETRY_MS);
  };
}

/**
 * The stream was refused before it opened. EventSource doesn't expose the
 * answer, so ask once more with fetch: a 503 means the monitor has no
 * --llama-server, which is shown as "not configured" rather than as lost.
 * A 200 here is aborted at once; the regular retry reconnects.
 */
async function liveExplainRefusal() {
  const ctrl = new AbortController();
  try {
    const res = await fetch("/api/live/stream", { signal: ctrl.signal });
    if (res.status === 503) {
      const body = (await res.json().catch(() => null)) as { error?: string } | null;
      if (liveSource == null && body?.error) {
        liveState.error = body.error === "not configured" ? "router not configured" : body.error;
        renderLive();
      }
    }
  } catch {
    // monitor unreachable: the "lost" banner already says so
  } finally {
    ctrl.abort();
  }
}

function stopLiveStream() {
  if (liveRetry != null) {
    clearTimeout(liveRetry);
    liveRetry = null;
  }
  closeLiveSource();
}

/**
 * The fleet header: model count and the time of the monitor's latest data
 * (pass `at` to record a newer time; without it the last one is reused).
 */
function liveSetUpdated(at?: number) {
  if (at != null) liveUpdatedAt = at;
  const n = liveState.models.length;
  const when =
    liveUpdatedAt != null
      ? new Date(liveUpdatedAt).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" })
      : "—";
  $("live-fleet-meta").textContent = `${fmtNum(n)} models · updated ${when}`;
}

/** Expand or collapse one fleet row's args in place (nothing is redrawn). */
function liveToggleRow(row: HTMLElement) {
  const id = row.dataset.model!;
  const open = !liveState.openArgs.has(id);
  if (open) liveState.openArgs.add(id);
  else liveState.openArgs.delete(id);
  row.setAttribute("aria-expanded", String(open));
  const icon = row.querySelector(".lv-expand");
  if (icon) icon.textContent = open ? "▾" : "▸";
  const next = row.nextElementSibling as HTMLElement | null;
  if (next?.classList.contains("lv-args-row")) next.hidden = !open;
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

/** The summary counts and the fleet header, from the current list. */
function liveSetCounts() {
  const models = liveState.models;
  const loaded = models.filter((m) => m.status?.value === "loaded").length;
  const failed = models.filter(isLiveFailed).length;
  $("lv-total").textContent = fmtNum(models.length);
  $("lv-loaded").textContent = fmtNum(loaded);
  $("lv-unloaded").textContent = fmtNum(models.length - loaded - failed);
  $("lv-failed").textContent = fmtNum(failed);
  liveSetUpdated();
}

/** Two byte counts in the unit of the larger one, e.g. "187 / 209 MiB". */
function fmtBytePair(done: number, total: number): string {
  const [div, unit] =
    total >= 1 << 30 ? [1 << 30, "GiB"] : total >= 1 << 20 ? [1 << 20, "MiB"] : [1 << 10, "KiB"];
  const digits = unit === "GiB" ? 1 : 0;
  return `${(done / div).toFixed(digits)} / ${(total / div).toFixed(digits)} ${unit}`;
}

/**
 * The fleet status cell's class and text: progress while a model downloads
 * or loads ("loading 50% · text_model", "downloading 45% · 187 / 209 MiB"),
 * otherwise its plain status.
 */
function liveStatusOf(m: LiveModel): { cls: string; label: string } {
  if (isLiveFailed(m)) {
    return { cls: "failed", label: `failed${m.status?.exit_code != null ? ` (exit ${m.status.exit_code})` : ""}` };
  }
  const p = liveState.progress.get(m.id);
  if (p?.kind === "loading") {
    const pct = Math.round(Math.min(1, Math.max(0, p.value)) * 100);
    // `current` is the stage name, or its index into `stages`.
    const stage =
      typeof p.current === "string" ? p.current
      : typeof p.current === "number" && typeof p.stages[p.current] === "string" ? (p.stages[p.current] as string)
      : "";
    return { cls: "busy", label: `loading ${pct}%${stage ? ` · ${stage}` : ""}` };
  }
  if (p?.kind === "downloading") {
    const pct = p.total > 0 ? `${Math.round((p.done / p.total) * 100)}% · ` : "";
    return { cls: "busy", label: `downloading ${pct}${p.total > 0 ? fmtBytePair(p.done, p.total) : fmtBytes(p.done)}` };
  }
  const value = m.status?.value ?? "unknown";
  return { cls: value === "loaded" ? "loaded" : "unloaded", label: value };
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
  liveSetCounts();

  const body = $("live-fleet-body") as HTMLTableSectionElement;
  if (models.length === 0) {
    body.innerHTML = `<tr><td colspan="7" class="empty">no models in the router</td></tr>`;
  } else {
    body.innerHTML = models
      .map((m) => {
        const failed = isLiveFailed(m);
        const { cls, label } = liveStatusOf(m);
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
    const frag = tpl.content.cloneNode(true) as DocumentFragment;
    const card = frag.firstElementChild as HTMLElement;
    // Marked with its model so a metrics event can find and fill it in place.
    card.dataset.model = m.id;
    card.querySelector(".lv-model-name")!.textContent = m.id;
    const metaBits: string[] = [];
    if (m.meta?.ftype) metaBits.push(m.meta.ftype);
    if (m.meta?.n_ctx != null) metaBits.push(`ctx ${fmtNum(m.meta.n_ctx)}`);
    card.querySelector(".lv-model-meta")!.textContent = metaBits.join(" · ");
    fillLiveCard(card, m);
    modelsWrap.appendChild(frag);
  }
}

/** Write one model's latest numbers into its card (text only, in place). */
function fillLiveCard(card: HTMLElement, m: LiveModel) {
  const d = liveState.detail.get(m.id);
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
}

// ---------------------------------------------------------------------------
// Wiring
// ---------------------------------------------------------------------------

async function init() {
  const modelSel = $("model-select") as HTMLSelectElement;
  modelSel.addEventListener("change", () => {
    void selectModel(modelSel.value);
  });

  for (const kind of ["all", ...KIND_ORDER] as const) {
    const btn = document.getElementById(`f-${kind}`);
    btn?.addEventListener("click", () => {
      errorFilter = kind;
      void loadIssues();
    });
  }
  renderFilterButtons();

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
      // A list that was hidden had no height to scroll; fill it now.
      if (page === "requests" || page === "logs") fillTables();
      // The Live page listens to the monitor's live stream only while it is
      // the visible page, so a hidden page costs nothing (and the monitor
      // stops polling the router once no page is listening).
      if (page === "live") startLiveStream();
      else stopLiveStream();
    });
  });

  // The whole fleet row is the expand/collapse target (so it works without
  // scrolling to a last column). The rows are redrawn when a new model list
  // arrives, so the handler is delegated on the table body, which persists.
  // Toggling only touches that row, so nothing else on the page closes.
  $("live-fleet-body").addEventListener("click", (e) => {
    const row = (e.target as HTMLElement).closest<HTMLElement>("tr.lv-has-args");
    if (row) liveToggleRow(row);
  });
  // Keyboard: Enter/Space on a focused row toggles it too.
  $("live-fleet-body").addEventListener("keydown", (e) => {
    if (e.key !== "Enter" && e.key !== " ") return;
    const row = (e.target as HTMLElement).closest<HTMLElement>("tr.lv-has-args");
    if (!row) return;
    e.preventDefault();
    liveToggleRow(row);
  });

  makeCharts();
  resizeCharts();
  window.addEventListener("resize", resizeCharts);

  // The Models page is the default tab, so start its live stream on load.
  // (Switching away from it closes the stream.)
  startLiveStream();

  try {
    state.files = await apiFiles();
  } catch (err) {
    console.error(err);
    return;
  }

  // Default to the most recent file (the API sorts by mtime desc).
  if (state.files.length > 0) {
    void loadFile(state.files[0].name);
  }
}

init();
