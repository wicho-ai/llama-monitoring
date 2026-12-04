// Pure derivations over a list of parsed log events: the chart series, the
// per-request rows and their summary, the status-tile numbers, the log
// summary counts, and the one-line summary of each event. Nothing here reads
// global state, so the dashboard and the server can both run them over the
// same event list and get the same numbers.

import type { LogEvent, MemoryBreakdown } from "./parser.js";

export type ModelGroup = { key: string; label: string; ports: number[] };

/** Keep only the events of the given ports; null keeps every event. */
export function filterByPorts(evs: LogEvent[], ports: Set<number> | null): LogEvent[] {
  if (ports == null) return evs;
  return evs.filter((e) => e.port != null && ports.has(e.port));
}

/** The distinct models in an event list. Ports that share a model name are
 *  grouped together; ports without a name are shown individually. */
export function distinctModels(evs: LogEvent[]): ModelGroup[] {
  const byPort = new Map<number, string>();
  for (const ev of evs) {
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

export function median(nums: number[]): number | undefined {
  if (nums.length === 0) return undefined;
  const s = [...nums].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return s.length % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2;
}

/**
 * Bin timing events into at most ~600 buckets and return uPlot aligned data:
 * [times[], genTps[], promptTps[]] where each series has the same length as
 * times. Missing values are null so the line has gaps rather than fake zeros.
 */
export function perfSeries(evs: LogEvent[]): { data: (number | null)[][]; points: number } {
  const tps = evs.filter(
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
export function cacheSeries(evs: LogEvent[]): { data: (number | null)[][]; created: number; restored: number } {
  const cps = evs.filter((e) => e.kind === "checkpoint");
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
      if (ev.kind === "checkpoint" && ev.action === "created") c++;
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
export function requestSeries(evs: LogEvent[]): { data: (number | null)[][]; total: number; promptTokens: number[] } {
  const reqs = evs.filter(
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

/**
 * uPlot aligned data for the prompt cache chart: MiB used over time (step
 * line: the last reported value in each bin), binned to at most ~600 points.
 * Also returns the latest value, the peak and the limit from the state lines.
 */
export function cacheStateSeries(evs: LogEvent[]): { data: (number | null)[][]; now?: number; peak?: number; limit?: number } {
  const cs = evs.filter(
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

// One row in the per-request table: a "new prompt" line opens a request, the
// timing lines that follow it (prompt eval / eval / total time / draft
// acceptance) fill in the numbers, and the "stop processing" line closes it.
// The task id is not a reliable key (it resets to 0 in single-slot runs), so
// requests are stitched in file order: each request takes the timing events
// between its "new prompt" and its "stop processing".
export type RequestRow = {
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

export function requestRows(evs: LogEvent[]): RequestRow[] {
  const rows: RequestRow[] = [];
  let cur: RequestRow | null = null;
  let idx = 0;
  for (const ev of evs) {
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
    } else if (ev.kind === "timing" && cur) {
      if (ev.promptTps != null) { cur.prefillTps = ev.promptTps; }
      if (ev.genTps != null) { cur.genTps = ev.genTps; cur.genTokens = ev.nTokens; }
      if (ev.totalMs != null) { cur.totalMs = ev.totalMs; }
      if (ev.draftAcceptance != null) { cur.draftAcceptance = ev.draftAcceptance; }
    } else if (ev.kind === "requestDone" && cur) {
      cur.done = true;
      cur.truncated = ev.truncated;
      cur = null;
    }
  }
  return rows;
}

export type RequestSummary = {
  total: number;
  done: number;
  truncated: number;
  promptMedian?: number;
  prefillMedian?: number;
  genMedian?: number;
  draftMedian?: number;
  totalMedian?: number;
};

/**
 * Summary of the per-request rows: counts and medians of the numeric columns.
 * Medians are taken over the rows that actually have a value for that column
 * (a request with no closing timing block contributes nothing to it).
 */
export function requestSummary(rows: RequestRow[]): RequestSummary {
  const med = (vals: (number | undefined)[]) => median(vals.filter((v): v is number => v != null));
  return {
    total: rows.length,
    done: rows.filter((r) => r.done).length,
    truncated: rows.filter((r) => r.truncated).length,
    promptMedian: med(rows.map((r) => r.promptTokens)),
    prefillMedian: med(rows.map((r) => r.prefillTps)),
    genMedian: med(rows.map((r) => r.genTps)),
    draftMedian: med(rows.map((r) => r.draftAcceptance)),
    totalMedian: med(rows.map((r) => r.totalMs)),
  };
}

export type StatusNumbers = {
  /** Mean decode tokens/s over every timing line, if any. */
  genTps?: number;
  /** Mean prefill tokens/s over every timing line, if any. */
  promptTps?: number;
  /** Mean draft acceptance (0..1), if any. */
  draft?: number;
  /** Created + restored checkpoints. */
  cacheTotal: number;
  /** Percent of checkpoints restored (0 when there are none). */
  cacheHitRate: number;
  /** Percent of checkpoints created (0 when there are none). */
  cacheMissRate: number;
  /** Total "self" MiB of the largest memory breakdown (model loaded); 0 if none. */
  memUsedMib: number;
};

/** The numbers behind the status tiles on the Performance page. */
export function statusNumbers(evs: LogEvent[]): StatusNumbers {
  let genSum = 0, genN = 0;
  let promptSum = 0, promptN = 0;
  let draftSum = 0, draftN = 0;
  let cacheCreated = 0;
  let cacheRestored = 0;
  let peakBreakdown: MemoryBreakdown | undefined;

  for (const ev of evs) {
    switch (ev.kind) {
      case "memory": {
        // Use the breakdown with the highest total self (model loaded), not
        // just the last one — a later breakdown may be from an unloaded state.
        const total = ev.breakdown.rows.reduce((s, r) => s + r.self, 0);
        if (!peakBreakdown || total > peakBreakdown.rows.reduce((s, r) => s + r.self, 0)) {
          peakBreakdown = ev.breakdown;
        }
        break;
      }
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

  const cacheTotal = cacheCreated + cacheRestored;
  // Mem used comes from the peak breakdown (model loaded).
  // self = model + context + compute + anything else the device holds.
  let memUsedMib = 0;
  for (const row of peakBreakdown?.rows ?? []) memUsedMib += row.self;

  return {
    genTps: genN > 0 ? genSum / genN : undefined,
    promptTps: promptN > 0 ? promptSum / promptN : undefined,
    draft: draftN > 0 ? draftSum / draftN : undefined,
    cacheTotal,
    cacheHitRate: cacheTotal > 0 ? (cacheRestored / cacheTotal) * 100 : 0,
    cacheMissRate: cacheTotal > 0 ? (cacheCreated / cacheTotal) * 100 : 0,
    memUsedMib,
  };
}

/** How often a slot was picked by longest common prefix (reuse) vs least recently used. */
export function prefixReuse(evs: LogEvent[]): { lcp: number; lru: number } {
  let lcp = 0, lru = 0;
  for (const e of evs) {
    if (e.kind !== "slotSelect") continue;
    if (e.by === "lcp") lcp++;
    else if (e.by === "lru") lru++;
  }
  return { lcp, lru };
}

/** The newest memory breakdown in the list. */
export function lastMemory(evs: LogEvent[]): MemoryBreakdown | undefined {
  for (let i = evs.length - 1; i >= 0; i--) {
    const ev = evs[i];
    if (ev.kind === "memory") return ev.breakdown;
  }
  return undefined;
}

export type LogSummary = {
  errors: number;
  warnings: number;
  ooms: number;
  restarts: number;
  cacheCreated: number;
  cacheRestored: number;
  requests: number;
  total: number;
};

/** The counts behind the summary strip on the Logs page. */
export function logSummary(evs: LogEvent[]): LogSummary {
  const s: LogSummary = {
    errors: 0, warnings: 0, ooms: 0, restarts: 0,
    cacheCreated: 0, cacheRestored: 0, requests: 0, total: evs.length,
  };
  for (const ev of evs) {
    if (ev.kind === "error") {
      s.errors++;
      if (ev.category === "oom") s.ooms++;
    } else if (ev.kind === "warning") {
      s.warnings++;
      if (ev.category === "oom") s.ooms++;
    } else if (ev.kind === "model" && ev.action === "spawn") {
      s.restarts++;
    } else if (ev.kind === "checkpoint") {
      if (ev.action === "created") s.cacheCreated++;
      else s.cacheRestored++;
    } else if (ev.kind === "request") {
      s.requests++;
    }
  }
  return s;
}

export type IssueLevel = "error" | "warning" | "neutral";

/** The colour level of a log entry. */
export function issueLevel(ev: LogEvent): IssueLevel {
  return ev.kind === "error" ? "error" : ev.kind === "warning" ? "warning" : "neutral";
}

/** One-line summary of an event's content: the message for errors/warnings,
 *  the key numbers for everything else. */
export function summarize(ev: LogEvent): string {
  switch (ev.kind) {
    case "error":
    case "warning":
      return ev.message;
    case "timing": {
      const parts: string[] = [];
      if (ev.genTps != null) parts.push(`${ev.genTps.toFixed(1)} decode t/s`);
      if (ev.promptTps != null) parts.push(`${ev.promptTps.toFixed(0)} prefill t/s`);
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
