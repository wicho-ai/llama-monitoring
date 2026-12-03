// Parser for llama.cpp server JSONL logs.
//
// Each raw line is a JSON object of the shape {type, time, level, msg}.
// In router mode, messages from spawned model instances are wrapped: the
// outer line has level "none" and a msg of the form "[<port>] <inner-json>\r\n"
// where the inner object carries its own {type, time, level, msg}. We unwrap
// that so classification works on the real message.
//
// llama writes `time` as microseconds since that server process started (the
// router and each model instance have their own clocks). parse() divides it by
// 1000 and returns milliseconds, keeping fractions. Times are only comparable
// within one process's lines; callers anchor each file to its own start.
// Durations inside message text ("eval time = ... ms") are already ms.

export type MemoryRow = {
  kind: "device" | "host" | string;
  name: string;
  description?: string;
  total?: number;
  free?: number;
  self: number;
  model: number;
  context: number;
  compute: number;
  unaccounted?: number;
};

export type MemoryBreakdown = {
  unit: string;
  rows: MemoryRow[];
};

export type ErrorCategory = "oom" | "http" | "cancelled" | "security" | "other";

export type LogEvent =
  | {
      kind: "timing";
      time: number;
      port?: number;
      // generation throughput
      genTps?: number;
      // prompt processing throughput
      promptTps?: number;
      // wall time for the whole request, ms
      totalMs?: number;
      // tokens in that request
      nTokens?: number;
      // speculative decoding
      draftAcceptance?: number;
      draftAccepted?: number;
      draftGenerated?: number;
      draftMeanLen?: number;
      // rolling window throughput (n_gen, tg, tg_3s)
      nGen?: number;
      tg?: number;
      tg3s?: number;
      raw: string;
    }
  | {
      kind: "checkpoint";
      time: number;
      port?: number;
      action: "created" | "restored";
      index?: number;
      maxIndex?: number;
      nTokens?: number;
      sizeMib?: number;
      posMin?: number;
      posMax?: number;
      nPast?: number;
      raw: string;
    }
  | {
      kind: "memory";
      time: number;
      port?: number;
      breakdown: MemoryBreakdown;
      raw: string;
    }
  | {
      kind: "model";
      time: number;
      port?: number;
      action: "spawn" | "available" | "loaded";
      name?: string;
      portSpawn?: number;
      raw: string;
    }
  | {
      kind: "error";
      time: number;
      port?: number;
      category: ErrorCategory;
      message: string;
      code?: number;
      raw: string;
    }
  | {
      kind: "warning";
      time: number;
      port?: number;
      category: ErrorCategory;
      message: string;
      code?: number;
      raw: string;
    }
  | {
      kind: "startup";
      time: number;
      port?: number;
      detail: string;
      raw: string;
    }
  | {
      kind: "shutdown";
      time: number;
      port?: number;
      detail: string;
      raw: string;
    }
  // A request was received: "slot operator (): id N | task N | new prompt,
  // n_ctx_slot = C, n_keep = K, task.n_tokens = T".
  | {
      kind: "request";
      time: number;
      port?: number;
      taskId?: number;
      slotId?: number;
      promptTokens?: number;
      nCtxSlot?: number;
      nKeep?: number;
      raw: string;
    }
  // Prompt cache state: "srv update: - cache state: N prompts, X MiB
  // (limits: L MiB, T tokens, E est)".
  | {
      kind: "cacheState";
      time: number;
      port?: number;
      prompts: number;
      usedMib: number;
      limitMib?: number;
      tokenLimit?: number;
      raw: string;
    }
  // One prompt cache entry: "srv update: - prompt <addr>: T tokens,
  // checkpoints: C, X MiB".
  | {
      kind: "cacheEntry";
      time: number;
      port?: number;
      address: string;
      tokens: number;
      checkpoints: number;
      sizeMib: number;
      raw: string;
    }
  // Slot selection: "slot select: id N | task T | selected slot by LCP
  // similarity, f_sim_best = S (> 0.100 thold), f_keep = K" or
  // "selected slot by LRU, n_tokens = T, t_last = L".
  | {
      kind: "slotSelect";
      time: number;
      port?: number;
      slotId?: number;
      taskId?: number;
      by: "lcp" | "lru";
      fSimBest?: number;
      fKeep?: number;
      nTokens?: number;
      tLast?: number;
      raw: string;
    }
  // "slot operator (): id N | task T | forcing full prompt re-processing ...":
  // a prefix was found but the KV could not be restored, so the whole prompt
  // is recomputed.
  | {
      kind: "fullReprocess";
      time: number;
      port?: number;
      slotId?: number;
      taskId?: number;
      raw: string;
    }
  // "slot release: id N | task T | stop processing: n_tokens = N, truncated = 0":
  // the request finished (or was stopped). This is the line that closes a
  // request, so the frontend can stitch the timing lines that belong to it.
  | {
      kind: "requestDone";
      time: number;
      port?: number;
      slotId?: number;
      taskId?: number;
      nTokens?: number;
      truncated: boolean;
      raw: string;
    };

// A raw, already-JSON-parsed log line.
type RawLine = {
  type?: string;
  time?: number;
  level?: string;
  msg?: string;
  data?: unknown;
};

// Unwrap a router-mode nested message. Returns the effective inner object,
// the port it came from, or null if the line is not a log line at all.
function unwrap(line: RawLine): { inner: RawLine; port?: number } | null {
  if (line.type !== "log" || typeof line.msg !== "string") return null;
  const msg = line.msg;

  // Nested form: "[<port>] {<json>}\r\n"
  const m = msg.match(/^\[(\d+)\]\s*(\{.*\})\s*$/s);
  if (m) {
    try {
      const inner = JSON.parse(m[2]) as RawLine;
      if (inner && typeof inner === "object") {
        return { inner, port: Number(m[1]) };
      }
    } catch {
      // fall through: treat as a plain message
    }
  }
  return { inner: line };
}

function num(s: string | undefined): number | undefined {
  if (s == null) return undefined;
  const n = Number(s);
  return Number.isFinite(n) ? n : undefined;
}

function classifyError(message: string): ErrorCategory {
  const low = message.toLowerCase();
  // Match specific OOM phrases only. A bare "oom" substring is unsafe: it
  // matches inside words like "room" (e.g. the "making room for prompt cache
  // entry" eviction warning) and misfiles hundreds of benign lines as OOMs.
  if (
    low.includes("out of memory") ||
    low.includes("cudamalloc failed") ||
    low.includes("cannot allocate") ||
    low.includes("memory allocation failed")
  )
    return "oom";
  if (low.includes("http client error") || low.includes("http error")) return "http";
  if (low.includes("cancelled") || low.includes("canceled")) return "cancelled";
  if (low.includes("security") || low.includes("cors") || low.includes("api key"))
    return "security";
  return "other";
}

// Parse a single raw log line (a JSON string) into a classified event, or null
// if it is noise / not a line we care about.
export function parse(line: string): LogEvent | null {
  if (!line || !line.trim()) return null;
  let parsed: RawLine;
  try {
    parsed = JSON.parse(line) as RawLine;
  } catch {
    return null;
  }

  const unwrapped = unwrap(parsed);
  if (!unwrapped) return null;
  const { inner, port } = unwrapped;
  // llama writes microseconds; convert once here so every event carries
  // milliseconds (fractions kept, not rounded).
  const time = (inner.time ?? parsed.time ?? 0) / 1000;
  const level = inner.level ?? parsed.level ?? "info";
  const msg = typeof inner.msg === "string" ? inner.msg : "";
  const raw = line;

  // fit_memory_breakdown: structured JSON in `data`.
  if (inner.type === "fit_memory_breakdown" && inner.data && typeof inner.data === "object") {
    const data = inner.data as MemoryBreakdown;
    if (Array.isArray(data.rows)) {
      return { kind: "memory", time, port, breakdown: data, raw };
    }
  }

  // Errors and warnings, by level.
  if (level === "error" || level === "warn") {
    // "got exception: {json}" carries a structured error message + code.
    let message = msg;
    let code: number | undefined;
    const exc = msg.match(/got exception:\s*(\{.*\})\s*$/s);
    if (exc) {
      try {
        const e = JSON.parse(exc[1]) as { error?: { code?: number; message?: string } };
        if (e.error?.message) {
          message = e.error.message;
          code = e.error.code;
        }
      } catch {
        // keep raw message
      }
    }
    const category = classifyError(message);
    const base = { time, port, category, message, code, raw };
    return level === "error" ? { ...base, kind: "error" as const } : { ...base, kind: "warning" as const };
  }

  let m: RegExpMatchArray | null;

  // Timing lines: "slot print_timing: id N | task N | <body>"
  if (msg.includes("print_timing")) {
    const body = msg.split("|", 3)[2] ?? "";
    const ev: LogEvent & { kind: "timing" } = {
      kind: "timing",
      time,
      port,
      raw,
    };

    if ((m = body.match(/prompt eval time\s*=\s*[\d.]+ ms \/ *\s*(\d+) tokens.*?([\d.]+) tokens per second/))) {
      ev.promptTps = num(m[2]);
      ev.nTokens = num(m[1]);
    } else if ((m = body.match(/eval time\s*=\s*[\d.]+ ms \/ *\s*(\d+) tokens.*?([\d.]+) tokens per second/))) {
      ev.genTps = num(m[2]);
      ev.nTokens = num(m[1]);
    } else if ((m = body.match(/total time\s*=\s*([\d.]+) ms \/ *\s*(\d+) tokens/))) {
      ev.totalMs = num(m[1]);
      ev.nTokens = num(m[2]);
    } else if ((m = body.match(/draft acceptance\s*=\s*([\d.]+) \(\s*(\d+) accepted \/ *\s*(\d+) generated\).*?mean len\s*=\s*([\d.]+)/))) {
      ev.draftAcceptance = num(m[1]);
      ev.draftAccepted = num(m[2]);
      ev.draftGenerated = num(m[3]);
      ev.draftMeanLen = num(m[4]);
    } else if ((m = body.match(/n_gen\s*=\s*(\d+), tg\s*=\s*([\d.]+) t\/s, tg_\ds\s*=\s*([\d.]+) t\/s/))) {
      ev.nGen = num(m[1]);
      ev.tg = num(m[2]);
      ev.tg3s = num(m[3]);
    } else if ((m = body.match(/prompt processing, n_tokens\s*=\s*(\d+).*?([\d.]+) tokens per second/))) {
      ev.promptTps = num(m[2]);
      ev.nTokens = num(m[1]);
    }

    // Only emit timing events that actually carry a number; otherwise it's
    // graph-realloc / acc-per-pos noise.
    const hasNumber =
      ev.promptTps != null ||
      ev.genTps != null ||
      ev.totalMs != null ||
      ev.draftAcceptance != null ||
      ev.tg != null;
    return hasNumber ? ev : null;
  }

  // Context checkpoints: created / restored.
  if ((m = msg.match(/created context checkpoint (\d+) of (\d+) \(pos_min = (\d+), pos_max = (\d+), n_tokens = (\d+), size = ([\d.]+) MiB\)/))) {
    return {
      kind: "checkpoint",
      time,
      port,
      action: "created",
      index: num(m[1]),
      maxIndex: num(m[2]),
      posMin: num(m[3]),
      posMax: num(m[4]),
      nTokens: num(m[5]),
      sizeMib: num(m[6]),
      raw,
    };
  }
  if ((m = msg.match(/restored context checkpoint \(pos_min = (\d+), pos_max = (\d+), n_tokens = (\d+), n_past = (\d+), size = ([\d.]+) MiB\)/))) {
    return {
      kind: "checkpoint",
      time,
      port,
      action: "restored",
      posMin: num(m[1]),
      posMax: num(m[2]),
      nTokens: num(m[3]),
      nPast: num(m[4]),
      sizeMib: num(m[5]),
      raw,
    };
  }

  // Model lifecycle.
  if ((m = msg.match(/spawning server instance with name=([^\s]+) on port (\d+)/))) {
    return {
      kind: "model",
      time,
      port,
      action: "spawn",
      name: m[1],
      portSpawn: num(m[2]),
      raw,
    };
  }
  if (msg.includes("model loaded")) {
    return { kind: "model", time, port, action: "loaded", raw };
  }
  if ((m = msg.match(/slot available, loading queued model name=([^\s]+)/))) {
    return { kind: "model", time, port, action: "available", name: m[1], raw };
  }

  // Requests: "slot operator (): id N | task T | new prompt, n_ctx_slot = C,
  // n_keep = K, task.n_tokens = N".
  if ((m = msg.match(/new prompt,\s*n_ctx_slot\s*=\s*(\d+),\s*n_keep\s*=\s*(\d+),\s*(?:task\.n_tokens|n_prompt_tokens)\s*=\s*(\d+)/))) {
    const slotM = msg.match(/\bid\s+(\d+)\s*\|/);
    const taskM = msg.match(/\| task\s+(\d+)\s*\|/);
    return {
      kind: "request",
      time,
      port,
      slotId: slotM ? num(slotM[1]) : undefined,
      taskId: taskM ? num(taskM[1]) : undefined,
      nCtxSlot: num(m[1]),
      nKeep: num(m[2]),
      promptTokens: num(m[3]),
      raw,
    };
  }

  // Prompt cache state: "srv update: - cache state: N prompts, X MiB
  // (limits: L MiB, T tokens, E est)".
  if ((m = msg.match(/cache state:\s*(\d+)\s+prompts?,\s*([\d.]+)\s+MiB\s*\(limits:\s*([\d.]+)\s+MiB,\s*(\d+)\s+tokens/))) {
    return {
      kind: "cacheState",
      time,
      port,
      prompts: num(m[1])!,
      usedMib: num(m[2])!,
      limitMib: num(m[3]),
      tokenLimit: num(m[4]),
      raw,
    };
  }

  // Prompt cache entry: "srv update: - prompt <addr>: T tokens, checkpoints: C, X MiB".
  if ((m = msg.match(/prompt\s+((?:0x)?[0-9a-fA-F]+):\s*(\d+)\s+tokens,\s*checkpoints:\s*(\d+),\s*([\d.]+)\s+MiB/))) {
    return {
      kind: "cacheEntry",
      time,
      port,
      address: m[1],
      tokens: num(m[2])!,
      checkpoints: num(m[3])!,
      sizeMib: num(m[4])!,
      raw,
    };
  }

  // Slot selection (LCP similarity or LRU).
  if (msg.includes("selected slot by LCP similarity")) {
    const slotM = msg.match(/\bid\s+(\d+)\s*\|/);
    const taskM = msg.match(/\| task\s+(-?\d+)\s*\|/);
    const simM = msg.match(/f_sim_best\s*=\s*([\d.]+)/);
    const keepM = msg.match(/f_keep\s*=\s*([\d.]+)/);
    return {
      kind: "slotSelect",
      time,
      port,
      slotId: slotM ? num(slotM[1]) : undefined,
      taskId: taskM ? num(taskM[1]) : undefined,
      by: "lcp",
      fSimBest: simM ? num(simM[1]) : undefined,
      fKeep: keepM ? num(keepM[1]) : undefined,
      raw,
    };
  }
  if (msg.includes("selected slot by LRU")) {
    const slotM = msg.match(/\bid\s+(\d+)\s*\|/);
    const taskM = msg.match(/\| task\s+(-?\d+)\s*\|/);
    const tokM = msg.match(/n_tokens\s*=\s*(\d+)/);
    const lastM = msg.match(/t_last\s*=\s*(-?\d+)/);
    return {
      kind: "slotSelect",
      time,
      port,
      slotId: slotM ? num(slotM[1]) : undefined,
      taskId: taskM ? num(taskM[1]) : undefined,
      by: "lru",
      nTokens: tokM ? num(tokM[1]) : undefined,
      tLast: lastM ? num(lastM[1]) : undefined,
      raw,
    };
  }

  // Full prompt re-processing: prefix found but KV not restorable.
  if (msg.includes("forcing full prompt re-processing")) {
    const slotM = msg.match(/\bid\s+(\d+)\s*\|/);
    const taskM = msg.match(/\| task\s+(\d+)\s*\|/);
    return {
      kind: "fullReprocess",
      time,
      port,
      slotId: slotM ? num(slotM[1]) : undefined,
      taskId: taskM ? num(taskM[1]) : undefined,
      raw,
    };
  }

  // Request finished: "slot release: id N | task T | stop processing:
  // n_tokens = N, truncated = 0". Closes the request that a "new prompt" line
  // opened.
  if (msg.includes("stop processing:")) {
    const slotM = msg.match(/\bid\s+(\d+)\s*\|/);
    const taskM = msg.match(/\| task\s+(\d+)\s*\|/);
    const tokM = msg.match(/n_tokens\s*=\s*(\d+)/);
    const truncM = msg.match(/truncated\s*=\s*(\d+)/);
    return {
      kind: "requestDone",
      time,
      port,
      slotId: slotM ? num(slotM[1]) : undefined,
      taskId: taskM ? num(taskM[1]) : undefined,
      nTokens: tokM ? num(tokM[1]) : undefined,
      truncated: truncM ? Number(truncM[1]) !== 0 : false,
      raw,
    };
  }

  // Startup.
  if (
    msg.includes("initializing ...") ||
    msg.includes("starting server in router mode") ||
    msg.includes("listening on")
  ) {
    return { kind: "startup", time, port, detail: msg.trim(), raw };
  }

  // Shutdown.
  if (
    msg.includes("shutting down") ||
    msg.includes("shutdown") ||
    msg.includes("SIGTERM") ||
    msg.includes("SIGINT") ||
    msg.includes("terminating")
  ) {
    return { kind: "shutdown", time, port, detail: msg.trim(), raw };
  }

  // Everything else (proxying, queued, mtmd loader, sampler dumps, etc.) is noise.
  return null;
}

export type AggregatedStats = {
  totalLines: number;
  events: number;
  ignored: number;
  timing: {
    count: number;
    genTps: { min?: number; max?: number; sum: number; n: number };
    promptTps: { min?: number; max?: number; sum: number; n: number };
    draftAcceptance: { min?: number; max?: number; sum: number; n: number };
    totalMs: { min?: number; max?: number; sum: number; n: number };
  };
  checkpoints: {
    created: number;
    restored: number;
    maxSizeMib?: number;
    minSizeMib?: number;
  };
  memory: {
    count: number;
    last?: MemoryBreakdown;
    gpus: string[];
  };
  models: {
    spawned: string[];
    loaded: number;
  };
  errors: { total: number; byCategory: Record<ErrorCategory, number> };
  warnings: { total: number; byCategory: Record<ErrorCategory, number> };
  startup: number;
  shutdown: number;
  requests: { count: number; promptTokens: { min?: number; max?: number; sum: number; n: number } };
  requestDone: { count: number; truncated: number };
  cache: {
    states: number;
    entries: number;
    maxUsedMib?: number;
    limitMib?: number;
    tokenLimit?: number;
  };
  slotSelects: { lcp: number; lru: number };
  fullReprocess: number;
};

function emptyCategory(): Record<ErrorCategory, number> {
  return { oom: 0, http: 0, cancelled: 0, security: 0, other: 0 };
}

function track(
  bucket: { min?: number; max?: number; sum: number; n: number },
  v: number
) {
  bucket.sum += v;
  bucket.n += 1;
  if (bucket.min == null || v < bucket.min) bucket.min = v;
  if (bucket.max == null || v > bucket.max) bucket.max = v;
}

// Parse a whole file's lines into aggregated stats.
export function parseFile(lines: string[]): AggregatedStats {
  const stats: AggregatedStats = {
    totalLines: lines.length,
    events: 0,
    ignored: 0,
    timing: {
      count: 0,
      genTps: { sum: 0, n: 0 },
      promptTps: { sum: 0, n: 0 },
      draftAcceptance: { sum: 0, n: 0 },
      totalMs: { sum: 0, n: 0 },
    },
    checkpoints: { created: 0, restored: 0 },
    memory: { count: 0, gpus: [] },
    models: { spawned: [], loaded: 0 },
    errors: { total: 0, byCategory: emptyCategory() },
    warnings: { total: 0, byCategory: emptyCategory() },
    startup: 0,
    shutdown: 0,
    requests: { count: 0, promptTokens: { sum: 0, n: 0 } },
    requestDone: { count: 0, truncated: 0 },
    cache: { states: 0, entries: 0 },
    slotSelects: { lcp: 0, lru: 0 },
    fullReprocess: 0,
  };
  const gpus = new Set<string>();

  for (const line of lines) {
    const ev = parse(line);
    if (!ev) {
      stats.ignored += 1;
      continue;
    }
    stats.events += 1;

    switch (ev.kind) {
      case "timing": {
        stats.timing.count += 1;
        if (ev.genTps != null) track(stats.timing.genTps, ev.genTps);
        if (ev.promptTps != null) track(stats.timing.promptTps, ev.promptTps);
        if (ev.draftAcceptance != null) track(stats.timing.draftAcceptance, ev.draftAcceptance);
        if (ev.totalMs != null) track(stats.timing.totalMs, ev.totalMs);
        break;
      }
      case "checkpoint": {
        if (ev.action === "created") stats.checkpoints.created += 1;
        else stats.checkpoints.restored += 1;
        if (ev.sizeMib != null) {
          if (stats.checkpoints.maxSizeMib == null || ev.sizeMib > stats.checkpoints.maxSizeMib)
            stats.checkpoints.maxSizeMib = ev.sizeMib;
          if (stats.checkpoints.minSizeMib == null || ev.sizeMib < stats.checkpoints.minSizeMib)
            stats.checkpoints.minSizeMib = ev.sizeMib;
        }
        break;
      }
      case "memory": {
        stats.memory.count += 1;
        stats.memory.last = ev.breakdown;
        for (const row of ev.breakdown.rows) {
          if (row.kind === "device") gpus.add(row.description ?? row.name);
        }
        break;
      }
      case "model": {
        if (ev.action === "spawn" && ev.name && !stats.models.spawned.includes(ev.name))
          stats.models.spawned.push(ev.name);
        if (ev.action === "loaded") stats.models.loaded += 1;
        break;
      }
      case "error": {
        stats.errors.total += 1;
        stats.errors.byCategory[ev.category] += 1;
        break;
      }
      case "warning": {
        stats.warnings.total += 1;
        stats.warnings.byCategory[ev.category] += 1;
        break;
      }
      case "startup":
        stats.startup += 1;
        break;
      case "shutdown":
        stats.shutdown += 1;
        break;
      case "request": {
        stats.requests.count += 1;
        if (ev.promptTokens != null) track(stats.requests.promptTokens, ev.promptTokens);
        break;
      }
      case "cacheState": {
        stats.cache.states += 1;
        if (ev.usedMib > (stats.cache.maxUsedMib ?? 0)) stats.cache.maxUsedMib = ev.usedMib;
        if (ev.limitMib != null) stats.cache.limitMib = ev.limitMib;
        if (ev.tokenLimit != null) stats.cache.tokenLimit = ev.tokenLimit;
        break;
      }
      case "cacheEntry": {
        stats.cache.entries += 1;
        break;
      }
      case "slotSelect": {
        stats.slotSelects[ev.by] += 1;
        break;
      }
      case "fullReprocess":
        stats.fullReprocess += 1;
        break;
      case "requestDone": {
        stats.requestDone.count += 1;
        if (ev.truncated) stats.requestDone.truncated += 1;
        break;
      }
    }
  }

  stats.memory.gpus = [...gpus];
  return stats;
}
