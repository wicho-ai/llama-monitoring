import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { liveDetailFrom, type LiveDetail, type LiveModel } from "../shared/live.js";
import { parse, type LogEvent } from "../shared/parser.js";
import {
  cacheSeries,
  cacheStateSeries,
  distinctModels,
  filterByPorts,
  issueLevel,
  lastMemory,
  logSummary,
  median,
  perfSeries,
  prefixReuse,
  requestRows,
  requestSeries,
  requestSummary,
  statusNumbers,
  summarize,
} from "../shared/views.js";

// Log server for llama-monitoring.
// Reads a live llama.cpp log file (--llama-log-file, default ./tmp), copies
// complete lines into capped shards, and serves those shards through a small,
// stable API shape so the UI can point at the real server.
//
//   GET /api/files                      -> [{name,size,mtime}] (one entry per log)
//   GET /api/file?name=X&offset=N&limit=M  -> {offset, lines:[{type,time,level,msg}]}
//       (name is a log base, offset a line number in the stitched log)
//   GET /api/stream?name=X              -> SSE: pushes each newly appended line as it appears
//       (&mode=notify: instead sends `changed` {line} at most once a second)
//   GET /api/overview?name=X&model=K    -> status tiles, chart series, summaries, memory,
//                                          model list and newest line, from the event index
//   GET /api/requests?name=X&model=K&before=I&after=I&limit=N -> {more, rows} newest first
//   GET /api/events?name=X&model=K&kind=k&before=L&after=L&limit=N -> {more, entries} newest first
//   GET /api/raw?name=X                 -> the live file's bytes, unfiltered (current session only)
//   GET /api/live/models                -> {models:[...]} proxied from the llama.cpp router's /v1/models
//   GET /api/live/metrics?model=X       -> the router's /metrics for X, as raw Prometheus text
//   GET /api/live/slots?model=X         -> the router's /slots for X, as JSON
//   GET /api/live/models-sse            -> SSE: the router's /models/sse status feed, piped through
//   GET /api/live/stream                -> SSE: the Models page feed (router, models, progress,
//                                          removed, metrics), one shared router connection
//   GET /api/health                     -> {ok:true}
//
// Read-only: the server never writes to the log files.
// 3800 is reserved for this project's log server. Do NOT use 517X — those are wicho's.

// Command-line arguments. With npm, arguments after `npm start --` reach the
// server; run `npm start -- --help` to see them. Each also has an env-var
// fallback (HOST, PORT, LOG_FILE, DIST_DIR, SHARD_DIR, SHARD_MAX_BYTES,
// LLAMA_SERVER, LIVE_INTERVAL_MS)
// for callers that prefer the environment.
function parseArgs(argv: string[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--help" || a === "-h") {
      console.log(
        [
          "Usage: tsx backend/index.ts [options]",
          "",
          "Options (env fallback shown in parentheses):",
          "  --llama-log-file <path>  the live llama.cpp log file, or a directory to auto-pick the newest .jsonl (LOG_FILE)",
          "  --host <addr>         address to bind to (HOST, default localhost)",
          "  --port <n>            port to listen on (PORT, default 3800)",
          "  --shard-dir <dir>   where rotated shards go (SHARD_DIR, default <log dir>/shards)",
          "  --shard-max-bytes <n>  cap per shard, min 1 KB (SHARD_MAX_BYTES, default 32 MB)",
          "  --dist-dir <dir>      built dashboard to serve (DIST_DIR, default ./dist)",
          "  --llama-server <url>  llama.cpp router to proxy live views from (LLAMA_SERVER, default: disabled)",
          "  --live-interval-ms <n>  how often to read router metrics while a browser watches, min 100 (LIVE_INTERVAL_MS, default 3000)",
        ].join("\n"),
      );
      process.exit(0);
    }
    if (!a.startsWith("--")) continue;
    const eq = a.indexOf("=");
    if (eq !== -1) {
      out[a.slice(2, eq)] = a.slice(eq + 1);
    } else {
      const v = argv[i + 1];
      if (v === undefined || v.startsWith("--")) {
        console.error(`Missing value for ${a}`);
        process.exit(1);
      }
      out[a.slice(2)] = v;
      i++;
    }
  }
  return out;
}

const ARGS = parseArgs(process.argv.slice(2));

const HOST = ARGS.host ?? process.env.HOST ?? "localhost";
const PORT = Number(ARGS.port ?? process.env.PORT ?? 3800);
const PROJECT_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
// The live llama.cpp log file (or a directory to auto-pick the newest .jsonl).
// --llama-log-file takes a full path; it drives both the live file and the
// log directory (its parent) that the auto-pick fallback and shards live in.
const LLM_LOG_FILE = path.resolve(
  ARGS["llama-log-file"] ?? process.env.LOG_FILE ?? path.join(PROJECT_ROOT, "tmp"),
);
// Built dashboard (vite build outputs to dist/).
const DIST_DIR = path.resolve(ARGS["dist-dir"] ?? process.env.DIST_DIR ?? path.join(PROJECT_ROOT, "dist"));
// The llama.cpp router to proxy live views from (model list, metrics, slots).
// --llama-server takes a base URL like http://192.168.1.76:9931; when unset
// (the default) the live endpoints are disabled and answer "not configured".
const LLAMA_SERVER = (ARGS["llama-server"] ?? process.env.LLAMA_SERVER ?? "").trim();
// How often the monitor reads each loaded model's router metrics while at
// least one browser is watching the Models page (milliseconds, min 100).
const LIVE_INTERVAL_MS = Math.max(
  100,
  Number(ARGS["live-interval-ms"] ?? process.env.LIVE_INTERVAL_MS ?? 3000) || 3000,
);

// Rotated shards: the live log file is copied (complete lines only) into
// shard files under SHARD_DIR, each capped at SHARD_MAX_BYTES.
// The UI only ever sees shards; the live file is never exposed.
// Default: ~/.llama-monitoring/shards/<log folder>, where <log folder> is the
// folder the live log file lives in, so different logs get separate subfolders.
// This keeps all shards in one place, independent of where the live log file
// lives. The folder's absolute path is turned into a relative subfolder by
// stripping its root: the leading slash on POSIX, or a drive-letter prefix
// (C:, C:\, C:/) on Windows — a drive-qualified path cannot be appended as a
// relative subfolder as-is.
const logDir = path.dirname(LLM_LOG_FILE);
const logDirSub = logDir
  .replace(/^[A-Za-z]:[\\/]?/, "") // strip a Windows drive-letter prefix
  .replace(/^[/\\]+/, ""); // strip the leading separator (POSIX root / leftover)
const SHARD_DIR = path.resolve(
  ARGS["shard-dir"] ??
    process.env.SHARD_DIR ??
    path.join(os.homedir(), ".llama-monitoring", "shards", logDirSub),
);
const SHARD_MAX_BYTES = Math.max(
  1024,
  Number(ARGS["shard-max-bytes"] ?? process.env.SHARD_MAX_BYTES ?? 32 * 1024 * 1024) || 32 * 1024 * 1024,
);

/** Zero-pad a sequence number to 5 digits: 1 -> "00001". */
function padSeq(seq: number): string {
  return String(Math.max(0, Math.floor(seq))).padStart(5, "0");
}

/**
 * Shard filename for a live log file's basename and a 1-based sequence:
 * "server.log" + 1 -> "server.log.shard-00001_20261130T084741Z.jsonl".
 * The sequence (zero-padded) gives correct ordering; the timestamp is for
 * humans. Pure so concat/split can reuse the naming.
 */
function shardName(logBase: string, seq: number, at: Date = new Date()): string {
  const ts = at.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}/, "");
  return `${logBase}.shard-${padSeq(seq)}_${ts}.jsonl`;
}

/** Extract the sequence number from a shard filename, or null if it doesn't match. */
export function seqFromShardName(name: string): number | null {
  // Timestamp is YYYYMMDDTHHMMSSZ (8 digits, a T, 6 digits), not 14 bare digits.
  const m = name.match(/\.shard-(\d+)_\d{8}T\d{6}Z\.jsonl$/);
  return m ? Number(m[1]) : null;
}

/**
 * List shard files in SHARD_DIR, sorted by sequence number (oldest first).
 * Returns {name, size, mtime} per shard. Pure w.r.t. the directory contents.
 */
function listShards(dir: string): { name: string; size: number; mtime: number }[] {
  let entries: fs.Dirent[];
  try {
    entries = fs.readdirSync(dir, { withFileTypes: true });
  } catch {
    return [];
  }
  const segs: { name: string; size: number; mtime: number; seq: number }[] = [];
  for (const e of entries) {
    if (!e.isFile()) continue;
    const seq = seqFromShardName(e.name);
    if (seq === null) continue;
    const st = fs.statSync(path.join(dir, e.name));
    segs.push({ name: e.name, size: st.size, mtime: st.mtimeMs, seq });
  }
  segs.sort((a, b) => a.seq - b.seq);
  return segs.map(({ seq: _seq, ...rest }) => rest);
}

/**
 * List the shards that belong to one log (its base name, e.g.
 * "llama.20261130_084741.jsonl"), in sequence order (oldest first). A log's
 * shards are the files named "<logBase>.shard-<seq>_<ts>.jsonl"; the ".shard-"
 * delimiter keeps the prefix match unambiguous even if one log base is a
 * prefix of another.
 */
export function listLogShards(dir: string, logBase: string): { name: string; size: number; mtime: number }[] {
  return listShards(dir).filter((s) => s.name.startsWith(logBase + ".shard-"));
}

/**
 * Highest sequence number among existing shards in SHARD_DIR, or 0 if
 * there are none — so numbering continues after a server restart.
 */
function nextSequence(dir: string): number {
  const seqs = listShards(dir)
    .map((s) => seqFromShardName(s.name))
    .filter((n): n is number => n !== null);
  const highest = seqs.reduce((max, n) => Math.max(max, n), 0);
  return highest + 1;
}

// ---------------------------------------------------------------------------
// Rotation engine
//
// The live log file is the single source of truth and is only ever read, never
// truncated or renamed. New bytes are copied (complete lines only) into rotated
// shard files under SHARD_DIR, each capped at SHARD_MAX_BYTES. Rotation
// only ever cuts on a line boundary, so every shard stays valid JSONL.
//
// State is keyed by the live file's basename so multiple live files can rotate
// independently. The split logic lives in small pure functions (bufferComplete-
// Lines, and the naming/listing above) so a later concat/split pass can reuse it.
// ---------------------------------------------------------------------------

type RotationState = {
  /** The live log file's basename (e.g. "llama.20261130_084741.jsonl"). */
  liveBase: string;
  /** 1-based sequence of the shard currently being written. */
  seq: number;
  /** Path of the current shard, or null until the first line lands. */
  currentPath: string | null;
  /** Bytes already written to the current shard. */
  bytes: number;
  /** A trailing partial line waiting for its newline to complete it. */
  pending: Buffer;
  /** How far we've read from the live file (its own read position). */
  liveOffset: number;
  /**
   * Total complete lines copied into shards for this live file so far.
   * A global, monotonic line number the SSE uses so its `line` field never
   * goes backwards across rotations or client reconnects (the client dedupes
   * on it).
   */
  totalLines: number;
};

/** One entry per live file, keyed by the live file's basename. */
const rotations = new Map<string, RotationState>();

/**
 * Split a buffer into complete lines and any trailing partial line. Pure, so
 * the same split can be reused by a later concat/split pass. A "complete line"
 * is everything up to and including its newline; the partial tail is whatever
 * follows the last newline (kept until it completes).
 */
export function bufferCompleteLines(buf: Buffer): { lines: Buffer[]; leftover: Buffer } {
  const lines: Buffer[] = [];
  let pos = 0;
  for (;;) {
    const nl = buf.indexOf(10, pos);
    if (nl === -1) break;
    lines.push(buf.subarray(pos, nl + 1));
    pos = nl + 1;
  }
  return { lines, leftover: buf.subarray(pos) };
}

/** Open (or create) SHARD_DIR if needed. */
function ensureShardDir(): void {
  fs.mkdirSync(SHARD_DIR, { recursive: true });
}

/** Absolute path of the shard for `st` at its current sequence. */
function shardPathFor(st: RotationState): string {
  return path.join(SHARD_DIR, shardName(st.liveBase, st.seq));
}

/**
 * Point at the current shard (at st.seq) and make sure SHARD_DIR exists.
 * Does not change the sequence — used to open the first shard, or after a
 * rotate. The file is created lazily on the first append, so an empty shard
 * never appears in listShards.
 */
function openCurrent(st: RotationState): void {
  ensureShardDir();
  st.currentPath = shardPathFor(st);
}

/**
 * Finish the current shard and advance to the next sequence. The next append
 * will open a fresh shard at the new sequence.
 */
function rotate(st: RotationState): void {
  st.seq += 1;
  st.bytes = 0;
  st.currentPath = null;
}

/**
 * Append one complete line to the current shard. If no shard is open yet,
 * open the first one at the current sequence (no increment). If the line would
 * not fit in the open shard, rotate first. After appending, if the shard
 * has reached the cap, rotate so the next line starts fresh. Appends are
 * synchronous so a shard is fully on disk before feedLiveFile returns — the
 * SSE tailer can read it with no gap. Only whole lines ever cross a boundary.
 */
function appendLine(st: RotationState, line: Buffer): void {
  if (st.currentPath === null) {
    openCurrent(st);
  } else if (st.bytes + line.length > SHARD_MAX_BYTES) {
    // The line won't fit; start a fresh shard for it. (A single line longer
    // than the cap still gets its own shard — lines are never split.)
    rotate(st);
    openCurrent(st);
  }
  const p = st.currentPath;
  if (p === null) return; // unreachable: openCurrent always sets it
  fs.appendFileSync(p, line);
  st.bytes += line.length;
  st.totalLines += 1;
  if (st.bytes >= SHARD_MAX_BYTES) rotate(st);
}

/**
 * The last complete line of a file (its bytes up to and including the final
 * newline), or null if the file has no complete line. Reads only the tail
 * (last `len` bytes) so it is cheap on large files. A shard holds only whole
 * lines, so its last line is the most recently captured one.
 */
function lastCompleteLine(filePath: string, len = 1_000_000): Buffer | null {
  let size: number;
  try {
    size = fs.statSync(filePath).size;
  } catch {
    return null;
  }
  if (size === 0) return null;
  const start = Math.max(0, size - len);
  const want = size - start;
  const fd = fs.openSync(filePath, "r");
  const buf = Buffer.alloc(want);
  let got = 0;
  while (got < want) {
    const n = fs.readSync(fd, buf, got, want - got, start + got);
    if (n === 0) break;
    got += n;
  }
  fs.closeSync(fd);
  const data = buf.subarray(0, got);
  const lastNl = data.lastIndexOf(10);
  if (lastNl === -1) return null;
  const prevNl = data.lastIndexOf(10, lastNl - 1);
  const lineStart = prevNl === -1 ? 0 : prevNl + 1;
  return data.subarray(lineStart, lastNl + 1);
}

/** Read the last `len` bytes of a file (or the whole file if smaller), or null. */
function readTail(filePath: string, len: number): Buffer | null {
  let size: number;
  try {
    size = fs.statSync(filePath).size;
  } catch {
    return null;
  }
  if (size === 0) return null;
  const start = Math.max(0, size - len);
  const want = size - start;
  const fd = fs.openSync(filePath, "r");
  const buf = Buffer.alloc(want);
  let got = 0;
  while (got < want) {
    const n = fs.readSync(fd, buf, got, want - got, start + got);
    if (n === 0) break;
    got += n;
  }
  fs.closeSync(fd);
  return buf.subarray(0, got);
}

/**
 * Read new bytes from the live file (from the engine's own read position) and
 * feed them through the rotation engine. The live file is only ever read here;
 * it is never truncated or renamed. Returns the number of new bytes consumed.
 */
export function feedLiveFile(livePath: string): number {
  const liveBase = path.basename(livePath);
  let st = rotations.get(liveBase);
  let start: number;
  if (st === undefined) {
    // First time we see this live file. If shards for it already exist (a
    // restart), we must decide whether the live file is the same session we
    // already captured or a fresh one: llama.cpp opens its log with fopen "w"
    // on every start, so a restart truncates the file and rewrites it from
    // the top. The tell is the last line of the newest shard — if it is
    // still in the live file, the file only grew (same session): resume from
    // where we left off, seeding the line counter with the lines already
    // captured and seeking the live file past them so they are not copied
    // again. If it is gone (or the file is empty), the file was truncated:
    // start fresh — the line counter resets to zero and the whole live file
    // is captured from the start, while the sequence keeps counting from the
    // highest existing so the old shards are never overwritten. With no
    // prior shards (a brand-new file) this is zero, so the whole file is
    // captured.
    const existingLines = totalLinesInShards(SHARD_DIR, liveBase);
    let liveOffset = 0;
    let totalLines = 0;
    if (existingLines > 0) {
      const newest = listLogShards(SHARD_DIR, liveBase);
      const lastLine = newest.length > 0
        ? lastCompleteLine(path.join(SHARD_DIR, newest[newest.length - 1].name))
        : null;
      const tail = readTail(livePath, 1_000_000);
      const sameSession = lastLine !== null && tail !== null && tail.includes(lastLine);
      if (sameSession) {
        liveOffset = byteOffsetAfterLine(livePath, existingLines);
        totalLines = existingLines;
      }
      // else: truncated/empty — liveOffset and totalLines stay zero (fresh).
    }
    st = {
      liveBase,
      seq: nextSequence(SHARD_DIR),
      currentPath: null,
      bytes: 0,
      pending: Buffer.alloc(0),
      liveOffset,
      totalLines,
    };
    rotations.set(liveBase, st);
    start = liveOffset;
  } else {
    start = st.liveOffset;
  }

  let size: number;
  try {
    size = fs.statSync(livePath).size;
  } catch {
    return 0; // live file gone; nothing to feed
  }
  if (size <= start) return 0;

  const want = Math.min(size - start, 1_000_000);
  const fd = fs.openSync(livePath, "r");
  const buf = Buffer.alloc(want);
  let got = 0;
  while (got < want) {
    const n = fs.readSync(fd, buf, got, want - got, start + got);
    if (n === 0) break;
    got += n;
  }
  fs.closeSync(fd);

  // Prepend the trailing partial line from the previous feed so a line split
  // across two reads still lands whole.
  const combined = Buffer.concat([st.pending, buf.subarray(0, got)]);
  st.pending = Buffer.alloc(0);
  const { lines, leftover } = bufferCompleteLines(combined);
  for (const line of lines) appendLine(st, line);
  st.pending = leftover;
  st.liveOffset = start + got;
  return got;
}

/**
 * The shard currently receiving new lines for a live file, or null if none
 * exists yet. If the rotation engine has an open shard, that is the active
 * one; otherwise (just rotated, waiting for the next line to open a fresh
 * shard) it is the highest-sequence shard already written for this file.
 * The SSE tails this and follows it forward as it rotates.
 */
export function activeShardPath(liveBase: string): string | null {
  const st = rotations.get(liveBase);
  if (st === undefined) return null;
  if (st.currentPath !== null) return st.currentPath;
  // No open shard: the active one is the newest shard written for this
  // live file. listShards sorts by sequence ascending, so the last match is
  // the highest. The ".shard-" delimiter in the name keeps the prefix match
  // unambiguous even if one live base is a prefix of another.
  const segs = listShards(SHARD_DIR).filter((s) =>
    s.name.startsWith(liveBase + ".shard-"),
  );
  if (segs.length === 0) return null;
  return path.join(SHARD_DIR, segs[segs.length - 1].name);
}

/**
 * The rotation engine's monotonic line counter for a live file (the Nth line
 * of the whole stitched log, including every shard written so far). This is
 * the source of truth the SSE tailer baselines its `line` field against, so a
 * stream's numbers continue the log's history rather than restarting at the
 * active shard's own line count. If the engine has not seen this live file
 * yet (e.g. it just restarted and the live file has not been fed), fall back
 * to the lines already on disk.
 */
export function engineTotalLines(liveBase: string): number {
  const st = rotations.get(liveBase);
  if (st !== undefined) return st.totalLines;
  return totalLinesInShards(SHARD_DIR, liveBase);
}

// ---------------------------------------------------------------------------
// Live-file watcher
//
// The live log file is the single source of truth: it is only ever read, never
// truncated or renamed. A background loop reads its new bytes and feeds them
// through the rotation engine, which copies complete lines into shard files
// under SHARD_DIR. The UI only ever sees those shards.
// ---------------------------------------------------------------------------

/**
 * The live log file to watch. --llama-log-file names it explicitly; if it is a
 * directory (or missing), it is the most recent top-level .jsonl in that
 * directory by mtime. llama.cpp writes forever to one live file, so the newest
 * top-level log is the active one and older ones (previous sessions) are left
 * untouched.
 */
function resolveLiveFile(): string | null {
  const target = LLM_LOG_FILE;
  if (fs.existsSync(target) && fs.statSync(target).isFile()) {
    return target;
  }
  // A directory (or a missing path): auto-pick the newest top-level .jsonl.
  let entries: fs.Dirent[];
  try {
    entries = fs.readdirSync(target, { withFileTypes: true });
  } catch {
    return null;
  }
  let best: { name: string; mtime: number } | null = null;
  for (const e of entries) {
    if (!e.isFile() || !e.name.endsWith(".jsonl")) continue;
    const st = fs.statSync(path.join(target, e.name));
    if (best === null || st.mtimeMs > best.mtime) best = { name: e.name, mtime: st.mtimeMs };
  }
  return best === null ? null : path.join(target, best.name);
}

/**
 * Start the background loop that feeds the live file into the rotation engine.
 * A 1 s tick is enough: feedLiveFile only reads bytes appended since the
 * last tick, so it is a cheap no-op when nothing new has landed. The SSE side
 * (fs.watch plus its own 1 s safety net) then delivers the new shard lines
 * to the dashboard, so end-to-end latency stays around a second or two.
 */
function startRotationWatcher(): void {
  const tick = () => {
    const live = resolveLiveFile();
    if (live === null) return;
    try {
      feedLiveFile(live);
    } catch (err) {
      console.error("[rotation] feed failed:", err);
    }
  };
  tick(); // feed once immediately so the first lines land without waiting
  setInterval(tick, 1000);
}

const CONTENT_TYPES: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".ico": "image/x-icon",
  ".map": "application/json",
  ".json": "application/json",
  ".woff2": "font/woff2",
};

/** Serve a file from DIST_DIR, or null if the path escapes DIST_DIR. */
function resolveStaticFile(pathname: string): string | null {
  const p = path.resolve(DIST_DIR, "." + path.posix.normalize(pathname));
  if (p !== DIST_DIR && !p.startsWith(DIST_DIR + path.sep)) return null;
  return p;
}

function serveStatic(res: http.ServerResponse, filePath: string) {
  const ext = path.extname(filePath).toLowerCase();
  const type = CONTENT_TYPES[ext] ?? "application/octet-stream";
  const body = fs.readFileSync(filePath);
  res.writeHead(200, { "content-type": type });
  res.end(body);
}

/**
 * Serve the built dashboard from DIST_DIR. If the path is a real file under
 * dist, serve it; otherwise fall back to index.html (single-page app).
 */
function serveDashboard(res: http.ServerResponse, pathname: string) {
  const filePath = resolveStaticFile(pathname);
  if (filePath && fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
    return serveStatic(res, filePath);
  }
  const index = path.join(DIST_DIR, "index.html");
  if (fs.existsSync(index)) return serveStatic(res, index);
  return sendError(res, 404, "not found (run `npm run build` first?)");
}

type LogLine = { type?: string; time?: number; level?: string; msg?: string };

// ---------------------------------------------------------------------------
// Live proxy
//
// The browser talks to these endpoints, never to the llama.cpp router
// directly: the router's address stays server-side (no CORS, no hard-coded
// IP in the UI). The router may be down or slow at any time, so every call
// is time-bounded and any failure comes back as a clean JSON error — the
// server itself never crashes or blocks on it.
// ---------------------------------------------------------------------------

/** How long a single router call may take before we give up on it. */
const LIVE_TIMEOUT_MS = 4000;

/**
 * Fetch a path on the llama.cpp router with a hard time limit. Resolves with
 * the response on success; rejects (with a plain Error) on timeout, network
 * failure or a non-2xx status. The caller converts the rejection into a JSON
 * error response. `accept` sets the Accept header so the router answers in
 * the shape the caller wants (JSON for /v1/models and /slots, plain text for
 * /metrics).
 */
async function fetchFromRouter(pathname: string, accept = "application/json"): Promise<Response> {
  const controller = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, LIVE_TIMEOUT_MS);
  try {
    const res = await fetch(new URL(pathname, LLAMA_SERVER), {
      signal: controller.signal,
      headers: { accept },
    });
    if (!res.ok) throw new Error(`router answered ${res.status} for ${pathname}`);
    return res;
  } catch (err) {
    // An abort can be ours (the timeout fired) or the network giving up;
    // ours is the one worth naming, so the caller's error says "timed out"
    // instead of the generic "aborted".
    if (timedOut) throw new Error(`router timed out after ${LIVE_TIMEOUT_MS} ms`);
    throw err;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * The `model` query parameter of a live endpoint, or null if it is missing or
 * not a plain name. The router answers /metrics and /slots with a 400 when no
 * model is named, so the proxy rejects the request itself with a clear 400
 * instead of letting the router's error through.
 */
function liveModelParam(url: URL): string | null {
  const m = url.searchParams.get("model");
  if (!m) return null;
  return m;
}

/**
 * GET /api/live/models — the router's model fleet, proxied from its
 * /v1/models. Answers:
 *   200 {models:[...]}            the router's list, as it sent it
 *   503 {error:"not configured"}  --llama-server / LLAMA_SERVER is unset
 *   502 {error:"router not reachable ..."}  the router is down, slow or
 *                                            answered with an error
 */
async function handleLiveModels(res: http.ServerResponse) {
  if (!LLAMA_SERVER) return sendError(res, 503, "not configured");
  try {
    const body = await (await fetchFromRouter("/v1/models")).json();
    // The router's /v1/models answers with an OpenAI-style `data` list.
    sendJson(res, 200, { models: body?.data ?? body?.models ?? [], at: Date.now() });
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    sendError(res, 502, `router not reachable: ${reason}`);
  }
}

/**
 * GET /api/live/metrics?model=X — the router's Prometheus metrics for one
 * model, proxied from its /metrics. The body is the router's raw Prometheus
 * text (the frontend parses it), not JSON. Answers:
 *   200 (text/plain)   the router's metrics, as it sent them
 *   400 {error:...}    the model parameter is missing
 *   503 {error:"not configured"}  --llama-server / LLAMA_SERVER is unset
 *   502 {error:"router not reachable ..."}  the router is down, slow or
 *                                            answered with an error
 */
async function handleLiveMetrics(res: http.ServerResponse, url: URL) {
  if (!LLAMA_SERVER) return sendError(res, 503, "not configured");
  const model = liveModelParam(url);
  if (!model) return sendError(res, 400, "missing model");
  try {
    // The router's /metrics wants the model as a query parameter and answers
    // with plain Prometheus text, so ask for text and pass the body through.
    const body = await (await fetchFromRouter(`/metrics?model=${encodeURIComponent(model)}`, "text/plain")).text();
    res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
    res.end(body);
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    sendError(res, 502, `router not reachable: ${reason}`);
  }
}

/**
 * GET /api/live/slots?model=X — the router's per-slot state for one model,
 * proxied from its /slots. Answers:
 *   200 {slots:[...]}            the router's slot list, as it sent it
 *   400 {error:...}              the model parameter is missing
 *   503 {error:"not configured"} --llama-server / LLAMA_SERVER is unset
 *   502 {error:"router not reachable ..."}  the router is down, slow or
 *                                            answered with an error
 */
async function handleLiveSlots(res: http.ServerResponse, url: URL) {
  if (!LLAMA_SERVER) return sendError(res, 503, "not configured");
  const model = liveModelParam(url);
  if (!model) return sendError(res, 400, "missing model");
  try {
    const body = await (await fetchFromRouter(`/slots?model=${encodeURIComponent(model)}`)).json();
    // The router answers with a `slots` list; pass it through under the same
    // key so the frontend sees one stable shape.
    sendJson(res, 200, { slots: body?.slots ?? body ?? [], at: Date.now() });
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    sendError(res, 502, `router not reachable: ${reason}`);
  }
}

/**
 * GET /api/live/models-sse — the router's live model-status feed, proxied from
 * its /models/sse. Unlike the other live endpoints this one is long-lived: the
 * connection stays open and the router pushes a `model_status` event only when
 * the fleet changes (it is quiet while stable). The router's bytes are piped
 * through unchanged, so the client sees the same SSE frames the router sends.
 * Answers:
 *   200 (text/event-stream)   the router's feed, streamed as it arrives
 *   503 {error:"not configured"}  --llama-server / LLAMA_SERVER is unset
 *   502 {error:"router not reachable ..."}  the router is down, slow or
 *                                            answered with an error
 *
 * If the router connection drops or errors after the stream has started, the
 * client stream is ended cleanly (no crash, no hang): the browser's
 * EventSource reconnects on its own and a fresh request re-opens the feed.
 */
async function handleLiveModelsSse(res: http.ServerResponse) {
  if (!LLAMA_SERVER) return sendError(res, 503, "not configured");

  // The stream is tied to the client: when the client goes away we abort the
  // router fetch so we never hold a router connection for a dead client.
  // `res`'s close fires when the response ends or the socket drops (not
  // immediately, as `req`'s close would for a bodyless GET), so it is the
  // right signal for "the client is gone".
  const controller = new AbortController();
  res.on("close", () => controller.abort());

  let upstream: Response;
  try {
    // No time limit here (fetchFromRouter is wrong for a stream that is
    // meant to stay open): the only bound is the client's own lifetime.
    upstream = await fetch(new URL("/models/sse", LLAMA_SERVER), {
      signal: controller.signal,
      headers: { accept: "text/event-stream" },
    });
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    return sendError(res, 502, `router not reachable: ${reason}`);
  }
  if (!upstream.ok || !upstream.body) {
    return sendError(res, 502, `router answered ${upstream.status} for /models/sse`);
  }

  res.writeHead(200, {
    "content-type": "text/event-stream",
    "cache-control": "no-cache, no-transform",
    "connection": "keep-alive",
    "x-accel-buffering": "no",
  });
  // An SSE comment (a line starting with ":") flushes the headers to the
  // client immediately; without it the router's first event would be the only
  // thing that ever triggers a write, and the browser would wait (and time
  // out) before knowing the stream is open.
  res.write(": connected\n\n");

  // Read the router's stream chunk by chunk and write each chunk through to
  // the client: the frames are already in SSE form, so nothing is re-encoded.
  // The loop ends when the router closes the stream (clean end) or when the
  // fetch is aborted because the client went away; either way the client
  // stream is ended cleanly so the browser's EventSource reconnects.
  const reader = upstream.body.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) res.write(value);
    }
  } catch {
    // Router stream errored or was aborted; fall through to end the client.
  } finally {
    res.end();
  }
}

// ---------------------------------------------------------------------------
// Live hub: one router connection shared by every open Models page.
//
// Browsers join with an SSE response. While at least one is connected the hub
// holds a single connection to the router's /models/sse feed and keeps the
// latest model list; when the feed reports a change it re-fetches the list and
// pushes it to every browser as `event: models`. Router trouble is pushed as
// `event: router` {error}; the hub retries every LIVE_RETRY_MS and, once the
// router answers again, pushes `router` {ok:true} followed by fresh `models`.
// When the last browser leaves, the router connection is closed.
//
// Loading and download progress is kept per model and pushed as
// `event: progress` {model, progress|null} (null once the model settles);
// a removed model is dropped from the list and pushed as `event: removed`.
//
// While any browser is connected, every LIVE_INTERVAL_MS the hub reads
// /metrics for each loaded model and pushes `event: metrics` {at, models}.
//
// Router events are handled in liveOnRouterEvent; event kinds it does not
// know are ignored, so new kinds can be added there without touching the
// connection logic.
// ---------------------------------------------------------------------------

const LIVE_RETRY_MS = 3000;

type LiveRouterState = { ok: true } | { error: string };

/**
 * What a model is busy with right now, as pushed in `event: progress`.
 * `loading`: the router's own stages while it loads the model (value 0..1).
 * `downloading`: bytes done / total, summed over every file being fetched.
 */
type LiveProgress =
  | { kind: "loading"; current: unknown; stages: unknown[]; value: number }
  | { kind: "downloading"; done: number; total: number };

const liveHub = {
  /** Connected browser streams. */
  clients: new Set<http.ServerResponse>(),
  /** Latest model list from the router, or null before the first fetch. */
  models: null as LiveModel[] | null,
  /** Latest router state, or null before the first connect attempt ends. */
  router: null as LiveRouterState | null,
  /** Aborts the current router feed connection (null when none is open). */
  feed: null as AbortController | null,
  /** Pending reconnect after a router error. */
  retryTimer: null as NodeJS.Timeout | null,
  /** A model-list fetch is running / another was asked for meanwhile. */
  modelsBusy: false,
  modelsAgain: false,
  /** Current progress per model id; a model with nothing going on has no entry. */
  progress: new Map<string, LiveProgress>(),
  /** Per model, the latest {done, total} for each file being downloaded. */
  downloads: new Map<string, Map<string, { done: number; total: number }>>(),
  /** Repeating metrics timer, running while any browser is connected. */
  metricsTimer: null as NodeJS.Timeout | null,
  /** A metrics pass is running (the next tick is skipped until it ends). */
  metricsBusy: false,
  /** Latest metrics pushed, or null before the first pass. */
  metrics: null as { at: number; models: Record<string, LiveDetail> } | null,
};

/** Write one named SSE event to one browser stream. */
function liveSend(res: http.ServerResponse, event: string, data: unknown) {
  res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}

/** Write one named SSE event to every connected browser. */
function liveBroadcast(event: string, data: unknown) {
  for (const res of liveHub.clients) liveSend(res, event, data);
}

/**
 * Add a browser stream to the hub. The first one opens the router feed.
 * The caller has already written the SSE headers; the stream leaves the hub
 * by itself when it closes.
 */
function liveHubJoin(res: http.ServerResponse) {
  liveHub.clients.add(res);
  res.on("close", () => liveHubLeave(res));
  if (liveHub.clients.size === 1) {
    liveConnect();
    liveHub.metricsTimer = setInterval(() => void liveRefreshMetrics(), LIVE_INTERVAL_MS);
  }
}

/** Remove a browser stream. When the last one leaves, close the router feed. */
function liveHubLeave(res: http.ServerResponse) {
  if (!liveHub.clients.delete(res)) return;
  if (liveHub.clients.size > 0) return;
  if (liveHub.retryTimer) clearTimeout(liveHub.retryTimer);
  liveHub.retryTimer = null;
  if (liveHub.metricsTimer) clearInterval(liveHub.metricsTimer);
  liveHub.metricsTimer = null;
  liveHub.metrics = null;
  liveHub.feed?.abort();
  liveHub.feed = null;
  // Nobody is watching, so the cached list would only go stale; the next
  // browser to join gets a fresh one.
  liveHub.models = null;
  liveHub.router = null;
  liveHub.progress.clear();
  liveHub.downloads.clear();
}

/** Record a router failure, tell the browsers, and schedule a reconnect. */
function liveRouterFailed(feed: AbortController, reason: string) {
  // Only the current feed may fail the hub; an old one that was replaced or
  // closed because everyone left is ignored.
  if (liveHub.feed !== feed) return;
  feed.abort();
  liveHub.feed = null;
  liveHub.router = { error: `router not reachable: ${reason}` };
  liveBroadcast("router", liveHub.router);
  if (liveHub.clients.size === 0 || liveHub.retryTimer) return;
  liveHub.retryTimer = setTimeout(() => {
    liveHub.retryTimer = null;
    if (liveHub.clients.size > 0) liveConnect();
  }, LIVE_RETRY_MS);
}

/**
 * Re-fetch the router's model list and push it as `event: models`. Calls that
 * arrive while a fetch is running are folded into one more fetch after it, so
 * a burst of router events costs at most two requests.
 */
async function liveRefreshModels() {
  if (liveHub.modelsBusy) {
    liveHub.modelsAgain = true;
    return;
  }
  liveHub.modelsBusy = true;
  try {
    do {
      liveHub.modelsAgain = false;
      // Tie each fetch to the feed that is open when it starts, so a feed
      // replaced during a fetch does not let stale results through.
      const feed = liveHub.feed;
      if (!feed) return;
      try {
        const body = await (await fetchFromRouter("/v1/models")).json();
        if (liveHub.feed !== feed) return; // closed or replaced meanwhile
        // Same shape as /api/live/models: the router's OpenAI-style `data` list.
        liveHub.models = (body?.data ?? body?.models ?? []) as LiveModel[];
        liveBroadcast("models", { models: liveHub.models, at: Date.now() });
      } catch (err) {
        liveRouterFailed(feed, err instanceof Error ? err.message : String(err));
        return;
      }
    } while (liveHub.modelsAgain);
  } finally {
    liveHub.modelsBusy = false;
  }
}

/**
 * One metrics pass: read /metrics for every loaded model, convert it to the
 * Models page numbers and push them all as `event: metrics` {at, models}.
 * A tick that comes while the last pass still runs is skipped. A model whose
 * fetch fails keeps its last numbers; models no longer loaded are dropped.
 */
async function liveRefreshMetrics() {
  if (liveHub.metricsBusy || !liveHub.models || !liveHub.feed) return;
  liveHub.metricsBusy = true;
  const timer = liveHub.metricsTimer;
  try {
    const loaded = liveHub.models.filter((m) => m.status?.value === "loaded");
    const previous = liveHub.metrics?.models ?? {};
    const next: Record<string, LiveDetail> = {};
    await Promise.all(
      loaded.map(async (m) => {
        try {
          const text = await (
            await fetchFromRouter(`/metrics?model=${encodeURIComponent(m.id)}`, "text/plain")
          ).text();
          next[m.id] = liveDetailFrom(m, text);
        } catch {
          if (previous[m.id]) next[m.id] = previous[m.id];
        }
      }),
    );
    // Everyone left (or left and came back) during the pass: drop the result.
    if (liveHub.metricsTimer !== timer || !timer) return;
    // A model removed during the pass keeps no numbers.
    for (const id of Object.keys(next)) {
      if (!liveHub.models?.some((m) => m.id === id)) delete next[id];
    }
    liveHub.metrics = { at: Date.now(), models: next };
    liveBroadcast("metrics", liveHub.metrics);
  } finally {
    liveHub.metricsBusy = false;
  }
}

/** React to one event from the router's /models/sse feed. */
function liveOnRouterEvent(name: string, data: string) {
  let msg: { model?: string; event?: string; data?: unknown } = {};
  try {
    msg = JSON.parse(data);
  } catch {
    // Not JSON: the SSE event name alone still says what happened.
  }
  const model = typeof msg.model === "string" ? msg.model : "";
  const body = (msg.data && typeof msg.data === "object" ? msg.data : {}) as Record<string, any>;
  switch (msg.event ?? name) {
    case "model_status": {
      const status = body.status;
      const p = body.progress;
      if (model && status === "loading" && p && typeof p === "object") {
        liveSetProgress(model, {
          kind: "loading",
          current: p.current ?? null,
          stages: Array.isArray(p.stages) ? p.stages : [],
          value: Number(p.value) || 0,
        });
      } else if (model && (status === "loaded" || status === "unloaded" || status === "sleeping")) {
        liveHub.downloads.delete(model);
        liveSetProgress(model, null);
      }
      void liveRefreshModels();
      break;
    }
    case "download_progress": {
      if (!model) break;
      // data is {<file url>: {done, total}}; keep each file's latest numbers
      // and push the sum, so events that name only some files still add up.
      const files = liveHub.downloads.get(model) ?? new Map<string, { done: number; total: number }>();
      for (const [url, f] of Object.entries(body)) {
        if (!f || typeof f !== "object") continue;
        files.set(url, { done: Number((f as any).done) || 0, total: Number((f as any).total) || 0 });
      }
      liveHub.downloads.set(model, files);
      let done = 0;
      let total = 0;
      for (const f of files.values()) {
        done += f.done;
        total += f.total;
      }
      liveSetProgress(model, { kind: "downloading", done, total });
      break;
    }
    case "model_remove":
      if (!model) break;
      liveHub.progress.delete(model);
      liveHub.downloads.delete(model);
      if (liveHub.models) liveHub.models = liveHub.models.filter((m) => m.id !== model);
      if (liveHub.metrics) delete liveHub.metrics.models[model];
      liveBroadcast("removed", { model });
      break;
    case "models_reload":
      void liveRefreshModels();
      break;
    default:
      // Unknown or deliberately skipped kinds (model_memory, ...) are ignored.
      break;
  }
}

/** Store (or clear, with null) one model's progress and push it as `event: progress`. */
function liveSetProgress(model: string, progress: LiveProgress | null) {
  if (progress) liveHub.progress.set(model, progress);
  else if (!liveHub.progress.delete(model)) return; // nothing to clear
  liveBroadcast("progress", { model, progress });
}

/**
 * Open the router's /models/sse feed, fetch the model list, and read the feed
 * until it ends. Any failure goes through liveRouterFailed, which retries.
 */
async function liveConnect() {
  if (!LLAMA_SERVER || liveHub.feed) return;
  const feed = new AbortController();
  liveHub.feed = feed;

  let upstream: Response;
  try {
    upstream = await fetch(new URL("/models/sse", LLAMA_SERVER), {
      signal: feed.signal,
      headers: { accept: "text/event-stream" },
    });
    if (!upstream.ok || !upstream.body) throw new Error(`router answered ${upstream.status} for /models/sse`);
  } catch (err) {
    return liveRouterFailed(feed, err instanceof Error ? err.message : String(err));
  }
  if (liveHub.feed !== feed) return;

  liveHub.router = { ok: true };
  liveBroadcast("router", liveHub.router);
  void liveRefreshModels();

  // Split the feed into SSE frames: lines up to a blank line, with an
  // optional `event:` name and one or more `data:` lines.
  const reader = upstream.body.pipeThrough(new TextDecoderStream()).getReader();
  let buf = "";
  let event = "";
  let data: string[] = [];
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      buf += value;
      let nl: number;
      while ((nl = buf.indexOf("\n")) !== -1) {
        const line = buf.slice(0, nl).replace(/\r$/, "");
        buf = buf.slice(nl + 1);
        if (line === "") {
          if (data.length && liveHub.feed === feed) liveOnRouterEvent(event, data.join("\n"));
          event = "";
          data = [];
        } else if (line.startsWith("event:")) {
          event = line.slice(6).trim();
        } else if (line.startsWith("data:")) {
          data.push(line.slice(5).replace(/^ /, ""));
        }
        // Comments (":") and other fields are ignored.
      }
    }
    liveRouterFailed(feed, "router closed the /models/sse feed");
  } catch (err) {
    liveRouterFailed(feed, err instanceof Error ? err.message : String(err));
  }
}

/**
 * GET /api/live/stream — the Models page's single live feed, served by the hub.
 * Answers:
 *   200 (text/event-stream)   named events: `router`, `models`, `progress`,
 *                             `removed`, `metrics` (see the hub notes above)
 *   503 {error:"not configured"}  --llama-server / LLAMA_SERVER is unset
 *
 * On connect the browser first gets what the hub already knows (latest
 * `router`, `models`, one `progress` per busy model, latest `metrics`), then
 * live events as they happen. Router trouble arrives as `router` {error}
 * instead of an HTTP error, so the stream itself stays open.
 */
function handleLiveStream(res: http.ServerResponse) {
  if (!LLAMA_SERVER) return sendError(res, 503, "not configured");
  res.writeHead(200, {
    "content-type": "text/event-stream",
    "cache-control": "no-cache, no-transform",
    "connection": "keep-alive",
    "x-accel-buffering": "no",
  });
  // Flush the headers at once so the browser knows the stream is open.
  res.write(": connected\n\n");
  // Catch this browser up before it joins, so it never sees a state twice.
  if (liveHub.router) liveSend(res, "router", liveHub.router);
  if (liveHub.models) liveSend(res, "models", { models: liveHub.models, at: Date.now() });
  for (const [model, progress] of liveHub.progress) liveSend(res, "progress", { model, progress });
  if (liveHub.metrics) liveSend(res, "metrics", liveHub.metrics);
  if (res.destroyed) return;
  liveHubJoin(res);
}

function sendJson(res: http.ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(body));
}

function sendError(res: http.ServerResponse, status: number, message: string) {
  sendJson(res, status, { error: message });
}

/** Parse one JSONL line; returns null for blank or malformed lines. */
function parseLine(raw: string): LogLine | null {
  const s = raw.trim();
  if (!s) return null;
  try {
    const obj = JSON.parse(s);
    if (obj && typeof obj === "object") return obj as LogLine;
    return null;
  } catch {
    return null;
  }
}

/**
 * Read `limit` lines starting at byte `offset`. If `atBoundary` is false and
 * the offset lands in the middle of a line (it is not a line boundary), skip
 * to the next newline; if true, the offset is already at a line start and the
 * first line is kept. Returns the lines and the byte offset just past the last
 * line read — that value is what the client passes as the next offset.
 */
function readLinesFrom(filePath: string, offset: number, limit: number, atBoundary: boolean): { offset: number; lines: LogLine[] } {
  const size = fs.statSync(filePath).size;
  const start = Math.max(0, Math.min(offset, size));
  if (start >= size) return { offset: start, lines: [] };

  // Read in chunks until we have `limit` complete lines or reach EOF.
  // The old code read a fixed 1 MB window, which held fewer lines than
  // `limit` for dense logs, so the offset never advanced past the window
  // and the client looped on the same data.
  const fd = fs.openSync(filePath, "r");
  const CHUNK = 1_000_000;
  const lines: LogLine[] = [];
  let abs = start; // absolute byte position
  let buf = Buffer.alloc(0);
  let first = true;

  while (lines.length < limit && abs < size) {
    const want = Math.min(CHUNK, size - abs);
    const chunk = Buffer.alloc(want);
    const n = fs.readSync(fd, chunk, 0, want, abs);
    if (n === 0) break;
    buf = first ? chunk.subarray(0, n) : Buffer.concat([buf, chunk.subarray(0, n)]);
    first = false;
    abs += n;

    // If we didn't start on a line boundary, drop the partial first line.
    let pos = 0;
    if (!atBoundary && start > 0 && buf[0] !== 10) {
      const nl = buf.indexOf(10, 0);
      if (nl === -1) { buf = Buffer.alloc(0); continue; }
      pos = nl + 1;
    }

    // Parse complete lines from the buffer.
    while (pos < buf.length && lines.length < limit) {
      const nl = buf.indexOf(10, pos);
      if (nl === -1) break; // incomplete last line: keep it for the next chunk
      const parsed = parseLine(buf.toString("utf8", pos, nl));
      if (parsed) lines.push(parsed);
      pos = nl + 1;
    }

    // Keep the incomplete tail for the next iteration.
    if (pos > 0 && pos < buf.length) {
      buf = buf.subarray(pos);
    } else if (pos >= buf.length) {
      buf = Buffer.alloc(0);
    }
  }
  fs.closeSync(fd);

  // The next offset is where we stopped parsing: `abs` minus the length of
  // the incomplete tail we kept in `buf`. If we hit EOF, it's `abs`.
  const nextOffset = abs - buf.length;

  return { offset: nextOffset, lines };
}

/**
 * The byte offset just past the `since`th complete line of a file (the start
 * of line since+1), or the file size if it has fewer than `since` lines.
 * since=0 returns 0 (the start). Lets a reader seek to a line without
 * re-reading the lines before it.
 */
function byteOffsetAfterLine(filePath: string, since: number): number {
  if (since <= 0) return 0;
  const size = fs.statSync(filePath).size;
  const fd = fs.openSync(filePath, "r");
  let abs = 0; // absolute byte position read so far
  let count = 0; // newlines seen
  let target = -1; // absolute byte offset of the line after `since`
  const CHUNK = 1_000_000;
  while (abs < size && target === -1) {
    const end = Math.min(size, abs + CHUNK);
    const buf = Buffer.alloc(end - abs);
    const n = fs.readSync(fd, buf, 0, end - abs, abs);
    if (n === 0) break;
    for (let i = 0; i < n; i++) {
      if (buf[i] === 10) {
        count++;
        if (count === since) {
          target = abs + i + 1;
          break;
        }
      }
    }
    abs += n;
  }
  fs.closeSync(fd);
  return target === -1 ? size : target;
}

/** Read all lines after line number `since` (1-based; since=0 means from the start). */
function readLinesSince(filePath: string, since: number, limit: number): { offset: number; lines: LogLine[] } {
  // byteOffsetAfterLine lands exactly at a line start, so the first line is kept.
  return readLinesFrom(filePath, byteOffsetAfterLine(filePath, since), limit, true);
}

/** Count newline bytes in [0, upTo) of the file — establishes a 1-based line-number baseline. */
function countNewlines(filePath: string, upTo: number): number {
  const size = fs.statSync(filePath).size;
  const end = Math.min(upTo, size);
  if (end === 0) return 0;
  const fd = fs.openSync(filePath, "r");
  let abs = 0;
  let count = 0;
  const CHUNK = 1_000_000;
  while (abs < end) {
    const chunkEnd = Math.min(end, abs + CHUNK);
    const buf = Buffer.alloc(chunkEnd - abs);
    const n = fs.readSync(fd, buf, 0, chunkEnd - abs, abs);
    if (n === 0) break;
    for (let i = 0; i < n; i++) if (buf[i] === 10) count++;
    abs += n;
  }
  fs.closeSync(fd);
  return count;
}

// ---------------------------------------------------------------------------
// Stitched history
//
// A log's full history is the concatenation of its shards in sequence order.
// The API names a log by its base name (not a shard), and a "line offset" is
// the Nth line of the whole stitched log (summing each shard's line count).
// The helpers below read across shard boundaries so the UI sees one
// continuous view per log, not one per shard.
// ---------------------------------------------------------------------------

/**
 * Per-shard line-count cache, keyed by absolute path. An entry is valid
 * while the file's size and mtime are unchanged. Shards are only ever
 * appended to (the active one) or left alone (completed ones), so a completed
 * shard's count is cached for good and paging over the same log reuses the
 * counts instead of re-reading every shard on each page.
 */
const lineCountCache = new Map<string, { size: number; mtime: number; lines: number }>();

/**
 * The number of complete lines in a shard file, using the cache above. A
 * shard holds only whole lines (the engine rotates on line boundaries), so
 * its line count is its newline count.
 */
function shardLineCount(filePath: string): number {
  let st: fs.Stats;
  try {
    st = fs.statSync(filePath);
  } catch {
    return 0;
  }
  const cached = lineCountCache.get(filePath);
  if (cached && cached.size === st.size && cached.mtime === st.mtimeMs) return cached.lines;
  const lines = countNewlines(filePath, st.size);
  lineCountCache.set(filePath, { size: st.size, mtime: st.mtimeMs, lines });
  return lines;
}

/**
 * Read `limit` lines from the stitched history of one log, starting at the
 * (lineOffset+1)th line of the whole log (lineOffset=0 starts at line 1).
 * Returns the lines and the line number to pass as the next offset
 * (lineOffset + the number of lines read).
 */
export function readStitchedLines(
  dir: string,
  logBase: string,
  lineOffset: number,
  limit: number,
): { offset: number; lines: LogLine[] } {
  const segs = listLogShards(dir, logBase);
  if (segs.length === 0) return { offset: lineOffset, lines: [] };

  // Find the shard that holds the first wanted line, and the 0-based index
  // of that line within the shard.
  let before = 0; // lines in the shards before the current one
  let startIdx = -1;
  let startInShard = 0;
  for (let i = 0; i < segs.length; i++) {
    const n = shardLineCount(path.join(dir, segs[i].name));
    if (before + n > lineOffset) {
      startIdx = i;
      startInShard = lineOffset - before;
      break;
    }
    before += n;
  }
  if (startIdx === -1) return { offset: lineOffset, lines: [] }; // at or past the end

  // Read from the target shard, then walk forward across the rest.
  // startInShard is 0-based (which line of the shard to start on); the
  // helpers below take a 1-based "skip" count, so skip = startInShard.
  const lines: LogLine[] = [];
  let offset = lineOffset;
  for (let i = startIdx; i < segs.length && lines.length < limit; i++) {
    const skip = i === startIdx ? startInShard : 0;
    const segPath = path.join(dir, segs[i].name);
    const got = readLinesFrom(segPath, byteOffsetAfterLine(segPath, skip), limit - lines.length, true);
    lines.push(...got.lines);
    offset += got.lines.length;
  }
  return { offset, lines };
}

/**
 * Total complete lines already written into the shards for one log — the
 * value the rotation engine seeds its monotonic line counter with, so the
 * counter stays correct after a server restart instead of resetting to zero.
 */
export function totalLinesInShards(dir: string, logBase: string): number {
  return listLogShards(dir, logBase).reduce(
    (sum, seg) => sum + shardLineCount(path.join(dir, seg.name)),
    0,
  );
}

// ---------------------------------------------------------------------------
// Event index
//
// The monitor keeps one list of parsed events per log, so the views (charts,
// totals, table pages) can be worked out here instead of in the browser.
// Each event carries `line`: its 1-based number in the whole stitched log,
// counted the same way as the stream endpoint and the rotation engine (every
// newline counts, even a line that parses to nothing), so a line number from
// a stream event and one from the index always refer to the same line.
//
// An index is built on first use by reading every shard, and caught up on
// each later use by reading only the bytes after where it stopped. Only the
// most recently used EVENT_INDEX_MAX logs are kept in memory.
// ---------------------------------------------------------------------------

export type IndexedEvent = LogEvent & { line: number };

export type EventIndex = {
  logBase: string;
  /** Parsed events in log order (oldest first). */
  events: IndexedEvent[];
  /** Complete lines read so far: the stitched number of the newest line read. */
  lines: number;
  /** The shard where reading stopped, and how many of its bytes were read. */
  shardName: string | null;
  shardBytes: number;
};

const EVENT_INDEX_MAX = 3;
/** Keyed by "<dir>\0<logBase>"; Map order is use order (oldest first). */
const eventIndexes = new Map<string, EventIndex>();

/**
 * Read the complete lines of one shard from byte `start` to its current end,
 * turning each into an event tagged with its stitched line number. Returns the
 * byte offset just past the last complete line (an unfinished last line is
 * left for the next catch-up).
 */
function indexShardFrom(filePath: string, start: number, idx: EventIndex): number {
  let size: number;
  try {
    size = fs.statSync(filePath).size;
  } catch {
    return start;
  }
  if (size <= start) return start;
  const fd = fs.openSync(filePath, "r");
  const CHUNK = 4_000_000;
  let abs = start; // bytes read from the file so far
  let consumed = start; // bytes turned into lines so far
  let tail = Buffer.alloc(0);
  try {
    while (abs < size) {
      const want = Math.min(CHUNK, size - abs);
      const chunk = Buffer.alloc(want);
      const n = fs.readSync(fd, chunk, 0, want, abs);
      if (n === 0) break;
      abs += n;
      const buf = tail.length ? Buffer.concat([tail, chunk.subarray(0, n)]) : chunk.subarray(0, n);
      let pos = 0;
      for (;;) {
        const nl = buf.indexOf(10, pos);
        if (nl === -1) break;
        idx.lines++;
        const obj = parseLine(buf.toString("utf8", pos, nl));
        // Same path as the dashboard: re-serialise the line object and parse it.
        const ev = obj ? parse(JSON.stringify(obj)) : null;
        if (ev) idx.events.push(Object.assign(ev, { line: idx.lines }));
        pos = nl + 1;
      }
      consumed += pos;
      tail = buf.subarray(pos);
    }
  } finally {
    fs.closeSync(fd);
  }
  return consumed;
}

/** Read everything after where the index stopped, across shard boundaries. */
function catchUpEventIndex(dir: string, idx: EventIndex): boolean {
  const segs = listLogShards(dir, idx.logBase);
  let from = 0;
  if (idx.shardName !== null) {
    from = segs.findIndex((s) => s.name === idx.shardName);
    if (from === -1) return false; // the shard it stopped in is gone: rebuild
  }
  for (let i = from; i < segs.length; i++) {
    const start = i === from && idx.shardName !== null ? idx.shardBytes : 0;
    idx.shardBytes = indexShardFrom(path.join(dir, segs[i].name), start, idx);
    idx.shardName = segs[i].name;
  }
  return true;
}

/**
 * The event index of one log, built on first use and caught up to the
 * newest complete line on every call. Returns null if the log has no shards.
 */
export function getEventIndex(dir: string, logBase: string): EventIndex | null {
  const key = `${dir}\0${logBase}`;
  let idx = eventIndexes.get(key);
  if (idx === undefined) {
    if (listLogShards(dir, logBase).length === 0) return null;
  } else {
    eventIndexes.delete(key); // re-inserted below as the most recently used
  }
  if (idx === undefined || !catchUpEventIndex(dir, idx)) {
    idx = { logBase, events: [], lines: 0, shardName: null, shardBytes: 0 };
    catchUpEventIndex(dir, idx);
  }
  eventIndexes.set(key, idx);
  while (eventIndexes.size > EVENT_INDEX_MAX) {
    const oldest = eventIndexes.keys().next().value as string;
    eventIndexes.delete(oldest);
  }
  return idx;
}

/**
 * List the logs in SHARD_DIR, one entry per log base (not per shard):
 * {name = the log base, size = sum of its shards, mtime = its newest
 * shard}. The live file is never exposed. Sorted by mtime descending
 * (newest first) — the frontend defaults to files[0], the most recently
 * written log.
 */
function handleFiles(res: http.ServerResponse) {
  const byLog = new Map<string, { name: string; size: number; mtime: number }>();
  for (const seg of listShards(SHARD_DIR)) {
    const base = seg.name.slice(0, seg.name.indexOf(".shard-"));
    const cur = byLog.get(base);
    if (cur === undefined) {
      byLog.set(base, { name: base, size: seg.size, mtime: seg.mtime });
    } else {
      cur.size += seg.size;
      if (seg.mtime > cur.mtime) cur.mtime = seg.mtime;
    }
  }
  const logs = [...byLog.values()].sort((a, b) => b.mtime - a.mtime);
  sendJson(res, 200, logs);
}

/**
 * A log base is a plain filename (e.g. "llama.20261130_084741.jsonl"): no
 * path separators, no "..". Returns the base if valid, else null.
 */
function validLogBase(name: string | null): string | null {
  if (!name || name.includes("/") || name.includes("\\") || name.includes("..")) return null;
  return name;
}

/**
 * GET /api/raw?name=X — streams the live file's bytes as they are, unfiltered.
 * The live file is the full, unfiltered record of the current session (llama.cpp
 * reopens it in write mode on every start, so it holds only this run). The
 * shards are a filtered copy of it, made by the parser, so they can only be
 * missing lines if the parser dropped them. Comparing this raw file against the
 * parser's output is how you check whether the parser is dropping lines from the
 * current session. It is not the full ground truth across restarts — that lives
 * in the shards.
 */
function handleRaw(res: http.ServerResponse, url: URL) {
  const logBase = validLogBase(url.searchParams.get("name"));
  if (!logBase) return sendError(res, 400, "missing or invalid name");

  const live = resolveLiveFile();
  if (live === null || path.basename(live) !== logBase) {
    return sendError(res, 404, `no live file for log: ${logBase}`);
  }

  const st = fs.statSync(live);
  res.writeHead(200, {
    "content-type": "application/x-ndjson",
    "content-length": st.size,
    "content-disposition": `attachment; filename="${logBase}"`,
  });
  const fd = fs.openSync(live, "r");
  try {
    const buf = Buffer.alloc(st.size);
    let got = 0;
    while (got < st.size) {
      const n = fs.readSync(fd, buf, got, st.size - got, got);
      if (n === 0) break;
      got += n;
    }
    res.end(buf.subarray(0, got));
  } finally {
    fs.closeSync(fd);
  }
}

/**
 * GET /api/overview?name=<log>&model=<key> — everything the dashboard shows
 * that is worked out over the whole log, computed here from the event index
 * so the browser never holds the log itself: the status-tile numbers, the four
 * chart series (each at most ~600 points), the chart captions' numbers, the
 * first request's time (`requests.firstTime`), the request summary, the Logs page counts, the newest memory breakdown, the
 * model list and the newest indexed line number (`line`, the same numbering
 * as the stream). `model` is a key from `models`; missing or unknown means
 * every model (the reply's `model` is then null). Other query parameters are
 * ignored, so later options (a time window, say) can be added without
 * breaking older pages.
 */
function handleOverview(res: http.ServerResponse, url: URL) {
  const logBase = validLogBase(url.searchParams.get("name"));
  if (!logBase) return sendError(res, 400, "missing or invalid name");
  const idx = getEventIndex(SHARD_DIR, logBase);
  if (idx === null) return sendError(res, 404, `no shards for log: ${logBase}`);

  const models = distinctModels(idx.events);
  const wanted = url.searchParams.get("model");
  const group = wanted ? models.find((m) => m.key === wanted) : undefined;
  const evs = filterByPorts(idx.events, group ? new Set(group.ports) : null);

  const perf = perfSeries(evs);
  const cache = cacheSeries(evs);
  const reqs = requestSeries(evs);
  const reuse = prefixReuse(evs);
  const cacheState = cacheStateSeries(evs);
  const rows = requestRows(evs);
  const cacheTotal = cache.created + cache.restored;
  const reuseTotal = reuse.lcp + reuse.lru;

  sendJson(res, 200, {
    name: logBase,
    line: idx.lines,
    model: group ? group.key : null,
    models,
    status: statusNumbers(evs),
    perf: { data: perf.data, points: perf.points },
    cache: {
      data: cache.data,
      created: cache.created,
      restored: cache.restored,
      hitRate: cacheTotal > 0 ? (cache.restored / cacheTotal) * 100 : 0,
    },
    requests: {
      data: reqs.data,
      total: reqs.total,
      promptMedian: median(reqs.promptTokens) ?? null,
      // Time (ms) of the first request row: the table shows times relative to it.
      firstTime: rows.length > 0 ? rows[0].time : null,
      prefixReuse: { lcp: reuse.lcp, lru: reuse.lru, rate: reuseTotal > 0 ? (reuse.lcp / reuseTotal) * 100 : null },
    },
    cacheState: {
      data: cacheState.data,
      now: cacheState.now ?? null,
      peak: cacheState.peak ?? null,
      limit: cacheState.limit ?? null,
    },
    requestSummary: requestSummary(rows),
    logSummary: logSummary(evs),
    memory: lastMemory(evs) ?? null,
  });
}

/**
 * GET /api/requests?name=<log>&model=<key>&before=<index>&after=<index>&limit=<n>
 * — one page of the per-request table, newest first, worked out from the event
 * index. Rows are numbered 1, 2, ... in file order (`index`), within the
 * chosen model's lines. Without a cursor: the newest `limit` rows. `before`:
 * the newest `limit` rows older than that index (scrolling down). `after`:
 * every row newer than that index, up to `limit`, newest first (live
 * updates). `more` is true when rows older than the last one returned remain.
 * `newest` is the highest row index; the newest row may still be open
 * (`done: false`), so a live page can ask again with after=<its index - 1> to
 * pick up its final numbers. `limit` defaults to 200, at most 1000. Unknown
 * query parameters are ignored.
 */
function handleRequests(res: http.ServerResponse, url: URL) {
  const logBase = validLogBase(url.searchParams.get("name"));
  if (!logBase) return sendError(res, 400, "missing or invalid name");
  const idx = getEventIndex(SHARD_DIR, logBase);
  if (idx === null) return sendError(res, 404, `no shards for log: ${logBase}`);

  const cursor = (key: string): number | null | undefined => {
    const raw = url.searchParams.get(key);
    if (raw === null || raw === "") return null;
    const n = Number(raw);
    return Number.isFinite(n) && n >= 0 ? Math.floor(n) : undefined;
  };
  const before = cursor("before");
  const after = cursor("after");
  if (before === undefined) return sendError(res, 400, "invalid before");
  if (after === undefined) return sendError(res, 400, "invalid after");
  const limitRaw = Number(url.searchParams.get("limit") ?? 200);
  const limit = Math.max(1, Math.min(1000, Number.isFinite(limitRaw) && limitRaw > 0 ? Math.floor(limitRaw) : 200));

  const models = distinctModels(idx.events);
  const wanted = url.searchParams.get("model");
  const group = wanted ? models.find((m) => m.key === wanted) : undefined;
  const rows = requestRows(filterByPorts(idx.events, group ? new Set(group.ports) : null));

  // rows[i].index === i + 1, so an index maps straight to an array position.
  let end = rows.length; // exclusive upper bound (array position)
  let start: number;
  if (after !== null) {
    const lo = Math.min(after, rows.length);
    end = Math.min(rows.length, before !== null ? Math.max(lo, before - 1) : rows.length);
    start = Math.max(lo, end - limit);
  } else {
    if (before !== null) end = Math.max(0, Math.min(rows.length, before - 1));
    start = Math.max(0, end - limit);
  }
  const page = rows.slice(start, end).reverse();

  sendJson(res, 200, {
    name: logBase,
    line: idx.lines,
    model: group ? group.key : null,
    newest: rows.length,
    more: start > 0,
    rows: page,
  });
}

/** Position of the first indexed event whose line is >= `line` (events are in line order). */
function firstAtOrAfterLine(events: IndexedEvent[], line: number): number {
  let lo = 0;
  let hi = events.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (events[mid].line < line) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/**
 * GET /api/events?name=<log>&model=<key>&kind=<kind|all>&before=<line>&after=<line>&limit=<n>
 * — one page of the Logs list, newest first, from the event index. Each entry
 * is {line, time, kind, level, summary}: `line` is its stitched line number
 * (the same numbering as the stream), `time` is in milliseconds, `level` and
 * `summary` are what the Logs page shows. `kind` keeps one event kind
 * ("error", "timing", ...); missing or "all" keeps every kind. `model` keeps
 * one model's lines; missing or unknown means every model. Without a cursor:
 * the newest `limit` entries. `before`: the newest `limit` entries on lines
 * before that one (scrolling down). `after`: the newest `limit` entries on
 * lines after that one (live updates). `more` is true when matching entries
 * older than the last one returned remain. `limit` defaults to 200, at most
 * 1000. Unknown query parameters are ignored.
 */
function handleEvents(res: http.ServerResponse, url: URL) {
  const logBase = validLogBase(url.searchParams.get("name"));
  if (!logBase) return sendError(res, 400, "missing or invalid name");
  const idx = getEventIndex(SHARD_DIR, logBase);
  if (idx === null) return sendError(res, 404, `no shards for log: ${logBase}`);

  const cursor = (key: string): number | null | undefined => {
    const raw = url.searchParams.get(key);
    if (raw === null || raw === "") return null;
    const n = Number(raw);
    return Number.isFinite(n) && n >= 0 ? Math.floor(n) : undefined;
  };
  const before = cursor("before");
  const after = cursor("after");
  if (before === undefined) return sendError(res, 400, "invalid before");
  if (after === undefined) return sendError(res, 400, "invalid after");
  const limitRaw = Number(url.searchParams.get("limit") ?? 200);
  const limit = Math.max(1, Math.min(1000, Number.isFinite(limitRaw) && limitRaw > 0 ? Math.floor(limitRaw) : 200));

  const kindRaw = url.searchParams.get("kind");
  const kind = kindRaw && kindRaw !== "all" ? kindRaw : null;
  const models = distinctModels(idx.events);
  const wanted = url.searchParams.get("model");
  const group = wanted ? models.find((m) => m.key === wanted) : undefined;
  const ports = group ? new Set(group.ports) : null;
  // Same rule as filterByPorts: with a model chosen, only that model's ports.
  const matches = (ev: IndexedEvent) =>
    (kind === null || ev.kind === kind) && (ports === null || (ev.port != null && ports.has(ev.port)));

  const evs = idx.events;
  // Walk from just below the upper bound towards older lines.
  const hiPos = before !== null ? firstAtOrAfterLine(evs, before) : evs.length; // exclusive
  const loPos = after !== null ? firstAtOrAfterLine(evs, after + 1) : 0; // inclusive
  const entries: { line: number; time: number; kind: LogEvent["kind"]; level: string; summary: string }[] = [];
  let i = hiPos - 1;
  for (; i >= loPos && entries.length < limit; i--) {
    const ev = evs[i];
    if (!matches(ev)) continue;
    entries.push({ line: ev.line, time: ev.time, kind: ev.kind, level: issueLevel(ev), summary: summarize(ev) });
  }
  // `more`: is there a matching entry anywhere older than where the walk stopped?
  let more = false;
  for (; i >= 0; i--) {
    if (matches(evs[i])) {
      more = true;
      break;
    }
  }

  sendJson(res, 200, {
    name: logBase,
    line: idx.lines,
    model: group ? group.key : null,
    kind: kind ?? "all",
    more,
    entries,
  });
}

function handleFile(req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
  // The UI names a log by its base (not a shard); the reader stitches the
  // log's shards together in sequence order, so one call can cross
  // shard boundaries.
  const logBase = validLogBase(url.searchParams.get("name"));
  if (!logBase) return sendError(res, 400, "missing or invalid name");
  if (listLogShards(SHARD_DIR, logBase).length === 0) {
    return sendError(res, 404, `no shards for log: ${logBase}`);
  }

  const offset = url.searchParams.get("offset") !== null ? Number(url.searchParams.get("offset")) : 0;
  if (!Number.isFinite(offset) || offset < 0) return sendError(res, 400, "invalid offset");
  const limit = Math.max(1, Math.min(100_000, Number(url.searchParams.get("limit") ?? 1000) || 1000));

  // offset is a line number: the Nth line of the whole stitched log.
  const result = readStitchedLines(SHARD_DIR, logBase, Math.floor(offset), limit);
  sendJson(res, 200, result);
}

/**
 * SSE endpoint: opens a long-lived connection and pushes each new line as it
 * lands in a log's active shard. Each event is `event: line` with a JSON
 * payload {line, type, time, level, msg} where `line` is the 1-based number of
 * that line in the whole stitched log — it only ever increases for the
 * lifetime of the stream, and it continues the log's history rather than
 * restarting at the active shard's own line count.
 *
 * The stream is named by the log's base (e.g. "llama.20261130_084741.jsonl"),
 * not a shard. It tails the log's active shard and, when the engine
 * rotates, walks forward across the new shards so the live view stays
 * continuous. The line counter is baselined from the rotation engine's
 * monotonic total (engineTotalLines), which already counts every line in every
 * shard written so far; it is never reset, so a rotation — or a client
 * reconnect — introduces no gap and no duplicate. fs.watch gives low latency;
 * a 1 s interval is a safety net so a missed watch event never loses a line.
 *
 * With ?mode=notify the stream sends no lines: it sends `event: changed` with
 * {line: newest stitched line number} at most once per second when new lines
 * have landed, so a page can refetch /api/overview and page with after=.
 */
function handleStream(req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
  const maybeBase = validLogBase(url.searchParams.get("name"));
  if (!maybeBase) return sendError(res, 400, "missing or invalid name");
  if (listLogShards(SHARD_DIR, maybeBase).length === 0) {
    return sendError(res, 404, `no shards for log: ${maybeBase}`);
  }
  // A plain string the tailer's closures can close over (the narrowed `logBase`
  // above does not survive into the hoisted function declarations below).
  const logBase: string = maybeBase;

  res.writeHead(200, {
    "content-type": "text/event-stream",
    "cache-control": "no-cache, no-transform",
    "connection": "keep-alive",
    "x-accel-buffering": "no",
  });
  res.write(": connected\n\n");

  // The active shard is where new lines land; if the engine has not opened
  // one yet (no live lines since a restart), there is nothing to tail yet, so
  // start on the newest shard written and wait for the engine to advance it.
  let segPath: string = activeShardPath(logBase) ?? (() => {
    const segs = listLogShards(SHARD_DIR, logBase);
    return path.join(SHARD_DIR, segs[segs.length - 1].name);
  })();
  let byteOffset = fs.statSync(segPath).size;
  // Baseline the line counter from the engine's global count: the Nth line of
  // the whole stitched log. Every line the tailer emits from here on continues
  // that number, so the live stream lines up with the history the UI already
  // rendered (which reads the same stitched log).
  let lineCount = engineTotalLines(logBase);
  // ?mode=notify: instead of one `line` event per line, send `event: changed`
  // {line: newest stitched line} at most once per second when new lines have
  // landed, so a page can refetch its views. Any other mode value is ignored.
  const notify = url.searchParams.get("mode") === "notify";
  let pendingChange = false;
  let lastChangedAt = 0;
  let changedTimer: NodeJS.Timeout | null = null;
  let closed = false;
  let tick = 0;
  let watcher: fs.FSWatcher | null = null;
  let timer: NodeJS.Timeout | null = null;

  function attachWatcher() {
    try {
      watcher?.close();
      watcher = fs.watch(segPath, () => pushNewLines());
    } catch {
      watcher = null; // the interval below still delivers
    }
  }

  // Read and emit the complete lines appended to segPath since byteOffset,
  // advancing byteOffset and lineCount. No-op if nothing new has landed.
  function emitNewLines() {
    if (closed) return;
    let size: number;
    try {
      size = fs.statSync(segPath).size;
    } catch {
      return; // shard momentarily unreadable; next tick retries
    }
    if (size < byteOffset) {
      // Shouldn't happen (shards are only appended to), but re-baseline.
      byteOffset = size;
      return;
    }
    if (size === byteOffset) return;

    const fd = fs.openSync(segPath, "r");
    const want = Math.min(size - byteOffset, 1_000_000);
    const buf = Buffer.alloc(want);
    let got = 0;
    while (got < want) {
      const n = fs.readSync(fd, buf, got, want - got, byteOffset + got);
      if (n === 0) break;
      got += n;
    }
    fs.closeSync(fd);

    const complete = buf.lastIndexOf(10);
    if (complete === -1) return; // no full line yet (defensive)

    let pos = 0;
    while (pos <= complete) {
      const lineEnd = buf.indexOf(10, pos);
      if (lineEnd === -1) break;
      lineCount++;
      if (notify) {
        // Notify mode sends no lines; it only remembers that something landed.
        pendingChange = true;
      } else {
        const parsed = parseLine(buf.toString("utf8", pos, lineEnd));
        if (parsed) {
          res.write(`event: line\ndata: ${JSON.stringify({ line: lineCount, ...parsed })}\n\n`);
        }
      }
      pos = lineEnd + 1;
    }
    byteOffset += complete + 1;
  }

  function pushNewLines() {
    if (closed) return;

    // When the engine has rotated to a newer shard than the one we're
    // tailing, first drain the shard we're on to EOF (so the lines it still
    // holds are not lost at the boundary), then walk forward through every
    // intermediate shard (each is complete: the engine only rotates on whole
    // lines) and re-attach to the active one. The line counter is never reset,
    // so `line` stays monotonic across the walk — no gap, no duplicate.
    const active = activeShardPath(logBase);
    if (active !== null && path.resolve(active) !== path.resolve(segPath)) {
      emitNewLines(); // drain the shard we're on
      const curSeq = seqFromShardName(path.basename(segPath)) ?? 0;
      const activeSeq = seqFromShardName(path.basename(active)) ?? 0;
      const segs = listLogShards(SHARD_DIR, logBase);
      for (const s of segs) {
        const seq = seqFromShardName(s.name) ?? 0;
        if (seq <= curSeq) continue;
        if (seq >= activeSeq) break; // the active one is read below, from 0
        segPath = path.join(SHARD_DIR, s.name);
        byteOffset = 0;
        // emitNewLines reads at most 1 MB per call; loop until drained.
        for (;;) {
          let size;
          try { size = fs.statSync(segPath).size; } catch { break; }
          if (byteOffset >= size) break;
          emitNewLines();
        }
      }
      // The active shard is read from its start by the final emitNewLines
      // below (byteOffset 0), so it is deliberately left out of the walk.
      segPath = path.resolve(active);
      byteOffset = 0;
      attachWatcher();
    }
    emitNewLines();
    if (notify) flushChanged();
  }

  // Notify mode: send one `changed` event if lines landed, at most once per
  // second; a burst inside that second is folded into one later event.
  function flushChanged() {
    if (closed || !pendingChange || changedTimer) return;
    const wait = lastChangedAt + 1000 - Date.now();
    if (wait > 0) {
      changedTimer = setTimeout(() => {
        changedTimer = null;
        flushChanged();
      }, wait);
      return;
    }
    pendingChange = false;
    lastChangedAt = Date.now();
    res.write(`event: changed\ndata: ${JSON.stringify({ line: lineCount })}\n\n`);
  }

  function close() {
    if (closed) return;
    closed = true;
    if (timer) clearInterval(timer);
    if (changedTimer) clearTimeout(changedTimer);
    if (watcher) watcher.close();
    res.end();
  }

  attachWatcher();
  timer = setInterval(() => {
    pushNewLines();
    tick++;
    if (tick % 15 === 0) res.write(": keep-alive\n\n");
  }, 1000);

  res.on("close", close);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url ?? "/", `http://localhost:${PORT}`);
  if (req.method !== "GET") {
    return sendError(res, 405, "method not allowed");
  }
  switch (url.pathname) {
    case "/api/health":
      return sendJson(res, 200, { ok: true, service: "llama-monitoring", "log-file": LLM_LOG_FILE });
    case "/api/files":
      return handleFiles(res);
    case "/api/file":
      return handleFile(req, res, url);
    case "/api/stream":
      return handleStream(req, res, url);
    case "/api/overview":
      return handleOverview(res, url);
    case "/api/requests":
      return handleRequests(res, url);
    case "/api/events":
      return handleEvents(res, url);
    case "/api/raw":
      return handleRaw(res, url);
    case "/api/live/models":
      return void handleLiveModels(res);
    case "/api/live/metrics":
      return void handleLiveMetrics(res, url);
    case "/api/live/slots":
      return void handleLiveSlots(res, url);
    case "/api/live/models-sse":
      return void handleLiveModelsSse(res);
    case "/api/live/stream":
      return handleLiveStream(res);
    default:
      return serveDashboard(res, url.pathname);
  }
});

// Start the server only when run as the entry point, not when the module is
// imported for its helpers (e.g. by a test).
if (!process.env.LLAMA_MONITORING_LIB) {
  server.listen(PORT, HOST, () => {
    console.log(`[server] listening on http://${HOST}:${PORT}, log file ${LLM_LOG_FILE}`);
    startRotationWatcher();
  });
}
