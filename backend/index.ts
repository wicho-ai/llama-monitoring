import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

// Log server for llama-monitoring.
// Reads a live llama.cpp log file (--llama-log-file, default ./tmp), copies
// complete lines into capped shards, and serves those shards through a small,
// stable API shape so the UI can point at the real server.
//
//   GET /api/files                      -> [{name,size,mtime}] (one entry per log)
//   GET /api/file?name=X&offset=N&limit=M  -> {offset, lines:[{type,time,level,msg}]}
//       (name is a log base, offset a line number in the stitched log)
//   GET /api/stream?name=X              -> SSE: pushes each newly appended line as it appears
//   GET /api/raw?name=X                 -> the live file's bytes, unfiltered (current session only)
//   GET /api/live/models                -> {models:[...]} proxied from the llama.cpp router's /v1/models
//   GET /api/live/metrics?model=X       -> the router's /metrics for X, as raw Prometheus text
//   GET /api/live/slots?model=X         -> the router's /slots for X, as JSON
//   GET /api/live/models-sse            -> SSE: the router's /models/sse status feed, piped through
//   GET /api/health                     -> {ok:true}
//
// Read-only: the server never writes to the log files.
// 3800 is reserved for this project's log server. Do NOT use 517X — those are wicho's.

// Command-line arguments. With npm, arguments after `npm start --` reach the
// server; run `npm start -- --help` to see them. Each also has an env-var
// fallback (HOST, PORT, LOG_FILE, DIST_DIR, SHARD_DIR, SHARD_MAX_BYTES)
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
 * A 500 ms tick is enough: feedLiveFile only reads bytes appended since the
 * last tick, so it is a cheap no-op when nothing new has landed. The SSE side
 * (fs.watch plus its own 1 s safety net) then delivers the new shard lines
 * to the dashboard, so end-to-end latency stays well under a second.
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
  setInterval(tick, 500);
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
      const parsed = parseLine(buf.toString("utf8", pos, lineEnd));
      if (parsed) {
        res.write(`event: line\ndata: ${JSON.stringify({ line: lineCount, ...parsed })}\n\n`);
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
  }

  function close() {
    if (closed) return;
    closed = true;
    if (timer) clearInterval(timer);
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
