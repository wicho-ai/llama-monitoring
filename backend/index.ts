import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

// Log server for llama-monitoring.
// Serves the log files from a configurable directory (LOG_DIR, default ./tmp)
// with a small, stable API shape so the UI can later point at the real server.
//
//   GET /api/files                      -> [{name,size,mtime}]
//   GET /api/file?name=X&offset=N&limit=M  -> {offset, lines:[{type,time,level,msg}]}
//   GET /api/file?name=X&since=LINE     -> {offset, lines:[...]} (lines after line LINE)
//   GET /api/stream?name=X              -> SSE: pushes each newly appended line as it appears
//   GET /api/health                     -> {ok:true}
//
// Read-only: the server never writes to the log files.
// 3800 is reserved for this project's log server. Do NOT use 517X — those are wicho's.

// Command-line arguments. With npm, arguments after `npm start --` reach the
// server; run `npm start -- --help` to see them. Each also has an env-var
// fallback (PORT, LOG_FILE, LOG_DIR, DIST_DIR, SHARD_DIR, SHARD_MAX_BYTES)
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
          "  --port <n>            port to listen on (PORT, default 3800)",
          "  --shard-dir <dir>   where rotated shards go (SHARD_DIR, default <log dir>/shards)",
          "  --shard-max-bytes <n>  cap per shard, min 1 KB (SHARD_MAX_BYTES, default 2 MB)",
          "  --dist-dir <dir>      built dashboard to serve (DIST_DIR, default ./dist)",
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

// Rotated shards: the live log file is copied (complete lines only) into
// shard files under SHARD_DIR, each capped at SHARD_MAX_BYTES.
// The UI only ever sees shards; the live file is never exposed.
// Default: ~/.llama-monitoring/shards/<log path>, where <log path> mirrors the
// log file's own path (minus its filename) so different logs get separate
// subfolders. This keeps all shards in one place, independent of where the
// live log file lives.
const SHARD_DIR = path.resolve(
  ARGS["shard-dir"] ??
    process.env.SHARD_DIR ??
    path.join(
      os.homedir(),
      ".llama-monitoring",
      "shards",
      path.dirname(LLM_LOG_FILE).slice(1),
    ),
);
const SHARD_MAX_BYTES = Math.max(
  1024,
  Number(ARGS["shard-max-bytes"] ?? process.env.SHARD_MAX_BYTES ?? 2 * 1024 * 1024) || 2 * 1024 * 1024,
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
 * Read new bytes from the live file (from the engine's own read position) and
 * feed them through the rotation engine. The live file is only ever read here;
 * it is never truncated or renamed. Returns the number of new bytes consumed.
 */
export function feedLiveFile(livePath: string): number {
  const liveBase = path.basename(livePath);
  let st = rotations.get(liveBase);
  let start: number;
  if (st === undefined) {
    // First time we see this live file: start from the beginning so its
    // existing content is captured into shards too (not just new bytes).
    st = {
      liveBase,
      seq: nextSequence(SHARD_DIR),
      currentPath: null,
      bytes: 0,
      pending: Buffer.alloc(0),
      liveOffset: 0,
      totalLines: 0,
    };
    rotations.set(liveBase, st);
    start = 0;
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

function sendJson(res: http.ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(body));
}

function sendError(res: http.ServerResponse, status: number, message: string) {
  sendJson(res, status, { error: message });
}

/**
 * Resolve a shard name to a path inside SHARD_DIR, or null if it isn't a
 * shard name or escapes the directory. The UI only ever names shards, so
 * the stream (and file) endpoints resolve against SHARD_DIR, not the log dir.
 */
function resolveShard(name: string | null): string | null {
  if (!name) return null;
  if (seqFromShardName(name) === null) return null; // not a shard name
  const p = path.resolve(SHARD_DIR, name);
  if (p !== SHARD_DIR && !p.startsWith(SHARD_DIR + path.sep)) return null;
  return p;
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
 * Read `limit` lines starting at byte `offset`. If the offset lands in the
 * middle of a line (it is not a line boundary), skip to the next newline.
 * Returns the lines and the byte offset just past the last line read —
 * that value is what the client passes as the next offset.
 */
function readLinesFrom(filePath: string, offset: number, limit: number): { offset: number; lines: LogLine[] } {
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
    if (start > 0 && buf[0] !== 10) {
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

/** Read all lines after line number `since` (1-based; since=0 means from the start). */
function readLinesSince(filePath: string, since: number, limit: number): { offset: number; lines: LogLine[] } {
  // Walk to the byte offset of the line after `since` by counting newlines.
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
  return readLinesFrom(filePath, target === -1 ? size : target, limit);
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

/**
 * List the rotated shards in SHARD_DIR (the live file is never exposed).
 * The UI only ever sees shards, so this is what the file picker shows.
 * Sorted by mtime descending (newest first) — the frontend defaults to
 * files[0], which should be the most recently written shard.
 */
function handleFiles(res: http.ServerResponse) {
  const files = listShards(SHARD_DIR).sort((a, b) => b.mtime - a.mtime);
  sendJson(res, 200, files);
}

function handleFile(req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
  // The UI names shards (in SHARD_DIR); the live file is never exposed.
  const filePath = resolveShard(url.searchParams.get("name"));
  if (!filePath) return sendError(res, 400, "missing or invalid name");
  if (!fs.existsSync(filePath) || !fs.statSync(filePath).isFile()) {
    return sendError(res, 404, `file not found: ${url.searchParams.get("name")}`);
  }

  const sinceRaw = url.searchParams.get("since");
  const offsetRaw = url.searchParams.get("offset");
  const limit = Math.max(1, Math.min(100_000, Number(url.searchParams.get("limit") ?? 1000) || 1000));

  let result: { offset: number; lines: LogLine[] };
  if (sinceRaw !== null) {
    const since = Number(sinceRaw);
    if (!Number.isFinite(since) || since < 0) return sendError(res, 400, "invalid since");
    result = readLinesSince(filePath, Math.floor(since), limit);
  } else {
    const offset = offsetRaw !== null ? Number(offsetRaw) : 0;
    if (!Number.isFinite(offset) || offset < 0) return sendError(res, 400, "invalid offset");
    result = readLinesFrom(filePath, Math.floor(offset), limit);
  }
  sendJson(res, 200, result);
}

/**
 * SSE endpoint: opens a long-lived connection and pushes each new line as it
 * lands in the selected shard. Each event is `event: line` with a JSON
 * payload {line, type, time, level, msg} where `line` is a 1-based number that
 * only ever increases for the lifetime of the stream.
 *
 * The engine appends whole lines to the active shard, so the tailer only
 * ever sees complete lines. When the user has selected the *live* (active)
 * shard and it rotates, the tailer follows forward to the next one and
 * re-baselines the line counter from the engine's global count, so there is no
 * gap and no duplicate. Selecting an older, already-completed shard just
 * tails that one file and never jumps. fs.watch gives low latency; a 1 s
 * interval is a safety net so a missed watch event never loses a line.
 */
function handleStream(req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
  const name = url.searchParams.get("name");
  if (!name) return sendError(res, 400, "missing or invalid name");
  // The UI names shards (in SHARD_DIR); the live file is never exposed.
  const filePath = resolveShard(name);
  if (!filePath) return sendError(res, 400, "missing or invalid name");
  if (!fs.existsSync(filePath) || !fs.statSync(filePath).isFile()) {
    return sendError(res, 404, `file not found: ${name}`);
  }

  res.writeHead(200, {
    "content-type": "text/event-stream",
    "cache-control": "no-cache, no-transform",
    "connection": "keep-alive",
    "x-accel-buffering": "no",
  });
  res.write(": connected\n\n");

  // The live file this shard belongs to, so we can tell when it rotates and
  // re-baseline the line counter from the rotation engine.
  const liveBase = name.replace(/\.shard-\d+_\d{8}T\d{6}Z\.jsonl$/, "");

  // Only follow the active shard forward if the user actually selected it.
  // Picking an older, already-completed shard means "tail just this file",
  // so we must not jump to the live one.
  const requested = path.resolve(filePath);
  const activeAtConnect = activeShardPath(liveBase);
  const follow = activeAtConnect !== null && path.resolve(activeAtConnect) === requested;

  let segPath = requested;
  let byteOffset = fs.statSync(segPath).size;
  // Baseline the line counter from the file itself (its own line count), so a
  // stream on an older shard numbers from that shard's lines, and a stream
  // on the active one continues from where the engine's global count stands.
  let lineCount = countNewlines(segPath, byteOffset);
  let closed = false;
  let tick = 0;
  let watcher: fs.FSWatcher | null = null;
  let timer: NodeJS.Timeout | null = null;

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

    // When following the live shard and the engine has rotated to a newer
    // one, first drain the old shard to EOF (so the lines it still holds are
    // not lost at the boundary), then follow forward and keep counting — the
    // counter is never re-baselined, so `line` stays monotonic with no gap.
    if (follow) {
      const active = activeShardPath(liveBase);
      if (active !== null && path.resolve(active) !== segPath) {
        // The engine may have rotated more than once since the last tick, so
        // the active shard can be several ahead of the one we're on. Drain
        // the shard we're on to EOF, then walk forward through every
        // intermediate shard (each is complete: the engine only rotates on
        // whole lines) so no lines are lost at the boundary. The line counter
        // is never reset, so it stays monotonic across the walk.
        emitNewLines(); // drain the shard we're on
        const curSeq = seqFromShardName(path.basename(segPath)) ?? 0;
        const activeSeq = seqFromShardName(path.basename(active)) ?? 0;
        const segs = listShards(SHARD_DIR)
          .filter((s) => s.name.startsWith(liveBase + ".shard-"))
          .sort((a, b) => (seqFromShardName(a.name) ?? 0) - (seqFromShardName(b.name) ?? 0));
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
        try {
          watcher?.close();
          watcher = fs.watch(segPath, () => pushNewLines());
        } catch {
          watcher = null; // the interval below still delivers
        }
      }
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

  try {
    watcher = fs.watch(segPath, () => pushNewLines());
  } catch {
    watcher = null; // the interval below still delivers
  }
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
    default:
      return serveDashboard(res, url.pathname);
  }
});

server.listen(PORT, () => {
  console.log(`[server] listening on http://localhost:${PORT}, log file ${LLM_LOG_FILE}`);
  startRotationWatcher();
});
