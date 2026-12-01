import http from "node:http";
import fs from "node:fs";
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

const PORT = Number(process.env.PORT ?? 3800);
const PROJECT_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const ROOT = path.resolve(
  process.env.LOG_DIR ?? path.join(PROJECT_ROOT, "tmp"),
);
// Built dashboard (vite build outputs to dist/). Override with DIST_DIR.
const DIST_DIR = path.resolve(process.env.DIST_DIR ?? path.join(PROJECT_ROOT, "dist"));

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

/** Resolve a ?name= param to a file path inside ROOT, or null if it escapes. */
function resolveFile(name: string | null): string | null {
  if (!name) return null;
  const p = path.resolve(ROOT, name);
  if (p !== ROOT && !p.startsWith(ROOT + path.sep)) return null;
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

function handleFiles(res: http.ServerResponse) {
  let entries: fs.Dirent[];
  try {
    entries = fs.readdirSync(ROOT, { withFileTypes: true });
  } catch {
    return sendError(res, 404, `log directory not found: ${ROOT}`);
  }
  const files = entries
    .filter((e) => e.isFile())
    .map((e) => {
      const st = fs.statSync(path.join(ROOT, e.name));
      return { name: e.name, size: st.size, mtime: st.mtimeMs };
    })
    .sort((a, b) => b.mtime - a.mtime);
  sendJson(res, 200, files);
}

function handleFile(req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
  const filePath = resolveFile(url.searchParams.get("name"));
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
 * SSE endpoint: opens a long-lived connection and pushes each line appended to
 * the file after the connection opens. Each event is `event: line` with a JSON
 * payload {line, type, time, level, msg} where `line` is the 1-based line number
 * (matching the `since` numbering). fs.watch gives low latency; a 1s interval is
 * a safety net so a missed watch event never loses a line.
 */
function handleStream(req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
  const name = url.searchParams.get("name");
  const filePath = resolveFile(name);
  if (!filePath) return sendError(res, 400, "missing or invalid name");
  if (!fs.existsSync(filePath) || !fs.statSync(filePath).isFile()) {
    return sendError(res, 404, `file not found: ${name}`);
  }
  const file = filePath;

  res.writeHead(200, {
    "content-type": "text/event-stream",
    "cache-control": "no-cache, no-transform",
    "connection": "keep-alive",
    "x-accel-buffering": "no",
  });
  res.write(": connected\n\n");

  let byteOffset = fs.statSync(file).size;
  let lineCount = countNewlines(file, byteOffset);
  let closed = false;
  let tick = 0;
  let watcher: fs.FSWatcher | null = null;
  let timer: NodeJS.Timeout | null = null;

  function pushNewLines() {
    if (closed) return;
    let size: number;
    try {
      size = fs.statSync(file).size;
    } catch {
      return;
    }
    if (size < byteOffset) {
      // File was truncated or replaced: re-baseline without re-sending old content.
      byteOffset = size;
      lineCount = countNewlines(file, size);
      return;
    }
    if (size === byteOffset) return;

    const fd = fs.openSync(file, "r");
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
    if (complete === -1) return; // no full line yet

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

  function close() {
    if (closed) return;
    closed = true;
    if (timer) clearInterval(timer);
    if (watcher) watcher.close();
    res.end();
  }

  try {
    watcher = fs.watch(file, () => pushNewLines());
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
      return sendJson(res, 200, { ok: true, service: "llama-monitoring", root: ROOT });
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
  console.log(`[server] listening on http://localhost:${PORT}, serving ${ROOT}`);
});
