// Runtime test for the live stream: it must deliver every new line of a log
// with a contiguous, gap-free `line` number that continues the log's history,
// and it must keep going across a rotation boundary with no gap and no
// duplicate.
//
// It starts the real server (a small shard cap forces a rotation mid-stream),
// connects the SSE endpoint by the log's base name, then feeds enough lines
// that the engine rotates while the stream is live. A raw socket reads the SSE
// endpoint so we can observe the `line` field exactly.
//
//   npx tsx test/stream.test.ts
import { mkdtempSync, mkdirSync, writeFileSync, appendFileSync, rmSync, readdirSync } from "node:fs";
import { tmpdir, homedir } from "node:os";
import { join, dirname } from "node:path";
import net from "node:net";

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

const PORT = 3897;
const BASE = "test.jsonl";
const WORK = mkdtempSync(join(tmpdir(), "llama-stream-"));
const LIVE_DIR = join(WORK, "live");
const LIVE_PATH = join(LIVE_DIR, BASE);

// One line is 57 bytes. The cap has a 1 KB floor in the code, so we use 1024
// (~17 lines per shard). Feeding 25 lines forces a rotation mid-stream, so
// the stream must cross a boundary with no gap or duplicate.
const line = (n: number) =>
  JSON.stringify({ type: "log", time: 1000 + n, level: "info", msg: `line-${n}` }) + "\n";

function writeLive(lines: number[]) {
  appendFileSync(LIVE_PATH, lines.map(line).join(""));
}

function wait(ms: number) {
  return new Promise((r) => setTimeout(r, ms));
}

// Open the SSE endpoint by the log's base name and collect the `line` numbers
// for `ms` milliseconds.
async function collectSSE(ms: number): Promise<number[]> {
  return new Promise((resolve) => {
    const lines: number[] = [];
    const sock = net.connect(PORT, "127.0.0.1", () => {
      sock.write(`GET /api/stream?name=${encodeURIComponent(BASE)} HTTP/1.1\r\nhost: 127.0.0.1\r\naccept: text/event-stream\r\n\r\n`);
    });
    let buf = "";
    sock.on("data", (d) => {
      buf += d.toString();
      let idx;
      while ((idx = buf.indexOf("\n\n")) !== -1) {
        const evt = buf.slice(0, idx);
        buf = buf.slice(idx + 2);
        const dataLine = evt.split("\n").find((l) => l.startsWith("data: "));
        if (dataLine) {
          try {
            const p = JSON.parse(dataLine.slice(6));
            if (typeof p.line === "number") lines.push(p.line);
          } catch {
            // ignore
          }
        }
      }
    });
    sock.on("error", () => {});
    setTimeout(() => {
      sock.destroy();
      resolve(lines);
    }, ms);
  });
}

async function main() {
  mkdirSync(LIVE_DIR, { recursive: true });
  writeFileSync(LIVE_PATH, ""); // empty live file; the engine captures everything

  // Start the real server as a child process so we control its config.
  const { spawn } = await import("node:child_process");
  const server = spawn(
    process.execPath,
    ["--import", "tsx", "backend/index.ts", "--host", "127.0.0.1", "--port", String(PORT), "--llama-log-file", LIVE_PATH, "--shard-max-bytes", "1024"],
    { cwd: process.cwd(), stdio: ["ignore", "pipe", "pipe"] },
  );
  let serverLog = "";
  server.stdout?.on("data", (d) => (serverLog += d.toString()));
  server.stderr?.on("data", (d) => (serverLog += d.toString()));

  try {
    // Wait for the server to be up.
    let up = false;
    for (let i = 0; i < 50 && !up; i++) {
      await wait(100);
      try {
        const r = await fetch(`http://127.0.0.1:${PORT}/api/health`);
        up = r.ok;
      } catch {
        // not up yet
      }
    }
    ok(up, "server is up", serverLog);

    // Seed 5 lines and let the engine capture them, so the stream has a real
    // history to continue from (it should baseline at 5, not 0).
    writeLive([1, 2, 3, 4, 5]);
    await wait(1500); // let the 1 s watcher feed them

    // Connect the stream, then feed the remaining 20 lines in small batches
    // with waits between them. The engine rotates around line 17 (the 1024 B
    // cap), which lands mid-stream, so the stream must walk forward across the
    // boundary and keep its line numbers contiguous.
    const stream = collectSSE(7000);
    await wait(150); // let the socket connect and baseline
    for (let n = 6; n <= 25; n += 5) {
      writeLive([n, n + 1, n + 2, n + 3, n + 4]);
      await wait(1100); // a little over one 1 s watcher tick per batch
    }
    const got = await stream;

    ok(got.length === 20, "stream delivered the 20 new lines", got);
    const expected = [6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25];
    ok(JSON.stringify(got) === JSON.stringify(expected), "line numbers are 6..25 (contiguous, continue history)", got);
    const isContiguous = got.every((v, i) => i === 0 || v === got[i - 1] + 1);
    ok(isContiguous, "no gaps or duplicates across the rotation", got);

    // The log should span more than one shard (the cap forced a rotation).
    // The server used the default shard location, which mirrors the live
    // file's own directory (~/.llama-monitoring/shards/<live dir>), so count
    // the shard files for this log there.
    const segRoot = join(homedir(), ".llama-monitoring", "shards");
    const segSub = join(segRoot, dirname(LIVE_PATH).slice(1));
    let segNames: string[] = [];
    try {
      segNames = readdirSync(segSub).filter((n) => n.startsWith(BASE + ".shard-"));
    } catch {
      // no shards written
    }
    ok(segNames.length >= 2, "rotation produced multiple shards", { dir: segSub, segNames });
  } finally {
    server.kill();
    await wait(100);
    rmSync(WORK, { recursive: true, force: true });
    // Clean up the shards the server wrote to the default location.
    rmSync(join(homedir(), ".llama-monitoring", "shards", dirname(LIVE_PATH).slice(1)), { recursive: true, force: true });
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
