// Runtime test for the stitched-history helpers in backend/index.ts.
//   npx tsx test/stitch.test.ts
//
// It pre-makes two shard files for one log (the way the rotation engine
// would have), then checks that reading a "line offset" means the Nth line of
// the whole log, read across the shard boundary — and that the rotation
// engine seeds its line counter from the existing shards so a restart does
// not re-copy the history.
//
// The backend module reads its config (SHARD_DIR) at import time, so we set
// the env vars before the dynamic import and point it at a throwaway dir.
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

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

const SEG_DIR = mkdtempSync(join(tmpdir(), "llama-stitch-"));
const LIVE_DIR = mkdtempSync(join(tmpdir(), "llama-stitch-live-"));
const LIVE_PATH = join(LIVE_DIR, "test.jsonl");

// Point the backend at our throwaway shard dir, and keep it from opening a
// server (we only want its helper functions).
process.env.SHARD_DIR = SEG_DIR;
process.env.LLAMA_MONITORING_LIB = "1";

const { readStitchedLines, listLogShards, totalLinesInShards, feedLiveFile } =
  await import("../backend/index.js");

// Two pre-made shards for the log base "test.jsonl": 3 lines, then 2 lines.
const seg1Lines = [
  { type: "log", time: 1, level: "info", msg: "a1" },
  { type: "log", time: 2, level: "info", msg: "a2" },
  { type: "log", time: 3, level: "info", msg: "a3" },
];
const seg2Lines = [
  { type: "log", time: 4, level: "info", msg: "b1" },
  { type: "log", time: 5, level: "info", msg: "b2" },
];
const toJsonl = (lines: object[]) => lines.map((l) => JSON.stringify(l)).join("\n") + "\n";
const seg1Name = "test.jsonl.shard-00001_20260101T000000Z.jsonl";
const seg2Name = "test.jsonl.shard-00002_20260101T000001Z.jsonl";
writeFileSync(join(SEG_DIR, seg1Name), toJsonl(seg1Lines));
writeFileSync(join(SEG_DIR, seg2Name), toJsonl(seg2Lines));
const allMsgs = ["a1", "a2", "a3", "b1", "b2"];

try {
  console.log("listLogShards");
  const segs = listLogShards(SEG_DIR, "test.jsonl");
  ok(segs.length === 2, "lists the two shards", segs.map((s) => s.name));
  ok(segs[0].name === seg1Name && segs[1].name === seg2Name, "oldest first (by sequence)", segs.map((s) => s.name));
  ok(listLogShards(SEG_DIR, "other.jsonl").length === 0, "another log base -> none");

  console.log("totalLinesInShards");
  ok(totalLinesInShards(SEG_DIR, "test.jsonl") === 5, "sums to 5 lines", totalLinesInShards(SEG_DIR, "test.jsonl"));

  console.log("readStitchedLines: from the start");
  let r = readStitchedLines(SEG_DIR, "test.jsonl", 0, 100);
  ok(r.lines.length === 5, "all 5 lines", r.lines.length);
  ok(r.offset === 5, "offset is the next line number (5)", r.offset);
  ok(r.lines.map((l) => l.msg).join(",") === allMsgs.join(","), "lines in stitched order", r.lines.map((l) => l.msg));

  console.log("readStitchedLines: page crossing the boundary");
  r = readStitchedLines(SEG_DIR, "test.jsonl", 0, 4);
  ok(r.lines.map((l) => l.msg).join(",") === "a1,a2,a3,b1", "3 from seg1 + 1 from seg2", r.lines.map((l) => l.msg));
  ok(r.offset === 4, "offset advances by lines read (4)", r.offset);

  console.log("readStitchedLines: start inside seg1, read into seg2");
  r = readStitchedLines(SEG_DIR, "test.jsonl", 2, 3);
  ok(r.lines.map((l) => l.msg).join(",") === "a3,b1,b2", "starts at line 3, crosses into seg2", r.lines.map((l) => l.msg));
  ok(r.offset === 5, "offset lands at the end (5)", r.offset);

  console.log("readStitchedLines: start inside seg2");
  r = readStitchedLines(SEG_DIR, "test.jsonl", 3, 10);
  ok(r.lines.map((l) => l.msg).join(",") === "b1,b2", "only seg2's lines remain", r.lines.map((l) => l.msg));
  ok(r.offset === 5, "offset at the end (5)", r.offset);

  console.log("readStitchedLines: at and past the end");
  r = readStitchedLines(SEG_DIR, "test.jsonl", 5, 10);
  ok(r.lines.length === 0 && r.offset === 5, "offset at the end -> empty", { lines: r.lines.length, offset: r.offset });
  r = readStitchedLines(SEG_DIR, "test.jsonl", 100, 10);
  ok(r.lines.length === 0 && r.offset === 100, "offset past the end -> empty, offset preserved", { lines: r.lines.length, offset: r.offset });

  console.log("feedLiveFile: seeds the counter and resumes past existing lines");
  // The live file holds the same 5 lines as the two shards, plus 2 new ones.
  writeFileSync(LIVE_PATH, toJsonl(seg1Lines) + toJsonl(seg2Lines) + toJsonl([{ type: "log", time: 6, level: "info", msg: "c1" }, { type: "log", time: 7, level: "info", msg: "c2" }]));
  feedLiveFile(LIVE_PATH);
  // The 5 existing lines must not be re-copied: only the 2 new ones land, in a
  // fresh shard. Total on disk becomes 7, and the new shard holds exactly
  // the 2 new lines.
  const after = listLogShards(SEG_DIR, "test.jsonl");
  ok(after.length === 3, "one new shard for the 2 new lines", after.map((s) => s.name));
  ok(totalLinesInShards(SEG_DIR, "test.jsonl") === 7, "total is 7 (5 seeded + 2 new), no duplicates", totalLinesInShards(SEG_DIR, "test.jsonl"));
  const newSeg = after[after.length - 1];
  const r2 = readStitchedLines(SEG_DIR, "test.jsonl", 5, 10);
  ok(r2.lines.map((l) => l.msg).join(",") === "c1,c2", "the new lines are the only ones past line 5", r2.lines.map((l) => l.msg));
  ok(newSeg.name !== seg1Name && newSeg.name !== seg2Name, "new shard is a fresh sequence", newSeg.name);
} finally {
  rmSync(SEG_DIR, { recursive: true, force: true });
  rmSync(LIVE_DIR, { recursive: true, force: true });
}

console.log(`\n${checks} checks, ${failures} failures.`);
process.exit(failures ? 1 : 0);
