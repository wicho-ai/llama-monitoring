// Unit test for the parser, run against a small committed fixture.
//   npx tsx test/parser.test.ts
//
// The fixture (test/fixtures/sample.jsonl) holds one real line of each kind the
// parser handles, so the test is fast and independent of the large logs in tmp/
// (which are not checked in). It greps a line out of the fixture, runs parse()
// on it, and asserts the extracted numbers match the raw text.
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { parse, parseFile } from "../shared/parser.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const FIXTURE = join(HERE, "fixtures", "sample.jsonl");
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

// Read all lines from the fixture.
const allLines = readFileSync(FIXTURE, "utf8")
  .split("\n")
  .filter((l) => l.trim());
console.log(`Loaded ${allLines.length} lines from the fixture.\n`);

// Find a real line matching a predicate.
function find(pred: (l: string) => boolean): string | undefined {
  return allLines.find(pred);
}

// 1. Generation throughput: expect a ~74 t/s eval line.
console.log("timing: gen t/s");
const genLine = find((l) => /eval time =[\s\S]*73\.16 tokens per second/.test(l));
if (genLine) {
  const ev = parse(genLine);
  ok(ev?.kind === "timing", "classified as timing", ev?.kind);
  ok(ev?.kind === "timing" && ev.genTps === 73.16, "genTps == 73.16", ev?.kind === "timing" && ev.genTps);
  ok(ev?.kind === "timing" && ev.nTokens === 207, "nTokens == 207", ev?.kind === "timing" && ev.nTokens);
} else ok(false, "found a 73.16 t/s eval line");

// 2. Prompt throughput.
console.log("timing: prompt t/s");
const promptLine = find((l) => /prompt eval time =[\s\S]*221\.71 tokens per second/.test(l));
if (promptLine) {
  const ev = parse(promptLine);
  ok(ev?.kind === "timing" && ev.promptTps === 221.71, "promptTps == 221.71", ev?.kind === "timing" && ev.promptTps);
  ok(ev?.kind === "timing" && ev.nTokens === 38, "nTokens == 38", ev?.kind === "timing" && ev.nTokens);
} else ok(false, "found a 221.71 prompt line");

// 3. Draft acceptance: extract and check the numbers agree with the raw text.
console.log("timing: draft acceptance");
const draftLine = find((l) => /draft acceptance =/.test(l));
if (draftLine) {
  const ev = parse(draftLine);
  const raw = draftLine.match(/draft acceptance = ([\d.]+) \(\s*(\d+) accepted \/ *\s*(\d+) generated\)/);
  ok(ev?.kind === "timing" && ev.draftAcceptance != null, "draftAcceptance extracted", ev?.kind === "timing" && ev.draftAcceptance);
  ok(ev?.kind === "timing" && raw != null && ev.draftAcceptance === Number(raw[1]), "draftAcceptance matches raw", { got: ev?.kind === "timing" && ev.draftAcceptance, want: raw?.[1] });
  ok(ev?.kind === "timing" && raw != null && ev.draftAccepted === Number(raw[2]) && ev.draftGenerated === Number(raw[3]), "accepted/generated match raw", { got: ev?.kind === "timing" && { a: ev.draftAccepted, g: ev.draftGenerated }, want: raw && [raw[2], raw[3]] });
  ok(ev?.kind === "timing" && ev.draftAcceptance != null && ev.draftAcceptance >= 0 && ev.draftAcceptance <= 1, "acceptance in [0,1]", ev?.kind === "timing" && ev.draftAcceptance);
} else ok(false, "found a draft acceptance line");

// 4. Rolling tg / tg_3s: extract and check against raw.
console.log("timing: rolling tg");
const tgLine = find((l) => /n_gen\s*=\s*\d+, tg\s*=\s*[\d.]+ t\/s, tg_\ds\s*=\s*[\d.]+ t\/s/.test(l));
if (tgLine) {
  const ev = parse(tgLine);
  const raw = tgLine.match(/n_gen\s*=\s*(\d+), tg\s*=\s*([\d.]+) t\/s, tg_\ds\s*=\s*([\d.]+) t\/s/);
  ok(ev?.kind === "timing" && raw != null && ev.tg === Number(raw[2]) && ev.tg3s === Number(raw[3]), "tg/tg3s match raw", { got: ev?.kind === "timing" && { tg: ev.tg, tg3s: ev.tg3s }, want: raw && [raw[2], raw[3]] });
  ok(ev?.kind === "timing" && raw != null && ev.nGen === Number(raw[1]), "nGen matches raw", { got: ev?.kind === "timing" && ev.nGen, want: raw?.[1] });
} else ok(false, "found a tg line");

// 5. Noise timing lines (graph reallocs / acc per pos) must be dropped.
console.log("timing: noise dropped");
const noise = find((l) => /graph reallocs =/.test(l));
ok(noise != null && parse(noise) === null, "graph realloc line -> null");
const accPerPos = find((l) => /acc per pos =/.test(l));
ok(accPerPos != null && parse(accPerPos) === null, "acc per pos line -> null");

// 6. Checkpoint created (160 MiB).
console.log("checkpoint: created");
const cpLine = find((l) => /created context checkpoint \d+ of \d+/.test(l));
if (cpLine) {
  const ev = parse(cpLine);
  const raw = cpLine.match(/created context checkpoint (\d+) of (\d+) \(pos_min = (\d+), pos_max = (\d+), n_tokens = (\d+), size = ([\d.]+) MiB\)/);
  ok(ev?.kind === "checkpoint" && ev.action === "created", "classified created", ev?.kind);
  ok(ev?.kind === "checkpoint" && raw != null && ev.sizeMib === Number(raw[6]), "sizeMib matches raw", { got: ev?.kind === "checkpoint" && ev.sizeMib, want: raw?.[6] });
  ok(ev?.kind === "checkpoint" && raw != null && ev.index === Number(raw[1]) && ev.maxIndex === Number(raw[2]), "index/maxIndex match raw", { got: ev?.kind === "checkpoint" && { i: ev.index, m: ev.maxIndex }, want: raw && [raw[1], raw[2]] });
  ok(ev?.kind === "checkpoint" && raw != null && ev.nTokens === Number(raw[5]), "nTokens matches raw", { got: ev?.kind === "checkpoint" && ev.nTokens, want: raw?.[5] });
} else ok(false, "found a created checkpoint line");

// 7. Checkpoint restored.
console.log("checkpoint: restored");
const rsLine = find((l) => /restored context checkpoint/.test(l));
if (rsLine) {
  const ev = parse(rsLine);
  ok(ev?.kind === "checkpoint" && ev.action === "restored", "classified restored", ev?.kind);
  ok(ev?.kind === "checkpoint" && ev.sizeMib === 159.824, "sizeMib == 159.824", ev?.kind === "checkpoint" && ev.sizeMib);
  ok(ev?.kind === "checkpoint" && ev.nPast != null, "has nPast", ev?.kind === "checkpoint" && ev.nPast);
} else ok(false, "found a restored checkpoint line");

// 8. fit_memory_breakdown: two RTX 5070 Ti.
console.log("memory: breakdown");
const memLine = find((l) => l.includes("fit_memory_breakdown"));
if (memLine) {
  const ev = parse(memLine);
  ok(ev?.kind === "memory", "classified as memory", ev?.kind);
  if (ev?.kind === "memory") {
    const devices = ev.breakdown.rows.filter((r) => r.kind === "device");
    ok(devices.length === 2, "2 device rows", devices.length);
    ok(devices.every((d) => d.description === "RTX 5070 Ti"), "both RTX 5070 Ti", devices.map((d) => d.description));
    ok(ev.breakdown.unit === "MiB", "unit MiB", ev.breakdown.unit);
    // Self-consistent: the parsed model/context for the first device equals the
    // value in the raw JSON (handle nested or flat lines).
    let rawObj: { data?: { rows: { kind: string; model: number; context: number }[] } };
    {
      const o = JSON.parse(memLine);
      const nm = o.msg.match(/^\[(\d+)\]\s*(\{.*\})\s*$/s);
      rawObj = nm ? JSON.parse(nm[2]) : o;
    }
    const rawDev = rawObj.data!.rows.find((r) => r.kind === "device");
    ok(rawDev != null && devices[0].model === rawDev.model && devices[0].context === rawDev.context, "CUDA0 model/context match raw", { m: devices[0].model, c: devices[0].context });
  }
} else ok(false, "found a fit_memory_breakdown line");

// 9. Model spawn: name and port match the raw line.
console.log("model: spawn");
const spawnLine = find((l) => /spawning server instance with name=/.test(l));
if (spawnLine) {
  const ev = parse(spawnLine);
  const raw = spawnLine.match(/spawning server instance with name=([^\s]+) on port (\d+)/);
  ok(ev?.kind === "model" && ev.action === "spawn", "classified spawn", ev?.kind);
  ok(ev?.kind === "model" && raw != null && ev.name === raw[1], "name matches raw", { got: ev?.kind === "model" && ev.name, want: raw?.[1] });
  ok(ev?.kind === "model" && raw != null && ev.portSpawn === Number(raw[2]), "portSpawn matches raw", { got: ev?.kind === "model" && ev.portSpawn, want: raw?.[2] });
} else ok(false, "found a spawn line");

// 10. OOM error.
console.log("error: oom");
const oomLine = find((l) => /cudaMalloc failed: out of memory/.test(l));
if (oomLine) {
  const ev = parse(oomLine);
  ok(ev?.kind === "error", "classified as error", ev?.kind);
  ok(ev?.kind === "error" && ev.category === "oom", "category oom", ev?.kind === "error" && ev.category);
} else ok(false, "found an OOM line");

// 10b. Regression: the "making room for prompt cache entry" eviction warning
// must NOT be classified as OOM. The old bare "oom" substring matched the word
// "room" and misfiled hundreds of these benign lines as OOMs.
console.log("error: not-oom (making room)");
const roomLine =
  '{"type":"log","time":1,"level":"warn","msg":"srv         alloc:  - making room for prompt cache entry, removing oldest entry (size = 1992.638 MiB)\\n"}';
const roomEv = parse(roomLine);
ok(roomEv?.kind === "warning" && roomEv.category !== "oom", "making-room not oom", roomEv?.kind === "warning" && roomEv.category);

// 11. http client error.
console.log("error: http");
const httpLine = find((l) => /http client error: Failed to read connection/.test(l));
if (httpLine) {
  const ev = parse(httpLine);
  ok(ev?.kind === "error" && ev.category === "http", "category http", ev?.kind === "error" && ev.category);
} else ok(false, "found an http error line");

// 12. Cancelled warning (from "got exception").
console.log("warning: cancelled");
const cancelLine = find((l) => /request cancelled while waiting for model/.test(l));
if (cancelLine) {
  const ev = parse(cancelLine);
  ok(ev?.kind === "warning", "classified as warning", ev?.kind);
  ok(ev?.kind === "warning" && ev.category === "cancelled", "category cancelled", ev?.kind === "warning" && ev.category);
  ok(ev?.kind === "warning" && ev.code === 500, "code 500", ev?.kind === "warning" && ev.code);
} else ok(false, "found a cancelled line");

// 13. Security warning.
console.log("warning: security");
const secLine = find((l) => /security: no API key is set/.test(l));
if (secLine) {
  const ev = parse(secLine);
  ok(ev?.kind === "warning" && ev.category === "security", "category security", ev?.kind === "warning" && ev.category);
} else ok(false, "found a security line");

// 14. Startup.
console.log("startup");
const startLine = find((l) => /llama_server: initializing/.test(l));
ok(startLine != null && parse(startLine)?.kind === "startup", "initializing -> startup");
const listenLine = find((l) => /listening on http:/.test(l));
ok(listenLine != null && parse(listenLine)?.kind === "startup", "listening -> startup");

// 15. Noise dropped: proxying, queued, mtmd loader, bare numbers.
console.log("noise: dropped");
ok(find((l) => /proxying request to model/.test(l)) != null && parse(find((l) => /proxying request to model/.test(l))!) === null, "proxying -> null");
ok(find((l) => /queued at position/.test(l)) != null && parse(find((l) => /queued at position/.test(l))!) === null, "queued -> null");
ok(find((l) => /mtmd_model_loader: n_tensors/.test(l)) != null && parse(find((l) => /mtmd_model_loader: n_tensors/.test(l))!) === null, "mtmd loader -> null");

// 15b. Timestamps: llama writes `time` in microseconds since the process
// started; parse() must return milliseconds. Lines are verbatim from the
// 2026-12-03 log, which started at 18:12:30 and was last written at 18:34:21
// (21 min 51 s). Before the conversion these events carried the raw values
// (82,723 and 727,048,496), which made the dashboard show times 1000x too large.
console.log("time: microseconds -> milliseconds");
{
  const tsLines = readFileSync(join(HERE, "fixtures", "timestamps-20261203.jsonl"), "utf8")
    .split("\n")
    .filter((l) => l.trim());
  const near = (a: number | undefined, b: number, tol: number) => a != null && Math.abs(a - b) <= tol;

  // First line of the file: the router starting up, 82,723 µs in.
  const first = parse(tsLines[0]);
  ok(first?.kind === "startup", "first line -> startup", first?.kind);
  ok(near(first?.time, 82.7, 0.1), "first event time ~82.7 ms (not 82,723)", first?.time);

  // Last line: the outer router time covers the whole file. It parses to no
  // event (an idle notice), so check the raw value against the file's span.
  const lastRaw = JSON.parse(tsLines[tsLines.length - 1]).time as number;
  const spanMs = lastRaw / 1000;
  const wallSpanMs = (21 * 60 + 51) * 1000; // 18:12:30 -> 18:34:21
  ok(near(spanMs, 1_311_064, 1), "last outer time / 1000 ~1,311,064 ms", spanMs);
  ok(near(spanMs, wallSpanMs, 5000), "matches 21m51s of wall time within 5 s", { spanMs, wallSpanMs });
  ok(!near(lastRaw, wallSpanMs, 5000 * 1000) && near(lastRaw / 1000, wallSpanMs, 5000), "raw time is µs, not ms", lastRaw);

  // A router-wrapped instance line: the event uses the inner (instance) time.
  const releaseLine = tsLines.find((l) => /slot {6}release:/.test(l));
  const release = releaseLine ? parse(releaseLine) : null;
  ok(release != null, "wrapped release line parses to an event", release?.kind);
  ok(near(release?.time, 727_048.496, 0.01), "wrapped event time ~727,048 ms (~12m07s), not 727,048,496", release?.time);

  // Every event from this file must fall inside the file's 21m51s span.
  const times = tsLines.map((l) => parse(l)?.time).filter((t): t is number => t != null);
  ok(times.length >= 5 && times.every((t) => t >= 0 && t <= wallSpanMs + 5000), "all event times within the file's span", times);
}

// 16. parseFile aggregate over the fixture: assert the exact, stable numbers.
console.log("\nparseFile: aggregate (fixture)");
const stats = parseFile(allLines);
console.log(`  ${stats.totalLines} lines, ${stats.events} events, ${stats.ignored} ignored`);
console.log(`  timing=${stats.timing.count} genTps avg=${(stats.timing.genTps.sum / stats.timing.genTps.n).toFixed(2)} max=${stats.timing.genTps.max?.toFixed(2)}`);
console.log(`  draft avg=${(stats.timing.draftAcceptance.sum / stats.timing.draftAcceptance.n).toFixed(4)} n=${stats.timing.draftAcceptance.n}`);
console.log(`  checkpoints created=${stats.checkpoints.created} restored=${stats.checkpoints.restored} maxMib=${stats.checkpoints.maxSizeMib}`);
console.log(`  memory=${stats.memory.count} gpus=[${stats.memory.gpus.join(", ")}]`);
console.log(`  models spawned=[${stats.models.spawned.join(", ")}]`);
console.log(`  errors=${stats.errors.total} ${JSON.stringify(stats.errors.byCategory)}`);
console.log(`  warnings=${stats.warnings.total} ${JSON.stringify(stats.warnings.byCategory)}`);
ok(stats.timing.count > 0 && stats.timing.genTps.max != null && stats.timing.genTps.max > 70, "max gen t/s > 70", stats.timing.genTps.max);
ok(stats.checkpoints.created === 1, "1 checkpoint created", stats.checkpoints.created);
ok(stats.checkpoints.restored === 1, "1 checkpoint restored", stats.checkpoints.restored);
ok(stats.checkpoints.maxSizeMib === 159.824, "max checkpoint 159.824 MiB", stats.checkpoints.maxSizeMib);
ok(stats.memory.count === 1, "1 fit_memory_breakdown", stats.memory.count);
ok(stats.memory.gpus.length === 1 && stats.memory.gpus[0] === "RTX 5070 Ti", "GPU is RTX 5070 Ti", stats.memory.gpus);
ok(stats.errors.byCategory.oom === 1, "1 OOM error", stats.errors.byCategory.oom);
ok(stats.errors.byCategory.http === 1, "1 http error", stats.errors.byCategory.http);
ok(stats.warnings.byCategory.cancelled > 0, "cancelled warnings present", stats.warnings.byCategory);
ok(stats.warnings.byCategory.security > 0, "security warnings present", stats.warnings.byCategory);

console.log(`\n${checks} checks, ${failures} failures.`);
process.exit(failures ? 1 : 0);
