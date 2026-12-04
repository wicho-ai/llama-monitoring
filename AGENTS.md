# AGENTS.md

Notes for coding agents working on llama-monitoring. Read this before changing code or making claims about the logs.

## What this is

A small Node.js server plus a browser dashboard that reads llama.cpp server logs (JSONL) and shows performance, requests, cache, memory and errors. It also proxies live data from a llama.cpp router for the Models page.

- `backend/index.ts`: the server. It watches the live log, copies complete lines into capped shard files, serves the API and the built dashboard. Start-up options are listed by `npm start -- --help`.
  - It checks the live log file every second. While at least one browser is connected to `/api/live/stream`, it keeps one connection to the router's `/models/sse`, reads router metrics every `--live-interval-ms` (default 3000), and pushes `models`, `metrics`, `progress`, `removed` and `router` events over that stream. The Models page updates numbers and statuses in place instead of rebuilding, so open rows and lists stay open.
  - It keeps a parsed event index per log in memory (the 3 most recently used logs, caught up on each request) and serves the dashboard's views from it: `/api/overview` (status tiles, charts, summaries, memory, model list), `/api/requests` and `/api/events` (one page of the Requests table or Logs list, newest first, with `before`/`after` cursors). The page holds only what it shows; it listens to `/api/stream?mode=notify` and refetches on `changed`.
- `shared/parser.ts`: turns one log line into one event (timing, request, cache, memory, error, ...). Used by the server's event index.
- `shared/views.ts`: the charts, totals and table rows worked out from a list of events. The server runs them for `/api/overview`, `/api/requests` and `/api/events`.
- `frontend/`: the dashboard (`index.html`, `main.ts`, `style.css`), built by Vite into `dist/`.
- `test/`: parser, stitch and stream tests. The parser test uses the small fixture in `test/fixtures/`.
- `tmp/`: git-ignored local copies of old llama logs. Not live, not source.

## Commands

- `npm install` once.
- `npm test`: all test suites (the stream and views-api tests start real servers).
- `npm run typecheck`: type-check everything.
- `npm run build`: build the dashboard into `dist/`.
- `npm run dev`: server on 3800 plus Vite dashboard on 3801 with live reload.

Run `npm test` and `npm run typecheck` before calling a change done. A running production server serves `dist/`, so run `npm run build` before checking a dashboard change on port 3800.

## The real environment

- llama.cpp runs on a separate Windows machine at 192.168.1.76. Its router is at http://192.168.1.76:9931. There is no SSH access to it.
- A monitor instance also runs on that machine at http://192.168.1.76:3800 and watches the real, current log. This is the place to look at live traffic. The copies in `tmp/` on the dev machine are old.
  - `GET /api/health` shows which log file it watches.
  - `GET /api/files` lists the logs it knows.
  - `GET /api/raw?name=<file name>` downloads the live file's raw lines. The `name` is required, and it only serves the file currently being written.
- The local monitor on the dev machine (port 3800) watches `./tmp` with `--llama-server http://192.168.1.76:9931`, so its Models page is live but its log pages show old data.

## Log format facts (checked against real logs)

- Every line is `{type, time, level, msg}`. Router mode wraps each model instance's line as `msg: "[<port>] <inner json>\r\n"` with outer `level: "none"`. The inner object has its own `time`.
- **`time` is microseconds since that process started, not milliseconds.** Checked on the 2026-12-03 log: the last `time` of 1,311,064,374 matches 21 min 51 s of real elapsed time. The parser converts it to milliseconds once, when it reads each line, so every event it returns (and everything downstream: the dashboard's clocks, charts and tables) uses milliseconds. Code that reads the raw `time` field without going through the parser must divide by 1000 itself.
- The router and each model instance have their own clocks, and every restart resets to zero. Times only compare within one process's lines, and they jump backwards in a mixed file.
- There is no wall-clock time in any field. llama-server's `--log-timestamps` adds nothing visible in `--log-jsonl` mode (checked: same four fields before and after). A real time of day has to come from the monitor (for example, recording when it reads each line), not from llama.
- Durations inside message text (for example "prompt eval time = ... ms") are milliseconds and are read correctly.
- The server never modifies the live log. llama.cpp truncates it on every restart; the shard files keep the history.

## Dashboard gotchas

- Never put `display: flex` or `display: grid` on a table cell. The cell stops stretching to the row's height and the borders drift (this broke the fleet table on phones). Put the layout on an element inside the cell. The base `.status` rule sets `display: grid`, which is why `table.live td.status` resets it to `table-cell`.
- The duration formatter (`fmtClock`) is for elapsed time only. Use a time-of-day format for clock times (it once showed "updated 498983:00:54").
- Check layout changes at phone width (390 px) and desktop width (1280 px), with measurements, not by eye. A headless browser can load the page in a 390 px iframe to measure it.

## Docs

- When adding or changing a server start-up option, update both the `--help` text in `backend/index.ts` and the options list in `README.md` in the same change.
- Look up llama.cpp flags and behaviour (https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md) or check them against a real log before stating them.

## Commits

Commit messages follow this shape, with nothing else in them:

```
Short title line

Plain description of what was wrong, what changed and what the user sees,
in the third person (no "you", "your" or "we").

Files: path/one, path/two
```

Get the file list from `git status` or `git diff --stat`. The `Files:` line is always included.
