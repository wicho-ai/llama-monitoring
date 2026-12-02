# llama-monitoring

A small app that processes llama.cpp logs and renders the important details: performance, context cache, request volume, prompt-cache memory, and errors.

## Requirements

For the dashboard to have anything to show, llama.cpp must be started with **log level 4** and writing its logs to a **file** that the monitoring server can load.

Start `llama-server` with these flags:

```
llama-server ... \
  -lv 4 \
  --log-jsonl \
  --log-file /path/to/llama.log.jsonl
```

- `-lv 4` — verbosity level 4 (trace). Lower levels drop the timing and cache lines this app parses.
- `--log-jsonl` — one JSON object per line, the format the parser reads.
- `--log-file` — write the log to a file the monitoring server can load (point the server at it with `--llama-log-file`, below).

## What it shows

The dashboard renders the details the parser extracts from the log:

- **Generation performance** — tokens per second (instant and rolling), prompt eval speed, and speculative-draft acceptance rate.
- **Context checkpoints** — created and restored context-cache checkpoints, with size and token position.
- **Memory** — the per-device and host memory breakdown (model, context, compute) from `fit_memory_breakdown` lines.
- **Models** — which model instances were spawned, and on which port.
- **Errors and warnings** — out-of-memory and HTTP errors, cancelled requests, and security warnings, each classified by category.

Per-model and per-slot metrics are on the roadmap.

## Running the tool

Build the dashboard and run the single Node.js server, which serves both the API and the dashboard on one port (default **3800**). Requires Node.js.

```
npm install
npm run prod
```

`npm run prod` builds the dashboard and then starts the server. The dashboard is available at http://localhost:3800/.

Point it at the llama.cpp log file:

```
npm start -- --llama-log-file /path/to/llama.log.jsonl
```

Arguments after `npm start --` reach the server; `npm start -- --help` lists them. Each also has an environment-variable fallback:

- `--llama-log-file <path>` — the live llama.cpp log file, or a directory to auto-pick the newest `.jsonl` in (env `LOG_FILE`, default `./tmp`)
- `--host <addr>` — address to bind to (env `HOST`, default `localhost`)
- `--port <n>` — port to listen on (env `PORT`, default 3800)
- `--shard-dir <dir>` — where rotated shards go (env `SHARD_DIR`, default `~/.llama-monitoring/shards/<log dir>`)
- `--shard-max-bytes <n>` — cap per shard, minimum 1 KB (env `SHARD_MAX_BYTES`, default 32 MB)
- `--dist-dir <dir>` — folder with the built dashboard (env `DIST_DIR`, default `./dist`)

The server never modifies the live log file. Instead it copies complete lines into capped **shard** files under the shard directory, and the dashboard reads only those shards, stitched into one continuous view. When the live file rotates, the shards keep the full history.

**Restart recovery.** llama.cpp opens its log file with `fopen "w"` on every start, so a restart truncates the file and rewrites it from the top. On startup the server reads the last complete line of the newest shard and checks whether it still appears in the live file:

- **Same session** (the line is still there): the file only grew, so the server resumes where it left off, seeking past the lines already captured and continuing the line counter.
- **New session** (the line is gone, or the file is empty): the file was truncated, so the server starts a fresh capture from the top of the file, while continuing the shard sequence so the old shards are never overwritten.

Either way, history in the old shards is preserved and the stitched view stays contiguous.

> **Warning — reverse proxies:** the live update feed at `GET /api/stream` is a Server-Sent Events stream. A proxy in front of the server must **disable response buffering** for it, or live updates will stall until the buffer fills. Example for nginx, on the `/api/stream` location:
>
> ```
> proxy_buffering off;
> proxy_cache off;
> ```
>
> Without this, the dashboard loads but stops updating.

## Developing the tool

For development, `npm run dev` starts both halves with live reload:

- the **log server** on port **3800**, reading the log file named by `--llama-log-file` (default `./tmp`)
- the **dashboard UI** on port **3801** — open http://localhost:3801/

```
npm install
npm run dev
```

Point the log server at a specific log file (the `dev` script forwards the flag to the server):

```
npm run dev -- --llama-log-file /path/to/llama.log.jsonl
```

Other scripts:

- `npm run build` — build the dashboard into `dist/`
- `npm test` — run the parser, stitch, and stream test suites (the parser uses the small fixture in `test/fixtures/`, not the logs in `tmp/`; the stream test starts a real server on port 3897)
- `npm run typecheck` — type-check the whole project

> **Warning — reverse proxies:** the live update feed at `GET /api/stream` is a Server-Sent Events stream. A proxy in front of the server must **disable response buffering** for it, or live updates will stall until the buffer fills. Example for nginx, on the `/api/stream` location:
>
> ```
> proxy_buffering off;
> proxy_cache off;
> ```
>
> Without this, the dashboard loads but stops updating.

## Roadmap

Per-model and per-slot metrics are coming soon.
