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
- `--log-file` — write the log to a file the monitoring server can load (point its `LOG_DIR` at the folder holding it).

## Running the tool

Build the dashboard and run the single Node.js server, which serves both the API and the dashboard on one port (default **3800**). Requires Node.js.

```
npm install
npm run prod
```

`npm run prod` builds the dashboard and then starts the server. The dashboard is available at http://localhost:3800/.

Point it at your logs and change the port with environment variables:

```
LOG_DIR=/path/to/logs PORT=8080 npm start
```

- `LOG_DIR` — folder holding the llama.cpp log files (default `./tmp`)
- `PORT` — port to listen on (default `3800`)
- `DIST_DIR` — folder with the built dashboard (default `./dist`)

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

- the **log server** on port **3800**, reading the log files in `./tmp` by default
- the **dashboard UI** on port **3801** — open http://localhost:3801/

```
npm install
npm run dev
```

Point the log server at a different folder of logs with `LOG_DIR`:

```
LOG_DIR=/path/to/logs npm run dev
```

Other scripts:

- `npm run build` — build the dashboard into `dist/`
- `npm test` — run the parser test (uses the small fixture in `test/fixtures/`, not the logs in `tmp/`)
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
