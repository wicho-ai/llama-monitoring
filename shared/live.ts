// Live router data shared by the dashboard and the monitor backend: the
// shape of one model in the router's /models list, the per-model numbers
// shown on the Models page, and the conversion from the router's
// Prometheus /metrics text into those numbers.

export type LiveModel = {
  id: string;
  status?: {
    value?: string;
    failed?: boolean;
    exit_code?: number;
    args?: string[];
    preset?: string;
  };
  architecture?: { input_modalities?: string[]; output_modalities?: string[] };
  meta?: { n_params?: number; size?: number; ftype?: string; n_ctx?: number };
};

export type LiveDetail = {
  gen: number | null;
  prompt: number | null;
  draft: number | null;
  ctxMax: number | null;
  processing: number | null;
  deferred: number | null;
};

/** Parse Prometheus text into name -> value, ignoring HELP/TYPE and labels. */
export function parsePrometheus(text: string): Record<string, number> {
  const out: Record<string, number> = {};
  for (const line of text.split("\n")) {
    if (!line || line.startsWith("#")) continue;
    const m = line.match(/^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^}]*\})?\s+(-?[0-9.eE+]+)\s*$/);
    if (!m) continue;
    const v = Number(m[2]);
    if (Number.isFinite(v)) out[m[1]] = v;
  }
  return out;
}

export function liveDetailFrom(model: LiveModel, metricsText: string): LiveDetail {
  const m = parsePrometheus(metricsText);
  // The router namespaces every metric with "llamacpp:", so the parsed keys
  // carry that prefix; look them up by the full name.
  const draft = m["llamacpp:spec_decode_num_draft_tokens_total"] ?? 0;
  const accepted = m["llamacpp:spec_decode_num_accepted_tokens_total"] ?? 0;
  return {
    gen: m["llamacpp:predicted_tokens_seconds"] ?? null,
    prompt: m["llamacpp:prompt_tokens_seconds"] ?? null,
    draft: draft > 0 ? accepted / draft : null,
    ctxMax: m["llamacpp:n_tokens_max"] ?? null,
    processing: m["llamacpp:requests_processing"] ?? null,
    deferred: m["llamacpp:requests_deferred"] ?? null,
  };
}
