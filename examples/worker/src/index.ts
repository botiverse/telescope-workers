// A minimal sink Worker built on telescope-workers:
//   fetch: an OTLP/HTTP receiver (POST /v1/logs, /v1/traces, /v1/metrics; JSON or protobuf), guarded by a bearer token;
//   tail:  console output, exceptions and failed invocations of the Workers that list this one in tail_consumers.
// Rows go to ScopeDB tables <SCOPEDB_DATABASE>.otel.logs / .traces / .metrics with TeleScope's v0.2-compatible mapping,
// zstd-compressed as TeleScope sends them. Workers' CompressionStream has no zstd, but node:zlib (nodejs_compat, see
// wrangler.jsonc) has a native zstdCompressSync; it is passed to the sink as its `compress` function.
import { zstdCompressSync } from 'node:zlib';
import { createSink, type Sink } from 'telescope-workers';

interface Env {
  SCOPEDB_ENDPOINT: string; // secret
  SCOPEDB_API_KEY: string; // secret
  OTLP_TOKEN?: string; // secret; without it the OTLP endpoint refuses every request
  SCOPEDB_DATABASE: string; // var
}

// One sink per isolate, so that requests share its buffer.
let sink: Sink | undefined;
function getSink(env: Env): Sink {
  sink ??= createSink({
    endpoint: env.SCOPEDB_ENDPOINT,
    apiKey: env.SCOPEDB_API_KEY,
    database: env.SCOPEDB_DATABASE,
    flushMs: 1000,
    compress: (body) => zstdCompressSync(body), // encoding defaults to zstd when `compress` is given
    tail: {
      environment: 'production',
      // redact e-mail addresses from tail messages; drop noisy lines
      transform: (record) => {
        if (record.message.startsWith('[healthcheck]')) return null;
        return { ...record, message: record.message.replace(/[^\s@]+@[^\s@]+\.[^\s@]+/g, '[email]') };
      },
    },
  });
  return sink;
}

async function authorized(request: Request, token: string | undefined): Promise<boolean> {
  if (!token) return false;
  const got = request.headers.get('authorization') ?? '';
  const enc = new TextEncoder();
  const [a, b] = await Promise.all([crypto.subtle.digest('SHA-256', enc.encode(got)), crypto.subtle.digest('SHA-256', enc.encode(`Bearer ${token}`))]);
  return crypto.subtle.timingSafeEqual(a, b);
}

export default {
  async fetch(request, env, ctx): Promise<Response> {
    if (!(await authorized(request, env.OTLP_TOKEN))) return new Response('unauthorized', { status: 401 });
    return getSink(env).handleOtlpRequest(request, ctx);
  },

  async tail(events, env, ctx): Promise<void> {
    await getSink(env).tail(ctx, events);
  },
} satisfies ExportedHandler<Env>;
