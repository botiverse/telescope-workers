// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
//
// createSink: OTLP in, ScopeDB out, for a Cloudflare Worker. Rows are buffered in the isolate for `flushMs` (or until
// `maxRows` of one signal are waiting) and sent from ctx.waitUntil, one append per table, as TeleScope batches them.
// A failed append is reported through `onError` and dropped: there is no retry and no durable queue (unlike
// TeleScope's file queue), so this is at-most-once delivery.
//
// Keep one sink per isolate (module scope), so that requests share its buffer:
//   let sink: Sink | undefined;
//   export default { fetch(req, env, ctx) { sink ??= createSink({ endpoint: env.SCOPEDB_ENDPOINT, ... }); ... } };
import { DEFAULT_MAPPINGS, DEFAULT_SCHEMA, DEFAULT_TABLES } from './defaults.js';
import { compileMapping, otlpToRows, type Mapping, type MappingPlan, type Row } from './mapping.js';
import { SIGNALS, OtlpDecodeError, type Signal } from './otlp.js';
import { DEFAULT_MAX_ROWS, ingestRows, parseTableRef, resolveEncoding, type IngestResult, type ScopeDBOptions, type TableRef } from './scopedb.js';
import { decodeOtlpProtobuf, encodeExportResponse, encodeRpcStatus } from './protobuf.js';
import { tailToOtlpLogs, type TailOptions } from './tail.js';

/** What the sink needs from the invocation: Workers' ExecutionContext satisfies it. */
export interface WaitUntil {
  waitUntil(promise: Promise<unknown>): void;
}

export interface SinkOptions extends Omit<ScopeDBOptions, 'maxRows'> {
  /** ScopeDB database (required; there is no default). */
  database: string;
  /** Schema of the tables, default "otel". */
  schema?: string;
  /** Table per signal, default logs / traces / metrics. A value may also be `schema.table` or `database.schema.table`. */
  tables?: Partial<Record<Signal, string>>;
  /** Mapping per signal (TeleScope `signals.<signal>.mapping`), default DEFAULT_MAPPINGS. */
  mappings?: Partial<Record<Signal, Mapping>>;
  /** How long rows wait in the buffer, in ms. Default 1000; 0 sends at once; at most 30000. */
  flushMs?: number;
  /** Rows per append, default 1000; a signal's buffer is flushed as soon as this many rows wait. */
  maxRows?: number;
  /** Rows the buffer holds per signal before new rows are dropped, default 10000. */
  maxBufferedRows?: number;
  /** Default options of `tail()`. */
  tail?: TailOptions;
  /** Called for every failed append and every dropped batch. Default: console.error. Never given the API key. */
  onError?: (error: SinkError) => void;
}

export interface SinkError {
  signal: Signal;
  /** `database.schema.table` */
  table: string;
  /** Rows lost. */
  rows: number;
  message: string;
}

/** What ingest() did with an OTLP request (rows are sent later; delivery failures go to onError). */
export interface IngestSummary {
  /** Rows buffered. */
  accepted: number;
  /** Records the mapping refused (TeleScope: cast_failed), plus rows dropped because the buffer was full. */
  rejected: number;
  errors: string[];
}

export interface OtlpRequestOptions {
  /** Largest accepted body (after decompression), default 4 MiB. */
  maxBodyBytes?: number;
  /** Deepest protobuf message nesting accepted, default 64. */
  maxProtobufDepth?: number;
}

export interface Sink {
  readonly tables: Readonly<Record<Signal, TableRef>>;
  /**
   * An OTLP/HTTP JSON export request (parsed), or the output of decodeOtlpProtobuf, -> rows -> buffer. Throws
   * OtlpDecodeError for a malformed body.
   */
  ingest(ctx: WaitUntil, signal: Signal, body: unknown): Promise<IngestSummary>;
  /** Rows (already mapped) -> buffer. Returns how many were buffered. */
  enqueue(ctx: WaitUntil, signal: Signal, rows: readonly Row[]): number;
  /** A tail() handler's events -> log rows -> buffer. */
  tail(ctx: WaitUntil, events: readonly unknown[], options?: TailOptions): Promise<IngestSummary>;
  /**
   * An OTLP/HTTP receiver: POST /v1/logs, /v1/traces, /v1/metrics with a JSON (application/json) or protobuf
   * (application/x-protobuf) body, gzip or deflate Content-Encoding accepted. Answers as OTLP/HTTP does, in the
   * request's content type: 200 with an (optionally partial-success) export response, 400 malformed, 404 unknown
   * path, 405 not POST, 413 too large, 415 another content type or content encoding.
   */
  handleOtlpRequest(request: Request, ctx: WaitUntil, options?: OtlpRequestOptions): Promise<Response>;
  /** Sends everything buffered now. */
  flush(): Promise<IngestResult[]>;
  /** Rows waiting per signal. */
  pending(): Record<Signal, number>;
}

const PATHS: Record<string, Signal> = { '/v1/logs': 'logs', '/v1/traces': 'traces', '/v1/metrics': 'metrics' };
const REJECTED: Record<Signal, string> = { logs: 'rejectedLogRecords', traces: 'rejectedSpans', metrics: 'rejectedDataPoints' };
const tableName = (t: TableRef) => `${t.database}.${t.schema}.${t.table}`;
const JSON_TYPE = 'application/json', PROTOBUF_TYPE = 'application/x-protobuf';

export function createSink(options: SinkOptions): Sink {
  const o = options;
  const tables = Object.fromEntries(SIGNALS.map((s) => [s, parseTableRef(o.tables?.[s] ?? DEFAULT_TABLES[s], { database: o.database, schema: o.schema ?? DEFAULT_SCHEMA })])) as Record<Signal, TableRef>;
  const plans = Object.fromEntries(SIGNALS.map((s) => [s, compileMapping(s, o.mappings?.[s] ?? DEFAULT_MAPPINGS[s])])) as Record<Signal, MappingPlan>;
  const maxRows = o.maxRows ?? DEFAULT_MAX_ROWS, maxBuffered = o.maxBufferedRows ?? 10_000;
  const flushMs = Math.max(0, Math.min(Number(o.flushMs ?? 1000) || 0, 30_000));
  const report = o.onError ?? ((e: SinkError) => console.error(`telescope-workers: ${e.table}: ${e.rows} rows not written: ${e.message}`));
  // resolved once: an unknown encoding, or zstd without an encoder, fails here rather than on every flush
  const encoding = resolveEncoding(o);
  const db: ScopeDBOptions = { endpoint: o.endpoint, apiKey: o.apiKey, encoding, compress: o.compress, timeoutMs: o.timeoutMs, fetch: o.fetch, maxBytes: o.maxBytes, maxRows };
  const buffers: Record<Signal, Row[]> = { logs: [], traces: [], metrics: [] };
  let timer: Promise<IngestResult[]> | null = null;

  async function flush(): Promise<IngestResult[]> {
    const results: IngestResult[] = [];
    for (const s of SIGNALS) {
      const rows = buffers[s].splice(0);
      if (!rows.length) continue;
      const r = await ingestRows(db, tables[s], rows);
      if (r.failed) safeReport({ signal: s, table: tableName(tables[s]), rows: r.failed, message: r.errors.join('; ') });
      results.push(r);
    }
    return results;
  }
  function safeReport(e: SinkError) { try { report(e); } catch { /* the reporter must not break the flush */ } }
  const swallow = (p: Promise<unknown>) => p.catch((e) => safeReport({ signal: 'logs', table: '', rows: 0, message: `flush: ${(e as Error)?.message ?? e}` }));

  function enqueue(ctx: WaitUntil, signal: Signal, rows: readonly Row[]): number {
    if (!rows.length) return 0;
    const room = Math.max(0, maxBuffered - buffers[signal].length), take = rows.slice(0, room);
    if (take.length < rows.length) {
      safeReport({ signal, table: tableName(tables[signal]), rows: rows.length - take.length, message: `buffer full (${maxBuffered} rows)` });
    }
    buffers[signal].push(...take);
    if (flushMs === 0 || buffers[signal].length >= maxRows) { ctx.waitUntil(swallow(flush())); return take.length; }
    if (!timer) {
      timer = new Promise<void>((r) => setTimeout(r, flushMs)).then(() => { timer = null; return flush(); });
      ctx.waitUntil(swallow(timer));
    }
    return take.length;
  }

  async function ingest(ctx: WaitUntil, signal: Signal, body: unknown): Promise<IngestSummary> {
    const r = await otlpToRows(plans[signal], body);
    const accepted = enqueue(ctx, signal, r.rows), dropped = r.rows.length - accepted;
    return { accepted, rejected: r.failed + dropped, errors: dropped ? [...r.errors, `${dropped} rows dropped: buffer full`] : r.errors };
  }

  async function handleOtlpRequest(request: Request, ctx: WaitUntil, ro: OtlpRequestOptions = {}): Promise<Response> {
    const signal = PATHS[new URL(request.url).pathname];
    if (!signal) return status(404, 'not found');
    if (request.method !== 'POST') return status(405, 'method not allowed', { allow: 'POST' });
    const type = (request.headers.get('content-type') ?? '').split(';')[0]!.trim().toLowerCase();
    if (type !== JSON_TYPE && type !== PROTOBUF_TYPE) return status(415, `content type must be ${JSON_TYPE} or ${PROTOBUF_TYPE}`);
    const proto = type === PROTOBUF_TYPE, fail = (code: number, message: string) => status(code, message, {}, proto);
    const maxBytes = ro.maxBodyBytes ?? 4 * 1024 * 1024;
    const bytes = await readBody(request, maxBytes);
    if (typeof bytes === 'number') return fail(bytes, bytes === 413 ? 'request body too large' : bytes === 415 ? 'unsupported content encoding' : 'bad request body');
    let r: IngestSummary;
    try {
      let body: unknown;
      if (proto) body = decodeOtlpProtobuf(signal, bytes, { maxBytes, maxDepth: ro.maxProtobufDepth });
      else {
        try { body = JSON.parse(new TextDecoder().decode(bytes)); } catch { return fail(400, 'invalid JSON'); }
        if (!body || typeof body !== 'object' || Array.isArray(body)) return fail(400, 'invalid OTLP request');
      }
      r = await ingest(ctx, signal, body);
    } catch (e) {
      if (e instanceof OtlpDecodeError) return fail(400, e.message);
      throw e;
    }
    const rejected = r.rejected ? { rejected: r.rejected, errorMessage: r.errors.join('; ') } : null;
    if (proto) return new Response(encodeExportResponse(rejected), { status: 200, headers: { 'content-type': PROTOBUF_TYPE } });
    const out = rejected ? { partialSuccess: { [REJECTED[signal]]: String(rejected.rejected), errorMessage: rejected.errorMessage } } : {};
    return Response.json(out, { status: 200 });
  }

  return {
    tables,
    ingest,
    enqueue,
    async tail(ctx, events, to) {
      const body = tailToOtlpLogs(events, { ...o.tail, ...to });
      return body ? ingest(ctx, 'logs', body) : { accepted: 0, rejected: 0, errors: [] };
    },
    handleOtlpRequest,
    flush,
    pending: () => ({ logs: buffers.logs.length, traces: buffers.traces.length, metrics: buffers.metrics.length }),
  };
}

/** OTLP/HTTP error responses carry a google.rpc.Status, in protobuf for a protobuf request, else in JSON. */
function status(code: number, message: string, headers: Record<string, string> = {}, proto = false): Response {
  const grpc = code === 404 ? 5 : code === 413 ? 8 : 3; // NOT_FOUND, RESOURCE_EXHAUSTED, INVALID_ARGUMENT
  if (proto) return new Response(encodeRpcStatus(grpc, message), { status: code, headers: { ...headers, 'content-type': PROTOBUF_TYPE } });
  return Response.json({ code: grpc, message }, { status: code, headers });
}

/** The body bytes (decompressed if gzip/deflate), or an HTTP status: 400 corrupt, 413 too large, 415 unknown encoding. */
async function readBody(req: Request, max: number): Promise<Uint8Array | number> {
  const enc = (req.headers.get('content-encoding') ?? 'identity').trim().toLowerCase();
  if (enc !== 'identity' && enc !== 'gzip' && enc !== 'deflate') return 415;
  const len = Number(req.headers.get('content-length') ?? 0);
  if (enc === 'identity' && len > max) return 413;
  if (!req.body) return new Uint8Array(0);
  let stream: ReadableStream<Uint8Array> = req.body;
  if (enc !== 'identity') stream = stream.pipeThrough(new DecompressionStream(enc as 'gzip' | 'deflate') as unknown as ReadableWritablePair<Uint8Array, Uint8Array>);
  const reader = stream.getReader(), chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > max) { await reader.cancel().catch(() => {}); return 413; }
      chunks.push(value);
    }
  } catch {
    return 400; // corrupt compressed data
  }
  const all = new Uint8Array(size);
  let off = 0;
  for (const c of chunks) { all.set(c, off); off += c.byteLength; }
  return all;
}
