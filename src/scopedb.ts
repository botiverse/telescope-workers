// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
//
// The ScopeDB append, as TeleScope's exporter sends it (goscopedb Table.AppendNDJSON):
//   POST <endpoint>/v1/catalog/databases/<database>/schemas/<schema>/tables/<table>/ingest
//   Authorization: Bearer <apiKey>
//   Content-Type: application/x-ndjson
//   Content-Encoding: zstd (TeleScope's default), gzip, or none. Workers' CompressionStream has no zstd (it supports
//   gzip, deflate and deflate-raw), so zstd needs a `compress` function from the caller (node:zlib's zstdCompressSync
//   under nodejs_compat, or a wasm encoder); the library uses a native CompressionStream('zstd') if a runtime has one.
//   Body: one Go-JSON row per line, each line ending in "\n".
//   Success: 200 {"status":"committed","num_rows_inserted":<rows sent>}
// The endpoint is a base URL; its path is kept. Nothing here reads the environment: credentials are passed in.
import { goJSON } from './gojson.js';
import type { Row } from './mapping.js';

/** Rows per request (TeleScope's batch size). */
export const DEFAULT_MAX_ROWS = 1000;
/** Uncompressed bytes per request (TeleScope's delivery.max_bytes default, 4 MiB). */
export const DEFAULT_MAX_BYTES = 4 * 1024 * 1024;

export interface TableRef {
  database: string;
  schema: string;
  table: string;
}

const PART = /^[A-Za-z_][A-Za-z0-9_]*$/;
/**
 * A TeleScope table route (`table`, `schema.table` or `database.schema.table`) -> a full TableRef, the missing parts
 * taken from `defaults`. Throws when a part is not an unquoted ScopeDB identifier or cannot be resolved.
 */
export function parseTableRef(route: string, defaults: { database?: string; schema?: string } = {}): TableRef {
  const parts = String(route).trim().split('.');
  if (parts.length > 3 || parts.some((p) => !PART.test(p))) throw new Error(`table route ${JSON.stringify(route)} must be table, schema.table, or database.schema.table`);
  const [table, schema = defaults.schema, database = defaults.database] = [...parts].reverse() as [string, string?, string?];
  for (const [what, v] of [['database', database], ['schema', schema]] as const) {
    if (!v || !PART.test(v)) throw new Error(`table route ${JSON.stringify(route)}: ${what} ${v ? `${JSON.stringify(v)} is not a valid identifier` : 'is not set'}`);
  }
  return { database: database!, schema: schema!, table };
}

export function ingestUrl(endpoint: string, ref: TableRef): string {
  const u = new URL(endpoint);
  const e = encodeURIComponent;
  u.pathname = `${u.pathname.replace(/\/+$/, '')}/v1/catalog/databases/${e(ref.database)}/schemas/${e(ref.schema)}/tables/${e(ref.table)}/ingest`;
  return u.toString();
}

export interface BatchLimits {
  /** Rows per request, default 1000. */
  maxRows?: number;
  /** Uncompressed NDJSON bytes per request, default 4 MiB. */
  maxBytes?: number;
}
export interface NdjsonBatch {
  body: string;
  rows: number;
}

/** Rows -> NDJSON bodies within the limits. A single row larger than maxBytes is dropped and counted. */
export function ndjsonBatches(rows: readonly Row[], limits: BatchLimits = {}): { batches: NdjsonBatch[]; oversized: number } {
  const maxRows = limits.maxRows ?? DEFAULT_MAX_ROWS, maxBytes = limits.maxBytes ?? DEFAULT_MAX_BYTES;
  const batches: NdjsonBatch[] = [], enc = new TextEncoder();
  let cur: string[] = [], size = 0, oversized = 0;
  for (const r of rows) {
    const line = `${goJSON(r)}\n`, n = enc.encode(line).length;
    if (n > maxBytes) { oversized++; continue; }
    if (cur.length && (cur.length >= maxRows || size + n > maxBytes)) { batches.push({ body: cur.join(''), rows: cur.length }); cur = []; size = 0; }
    cur.push(line); size += n;
  }
  if (cur.length) batches.push({ body: cur.join(''), rows: cur.length });
  return { batches, oversized };
}

export interface ScopeDBOptions extends BatchLimits {
  /** ScopeDB base URL, e.g. https://<workspace>.scopedb.cloud (a path prefix is kept). */
  endpoint: string;
  /** Sent as `Authorization: Bearer <apiKey>`. */
  apiKey: string;
  /**
   * Request body encoding (the Content-Encoding header). Default: "zstd" when `compress` is given or the runtime's
   * CompressionStream supports zstd, else "gzip".
   */
  encoding?: ContentEncoding;
  /**
   * A zstd encoder, used for encoding "zstd" (for example `(b) => zstdCompressSync(b)` from node:zlib with
   * nodejs_compat). Without it, "zstd" needs a native CompressionStream('zstd').
   */
  compress?: Compressor;
  /** Per-request timeout in ms, default 20000 (TeleScope's delivery.timeout). */
  timeoutMs?: number;
  /** fetch to use, default the global one. */
  fetch?: typeof fetch;
}

export type ContentEncoding = 'zstd' | 'gzip' | 'identity';
/** Compresses a whole body; may be sync or async. */
export type Compressor = (data: Uint8Array) => Uint8Array | ArrayBuffer | Promise<Uint8Array | ArrayBuffer>;
const ENCODINGS: readonly ContentEncoding[] = ['zstd', 'gzip', 'identity'];
// The type libraries list only the formats they know of; the format is checked at run time.
const newCompressionStream = (format: string) =>
  new (CompressionStream as unknown as new (format: string) => ReadableWritablePair<Uint8Array, Uint8Array>)(format);

/** Whether this runtime's CompressionStream accepts "zstd". (workerd and Node.js do not, as of late 2026.) */
export function nativeZstdAvailable(): boolean {
  try {
    newCompressionStream('zstd');
    return true;
  } catch {
    return false;
  }
}

/**
 * The encoding an append will use for these options. Throws when `encoding` is unknown, or is "zstd" with neither a
 * `compress` function nor a native zstd CompressionStream.
 */
export function resolveEncoding(opts: Pick<ScopeDBOptions, 'encoding' | 'compress'>): ContentEncoding {
  const e = opts.encoding ?? (opts.compress || nativeZstdAvailable() ? 'zstd' : 'gzip');
  if (!ENCODINGS.includes(e)) throw new Error(`encoding must be one of ${ENCODINGS.join(', ')}, not ${JSON.stringify(e)}`);
  if (e === 'zstd' && !opts.compress && !nativeZstdAvailable()) {
    throw new Error('encoding "zstd" needs a `compress` function: this runtime\'s CompressionStream has no zstd');
  }
  return e;
}

async function compressBody(text: string, encoding: 'zstd' | 'gzip', compress?: Compressor): Promise<Uint8Array | ArrayBuffer> {
  if (encoding === 'zstd' && compress) return compress(new TextEncoder().encode(text));
  const stream = new Blob([text]).stream().pipeThrough(newCompressionStream(encoding));
  return new Response(stream).arrayBuffer();
}

/**
 * One append of an NDJSON body holding `rows` rows. Never throws: resolves to null on success, else a short reason
 * (the API key is never part of it). No retry.
 */
export async function appendNdjson(opts: ScopeDBOptions, ref: TableRef, body: string, rows: number): Promise<string | null> {
  if (!opts.endpoint || !opts.apiKey) return 'endpoint or apiKey not set';
  try {
    const encoding = resolveEncoding(opts);
    const r = await (opts.fetch ?? fetch)(ingestUrl(opts.endpoint, ref), {
      method: 'POST',
      headers: {
        authorization: `Bearer ${opts.apiKey}`,
        'content-type': 'application/x-ndjson',
        ...(encoding === 'identity' ? {} : { 'content-encoding': encoding }),
      },
      body: encoding === 'identity' ? body : await compressBody(body, encoding, opts.compress),
      signal: AbortSignal.timeout(opts.timeoutMs ?? 20_000),
    });
    const text = await r.text();
    if (r.status !== 200) return `HTTP ${r.status}: ${text.slice(0, 300)}`;
    let j: { status?: unknown; num_rows_inserted?: unknown } | null = null;
    try { j = JSON.parse(text); } catch { /* reported below */ }
    if (!j || (j.status !== undefined && j.status !== 'committed')) return `unconfirmed append: ${text.slice(0, 300)}`;
    if (j.num_rows_inserted !== rows) return `appended ${String(j.num_rows_inserted)} of ${rows} rows`;
    return null;
  } catch (e) {
    return `${(e as Error)?.name ?? 'Error'}: ${(e as Error)?.message ?? String(e)}`;
  }
}

export interface IngestResult {
  table: TableRef;
  /** Rows ScopeDB confirmed. */
  written: number;
  /** Rows in failed requests, plus rows larger than maxBytes. */
  failed: number;
  /** One reason per failed request (no secrets). */
  errors: string[];
}

/** Rows -> one or more appends to `ref` (sequential, no retry). Never throws. */
export async function ingestRows(opts: ScopeDBOptions, ref: TableRef, rows: readonly Row[]): Promise<IngestResult> {
  const { batches, oversized } = ndjsonBatches(rows, opts);
  const out: IngestResult = { table: ref, written: 0, failed: oversized, errors: oversized ? [`${oversized} rows over ${opts.maxBytes ?? DEFAULT_MAX_BYTES} bytes dropped`] : [] };
  for (const b of batches) {
    const err = await appendNdjson(opts, ref, b.body, b.rows);
    if (err) { out.failed += b.rows; out.errors.push(err); } else out.written += b.rows;
  }
  return out;
}
