// The ScopeDB append on the wire.
import { describe, expect, it } from 'vitest';
import { zstdCompressSync } from 'node:zlib';
import { afterEach, vi } from 'vitest';
import { ingestRows, ingestUrl, nativeZstdAvailable, ndjsonBatches, parseTableRef, resolveEncoding } from '../src/scopedb';
import { goJSON } from '../src/gojson';
import { fakeScopeDB } from './helpers';

const REF = { database: 'tel', schema: 'otel', table: 'logs' };
afterEach(() => { vi.unstubAllGlobals(); });
const rows = (n: number) => Array.from({ length: n }, (_, i) => ({ i: BigInt(i), msg: `m<${i}>` }));

describe('table routes and URLs', () => {
  it('parses table, schema.table, database.schema.table', () => {
    expect(parseTableRef('logs', { database: 'd', schema: 's' })).toEqual({ database: 'd', schema: 's', table: 'logs' });
    expect(parseTableRef('x.logs', { database: 'd', schema: 's' })).toEqual({ database: 'd', schema: 'x', table: 'logs' });
    expect(parseTableRef('a.b.c')).toEqual({ database: 'a', schema: 'b', table: 'c' });
    expect(() => parseTableRef('logs')).toThrow(/database is not set/);
    expect(() => parseTableRef('a.b.c.d')).toThrow();
    expect(() => parseTableRef('a-b', { database: 'd', schema: 's' })).toThrow();
  });
  it('keeps the base path', () => {
    expect(ingestUrl('https://h/a/b/', REF)).toBe('https://h/a/b/v1/catalog/databases/tel/schemas/otel/tables/logs/ingest');
  });
});

describe('append', () => {
  it('NDJSON of Go JSON, gzip, bearer key', async () => {
    const db = fakeScopeDB();
    const r = await ingestRows({ endpoint: 'https://scopedb.test', apiKey: 'k-test', fetch: db.fetch }, REF, rows(2));
    expect(r).toMatchObject({ written: 2, failed: 0, errors: [] });
    expect(db.calls[0]!.headers.get('authorization')).toBe('Bearer k-test');
    expect(db.calls[0]!.headers.get('content-type')).toBe('application/x-ndjson');
    expect(db.calls[0]!.headers.get('content-encoding')).toBe('gzip');
    expect(db.calls[0]!.raw).toBe(`${goJSON(rows(2)[0]!)}\n${goJSON(rows(2)[1]!)}\n`);
    expect(db.calls[0]!.raw).toContain('m\\u003c0\\u003e');
  });
  it('zstd with a compress function: Content-Encoding zstd, the body decodes back to the NDJSON', async () => {
    const db = fakeScopeDB();
    let input: Uint8Array | undefined;
    const compress = vi.fn((b: Uint8Array) => { input = b; return zstdCompressSync(b); });
    const r = await ingestRows({ endpoint: 'https://scopedb.test', apiKey: 'k', compress, fetch: db.fetch }, REF, rows(3));
    expect(r).toMatchObject({ written: 3, failed: 0 });
    expect(db.calls[0]!.headers.get('content-encoding')).toBe('zstd');
    expect(new TextDecoder().decode(input)).toBe(rows(3).map((x) => `${goJSON(x)}\n`).join(''));
    expect(db.calls[0]!.raw).toBe(new TextDecoder().decode(input));
    // an async encoder (a wasm one, say) works the same
    const db2 = fakeScopeDB();
    await ingestRows({ endpoint: 'https://scopedb.test', apiKey: 'k', encoding: 'zstd', compress: async (b) => new Uint8Array(zstdCompressSync(b)).buffer, fetch: db2.fetch }, REF, rows(1));
    expect(db2.calls[0]!.raw).toBe(`${goJSON(rows(1)[0]!)}\n`);
  });
  it('the default encoding: zstd when native or given an encoder, else gzip', () => {
    expect(nativeZstdAvailable()).toBe(false); // Node.js's CompressionStream has no zstd (nor has workerd's)
    expect(resolveEncoding({})).toBe('gzip');
    expect(resolveEncoding({ compress: (b) => b })).toBe('zstd');
    expect(resolveEncoding({ compress: (b) => b, encoding: 'gzip' })).toBe('gzip');
    expect(() => resolveEncoding({ encoding: 'zstd' })).toThrow(/compress/);
  });
  it('a native CompressionStream("zstd") is used when the runtime has one', async () => {
    const Native = CompressionStream;
    class WithZstd {
      readable!: ReadableStream<Uint8Array>; writable!: WritableStream<Uint8Array>;
      constructor(format: string) {
        if (format !== 'zstd') return new Native(format as 'gzip') as never;
        const chunks: Uint8Array[] = [];
        const t = new TransformStream<Uint8Array, Uint8Array>({ transform: (c) => { chunks.push(c); }, flush: (ctl) => ctl.enqueue(zstdCompressSync(Buffer.concat(chunks))) });
        this.readable = t.readable; this.writable = t.writable;
      }
    }
    vi.stubGlobal('CompressionStream', WithZstd);
    expect(nativeZstdAvailable()).toBe(true);
    const db = fakeScopeDB();
    await ingestRows({ endpoint: 'https://scopedb.test', apiKey: 'k', fetch: db.fetch }, REF, rows(2));
    expect(db.calls[0]!.headers.get('content-encoding')).toBe('zstd');
    expect(db.calls[0]!.rows).toHaveLength(2);
  });
  it('zstd unavailable: a failed append with a reason, not a throw', async () => {
    const db = fakeScopeDB();
    const r = await ingestRows({ endpoint: 'https://scopedb.test', apiKey: 'k', encoding: 'zstd', fetch: db.fetch }, REF, rows(1));
    expect(r).toMatchObject({ written: 0, failed: 1 });
    expect(r.errors[0]).toMatch(/needs a `compress` function/);
    expect(db.calls).toHaveLength(0);
  });
  it('gzip round trip', async () => {
    const db = fakeScopeDB();
    await ingestRows({ endpoint: 'https://scopedb.test', apiKey: 'k', encoding: 'gzip', fetch: db.fetch }, REF, rows(2));
    expect(db.calls[0]!.headers.get('content-encoding')).toBe('gzip');
    expect(db.calls[0]!.raw).toBe(rows(2).map((x) => `${goJSON(x)}\n`).join(''));
  });
  it('identity encoding', async () => {
    const db = fakeScopeDB();
    await ingestRows({ endpoint: 'https://scopedb.test', apiKey: 'k', encoding: 'identity', fetch: db.fetch }, REF, rows(1));
    expect(db.calls[0]!.headers.get('content-encoding')).toBeNull();
  });
  it('batches by rows and bytes; drops a row over maxBytes', async () => {
    expect(ndjsonBatches(rows(2500)).batches.map((b) => b.rows)).toEqual([1000, 1000, 500]);
    const big = [{ s: 'x'.repeat(100) }, { s: 'y' }, { s: 'z' }];
    const { batches, oversized } = ndjsonBatches(big, { maxBytes: 15 });
    expect([batches.map((b) => b.rows), oversized]).toEqual([[1, 1], 1]);
  });
  it('failures: reported per request, no retry, no secret in the reason', async () => {
    const db = fakeScopeDB(() => 429);
    const r = await ingestRows({ endpoint: 'https://scopedb.test', apiKey: 'k-secret', fetch: db.fetch }, REF, rows(1500));
    expect(db.calls).toHaveLength(2);
    expect(r).toMatchObject({ written: 0, failed: 1500 });
    expect(r.errors[0]).toBe('HTTP 429: quota exceeded');
    expect(r.errors.join()).not.toContain('k-secret');
  });
  it('missing credentials are a failure, not a throw', async () => {
    const r = await ingestRows({ endpoint: '', apiKey: '' }, REF, rows(1));
    expect(r).toMatchObject({ written: 0, failed: 1 });
  });
});
