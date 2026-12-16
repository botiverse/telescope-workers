// The ScopeDB append on the wire.
import { describe, expect, it } from 'vitest';
import { ingestRows, ingestUrl, ndjsonBatches, parseTableRef } from '../src/scopedb';
import { goJSON } from '../src/gojson';
import { fakeScopeDB } from './helpers';

const REF = { database: 'tel', schema: 'otel', table: 'logs' };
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
