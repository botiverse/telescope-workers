// createSink: buffering, flushing, the OTLP/HTTP receiver and the tail path.
import { describe, expect, it, vi } from 'vitest';
import { gzipSync, zstdCompressSync } from 'node:zlib';
import { createSink, type SinkOptions } from '../src/sink';
import { MappingConfigError } from '../src/mapping';
import { fakeCtx, fakeScopeDB } from './helpers';

const LOGS = { resourceLogs: [{ resource: { attributes: [{ key: 'service.name', value: { stringValue: 'api' } }] },
  scopeLogs: [{ logRecords: [{ timeUnixNano: '1764835200000000000', body: { stringValue: 'hello' } }] }] }] };
const SPANS = { resourceSpans: [{ scopeSpans: [{ spans: [{ traceId: '0af7651916cd43dd8448eb211c80319c', spanId: 'b7ad6b7169203331', name: 'GET /', startTimeUnixNano: '1', endTimeUnixNano: '3',
  attributes: [{ key: 'http.response.status_code', value: { stringValue: 'not-a-number' } }] }, { name: 'ok', startTimeUnixNano: '1', endTimeUnixNano: '2' }] }] }] };

function setup(extra: Partial<SinkOptions> = {}, status = () => 200) {
  const db = fakeScopeDB(status);
  const onError = vi.fn();
  const sink = createSink({ endpoint: 'https://scopedb.test/base', apiKey: 'k-test', database: 'tel', flushMs: 0, fetch: db.fetch, onError, ...extra });
  return { db, sink, onError };
}
const post = (path: string, body: string | Uint8Array, headers: Record<string, string> = { 'content-type': 'application/json' }) =>
  new Request(`https://collector${path}`, { method: 'POST', headers, body });

describe('createSink', () => {
  it('tables from database / schema / tables', () => {
    const { sink } = setup({ schema: 'telemetry', tables: { traces: 'spans', metrics: 'other.points' } });
    expect(sink.tables).toEqual({
      logs: { database: 'tel', schema: 'telemetry', table: 'logs' }, traces: { database: 'tel', schema: 'telemetry', table: 'spans' },
      metrics: { database: 'tel', schema: 'other', table: 'points' },
    });
  });

  it('an unknown encoding, or zstd without an encoder, fails at creation', () => {
    expect(() => setup({ encoding: 'br' as never })).toThrow(/encoding must be one of zstd, gzip, identity/);
    expect(() => setup({ encoding: 'zstd' })).toThrow(/needs a `compress` function/);
  });

  it('zstd through a compress function', async () => {
    const { sink, db } = setup({ compress: (b) => zstdCompressSync(b) });
    const { ctx, done } = fakeCtx();
    await sink.ingest(ctx, 'logs', LOGS);
    await done();
    expect(db.calls[0]!.headers.get('content-encoding')).toBe('zstd');
    expect(db.calls[0]!.rows[0]).toMatchObject({ message: 'hello' });
  });

  it('an invalid mapping fails at creation', () => {
    expect(() => setup({ mappings: { logs: { x: 'span.name' } } })).toThrow(MappingConfigError);
  });

  it('ingest -> one append to <database>.otel.logs with the default mapping', async () => {
    const { sink, db } = setup();
    const { ctx, done } = fakeCtx();
    expect(await sink.ingest(ctx, 'logs', LOGS)).toEqual({ accepted: 1, rejected: 0, errors: [] });
    await done();
    expect(db.calls).toHaveLength(1);
    expect(db.calls[0]!.url).toBe('https://scopedb.test/base/v1/catalog/databases/tel/schemas/otel/tables/logs/ingest');
    expect(db.calls[0]!.rows[0]).toMatchObject({ service: 'api', message: 'hello', env: 'default', schema_version: 'v1', record_timestamp: '2025-12-04T08:00:00Z' });
  });

  it('a custom mapping', async () => {
    const { sink, db } = setup({ mappings: { logs: { ts: 'log.timestamp', msg: 'log.message' } } });
    const { ctx, done } = fakeCtx();
    await sink.ingest(ctx, 'logs', LOGS);
    await done();
    expect(db.calls[0]!.rows[0]).toEqual({ ts: '2025-12-04T08:00:00Z', msg: 'hello' });
  });

  it('buffers for flushMs and sends one append per table', async () => {
    vi.useFakeTimers();
    try {
      const { sink, db } = setup({ flushMs: 1000 });
      const a = fakeCtx(), b = fakeCtx();
      await sink.ingest(a.ctx, 'logs', LOGS);
      await sink.ingest(b.ctx, 'logs', LOGS);
      expect(sink.pending().logs).toBe(2);
      expect(db.calls).toHaveLength(0);
      await vi.advanceTimersByTimeAsync(1000);
      await a.done();
      expect(db.calls).toHaveLength(1);
      expect(db.calls[0]!.rows).toHaveLength(2);
      expect(sink.pending().logs).toBe(0);
    } finally { vi.useRealTimers(); }
  });

  it('a full buffer drops new rows and reports them', async () => {
    const { sink, onError } = setup({ flushMs: 30_000, maxBufferedRows: 1 });
    const { ctx } = fakeCtx();
    await sink.ingest(ctx, 'logs', LOGS);
    expect(await sink.ingest(ctx, 'logs', LOGS)).toMatchObject({ accepted: 0, rejected: 1 });
    expect(onError).toHaveBeenCalledWith(expect.objectContaining({ rows: 1, message: 'buffer full (1 rows)' }));
  });

  it('a failed append goes to onError without the key', async () => {
    const { sink, onError } = setup({}, () => 500);
    const { ctx, done } = fakeCtx();
    await sink.ingest(ctx, 'logs', LOGS);
    await done();
    expect(onError).toHaveBeenCalledTimes(1);
    expect(onError.mock.calls[0]![0]).toMatchObject({ signal: 'logs', table: 'tel.otel.logs', rows: 1 });
    expect(JSON.stringify(onError.mock.calls)).not.toContain('k-test');
  });

  it('tail events -> log rows', async () => {
    const { sink, db } = setup({ tail: { environment: 'prod' } });
    const { ctx, done } = fakeCtx();
    const r = await sink.tail(ctx, [{ scriptName: 'w', outcome: 'exceededCpu', eventTimestamp: 1764835200000, event: { request: { url: 'https://x/a?b=c', method: 'POST' } }, logs: [], exceptions: [] }]);
    expect(r.accepted).toBe(1);
    await done();
    expect(db.calls[0]!.rows[0]).toMatchObject({ service: 'w', env: 'prod', status: 'ERROR', message: 'exceededCpu: POST /a' });
  });
});

describe('handleOtlpRequest', () => {
  it('routes /v1/logs, /v1/traces, /v1/metrics; partial success for mapping failures', async () => {
    const { sink, db } = setup();
    const { ctx, done } = fakeCtx();
    const ok = await sink.handleOtlpRequest(post('/v1/logs', JSON.stringify(LOGS)), ctx);
    expect([ok.status, await ok.json()]).toEqual([200, {}]);
    const partial = await sink.handleOtlpRequest(post('/v1/traces', JSON.stringify(SPANS)), ctx);
    expect(partial.status).toBe(200);
    expect(await partial.json()).toMatchObject({ partialSuccess: { rejectedSpans: '1' } });
    const m = await sink.handleOtlpRequest(post('/v1/metrics', JSON.stringify({ resourceMetrics: [] })), ctx);
    expect(m.status).toBe(200);
    await done();
    expect(db.calls.map((c) => [c.url.split('/tables/')[1], c.rows.length])).toEqual([['logs/ingest', 1], ['traces/ingest', 1]]);
  });

  it('gzip request bodies', async () => {
    const { sink } = setup();
    const r = await sink.handleOtlpRequest(post('/v1/logs', gzipSync(JSON.stringify(LOGS)), { 'content-type': 'application/json', 'content-encoding': 'gzip' }), fakeCtx().ctx);
    expect(r.status).toBe(200);
  });

  it('errors', async () => {
    const { sink } = setup();
    const { ctx } = fakeCtx();
    const st = async (req: Request, o?: { maxBodyBytes?: number }) => (await sink.handleOtlpRequest(req, ctx, o)).status;
    expect(await st(post('/v1/other', '{}'))).toBe(404);
    expect(await st(new Request('https://collector/v1/logs'))).toBe(405);
    expect(await st(post('/v1/logs', '', { 'content-type': 'text/plain' }))).toBe(415);
    expect(await st(post('/v1/logs', '{}', { 'content-type': 'application/json', 'content-encoding': 'zstd' }))).toBe(415);
    expect(await st(post('/v1/logs', '{nope'))).toBe(400);
    expect(await st(post('/v1/logs', JSON.stringify({ resourceLogs: [{ scopeLogs: [{ logRecords: [{ traceId: 'zz' }] }] }] })))).toBe(400);
    expect(await st(post('/v1/logs', JSON.stringify(LOGS)), { maxBodyBytes: 10 })).toBe(413);
    expect(await st(post('/v1/logs', gzipSync('x'.repeat(10_000)), { 'content-type': 'application/json', 'content-encoding': 'gzip' }), { maxBodyBytes: 1000 })).toBe(413);
  });
});
