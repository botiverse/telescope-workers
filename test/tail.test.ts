// The tail consumer adapter.
import { describe, expect, it } from 'vitest';
import { tailToOtlpLogs, parseTraceparent } from '../src/tail';
import { compileMapping, otlpToRows } from '../src/mapping';
import { DEFAULT_MAPPINGS } from '../src/defaults';
import { goJSON } from '../src/gojson';

const T = 1764835200123, TRACE = '0af7651916cd43dd8448eb211c80319c', SPAN = 'b7ad6b7169203331';
const item = (extra: Record<string, unknown> = {}) => ({
  scriptName: 'api-worker', scriptVersion: { id: 'ver-1' }, outcome: 'ok', eventTimestamp: T, executionModel: 'stateless',
  event: { request: { url: 'https://api.example/users/42?token=secret#x', method: 'get', headers: { traceparent: `00-${TRACE}-${SPAN}-01` } }, response: { status: 200 } },
  logs: [], exceptions: [], ...extra,
});
const rowsOf = async (body: unknown) => (await otlpToRows(compileMapping('logs', DEFAULT_MAPPINGS.logs), body)).rows.map((r) => JSON.parse(goJSON(r)));

describe('tailToOtlpLogs', () => {
  it('console lines: severity, message, semantic attributes, trace ids; the query string dropped', async () => {
    const body = tailToOtlpLogs([item({ logs: [
      { timestamp: T, level: 'debug', message: ['a'] }, { timestamp: T, level: 'log', message: ['hello', { n: 1 }] },
      { timestamp: T, level: 'warn', message: ['w'] }, { timestamp: T, level: 'error', message: ['e'] },
    ] })], { environment: 'production', now: T + 5 });
    const rows = await rowsOf(body);
    expect(rows.map((r) => [r.status, r.severity_number, r.message])).toEqual([['DEBUG', 5, 'a'], ['INFO', 9, 'hello {"n":1}'], ['WARN', 13, 'w'], ['ERROR', 17, 'e']]);
    expect(rows[1]).toMatchObject({ service: 'api-worker', version: 'ver-1', env: 'production', trace_id: TRACE, span_id: SPAN, source: 'telescope-workers/tail',
      record_timestamp: '2025-12-04T08:00:00.123Z', observed_timestamp: '2025-12-04T08:00:00.128Z' });
    expect(rows[1].record.attributes).toEqual({
      'cloudflare.tail.kind': 'log', 'cloudflare.console.level': 'log', 'http.request.method': 'GET', 'url.scheme': 'https', 'server.address': 'api.example',
      'url.path': '/users/42', 'http.response.status_code': 200, 'cloudflare.event.type': 'fetch', 'cloudflare.outcome': 'ok', 'cloudflare.execution_model': 'stateless',
    });
    expect(rows[1].record.resource).toEqual({ 'service.name': 'api-worker', 'service.version': 'ver-1', 'cloud.provider': 'cloudflare', 'faas.name': 'api-worker',
      'faas.version': 'ver-1', 'deployment.environment.name': 'production' });
    expect(JSON.stringify(body)).not.toContain('secret');
  });

  it('includeQueryString keeps url.query', () => {
    const body = tailToOtlpLogs([item({ logs: [{ timestamp: T, level: 'info', message: ['x'] }] })], { includeQueryString: true });
    expect(JSON.stringify(body)).toContain('{"key":"url.query","value":{"stringValue":"token=secret"}}');
  });

  it('exceptions and non-ok outcomes', async () => {
    const rows = await rowsOf(tailToOtlpLogs([
      item({ outcome: 'exception', exceptions: [{ timestamp: T, name: 'TypeError', message: 'x is undefined', stack: 'TypeError: x\n    at f (index.js:1:2)' }] }),
      item({ outcome: 'exceededCpu' }),
      item({ outcome: 'canceled' }),
      item({ scriptName: 'quiet' }),
    ], { serviceName: { 'api-worker': 'api' } }));
    expect(rows.map((r) => [r.service, r.status, r.severity_number, r.message, r.exception_type ?? null, r.exception_message ?? null])).toEqual([
      ['api', 'ERROR', 17, 'TypeError: x is undefined', 'TypeError', 'x is undefined'],
      ['api', 'ERROR', 17, 'exceededCpu: GET /users/42', null, null],
      ['api', 'WARN', 13, 'canceled: GET /users/42', null, null],
    ]);
    expect(rows[0].record.event_name).toBe('exception');
    expect(rows[0].record.attributes['exception.stacktrace']).toContain('at f (index.js:1:2)');
    expect(rows[0].env).toBe('default'); // no environment given
  });

  it('other event types', () => {
    const attrs = (event: unknown) => (tailToOtlpLogs([item({ event, outcome: 'exceededMemory' })])!.resourceLogs[0]!.scopeLogs[0]!.logRecords[0] as { body: { stringValue: string } }).body.stringValue;
    expect(attrs({ cron: '*/5 * * * *', scheduledTime: 1 })).toBe('exceededMemory: scheduled */5 * * * *');
    expect(attrs({ queue: 'jobs', batchSize: 3 })).toBe('exceededMemory: queue jobs');
    expect(attrs({ rpcMethod: 'doThing' })).toBe('exceededMemory: rpc doThing');
    expect(attrs({ scheduledTime: 1 })).toBe('exceededMemory: alarm');
    expect(attrs({ mailFrom: 'a@b', rcptTo: 'c@d' })).toBe('exceededMemory: email');
    expect(attrs(null)).toBe('exceededMemory: other');
  });

  it('minLevel, limits and the cut', () => {
    const logs = [{ timestamp: T, level: 'debug', message: ['d'] }, { timestamp: T, level: 'warn', message: ['é'.repeat(3000)] }];
    const b = tailToOtlpLogs([item({ logs })], { minLevel: 'warn', maxMessageBytes: 4096 })!;
    const recs = b.resourceLogs[0]!.scopeLogs[0]!.logRecords as { body: { stringValue: string }; attributes: { key: string }[] }[];
    expect(recs).toHaveLength(1);
    expect(recs[0]!.body.stringValue).toBe('é'.repeat(2048));
    expect(recs[0]!.attributes.map((a) => a.key)).toContain('log.truncated');
    expect(tailToOtlpLogs([item({ logs })], { minLevel: 'off' })).toBeNull();
    expect(tailToOtlpLogs([item()])).toBeNull(); // ok, nothing logged
  });

  it('transform: redact and drop', async () => {
    const body = tailToOtlpLogs([item({ logs: [{ timestamp: T, level: 'info', message: ['user alice@example.com signed in'] }, { timestamp: T, level: 'info', message: ['healthcheck'] }] })], {
      transform: (r, c) => {
        expect(c.scriptName).toBe('api-worker');
        if (r.message === 'healthcheck') return null;
        const { 'server.address': _drop, ...attributes } = r.attributes;
        return { ...r, message: r.message.replace(/\S+@\S+/g, '[email]'), attributes };
      },
    });
    const rows = await rowsOf(body);
    expect(rows.map((r) => r.message)).toEqual(['user [email] signed in']);
    expect(rows[0].record.attributes['server.address']).toBeUndefined();
  });

  it('traceparent', () => {
    expect(parseTraceparent(`00-${TRACE}-${SPAN}-01`)).toEqual({ traceId: TRACE, spanId: SPAN });
    expect(parseTraceparent(`00-${'0'.repeat(32)}-${SPAN}-01`)).toEqual({});
    expect(parseTraceparent('garbage')).toEqual({});
  });
});
