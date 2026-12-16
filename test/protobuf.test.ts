// OTLP/HTTP protobuf input: parity with the JSON path on TeleScope's golden inputs, and the wire-format edge cases.
//
// Protobuf test inputs are encoded with protobufjs (a devDependency) from the opentelemetry-proto v1.10.0 .proto
// files (test/fixtures/opentelemetry-proto, copied unchanged), so the encoder does not share the decoder's field table.
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { gzipSync } from 'node:zlib';
import protobuf from 'protobufjs';
import { decodeOtlpProtobuf, encodeExportResponse } from '../src/protobuf';
import { OtlpDecodeError, otlpToRecords, SIGNALS, type Signal } from '../src/otlp';
import { compileMapping, otlpToRows } from '../src/mapping';
import { DEFAULT_MAPPINGS } from '../src/defaults';
import { goJSON } from '../src/gojson';
import { createSink } from '../src/sink';
import { fakeCtx, fakeScopeDB } from './helpers';

const PROTO_ROOT = new URL('./fixtures/opentelemetry-proto/', import.meta.url).pathname;
const root = new protobuf.Root();
root.resolvePath = (_origin, target) => PROTO_ROOT + target;
root.loadSync(['logs_service', 'trace_service', 'metrics_service'].map((s) => `opentelemetry/proto/collector/${s.split('_')[0]}/v1/${s}.proto`), { keepCase: false });
const REQUEST: Record<Signal, protobuf.Type> = {
  logs: root.lookupType('opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest'),
  traces: root.lookupType('opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest'),
  metrics: root.lookupType('opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest'),
};

/** OTLP/HTTP JSON -> protobuf. OTLP JSON writes ids in hex (not proto3 JSON's base64): convert those first. */
function toProtobuf(signal: Signal, json: unknown): Uint8Array {
  const ids = new Set(['traceId', 'spanId', 'parentSpanId']);
  const fix = (v: unknown): unknown => {
    if (Array.isArray(v)) return v.map(fix);
    if (!v || typeof v !== 'object') return v;
    return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, ids.has(k) && typeof x === 'string' ? Buffer.from(x, 'hex') : fix(x)]));
  };
  const T = REQUEST[signal];
  return T.encode(T.fromObject(fix(json) as Record<string, unknown>)).finish();
}

const fx = (rel: string) => JSON.parse(readFileSync(new URL(`./fixtures/telescope/${rel}`, import.meta.url).pathname, 'utf8'));
const rowsOf = async (signal: Signal, body: unknown) => {
  const r = await otlpToRows(compileMapping(signal, DEFAULT_MAPPINGS[signal]), body);
  return { ...r, ndjson: r.rows.map((x) => goJSON(x)).join('\n') };
};

// Values the golden inputs do not reach: uint64 / int64 extremes, nested arrays and kvlists, bytes, -0, empty messages.
const EXTRA: Record<Signal, unknown> = {
  logs: { resourceLogs: [{ resource: { attributes: [{ key: 'k', value: { arrayValue: { values: [{ intValue: '-9223372036854775808' }, { bytesValue: '/+8=' }, { kvlistValue: { values: [{ key: 'x', value: { doubleValue: -0.5 } }, { key: 'e' }] } }, {}] } } }] },
    scopeLogs: [{ logRecords: [{ timeUnixNano: '18446744073709551615', observedTimeUnixNano: '9007199254740993', severityNumber: 24, flags: 4294967295, traceId: 'ffffffffffffffffffffffffffffffff', body: { stringValue: '﻿é<&>' } }, {}] }] }] },
  traces: { resourceSpans: [{ scopeSpans: [{ spans: [{ traceId: '0102030405060708090a0b0c0d0e0f10', spanId: 'a1a2a3a4a5a6a7a8', kind: 5, startTimeUnixNano: '1', endTimeUnixNano: '18446744073709551615',
    status: { code: 2, message: 'boom' }, links: [{ traceId: '0102030405060708090a0b0c0d0e0f10', spanId: '0000000000000001', flags: 256 }], events: [{ name: 'e' }] }] }] }] },
  metrics: { resourceMetrics: [{ scopeMetrics: [{ metrics: [
    { name: 's', sum: { aggregationTemporality: 1, isMonotonic: true, dataPoints: [{ asInt: '-9223372036854775807', exemplars: [{ asInt: '7', spanId: '0102030405060708' }] }] } },
    { name: 'eh', exponentialHistogram: { dataPoints: [{ scale: -10, zeroCount: '18446744073709551615', positive: { offset: -2147483648, bucketCounts: ['18446744073709551615', 0] }, negative: {} }] } },
    { name: 'h', histogram: { dataPoints: [{ count: '0', sum: 0, min: -0, bucketCounts: [], explicitBounds: [1e-300, 1.7976931348623157e308] }] } },
    { name: 'empty-gauge', gauge: {} },
  ] }] }] },
};

describe('protobuf -> rows, byte-identical to the JSON path', () => {
  for (const s of SIGNALS) {
    it(`${s}: TeleScope golden input (golden/v1/${s}.otlp.json)`, async () => {
      const json = fx(`v1/${s}.otlp.json`);
      const decoded = decodeOtlpProtobuf(s, toProtobuf(s, json));
      expect(goJSON(otlpToRecords(s, decoded))).toBe(goJSON(fx(`v1/${s}.records.json`)));
      const [a, b] = await Promise.all([rowsOf(s, json), rowsOf(s, decoded)]);
      expect(a.rows.length).toBeGreaterThan(0);
      expect(b.ndjson).toBe(a.ndjson);
      expect([b.failed, b.errors]).toEqual([a.failed, a.errors]);
    });
    it(`${s}: edge values`, async () => {
      const decoded = decodeOtlpProtobuf(s, toProtobuf(s, EXTRA[s]));
      const [a, b] = await Promise.all([rowsOf(s, EXTRA[s]), rowsOf(s, decoded)]);
      expect(a.rows.length).toBeGreaterThan(0);
      expect(b.ndjson).toBe(a.ndjson);
      expect(goJSON(otlpToRecords(s, decoded))).toBe(goJSON(otlpToRecords(s, EXTRA[s])));
    });
  }
});

// ---------- a minimal wire writer for hand-made inputs ----------
type B = number[];
const vint = (n: number | bigint): B => {
  let v = BigInt.asUintN(64, BigInt(n));
  const o: B = [];
  while (v >= 0x80n) { o.push(Number(v & 0x7fn) | 0x80); v >>= 7n; }
  return [...o, Number(v)];
};
const tag = (f: number, wt: number) => vint((f << 3) | wt);
const V = (f: number, n: number | bigint): B => [...tag(f, 0), ...vint(n)];
const L = (f: number, ...parts: (B | string)[]): B => {
  const body = parts.flatMap((p) => (typeof p === 'string' ? [...new TextEncoder().encode(p)] : p));
  return [...tag(f, 2), ...vint(body.length), ...body];
};
const F64 = (f: number, n: bigint): B => { const b = Buffer.alloc(8); b.writeBigUInt64LE(BigInt.asUintN(64, n)); return [...tag(f, 1), ...b]; };
const D = (f: number, x: number): B => { const b = Buffer.alloc(8); b.writeDoubleLE(x); return [...tag(f, 1), ...b]; };
const F32 = (f: number, n: number): B => { const b = Buffer.alloc(4); b.writeUInt32LE(n); return [...tag(f, 5), ...b]; };
const u8 = (...parts: B[]) => new Uint8Array(parts.flat());
const dec = (s: Signal, ...parts: B[]) => decodeOtlpProtobuf(s, u8(...parts));
const decErr = (s: Signal, ...parts: B[]) => { try { dec(s, ...parts); } catch (e) { expect(e).toBeInstanceOf(OtlpDecodeError); return (e as Error).message; } throw new Error('no error'); };

// one log record inside ExportLogsServiceRequest
const logReq = (...rec: B[]) => L(1, L(2, L(2, ...rec)));
const firstLog = (o: Record<string, unknown>) => (o as any).resourceLogs[0].scopeLogs[0].logRecords[0]; // eslint-disable-line @typescript-eslint/no-explicit-any

describe('decodeOtlpProtobuf: wire format', () => {
  it('empty input and empty messages', () => {
    expect(dec('logs')).toEqual({});
    expect(dec('traces', L(1))).toEqual({ resourceSpans: [{}] });
    expect(dec('logs', logReq())).toEqual({ resourceLogs: [{ scopeLogs: [{ logRecords: [{}] }] }] });
    expect(otlpToRecords('metrics', dec('metrics', L(1, L(2, L(2))))).length).toBe(0);
  });

  it('skips unknown fields of every wire type, at every level', () => {
    const junk = [...V(99, 1n << 63n), ...F64(98, 5n), ...L(97, 'x'), ...F32(96, 1), ...tag(95, 3), ...V(1, 1), ...tag(94, 3), ...tag(94, 4), ...tag(95, 4)];
    const o = dec('logs', junk, L(1, junk, L(2, junk, L(2, junk, L(3, 'INFO'), junk))), junk);
    expect(firstLog(o)).toEqual({ severityText: 'INFO' });
  });

  it('packed and unpacked repeated scalars', () => {
    const hist = (...dp: B[]) => dec('metrics', L(1, L(2, L(2, L(9, L(1, ...dp))))));
    const packed = hist(L(6, [1n, 2n].flatMap((n) => F64(0, n).slice(1))), L(7, [0.5, 2].flatMap((x) => D(0, x).slice(1))));
    const unpacked = hist(F64(6, 1n), F64(6, 2n), D(7, 0.5), D(7, 2));
    const mixed = hist(F64(6, 1n), L(6, F64(0, 2n).slice(1)), L(7, D(0, 0.5).slice(1)), D(7, 2));
    const want = { bucketCounts: ['1', '2'], explicitBounds: [0.5, 2] };
    for (const o of [packed, unpacked, mixed]) expect((o as any).resourceMetrics[0].scopeMetrics[0].metrics[0].histogram.dataPoints[0]).toEqual(want); // eslint-disable-line @typescript-eslint/no-explicit-any
    // varint-packed uint64 (exponential histogram buckets)
    const eh = dec('metrics', L(1, L(2, L(2, L(10, L(1, L(8, L(2, vint(3), vint(1n << 63n)), V(1, 3))))))));
    expect((eh as any).resourceMetrics[0].scopeMetrics[0].metrics[0].exponentialHistogram.dataPoints[0].positive).toEqual({ bucketCounts: ['3', '9223372036854775808'], offset: -2 }); // eslint-disable-line @typescript-eslint/no-explicit-any
  });

  it('scalars: ids in hex, bytes in base64, 64-bit ints as strings, zigzag, enums, fixed32', () => {
    const o = firstLog(dec('logs', logReq(L(9, [0xab, ...Array(15).fill(0)]), L(10, [1, 2, 3, 4, 5, 6, 7, 0xff]), F64(1, 1n << 63n), V(2, -1), F32(8, 0xffffffff),
      L(5, L(7, [0xfb, 0xff])), L(6, L(1, 'i'), L(2, V(3, -2))))));
    expect(o).toEqual({ traceId: 'ab000000000000000000000000000000', spanId: '01020304050607ff', timeUnixNano: '9223372036854775808', severityNumber: -1, flags: 4294967295,
      body: { bytesValue: '+/8=' }, attributes: [{ key: 'i', value: { intValue: '-2' } }] });
  });

  it('oneof: the last member wins; a repeated singular message is merged', () => {
    const o = firstLog(dec('logs', logReq(L(5, L(1, 'a'), V(2, 1)), L(5, L(5, L(1, V(2, 0)))), L(5, L(5, L(1, L(1, 'b')))))));
    expect(o.body).toEqual({ arrayValue: { values: [{ boolValue: false }, { stringValue: 'b' }] } });
    const r = dec('logs', L(1, L(1, L(1, L(1, 'a'))), L(1, V(2, 3), L(1, L(1, 'b')))));
    expect(r).toEqual({ resourceLogs: [{ resource: { attributes: [{ key: 'a' }, { key: 'b' }], droppedAttributesCount: 3 } }] });
    // the last value of a scalar wins
    expect(firstLog(dec('logs', logReq(L(3, 'x'), L(3, 'y')))).severityText).toBe('y');
  });

  it('a KeyValue without a key gets "" and without a value maps to null, as in JSON', () => {
    const recs = otlpToRecords('logs', dec('logs', logReq(L(6, L(2, L(1, 'v'))), L(6, L(1, 'n')))));
    expect(recs[0]!.attributes).toEqual({ '': 'v', n: null });
  });

  it('malformed input -> OtlpDecodeError naming the problem and the offset', () => {
    expect(decErr('logs', [0x0a])).toMatch(/truncated varint at byte 1/);
    expect(decErr('logs', [0x0a, 0x05, 0x01])).toMatch(/length past end of message at byte 1/);
    expect(decErr('logs', [0x0a, 0x02, 0x12, 0x05])).toMatch(/length past end of message at byte 3/); // nested length crosses its parent
    expect(decErr('logs', [0x08, 0x01])).toMatch(/ExportLogsServiceRequest.resourceLogs: wire type 0, want 2/);
    expect(decErr('logs', [0x00])).toMatch(/bad field number/);
    expect(decErr('logs', [0x50, ...Array(10).fill(0xff), 0x01])).toMatch(/varint overflows 64 bits/);
    expect(decErr('logs', [0x50, ...Array(9).fill(0xff), 0x02])).toMatch(/varint overflows 64 bits/);
    expect(decErr('logs', tag(5, 4))).toMatch(/unexpected end group/);
    expect(decErr('logs', tag(5, 3))).toMatch(/unterminated group/);
    expect(decErr('logs', [...tag(5, 3), ...tag(6, 4)])).toMatch(/mismatched end group/);
    expect(decErr('logs', tag(5, 6))).toMatch(/bad wire type 6/);
    expect(decErr('logs', [...tag(5, 1), 1, 2, 3])).toMatch(/truncated fixed64/);
    expect(decErr('logs', logReq([...tag(1, 1), 1, 2]))).toMatch(/truncated fixed64/);
    expect(decErr('logs', logReq(L(5, D(4, NaN))))).toBe('otlp: bad double');
    expect(decErr('logs', logReq(L(5, D(4, Infinity))))).toBe('otlp: bad double');
  });

  it('an id of the wrong length is refused when mapped, as the JSON path refuses it', async () => {
    const body = dec('logs', logReq(L(9, [1, 2, 3])));
    await expect(otlpToRows(compileMapping('logs', DEFAULT_MAPPINGS.logs), body)).rejects.toThrow(OtlpDecodeError);
  });

  it('limits: input size and nesting depth', () => {
    expect(() => decodeOtlpProtobuf('logs', new Uint8Array(11), { maxBytes: 10 })).toThrow(/11 bytes is over the 10 byte limit/);
    expect(() => decodeOtlpProtobuf('logs', new Uint8Array(5 * 1024 * 1024))).toThrow(/over the 4194304 byte limit/);
    const nest = (n: number): B => (n === 0 ? L(1, 'leaf') : L(5, L(1, nest(n - 1))));
    expect(() => dec('logs', logReq(L(5, nest(25))))).not.toThrow(); // 4 + 2 * 25 + 1 levels
    expect(decErr('logs', logReq(L(5, nest(40))))).toMatch(/nesting deeper than 64/);
    expect(() => decodeOtlpProtobuf('logs', u8(logReq(L(5, nest(3)))), { maxDepth: 5 })).toThrow(/nesting deeper than 5/);
    // a deep group in an unknown field counts too
    const groups = (n: number): B => (n === 0 ? [] : [...tag(7, 3), ...groups(n - 1), ...tag(7, 4)]);
    expect(decErr('logs', groups(100))).toMatch(/nesting deeper than 64/);
    // ArrayBuffer input works too
    expect(decodeOtlpProtobuf('logs', u8(logReq(L(3, 'x'))).buffer)).toEqual({ resourceLogs: [{ scopeLogs: [{ logRecords: [{ severityText: 'x' }] }] }] });
  });

  it('protobufjs agrees with the export response encoding', () => {
    const T = root.lookupType('opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse');
    expect(T.toObject(T.decode(encodeExportResponse({ rejected: 3, errorMessage: 'é' })), { longs: String })).toEqual({ partialSuccess: { rejectedSpans: '3', errorMessage: 'é' } });
    expect(encodeExportResponse(null).length).toBe(0);
  });
});

describe('handleOtlpRequest with application/x-protobuf', () => {
  const setup = () => {
    const db = fakeScopeDB();
    return { db, sink: createSink({ endpoint: 'https://scopedb.test', apiKey: 'k', database: 'tel', flushMs: 0, fetch: db.fetch, encoding: 'identity' }) };
  };
  const post = (path: string, body: Uint8Array, headers: Record<string, string> = {}) =>
    new Request(`https://collector${path}`, { method: 'POST', headers: { 'content-type': 'application/x-protobuf', ...headers }, body });

  it('all three signals: same rows as the JSON request; protobuf response', async () => {
    for (const s of SIGNALS) {
      const json = fx(`v1/${s}.otlp.json`);
      const a = setup(), b = setup(), ca = fakeCtx(), cb = fakeCtx();
      const rj = await a.sink.handleOtlpRequest(new Request(`https://collector/v1/${s}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(json) }), ca.ctx);
      const rp = await b.sink.handleOtlpRequest(post(`/v1/${s}`, toProtobuf(s, json)), cb.ctx);
      expect([rj.status, rp.status]).toEqual([200, 200]);
      expect(rp.headers.get('content-type')).toBe('application/x-protobuf');
      expect((await rp.arrayBuffer()).byteLength).toBe(0);
      await Promise.all([ca.done(), cb.done()]);
      expect(b.db.calls.map((c) => c.raw)).toEqual(a.db.calls.map((c) => c.raw));
      expect(b.db.calls[0]!.rows.length).toBeGreaterThan(0);
    }
  });

  it('partial success, gzip, and errors as protobuf google.rpc.Status', async () => {
    const { sink } = setup();
    const { ctx } = fakeCtx();
    // a span whose status-code attribute is not a number: the default mapping refuses it
    const spans = { resourceSpans: [{ scopeSpans: [{ spans: [{ name: 'x', startTimeUnixNano: '1', endTimeUnixNano: '2', attributes: [{ key: 'http.response.status_code', value: { stringValue: 'nope' } }] }] }] }] };
    const partial = await sink.handleOtlpRequest(post('/v1/traces', gzipSync(toProtobuf('traces', spans)), { 'content-encoding': 'gzip' }), ctx);
    expect(partial.status).toBe(200);
    const Resp = root.lookupType('opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse');
    expect(Resp.toObject(Resp.decode(new Uint8Array(await partial.arrayBuffer())), { longs: String })).toMatchObject({ partialSuccess: { rejectedSpans: '1' } });

    const bad = await sink.handleOtlpRequest(post('/v1/logs', new Uint8Array([0x0a, 0x05])), ctx);
    expect(bad.status).toBe(400);
    expect(bad.headers.get('content-type')).toBe('application/x-protobuf');
    const body = new Uint8Array(await bad.arrayBuffer());
    expect(body[0]).toBe(0x08); // code = 3 (INVALID_ARGUMENT)
    expect(body[1]).toBe(3);
    expect(new TextDecoder().decode(body.subarray(4))).toMatch(/^otlp: bad protobuf: length past end of message/);
    expect((await sink.handleOtlpRequest(post('/v1/logs', new Uint8Array(100)), ctx, { maxBodyBytes: 10 })).status).toBe(413);
    expect((await sink.handleOtlpRequest(post('/v1/logs', new Uint8Array(0), { 'content-encoding': 'br' }), ctx)).status).toBe(415);
    expect((await sink.handleOtlpRequest(post('/v1/logs', new Uint8Array(0), { 'content-type': 'text/plain' }), ctx)).status).toBe(415);
    expect((await sink.handleOtlpRequest(post('/v1/logs', new Uint8Array(0)), ctx)).status).toBe(200);
  });
});
