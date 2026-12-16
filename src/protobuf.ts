// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
// Field numbers and types follow opentelemetry-proto v1.10.0 (github.com/open-telemetry/opentelemetry-proto,
// opentelemetry/proto/{common,resource,logs,trace,metrics}/v1/*.proto and collector/*/v1/*_service.proto),
// Copyright The OpenTelemetry Authors, Apache License 2.0. That is the version TeleScope v0.4.1 builds against:
// its go.mod pins go.opentelemetry.io/collector/pdata v1.56.0, which requires go.opentelemetry.io/proto/slim/otlp
// v1.10.0. See NOTICE.
//
// OTLP/HTTP protobuf (Content-Type: application/x-protobuf) -> the same in-memory shape JSON.parse gives for an
// OTLP/HTTP JSON body, so that otlp.ts maps both the same way:
//   - field names are the OTLP JSON (lowerCamelCase) names;
//   - trace / span ids are lowercase hex; other `bytes` (AnyValue.bytes_value) are standard base64;
//   - 64-bit integers are decimal strings; 32-bit integers, enums and doubles are numbers;
//   - a field that is absent on the wire is absent here (presence of oneof members and `optional` fields is kept).
// It is a plain wire-format reader with no dependency. Unknown fields are skipped, packed and unpacked repeated
// scalars are both read, a repeated singular message is merged and the last oneof member wins, as protobuf
// specifies. Every length and offset is checked; nesting depth and input size are limited.
import { OtlpDecodeError, type Signal } from './otlp.js';

/** Largest protobuf body decodeOtlpProtobuf accepts by default (handleOtlpRequest's default maxBodyBytes). */
export const DEFAULT_MAX_PROTOBUF_BYTES = 4 * 1024 * 1024;
/** Deepest message nesting accepted by default (AnyValue arrays / kvlists nest; OTLP itself needs about 10). */
export const DEFAULT_MAX_PROTOBUF_DEPTH = 64;

export interface ProtobufDecodeOptions {
  /** Largest input in bytes, default 4 MiB. */
  maxBytes?: number;
  /** Deepest message nesting, default 64. */
  maxDepth?: number;
}

// ---------- schema ----------
// Scalar kinds: the wire type each one uses, and how the value is written out.
type Scalar =
  | 'string' // LEN, UTF-8 text
  | 'bytes' // LEN, standard base64 (OTLP JSON for bytes)
  | 'id' // LEN, lowercase hex (OTLP JSON for trace / span ids)
  | 'bool' // VARINT
  | 'uint32' // VARINT, number
  | 'enum' // VARINT int32, number
  | 'sint32' // VARINT zigzag, number
  | 'uint64' // VARINT, decimal string
  | 'int64' // VARINT, decimal string
  | 'fixed64' // I64, decimal string
  | 'sfixed64' // I64, decimal string
  | 'double' // I64, number (finite)
  | 'fixed32'; // I32, number
interface Field {
  name: string;
  kind: Scalar | Msg;
  repeated?: boolean;
  /** Members of one oneof share a group name: setting one clears the others. */
  oneof?: string;
}
type Msg = { name: string; fields: Record<number, Field> };

const WIRE: Record<Scalar, number> = {
  string: 2, bytes: 2, id: 2, bool: 0, uint32: 0, enum: 0, sint32: 0, uint64: 0, int64: 0, fixed64: 1, sfixed64: 1, double: 1, fixed32: 5,
};

const f = (name: string, kind: Scalar | Msg, extra: Partial<Field> = {}): Field => ({ name, kind, ...extra });
const rep = (name: string, kind: Scalar | Msg): Field => ({ name, kind, repeated: true });
const msg = (name: string, fields: Record<number, Field>): Msg => ({ name, fields });

// common/v1/common.proto. AnyValue.string_value_strindex (8) and KeyValue.key_strindex (3) index a profiles
// dictionary that logs, traces and metrics do not have; they are skipped like unknown fields.
const AnyValue: Msg = msg('AnyValue', {});
const KeyValue = msg('KeyValue', { 1: f('key', 'string'), 2: f('value', AnyValue) });
const ArrayValue = msg('ArrayValue', { 1: rep('values', AnyValue) });
const KeyValueList = msg('KeyValueList', { 1: rep('values', KeyValue) });
Object.assign(AnyValue.fields, {
  1: f('stringValue', 'string', { oneof: 'value' }), 2: f('boolValue', 'bool', { oneof: 'value' }), 3: f('intValue', 'int64', { oneof: 'value' }),
  4: f('doubleValue', 'double', { oneof: 'value' }), 5: f('arrayValue', ArrayValue, { oneof: 'value' }),
  6: f('kvlistValue', KeyValueList, { oneof: 'value' }), 7: f('bytesValue', 'bytes', { oneof: 'value' }),
} satisfies Record<number, Field>);
const InstrumentationScope = msg('InstrumentationScope', {
  1: f('name', 'string'), 2: f('version', 'string'), 3: rep('attributes', KeyValue), 4: f('droppedAttributesCount', 'uint32'),
});
// resource/v1/resource.proto (entity_refs, 3, is not used by TeleScope's mapping: skipped)
const Resource = msg('Resource', { 1: rep('attributes', KeyValue), 2: f('droppedAttributesCount', 'uint32') });

// logs/v1/logs.proto, collector/logs/v1/logs_service.proto
const LogRecord = msg('LogRecord', {
  1: f('timeUnixNano', 'fixed64'), 11: f('observedTimeUnixNano', 'fixed64'), 2: f('severityNumber', 'enum'), 3: f('severityText', 'string'),
  5: f('body', AnyValue), 6: rep('attributes', KeyValue), 7: f('droppedAttributesCount', 'uint32'), 8: f('flags', 'fixed32'),
  9: f('traceId', 'id'), 10: f('spanId', 'id'), 12: f('eventName', 'string'),
});
const ScopeLogs = msg('ScopeLogs', { 1: f('scope', InstrumentationScope), 2: rep('logRecords', LogRecord), 3: f('schemaUrl', 'string') });
const ResourceLogs = msg('ResourceLogs', { 1: f('resource', Resource), 2: rep('scopeLogs', ScopeLogs), 3: f('schemaUrl', 'string') });
const ExportLogsServiceRequest = msg('ExportLogsServiceRequest', { 1: rep('resourceLogs', ResourceLogs) });

// trace/v1/trace.proto, collector/trace/v1/trace_service.proto (Status.deprecated_code, 1, is reserved: skipped)
const SpanEvent = msg('Span.Event', {
  1: f('timeUnixNano', 'fixed64'), 2: f('name', 'string'), 3: rep('attributes', KeyValue), 4: f('droppedAttributesCount', 'uint32'),
});
const SpanLink = msg('Span.Link', {
  1: f('traceId', 'id'), 2: f('spanId', 'id'), 3: f('traceState', 'string'), 4: rep('attributes', KeyValue),
  5: f('droppedAttributesCount', 'uint32'), 6: f('flags', 'fixed32'),
});
const Status = msg('Status', { 2: f('message', 'string'), 3: f('code', 'enum') });
const Span = msg('Span', {
  1: f('traceId', 'id'), 2: f('spanId', 'id'), 3: f('traceState', 'string'), 4: f('parentSpanId', 'id'), 16: f('flags', 'fixed32'),
  5: f('name', 'string'), 6: f('kind', 'enum'), 7: f('startTimeUnixNano', 'fixed64'), 8: f('endTimeUnixNano', 'fixed64'),
  9: rep('attributes', KeyValue), 10: f('droppedAttributesCount', 'uint32'), 11: rep('events', SpanEvent), 12: f('droppedEventsCount', 'uint32'),
  13: rep('links', SpanLink), 14: f('droppedLinksCount', 'uint32'), 15: f('status', Status),
});
const ScopeSpans = msg('ScopeSpans', { 1: f('scope', InstrumentationScope), 2: rep('spans', Span), 3: f('schemaUrl', 'string') });
const ResourceSpans = msg('ResourceSpans', { 1: f('resource', Resource), 2: rep('scopeSpans', ScopeSpans), 3: f('schemaUrl', 'string') });
const ExportTraceServiceRequest = msg('ExportTraceServiceRequest', { 1: rep('resourceSpans', ResourceSpans) });

// metrics/v1/metrics.proto, collector/metrics/v1/metrics_service.proto
const Exemplar = msg('Exemplar', {
  7: rep('filteredAttributes', KeyValue), 2: f('timeUnixNano', 'fixed64'), 3: f('asDouble', 'double', { oneof: 'value' }),
  6: f('asInt', 'sfixed64', { oneof: 'value' }), 4: f('spanId', 'id'), 5: f('traceId', 'id'),
});
const NumberDataPoint = msg('NumberDataPoint', {
  7: rep('attributes', KeyValue), 2: f('startTimeUnixNano', 'fixed64'), 3: f('timeUnixNano', 'fixed64'),
  4: f('asDouble', 'double', { oneof: 'value' }), 6: f('asInt', 'sfixed64', { oneof: 'value' }), 5: rep('exemplars', Exemplar), 8: f('flags', 'uint32'),
});
const HistogramDataPoint = msg('HistogramDataPoint', {
  9: rep('attributes', KeyValue), 2: f('startTimeUnixNano', 'fixed64'), 3: f('timeUnixNano', 'fixed64'), 4: f('count', 'fixed64'),
  5: f('sum', 'double'), 6: rep('bucketCounts', 'fixed64'), 7: rep('explicitBounds', 'double'), 8: rep('exemplars', Exemplar),
  10: f('flags', 'uint32'), 11: f('min', 'double'), 12: f('max', 'double'),
});
const Buckets = msg('ExponentialHistogramDataPoint.Buckets', { 1: f('offset', 'sint32'), 2: rep('bucketCounts', 'uint64') });
const ExponentialHistogramDataPoint = msg('ExponentialHistogramDataPoint', {
  1: rep('attributes', KeyValue), 2: f('startTimeUnixNano', 'fixed64'), 3: f('timeUnixNano', 'fixed64'), 4: f('count', 'fixed64'),
  5: f('sum', 'double'), 6: f('scale', 'sint32'), 7: f('zeroCount', 'fixed64'), 8: f('positive', Buckets), 9: f('negative', Buckets),
  10: f('flags', 'uint32'), 11: rep('exemplars', Exemplar), 12: f('min', 'double'), 13: f('max', 'double'), 14: f('zeroThreshold', 'double'),
});
const ValueAtQuantile = msg('SummaryDataPoint.ValueAtQuantile', { 1: f('quantile', 'double'), 2: f('value', 'double') });
const SummaryDataPoint = msg('SummaryDataPoint', {
  7: rep('attributes', KeyValue), 2: f('startTimeUnixNano', 'fixed64'), 3: f('timeUnixNano', 'fixed64'), 4: f('count', 'fixed64'),
  5: f('sum', 'double'), 6: rep('quantileValues', ValueAtQuantile), 8: f('flags', 'uint32'),
});
const Gauge = msg('Gauge', { 1: rep('dataPoints', NumberDataPoint) });
const Sum = msg('Sum', { 1: rep('dataPoints', NumberDataPoint), 2: f('aggregationTemporality', 'enum'), 3: f('isMonotonic', 'bool') });
const Histogram = msg('Histogram', { 1: rep('dataPoints', HistogramDataPoint), 2: f('aggregationTemporality', 'enum') });
const ExponentialHistogram = msg('ExponentialHistogram', { 1: rep('dataPoints', ExponentialHistogramDataPoint), 2: f('aggregationTemporality', 'enum') });
const Summary = msg('Summary', { 1: rep('dataPoints', SummaryDataPoint) });
const Metric = msg('Metric', {
  1: f('name', 'string'), 2: f('description', 'string'), 3: f('unit', 'string'),
  5: f('gauge', Gauge, { oneof: 'data' }), 7: f('sum', Sum, { oneof: 'data' }), 9: f('histogram', Histogram, { oneof: 'data' }),
  10: f('exponentialHistogram', ExponentialHistogram, { oneof: 'data' }), 11: f('summary', Summary, { oneof: 'data' }),
  12: rep('metadata', KeyValue),
});
const ScopeMetrics = msg('ScopeMetrics', { 1: f('scope', InstrumentationScope), 2: rep('metrics', Metric), 3: f('schemaUrl', 'string') });
const ResourceMetrics = msg('ResourceMetrics', { 1: f('resource', Resource), 2: rep('scopeMetrics', ScopeMetrics), 3: f('schemaUrl', 'string') });
const ExportMetricsServiceRequest = msg('ExportMetricsServiceRequest', { 1: rep('resourceMetrics', ResourceMetrics) });

const REQUESTS: Record<Signal, Msg> = { logs: ExportLogsServiceRequest, traces: ExportTraceServiceRequest, metrics: ExportMetricsServiceRequest };

// ---------- wire format ----------
type Obj = Record<string, unknown>;
const HEX = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, '0'));
// invalid UTF-8 -> U+FFFD, as Go's json.Marshal writes it; a leading U+FEFF is kept (Go keeps it)
const utf8 = new TextDecoder('utf-8', { fatal: false, ignoreBOM: true });

class Reader {
  pos = 0;
  readonly view: DataView;
  constructor(readonly buf: Uint8Array, readonly maxDepth: number) {
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }
  fail(what: string, at = this.pos): never {
    throw new OtlpDecodeError(`otlp: bad protobuf: ${what} at byte ${at}`);
  }
  need(n: number, end: number, what: string) {
    if (n > end - this.pos) this.fail(`truncated ${what}`);
  }
  /** A varint as two 32-bit halves (low, high). At most 10 bytes; the 10th may only carry bit 63. */
  varint(end: number): [number, number] {
    const b = this.buf, start = this.pos;
    let lo = 0, hi = 0;
    for (let i = 0; i < 10; i++) {
      if (this.pos >= end) this.fail('truncated varint', start);
      const x = b[this.pos++]!;
      if (i < 4) lo |= (x & 0x7f) << (7 * i);
      else if (i === 4) { lo |= (x & 0x7f) << 28; hi = (x & 0x7f) >>> 4; }
      else if (i < 9) hi |= (x & 0x7f) << (7 * i - 32);
      else if (x > 1) this.fail('varint overflows 64 bits', start);
      else hi |= x << 31;
      if (x < 0x80) return [lo >>> 0, hi >>> 0];
    }
    return this.fail('varint overflows 64 bits', start);
  }
  /** A length prefix; the bytes it covers must lie within `end`. Returns the end offset. */
  len(end: number): number {
    const at = this.pos, [lo, hi] = this.varint(end);
    if (hi !== 0 || lo > end - this.pos) this.fail('length past end of message', at);
    return this.pos + lo;
  }
  /** Skips one field of wire type `wt` (unknown fields), groups included. */
  skip(wt: number, field: number, end: number, depth: number) {
    switch (wt) {
      case 0: this.varint(end); return;
      case 1: this.need(8, end, 'fixed64'); this.pos += 8; return;
      case 2: this.pos = this.len(end); return;
      case 5: this.need(4, end, 'fixed32'); this.pos += 4; return;
      case 3: { // group: fields until the matching end-group tag
        if (depth >= this.maxDepth) this.fail(`nesting deeper than ${this.maxDepth}`);
        for (;;) {
          if (this.pos >= end) this.fail('unterminated group');
          const [t, th] = this.varint(end);
          const n = t >>> 3, w = t & 7;
          if (th !== 0 || n === 0) this.fail('bad field number');
          if (w === 4) { if (n !== field) this.fail('mismatched end group'); return; }
          this.skip(w, n, end, depth + 1);
        }
      }
      default: this.fail(wt === 4 ? 'unexpected end group' : `bad wire type ${wt}`);
    }
  }
  scalar(kind: Scalar, end: number): unknown {
    const at = this.pos;
    switch (kind) {
      case 'string': { const e = this.len(end); const s = utf8.decode(this.buf.subarray(this.pos, e)); this.pos = e; return s; }
      case 'bytes': { const e = this.len(end); const s = base64(this.buf.subarray(this.pos, e)); this.pos = e; return s; }
      case 'id': {
        const e = this.len(end);
        let s = '';
        for (let i = this.pos; i < e; i++) s += HEX[this.buf[i]!];
        this.pos = e;
        return s;
      }
      case 'bool': { const [lo, hi] = this.varint(end); return lo !== 0 || hi !== 0; }
      case 'uint32': return this.varint(end)[0];
      case 'enum': return this.varint(end)[0] | 0;
      case 'sint32': { const lo = this.varint(end)[0]; return (lo >>> 1) ^ -(lo & 1); }
      case 'uint64': { const [lo, hi] = this.varint(end); return hi === 0 ? String(lo) : ((BigInt(hi) << 32n) | BigInt(lo)).toString(); }
      case 'int64': { const [lo, hi] = this.varint(end); return BigInt.asIntN(64, (BigInt(hi) << 32n) | BigInt(lo)).toString(); }
      case 'fixed64': this.need(8, end, 'fixed64'); this.pos += 8; return this.view.getBigUint64(at, true).toString();
      case 'sfixed64': this.need(8, end, 'sfixed64'); this.pos += 8; return this.view.getBigInt64(at, true).toString();
      case 'double': {
        this.need(8, end, 'double'); this.pos += 8;
        const d = this.view.getFloat64(at, true);
        // OTLP/HTTP JSON cannot carry NaN or ±Infinity as numbers (the JSON path refuses them as "bad double"), and
        // TeleScope's json.Marshal of a record holding one fails: refused here the same way.
        if (!Number.isFinite(d)) throw new OtlpDecodeError('otlp: bad double');
        return d;
      }
      case 'fixed32': this.need(4, end, 'fixed32'); this.pos += 4; return this.view.getUint32(at, true);
    }
  }
  /** Reads message fields up to `end` into `out` (merging into what is already there, as protobuf does). */
  message(m: Msg, end: number, out: Obj, depth: number): Obj {
    if (depth > this.maxDepth) this.fail(`nesting deeper than ${this.maxDepth}`);
    while (this.pos < end) {
      const at = this.pos, [t, th] = this.varint(end);
      const n = t >>> 3, wt = t & 7;
      if (th !== 0 || n === 0) this.fail('bad field number', at);
      const fd = m.fields[n];
      if (!fd) { this.skip(wt, n, end, depth); continue; }
      if (typeof fd.kind === 'object') { // embedded message
        if (wt !== 2) this.fail(`${m.name}.${fd.name}: wire type ${wt}, want 2`, at);
        const e = this.len(end);
        if (fd.repeated) {
          const list = (out[fd.name] ??= []) as Obj[];
          list.push(this.message(fd.kind, e, {}, depth + 1));
        } else {
          if (fd.oneof) clearOneof(m, fd, out);
          out[fd.name] = this.message(fd.kind, e, (out[fd.name] as Obj | undefined) ?? {}, depth + 1);
        }
        this.pos = e;
        continue;
      }
      const want = WIRE[fd.kind];
      if (fd.repeated) {
        const list = (out[fd.name] ??= []) as unknown[];
        if (wt === 2 && want !== 2) { // packed
          const e = this.len(end);
          while (this.pos < e) list.push(this.scalar(fd.kind, e));
          continue;
        }
        if (wt !== want) this.fail(`${m.name}.${fd.name}: wire type ${wt}, want ${want}`, at);
        list.push(this.scalar(fd.kind, end));
        continue;
      }
      if (wt !== want) this.fail(`${m.name}.${fd.name}: wire type ${wt}, want ${want}`, at);
      if (fd.oneof) clearOneof(m, fd, out);
      out[fd.name] = this.scalar(fd.kind, end);
    }
    if (this.pos !== end) this.fail('field past end of message');
    // a KeyValue always has a key (proto3 default ''), as the JSON path expects
    if (m === KeyValue && out.key === undefined) out.key = '';
    return out;
  }
}

function clearOneof(m: Msg, fd: Field, out: Obj) {
  for (const other of Object.values(m.fields)) if (other.oneof === fd.oneof && other !== fd) delete out[other.name];
}

function base64(b: Uint8Array): string {
  let s = '';
  for (let i = 0; i < b.length; i += 0x8000) s += String.fromCharCode(...b.subarray(i, i + 0x8000));
  return btoa(s);
}

/**
 * An OTLP/HTTP protobuf export request (ExportLogsServiceRequest, ExportTraceServiceRequest or
 * ExportMetricsServiceRequest, by `signal`) -> the object JSON.parse would give for the same request in OTLP/HTTP
 * JSON, ready for otlpToRecords / otlpToRows / sink.ingest. Throws OtlpDecodeError for malformed input, input over
 * `maxBytes` or nesting over `maxDepth`.
 */
export function decodeOtlpProtobuf(signal: Signal, bytes: Uint8Array | ArrayBuffer, options: ProtobufDecodeOptions = {}): Record<string, unknown> {
  const m = REQUESTS[signal];
  if (!m) throw new TypeError(`unknown signal ${String(signal)}`);
  const buf = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  const max = options.maxBytes ?? DEFAULT_MAX_PROTOBUF_BYTES;
  if (buf.byteLength > max) throw new OtlpDecodeError(`otlp: protobuf body of ${buf.byteLength} bytes is over the ${max} byte limit`);
  const r = new Reader(buf, options.maxDepth ?? DEFAULT_MAX_PROTOBUF_DEPTH);
  return r.message(m, buf.byteLength, {}, 0);
}

// ---------- responses ----------
// The few messages handleOtlpRequest answers a protobuf request with.
function varintBytes(n: number): number[] {
  const out: number[] = [];
  let v = BigInt.asUintN(64, BigInt(Math.trunc(n)));
  while (v >= 0x80n) { out.push(Number(v & 0x7fn) | 0x80); v >>= 7n; }
  out.push(Number(v));
  return out;
}
function lenField(field: number, payload: Uint8Array | number[]): number[] {
  return [(field << 3) | 2, ...varintBytes(payload.length), ...payload];
}
const utf8Bytes = (s: string) => new TextEncoder().encode(s);

/**
 * ExportLogsServiceResponse / ExportTraceServiceResponse / ExportMetricsServiceResponse (identical on the wire):
 * empty for full success, else partial_success (1) { rejected_<items> (1, int64), error_message (2) }.
 */
export function encodeExportResponse(partial: { rejected: number; errorMessage: string } | null): Uint8Array {
  if (!partial) return new Uint8Array(0);
  const inner = [...(partial.rejected ? [1 << 3, ...varintBytes(partial.rejected)] : []), ...(partial.errorMessage ? lenField(2, utf8Bytes(partial.errorMessage)) : [])];
  return new Uint8Array(lenField(1, inner));
}

/** google.rpc.Status { code (1, int32), message (2) }: the body of an OTLP/HTTP protobuf error response. */
export function encodeRpcStatus(code: number, message: string): Uint8Array {
  return new Uint8Array([...(code ? [1 << 3, ...varintBytes(code)] : []), ...(message ? lenField(2, utf8Bytes(message)) : [])]);
}
