// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
// Ported from ScopeDB TeleScope v0.4.1 (github.com/scopedb/telescope, scopedbexporter/payload.go, mapper_logs.go,
// mapper_traces.go, mapper_metrics.go), Copyright ScopeDB, Inc., Apache License 2.0. See NOTICE.
//
// Step 1 of TeleScope's exporter: an OTLP/HTTP JSON export request -> one "telemetry record" per log record, span or
// metric data point. The record is what TeleScope writes verbatim to the `record` column and hashes for `row_id`;
// the mapping (mapping.ts) selects the other columns from it.
//
// Values keep Go's types: integers are `bigint` (Go int64 / uint64), floats are `number` (Go float64), so that
// goJSON() writes the same bytes TeleScope writes.
import { goJSON, type GoValue } from './gojson.js';

export type Signal = 'logs' | 'traces' | 'metrics';
export const SIGNALS: readonly Signal[] = ['logs', 'traces', 'metrics'];

/** One TeleScope telemetry record (the `record` column). */
export type TelemetryRecord = { [key: string]: GoValue };

/** The OTLP/HTTP JSON body is malformed in a way the OpenTelemetry Collector's decoder would refuse. */
export class OtlpDecodeError extends Error {
  override name = 'OtlpDecodeError';
}

// The body is untrusted JSON; every field is checked as it is read.
type J = any; // eslint-disable-line @typescript-eslint/no-explicit-any

const U64_MAX = (1n << 64n) - 1n, I64_MIN = -(1n << 63n), I64_MAX = (1n << 63n) - 1n;
const bad = (what: string) => new OtlpDecodeError(`otlp: bad ${what}`);

function uint(v: J, what: string): bigint {
  if (v === undefined || v === null) return 0n;
  if (typeof v === 'number' && Number.isInteger(v) && v >= 0) return BigInt(v);
  if (typeof v === 'string' && /^\d{1,20}$/.test(v) && BigInt(v) <= U64_MAX) return BigInt(v);
  throw bad(what);
}
function int(v: J, what: string): bigint {
  if (v === undefined || v === null) return 0n;
  let n: bigint | undefined;
  if (typeof v === 'number' && Number.isInteger(v)) n = BigInt(v);
  else if (typeof v === 'string' && /^-?\d{1,19}$/.test(v)) n = BigInt(v);
  if (n === undefined || n < I64_MIN || n > I64_MAX) throw bad(what);
  return n;
}
function float(v: J): number {
  if (typeof v === 'number') return v;
  if (typeof v === 'string' && v.trim() !== '' && Number.isFinite(Number(v))) return Number(v);
  if (v === undefined || v === null) return 0;
  throw bad('double');
}
/** uint32 counts and flags */
const small = (v: J, what: string) => uint(v, what);
/** A trace or span id (hex in OTLP/HTTP JSON) -> lowercase hex; '' when empty or all zeros (pdata's IsEmpty). */
function hexId(v: J, bytes: number): string {
  if (v === undefined || v === null || v === '') return '';
  if (typeof v !== 'string' || v.length !== bytes * 2 || !/^[0-9a-fA-F]+$/.test(v)) throw bad('id');
  const h = v.toLowerCase();
  return /^0+$/.test(h) ? '' : h;
}
/** timestampString: unix nanoseconds as a decimal string, '' for 0. */
const ts = (n: bigint) => (n === 0n ? '' : n.toString());
function enumOf(v: J, names: readonly string[], what: string): number {
  if (v === undefined || v === null) return 0;
  if (typeof v === 'number' && Number.isInteger(v)) return v;
  if (typeof v === 'string') { const i = names.indexOf(v); if (i >= 0) return i; }
  throw bad(what);
}
const arr = (v: J): J[] => (Array.isArray(v) ? v : []);

/** valueToAny: an OTLP AnyValue -> its Go value (null when empty). */
export function anyValue(v: J): GoValue {
  if (!v || typeof v !== 'object') return null;
  if ('stringValue' in v) return String(v.stringValue ?? '');
  if ('boolValue' in v) return v.boolValue === true;
  if ('intValue' in v) return int(v.intValue, 'intValue');
  if ('doubleValue' in v) return float(v.doubleValue);
  if ('bytesValue' in v) return typeof v.bytesValue === 'string' ? v.bytesValue : '';
  if ('arrayValue' in v) return arr(v.arrayValue?.values).map(anyValue);
  if ('kvlistValue' in v) return attributesToMap(v.kvlistValue?.values);
  return null;
}
/** attributesToMap: OTLP KeyValue list -> object (a later duplicate key wins). */
export function attributesToMap(list: J): { [key: string]: GoValue } {
  const out: { [key: string]: GoValue } = {};
  for (const a of arr(list)) if (a && typeof a.key === 'string') out[a.key] = anyValue(a.value);
  return out;
}
function scopeMap(s: J): TelemetryRecord {
  const out: TelemetryRecord = { name: String(s?.name ?? ''), version: String(s?.version ?? ''), dropped_attributes_count: small(s?.droppedAttributesCount, 'count') };
  if (Array.isArray(s?.attributes) && s.attributes.length) out.attributes = attributesToMap(s.attributes);
  return out;
}
/** otelContext.addTo: the resource and scope fields every record carries. */
function context(resource: J, resourceSchemaUrl: J, scope: J, scopeSchemaUrl: J): TelemetryRecord {
  return {
    resource: attributesToMap(resource?.attributes), resource_schema_url: String(resourceSchemaUrl ?? ''),
    resource_dropped_attributes_count: small(resource?.droppedAttributesCount, 'count'),
    scope: scopeMap(scope), scope_schema_url: String(scopeSchemaUrl ?? ''),
  };
}
/** messageString: a log body as text (strings as is, anything else as JSON). */
function messageString(v: GoValue): string {
  if (v === null) return '';
  if (typeof v === 'string') return v;
  return goJSON(v);
}

const SEVERITY_NAMES = ['SEVERITY_NUMBER_UNSPECIFIED', 'SEVERITY_NUMBER_TRACE', 'SEVERITY_NUMBER_TRACE2', 'SEVERITY_NUMBER_TRACE3', 'SEVERITY_NUMBER_TRACE4',
  'SEVERITY_NUMBER_DEBUG', 'SEVERITY_NUMBER_DEBUG2', 'SEVERITY_NUMBER_DEBUG3', 'SEVERITY_NUMBER_DEBUG4', 'SEVERITY_NUMBER_INFO', 'SEVERITY_NUMBER_INFO2',
  'SEVERITY_NUMBER_INFO3', 'SEVERITY_NUMBER_INFO4', 'SEVERITY_NUMBER_WARN', 'SEVERITY_NUMBER_WARN2', 'SEVERITY_NUMBER_WARN3', 'SEVERITY_NUMBER_WARN4',
  'SEVERITY_NUMBER_ERROR', 'SEVERITY_NUMBER_ERROR2', 'SEVERITY_NUMBER_ERROR3', 'SEVERITY_NUMBER_ERROR4', 'SEVERITY_NUMBER_FATAL', 'SEVERITY_NUMBER_FATAL2',
  'SEVERITY_NUMBER_FATAL3', 'SEVERITY_NUMBER_FATAL4'];
const KIND_NAMES = ['SPAN_KIND_UNSPECIFIED', 'SPAN_KIND_INTERNAL', 'SPAN_KIND_SERVER', 'SPAN_KIND_CLIENT', 'SPAN_KIND_PRODUCER', 'SPAN_KIND_CONSUMER'];
const STATUS_NAMES = ['STATUS_CODE_UNSET', 'STATUS_CODE_OK', 'STATUS_CODE_ERROR'];
const TEMPORALITY_NAMES = ['AGGREGATION_TEMPORALITY_UNSPECIFIED', 'AGGREGATION_TEMPORALITY_DELTA', 'AGGREGATION_TEMPORALITY_CUMULATIVE'];
// ptrace.SpanKind.String(), ptrace.StatusCode.String() and pmetric.AggregationTemporality.String(), lowercased; out of
// range: Go's "SpanKind(7)" style, lowercased.
const KIND = ['unspecified', 'internal', 'server', 'client', 'producer', 'consumer'];
const STATUS = ['unset', 'ok', 'error'];
const TEMPORALITY = ['unspecified', 'delta', 'cumulative'];
const named = (names: readonly string[], n: number, go: string) => names[n] ?? `${go}(${n})`.toLowerCase();

/** mapLogs: `{ resourceLogs: [...] }` -> one record per log record. Throws OtlpDecodeError. */
export function logRecords(body: unknown): TelemetryRecord[] {
  const out: TelemetryRecord[] = [];
  for (const rl of arr((body as J)?.resourceLogs)) for (const sl of arr(rl?.scopeLogs)) {
    const ctx = context(rl?.resource, rl?.schemaUrl, sl?.scope, sl?.schemaUrl);
    for (const r of arr(sl?.logRecords)) {
      const b = anyValue(r?.body);
      out.push({
        timestamp_unix_nano: ts(uint(r?.timeUnixNano, 'time')), observed_timestamp_unix_nano: ts(uint(r?.observedTimeUnixNano, 'time')),
        trace_id: hexId(r?.traceId, 16), span_id: hexId(r?.spanId, 8), event_name: String(r?.eventName ?? ''),
        status: String(r?.severityText ?? ''), severity_number: BigInt(enumOf(r?.severityNumber, SEVERITY_NAMES, 'severity')),
        flags: small(r?.flags, 'flags'), dropped_attributes_count: small(r?.droppedAttributesCount, 'count'),
        body: b, message: messageString(b), attributes: attributesToMap(r?.attributes), ...ctx,
      });
    }
  }
  return out;
}

/** mapTraces: `{ resourceSpans: [...] }` -> one record per span. Throws OtlpDecodeError. */
export function spanRecords(body: unknown): TelemetryRecord[] {
  const out: TelemetryRecord[] = [];
  for (const rs of arr((body as J)?.resourceSpans)) for (const ss of arr(rs?.scopeSpans)) {
    const ctx = context(rs?.resource, rs?.schemaUrl, ss?.scope, ss?.schemaUrl);
    for (const sp of arr(ss?.spans)) {
      const start = uint(sp?.startTimeUnixNano, 'time'), end = uint(sp?.endTimeUnixNano, 'time');
      out.push({
        trace_id: hexId(sp?.traceId, 16), span_id: hexId(sp?.spanId, 8), parent_span_id: hexId(sp?.parentSpanId, 8),
        trace_state: String(sp?.traceState ?? ''), flags: small(sp?.flags, 'flags'), name: String(sp?.name ?? ''),
        kind: named(KIND, enumOf(sp?.kind, KIND_NAMES, 'kind'), 'SpanKind'),
        start_time_unix_nano: ts(start), end_time_unix_nano: ts(end),
        duration_ns: start === 0n || end === 0n || end < start ? null : end - start,
        status_code: named(STATUS, enumOf(sp?.status?.code, STATUS_NAMES, 'status'), 'StatusCode'), status_message: String(sp?.status?.message ?? ''),
        attributes: attributesToMap(sp?.attributes), dropped_attributes_count: small(sp?.droppedAttributesCount, 'count'),
        events: arr(sp?.events).map((e) => ({
          name: String(e?.name ?? ''), timestamp_unix_nano: ts(uint(e?.timeUnixNano, 'time')), attributes: attributesToMap(e?.attributes),
          dropped_attributes_count: small(e?.droppedAttributesCount, 'count'),
        })),
        dropped_events_count: small(sp?.droppedEventsCount, 'count'),
        links: arr(sp?.links).map((l) => ({
          trace_id: hexId(l?.traceId, 16), span_id: hexId(l?.spanId, 8), trace_state: String(l?.traceState ?? ''),
          attributes: attributesToMap(l?.attributes), dropped_attributes_count: small(l?.droppedAttributesCount, 'count'), flags: small(l?.flags, 'flags'),
        })),
        dropped_links_count: small(sp?.droppedLinksCount, 'count'),
        ...ctx,
      });
    }
  }
  return out;
}

// ---------- metrics ----------
function numberPoint(p: J): { value: GoValue; type: 'int' | 'double' } | null {
  if (p?.asInt !== undefined) return { value: int(p.asInt, 'asInt'), type: 'int' };
  if (p?.asDouble !== undefined) return { value: float(p.asDouble), type: 'double' };
  return null; // NumberDataPointValueTypeEmpty: TeleScope drops the whole metric (filterInvalidMetrics)
}
function exemplars(list: J): TelemetryRecord[] {
  return arr(list).map((e) => {
    const item: TelemetryRecord = {
      timestamp_unix_nano: ts(uint(e?.timeUnixNano, 'time')), trace_id: hexId(e?.traceId, 16), span_id: hexId(e?.spanId, 8),
      filtered_attributes: attributesToMap(e?.filteredAttributes),
    };
    if (e?.asInt !== undefined) { item.value = int(e.asInt, 'asInt'); item.value_type = 'int'; }
    else if (e?.asDouble !== undefined) { item.value = float(e.asDouble); item.value_type = 'double'; }
    return item;
  });
}
function metricBase(m: J, ctx: TelemetryRecord, p: J): TelemetryRecord {
  return {
    metric_name: String(m?.name ?? ''), description: String(m?.description ?? ''), unit: String(m?.unit ?? ''), metadata: attributesToMap(m?.metadata),
    timestamp_unix_nano: ts(uint(p?.timeUnixNano, 'time')), start_timestamp_unix_nano: ts(uint(p?.startTimeUnixNano, 'time')),
    attributes: attributesToMap(p?.attributes), flags: small(p?.flags, 'flags'), ...ctx,
  };
}
function minMax(out: TelemetryRecord, p: J): TelemetryRecord {
  if (p?.sum !== undefined && p?.sum !== null) out.sum = float(p.sum);
  if (p?.min !== undefined && p?.min !== null) out.min = float(p.min);
  if (p?.max !== undefined && p?.max !== null) out.max = float(p.max);
  return out;
}
const temporality = (v: J) => named(TEMPORALITY, enumOf(v, TEMPORALITY_NAMES, 'temporality'), 'AggregationTemporality');

/** mapMetrics, after filterInvalidMetrics: `{ resourceMetrics: [...] }` -> one record per data point (a gauge or sum
 *  with a value-less point is left out whole; a metric of an unknown type is skipped). Throws OtlpDecodeError. */
export function metricRecords(body: unknown): TelemetryRecord[] {
  const out: TelemetryRecord[] = [];
  for (const rm of arr((body as J)?.resourceMetrics)) for (const sm of arr(rm?.scopeMetrics)) {
    const ctx = context(rm?.resource, rm?.schemaUrl, sm?.scope, sm?.schemaUrl);
    for (const m of arr(sm?.metrics)) {
      if (m?.gauge || m?.sum) {
        const pts = arr((m.gauge ?? m.sum)?.dataPoints), vals = pts.map(numberPoint);
        if (vals.some((v) => v === null)) continue;
        pts.forEach((p, i) => {
          const v = vals[i]!, r = metricBase(m, ctx, p);
          r.value = v.value; r.value_type = v.type;
          if (v.type === 'int') { r.int_value = v.value; r.number_value = Number(v.value as bigint); } else { r.double_value = v.value; r.number_value = v.value; }
          r.type = m.gauge ? 'gauge' : 'sum';
          if (!m.gauge) { r.temporality = temporality(m.sum.aggregationTemporality); r.is_monotonic = m.sum.isMonotonic === true; }
          r.exemplars = exemplars(p?.exemplars);
          out.push(r);
        });
      } else if (m?.histogram) {
        for (const p of arr(m.histogram.dataPoints)) {
          const d = minMax({ count: uint(p?.count, 'count'), bucket_counts: arr(p?.bucketCounts).map((c) => uint(c, 'count')), explicit_bounds: arr(p?.explicitBounds).map(float) }, p);
          out.push(Object.assign(metricBase(m, ctx, p), {
            type: 'histogram', temporality: temporality(m.histogram.aggregationTemporality), histogram: d, distribution: d, exemplars: exemplars(p?.exemplars),
          }));
        }
      } else if (m?.exponentialHistogram) {
        for (const p of arr(m.exponentialHistogram.dataPoints)) {
          const b = (x: J) => ({ offset: int(x?.offset, 'offset'), bucket_counts: arr(x?.bucketCounts).map((c) => uint(c, 'count')) });
          const d = minMax({
            count: uint(p?.count, 'count'), scale: int(p?.scale, 'scale'), zero_count: uint(p?.zeroCount, 'count'), zero_threshold: float(p?.zeroThreshold),
            positive: b(p?.positive), negative: b(p?.negative),
          }, p);
          out.push(Object.assign(metricBase(m, ctx, p), {
            type: 'exponential_histogram', temporality: temporality(m.exponentialHistogram.aggregationTemporality), histogram: d, distribution: d,
            exemplars: exemplars(p?.exemplars),
          }));
        }
      } else if (m?.summary) {
        for (const p of arr(m.summary.dataPoints)) {
          const d: TelemetryRecord = {
            count: uint(p?.count, 'count'), sum: float(p?.sum),
            quantile_values: arr(p?.quantileValues).map((q) => ({ quantile: float(q?.quantile), value: float(q?.value) })),
          };
          out.push(Object.assign(metricBase(m, ctx, p), { type: 'summary', summary: d, distribution: d }));
        }
      }
      // any other type: TeleScope refuses the metric (unsupported metric type)
    }
  }
  return out;
}

/** An OTLP/HTTP JSON export request of `signal` -> TeleScope telemetry records. Throws OtlpDecodeError. */
export function otlpToRecords(signal: Signal, body: unknown): TelemetryRecord[] {
  if (signal === 'logs') return logRecords(body);
  if (signal === 'traces') return spanRecords(body);
  if (signal === 'metrics') return metricRecords(body);
  throw new TypeError(`unknown signal ${String(signal)}`);
}
