// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
// Ported from ScopeDB TeleScope v0.4.1 (github.com/scopedb/telescope, scopedbexporter/mapping_plan.go,
// mapping_rule.go, payload.go), Copyright ScopeDB, Inc., Apache License 2.0. See NOTICE.
//
// Step 2 of TeleScope's exporter: a telemetry record -> a ScopeDB row, by a mapping of destination columns to rules.
// The mapping has the same shape and meaning as `signals.<signal>.mapping` in a TeleScope YAML config, so a mapping
// written for TeleScope can be used here unchanged (parse the YAML yourself; this library has no YAML parser).
import { goJSON, goFormatG, type GoValue } from './gojson.js';
import { otlpToRecords, type Signal, type TelemetryRecord } from './otlp.js';

/** The types a rule can cast to (TeleScope's `cast`). */
export type CastType = 'string' | 'int' | 'uint' | 'float' | 'boolean' | 'timestamp' | 'object' | 'array' | 'any';
/** A constant in a rule (`value` or `default`). Use `bigint` for an integer that must stay a Go int (e.g. `1n`); an
 *  integral `number` is taken as an int as well, a fractional one as a float. */
export type MappingLiteral = string | number | bigint | boolean | MappingLiteral[] | { [key: string]: MappingLiteral };
/** An expanded rule: the first present `source` / `sources`, else `default`; or the constant `value`; then `cast`. */
export interface MappingRuleObject {
  source?: string;
  sources?: string[];
  default?: MappingLiteral;
  value?: MappingLiteral;
  cast?: CastType;
}
/** A rule: a source selector string (shorthand) or an expanded rule. */
export type MappingRule = string | MappingRuleObject;
/** Destination column -> rule. */
export type Mapping = Record<string, MappingRule>;
/** A ScopeDB row: column -> Go-typed value (absent columns are left out). */
export type Row = { [column: string]: GoValue };

/** The mapping config is invalid (TeleScope refuses such a config at startup). `errors` lists every problem. */
export class MappingConfigError extends Error {
  override name = 'MappingConfigError';
  constructor(readonly errors: string[]) { super(errors.join('; ')); }
}
/** A record could not be projected (TeleScope's `cast_failed`: that one row is dropped and counted). */
export class MappingError extends Error {
  override name = 'MappingError';
}

// ---------- selectors (mapping_plan.go sourceSelectors) ----------
type SelType = 'dynamic' | 'string' | 'timestamp' | 'int' | 'uint' | 'float' | 'boolean' | 'object' | 'array' | 'any' | 'int or float';
type Value = GoValue | undefined; // undefined: absent
type Getter = (r: TelemetryRecord, id: string | undefined) => Value;

const I64_MIN = -(1n << 63n), I64_MAX = (1n << 63n) - 1n, U64_MAX = (1n << 64n) - 1n;
const isObject = (v: unknown): v is { [key: string]: GoValue } => !!v && typeof v === 'object' && !Array.isArray(v);
const present = (v: Value): Value => (v === null ? undefined : v);

function path(key: string, ...nested: string[]): Getter {
  return (r) => {
    let cur: Value = r[key];
    for (const k of nested) { if (!isObject(cur)) return undefined; cur = cur[k]; }
    return present(cur);
  };
}
/** unixNanoStringToRFC3339 applied to a record field. */
const stamp = (key: string): Getter => (r) => { const v = r[key]; if (typeof v !== 'string') return undefined; return unixNanoStringToRFC3339(v) || undefined; };

const SELECTORS: Record<string, [SelType, Getter]> = {
  record: ['object', (r) => r],
  'record.id': ['string', (_r, id) => id],
  'resource.attributes': ['object', path('resource')],
  'resource.schema_url': ['string', path('resource_schema_url')],
  'resource.dropped_attributes_count': ['uint', path('resource_dropped_attributes_count')],
  'scope.name': ['string', path('scope', 'name')],
  'scope.version': ['string', path('scope', 'version')],
  'scope.attributes': ['object', path('scope', 'attributes')],
  'scope.schema_url': ['string', path('scope_schema_url')],
  'scope.dropped_attributes_count': ['uint', path('scope', 'dropped_attributes_count')],
  'log.timestamp': ['timestamp', stamp('timestamp_unix_nano')],
  'log.observed_timestamp': ['timestamp', stamp('observed_timestamp_unix_nano')],
  'log.timestamp_unix_nano': ['string', path('timestamp_unix_nano')],
  'log.observed_timestamp_unix_nano': ['string', path('observed_timestamp_unix_nano')],
  'log.trace_id': ['string', path('trace_id')],
  'log.span_id': ['string', path('span_id')],
  'log.event_name': ['string', path('event_name')],
  'log.severity_text': ['string', path('status')],
  'log.severity_number': ['int', path('severity_number')],
  'log.flags': ['uint', path('flags')],
  'log.dropped_attributes_count': ['uint', path('dropped_attributes_count')],
  'log.body': ['dynamic', path('body')],
  'log.message': ['string', path('message')],
  'log.attributes': ['object', path('attributes')],
  'span.trace_id': ['string', path('trace_id')],
  'span.span_id': ['string', path('span_id')],
  'span.parent_span_id': ['string', path('parent_span_id')],
  'span.trace_state': ['string', path('trace_state')],
  'span.flags': ['uint', path('flags')],
  'span.name': ['string', path('name')],
  'span.kind': ['string', path('kind')],
  'span.start_time': ['timestamp', stamp('start_time_unix_nano')],
  'span.end_time': ['timestamp', stamp('end_time_unix_nano')],
  'span.start_time_unix_nano': ['string', path('start_time_unix_nano')],
  'span.end_time_unix_nano': ['string', path('end_time_unix_nano')],
  'span.duration_ns': ['int', path('duration_ns')],
  'span.status.code': ['string', path('status_code')],
  'span.status.message': ['string', path('status_message')],
  'span.attributes': ['object', path('attributes')],
  'span.dropped_attributes_count': ['uint', path('dropped_attributes_count')],
  'span.events': ['array', path('events')],
  'span.dropped_events_count': ['uint', path('dropped_events_count')],
  'span.links': ['array', path('links')],
  'span.dropped_links_count': ['uint', path('dropped_links_count')],
  'metric.name': ['string', path('metric_name')],
  'metric.description': ['string', path('description')],
  'metric.unit': ['string', path('unit')],
  'metric.type': ['string', path('type')],
  'metric.metadata': ['object', path('metadata')],
  'metric.temporality': ['string', path('temporality')],
  'metric.is_monotonic': ['boolean', path('is_monotonic')],
  'datapoint.timestamp': ['timestamp', stamp('timestamp_unix_nano')],
  'datapoint.start_time': ['timestamp', stamp('start_timestamp_unix_nano')],
  'datapoint.timestamp_unix_nano': ['string', path('timestamp_unix_nano')],
  'datapoint.start_time_unix_nano': ['string', path('start_timestamp_unix_nano')],
  'datapoint.flags': ['uint', path('flags')],
  'datapoint.attributes': ['object', path('attributes')],
  'datapoint.value': ['int or float', path('value')],
  'datapoint.value_type': ['string', path('value_type')],
  'datapoint.int_value': ['int', path('int_value')],
  'datapoint.double_value': ['float', path('double_value')],
  'datapoint.number_value': ['float', path('number_value')],
  'datapoint.distribution': ['object', path('distribution')],
  'datapoint.exemplars': ['array', path('exemplars')],
};
/** Every source selector name TeleScope v0.4.1 knows (before any `["key"]` / `[index]` path). */
export const SOURCE_SELECTORS: readonly string[] = Object.keys(SELECTORS).sort();

function selectorSignal(base: string): Signal | '' {
  if (base.startsWith('log.')) return 'logs';
  if (base.startsWith('span.')) return 'traces';
  if (base.startsWith('metric.') || base.startsWith('datapoint.')) return 'metrics';
  return '';
}

type Step = { key: string } | { index: number };
/** parseSelectorPath: `base["key"][0]...` */
function parseSelectorPath(source: string): { base: string; steps: Step[] } {
  const value = source.trim();
  const start = value.indexOf('[');
  if (start < 0) return { base: value, steps: [] };
  const base = value.slice(0, start).trim();
  if (!base) throw new Error(`invalid source ${JSON.stringify(source)}: selector base is required`);
  const steps: Step[] = [];
  let pos = start;
  const ws = () => { while (pos < value.length && (value[pos] === ' ' || value[pos] === '\t')) pos++; };
  while (pos < value.length) {
    if (value[pos] !== '[') throw new Error(`invalid source ${JSON.stringify(source)}: expected '[' at offset ${pos}`);
    pos++; ws();
    if (pos === value.length) throw new Error(`invalid source ${JSON.stringify(source)}: unclosed '['`);
    if (value[pos] === '"') {
      const q = pos++;
      let escaped = false, closed = false;
      while (pos < value.length) {
        const c = value[pos++];
        if (escaped) { escaped = false; continue; }
        if (c === '\\') { escaped = true; continue; }
        if (c === '"') { closed = true; break; }
      }
      if (!closed) throw new Error(`invalid source ${JSON.stringify(source)}: unclosed string key`);
      let key: string;
      try { key = JSON.parse(value.slice(q, pos)); } catch { throw new Error(`invalid source ${JSON.stringify(source)}: invalid string key`); }
      steps.push({ key });
    } else {
      const s = pos;
      while (pos < value.length && value[pos]! >= '0' && value[pos]! <= '9') pos++;
      if (s === pos) throw new Error(`invalid source ${JSON.stringify(source)}: path segment must be a quoted key or non-negative index`);
      const index = Number(value.slice(s, pos));
      if (!Number.isSafeInteger(index)) throw new Error(`invalid source ${JSON.stringify(source)}: invalid array index`);
      steps.push({ index });
    }
    ws();
    if (pos === value.length || value[pos] !== ']') throw new Error(`invalid source ${JSON.stringify(source)}: expected ']'`);
    pos++; ws();
  }
  return { base, steps };
}

function compileGetter(signal: Signal, source: string): Getter {
  const { base, steps } = parseSelectorPath(source);
  if (!base) throw new Error('source is required');
  const expected = selectorSignal(base);
  if (expected && expected !== signal) throw new Error(`source ${JSON.stringify(source)} is only valid for ${expected}`);
  const sel = SELECTORS[base];
  if (!sel) throw new Error(`unsupported ${signal} source ${JSON.stringify(source)}`);
  const [type, get] = sel;
  if (!steps.length) return get;
  const first = steps[0]!;
  if (type === 'object' && 'index' in first) throw new Error(`source ${JSON.stringify(base)} produces an object and requires a string key`);
  if (type === 'array' && !('index' in first)) throw new Error(`source ${JSON.stringify(base)} produces an array and requires a numeric index`);
  if (type !== 'object' && type !== 'array' && type !== 'dynamic') throw new Error(`source ${JSON.stringify(base)} produces ${type} and cannot be indexed`);
  return (r, id) => {
    let cur = get(r, id);
    if (cur === undefined) return undefined;
    for (const st of steps) {
      if ('index' in st) {
        if (!Array.isArray(cur) || st.index >= cur.length) return undefined;
        cur = cur[st.index];
      } else {
        if (!isObject(cur)) return undefined;
        cur = cur[st.key];
      }
    }
    return present(cur);
  };
}
/** selectorTypeFor: the declared type of an unindexed selector; anything else is dynamic. */
const selectorTypeFor = (source: string): SelType => SELECTORS[source.trim()]?.[0] ?? 'dynamic';

// ---------- Go time formats ----------
/** time.Unix(0, nanos).UTC().Format(time.RFC3339Nano): fraction without trailing zeros, none when zero. */
export function formatRFC3339Nano(nanos: bigint): string {
  let secs = nanos / 1_000_000_000n, frac = nanos % 1_000_000_000n;
  if (frac < 0n) { frac += 1_000_000_000n; secs -= 1n; }
  const d = new Date(Number(secs) * 1000);
  const f = frac.toString().padStart(9, '0').replace(/0+$/, '');
  return `${d.toISOString().slice(0, 19)}${f ? `.${f}` : ''}Z`;
}
/** unixNanoStringToRFC3339: a decimal unix-nanosecond string -> RFC 3339 (UTC); '' when not a uint64 <= MaxInt64. */
export function unixNanoStringToRFC3339(raw: string): string {
  const t = raw.trim();
  if (!/^\d+$/.test(t)) return '';
  const n = BigInt(t);
  return n > I64_MAX ? '' : formatRFC3339Nano(n);
}
const RFC3339 = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|([+-])(\d{2}):(\d{2}))$/;
/** time.Parse(time.RFC3339Nano, s) -> unix nanoseconds, or undefined. */
function parseRFC3339(s: string): bigint | undefined {
  const m = RFC3339.exec(s);
  if (!m) return undefined;
  const [y, mo, d, h, mi, se] = m.slice(1, 7).map(Number) as [number, number, number, number, number, number];
  const daysIn = new Date(Date.UTC(2000, mo, 0)).getUTCDate() - (mo === 2 && !((y % 4 === 0 && y % 100 !== 0) || y % 400 === 0) ? 1 : 0);
  if (mo < 1 || mo > 12 || d < 1 || d > daysIn || h > 23 || mi > 59 || se > 59) return undefined;
  let off = 0;
  if (m[8] !== 'Z') {
    const oh = Number(m[10]), om = Number(m[11]);
    if (oh > 23 || om > 59) return undefined;
    off = (m[9] === '-' ? -1 : 1) * (oh * 3600 + om * 60);
  }
  const date = new Date(0);
  date.setUTCFullYear(y, mo - 1, d);
  date.setUTCHours(h, mi, se, 0);
  const secs = BigInt(date.getTime() / 1000 - off);
  return secs * 1_000_000_000n + BigInt((m[7] ?? '').padEnd(9, '0') || '0');
}

// ---------- casts (mapping_rule.go castMappingValue) ----------
/** selectorTypeForValue */
function typeOfValue(v: GoValue): SelType {
  switch (typeof v) {
    case 'string': return 'string';
    case 'boolean': return 'boolean';
    case 'bigint': return 'int';
    case 'number': return 'float';
  }
  if (Array.isArray(v)) return 'array';
  if (isObject(v)) return 'object';
  return 'dynamic';
}
const describe = (v: GoValue) => {
  let s: string;
  try { s = goJSON(v); } catch { s = String(v); }
  const cs = [...s];
  return cs.length <= 96 ? s : `${cs.slice(0, 93).join('')}...`;
};
const conversionError = (v: GoValue, target: CastType) => new MappingError(`${typeOfValue(v)} value ${describe(v)} cannot be converted to ${target}`);

/** mappingString */
export function castString(v: GoValue): string {
  if (typeof v === 'string') return v;
  if (typeof v === 'boolean') return String(v);
  if (typeof v === 'bigint') return v.toString();
  if (typeof v === 'number') { if (!Number.isFinite(v)) throw new MappingError('non-finite float'); return goFormatG(v); }
  return goJSON(v);
}
/** mappingInt */
export function castInt(v: GoValue): bigint {
  if (typeof v === 'string') {
    const t = v.trim();
    if (!/^[+-]?\d+$/.test(t)) throw new MappingError(`string ${JSON.stringify(v)} cannot be converted to int`);
    const n = BigInt(t);
    if (n < I64_MIN || n > I64_MAX) throw new MappingError('value out of range');
    return n;
  }
  if (typeof v === 'bigint') { if (v < I64_MIN || v > I64_MAX) throw new MappingError('value exceeds int64'); return v; }
  if (typeof v === 'number') {
    if (!Number.isFinite(v) || Math.trunc(v) !== v || v < -(2 ** 63) || v >= 2 ** 63) throw new MappingError('value is not an int64');
    return BigInt(v);
  }
  throw new MappingError('expected a number or numeric string');
}
/** mappingUInt */
export function castUInt(v: GoValue): bigint {
  if (typeof v === 'string') {
    const t = v.trim();
    if (!/^\d+$/.test(t) || BigInt(t) > U64_MAX) throw new MappingError(`string ${JSON.stringify(v)} cannot be converted to uint`);
    return BigInt(t);
  }
  if (typeof v === 'bigint') { if (v < 0n) throw new MappingError('value is negative'); if (v > U64_MAX) throw new MappingError('value exceeds uint64'); return v; }
  if (typeof v === 'number') {
    if (!Number.isFinite(v) || Math.trunc(v) !== v || v < 0 || v >= 2 ** 64) throw new MappingError('value is not a uint64');
    return BigInt(v);
  }
  throw new MappingError('expected a number or numeric string');
}
/** mappingFloat (decimal strings only; Go's hexadecimal float syntax is not accepted) */
export function castFloat(v: GoValue): number {
  let n: number;
  if (typeof v === 'string') {
    const t = v.trim();
    if (!/^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$/.test(t)) throw new MappingError(`string ${JSON.stringify(v)} cannot be converted to float`);
    n = Number(t);
  } else if (typeof v === 'bigint') n = Number(v);
  else if (typeof v === 'number') n = v;
  else throw new MappingError('expected a number or numeric string');
  if (!Number.isFinite(n)) throw new MappingError('non-finite float');
  return n;
}
const TRUE = new Set(['1', 't', 'T', 'TRUE', 'true', 'True']), FALSE = new Set(['0', 'f', 'F', 'FALSE', 'false', 'False']);
/** mappingBoolean */
export function castBoolean(v: GoValue): boolean {
  if (typeof v === 'boolean') return v;
  if (typeof v === 'string') {
    const t = v.trim();
    if (TRUE.has(t)) return true;
    if (FALSE.has(t)) return false;
    throw new MappingError(`string ${JSON.stringify(v)} cannot be converted to boolean`);
  }
  throw new MappingError('expected a boolean or boolean string');
}
/** mappingTimestamp: RFC 3339 or unix nanoseconds (string or integer) -> RFC 3339 (UTC). */
export function castTimestamp(v: GoValue): string {
  if (typeof v === 'string') {
    const t = v.trim();
    const parsed = parseRFC3339(t);
    if (parsed !== undefined) return formatRFC3339Nano(parsed);
    if (/^[+-]?\d+$/.test(t)) { const n = BigInt(t); if (n >= I64_MIN && n <= I64_MAX) return formatRFC3339Nano(n); }
    throw new MappingError('expected RFC3339 or Unix nanoseconds');
  }
  if (typeof v === 'bigint') {
    if (v > I64_MAX) throw new MappingError('value exceeds int64');
    if (v < I64_MIN) throw new MappingError('expected RFC3339 or Unix nanoseconds');
    return formatRFC3339Nano(v);
  }
  throw new MappingError('expected RFC3339 or Unix nanoseconds');
}
/** castMappingValue */
export function castValue(v: GoValue, target: CastType): GoValue {
  switch (target) {
    case 'string': return castString(v);
    case 'int': return castInt(v);
    case 'uint': return castUInt(v);
    case 'float': return castFloat(v);
    case 'boolean': return castBoolean(v);
    case 'timestamp': return castTimestamp(v);
    case 'object': if (typeOfValue(v) !== 'object') throw new MappingError('expected an object'); return v;
    case 'array': if (typeOfValue(v) !== 'array') throw new MappingError('expected an array'); return v;
    case 'any': return v;
  }
}
const CASTS: readonly string[] = ['string', 'int', 'uint', 'float', 'boolean', 'timestamp', 'object', 'array', 'any'];

/** mappingCastPossible */
function castPossible(source: SelType, target: CastType): boolean {
  if (target === 'any' || source === 'dynamic' || source === 'int or float' || source === target || target === 'string') return true;
  switch (target) {
    case 'int': case 'uint': case 'float': return ['string', 'int', 'uint', 'float'].includes(source);
    case 'boolean': return source === 'string' || source === 'boolean';
    case 'timestamp': return ['string', 'int', 'uint', 'timestamp'].includes(source);
    default: return false;
  }
}

/** A rule's constant -> its Go value: integral numbers become int64 (bigint), as YAML integers do in Go. */
function literal(v: MappingLiteral, where: string): GoValue {
  if (v === null || v === undefined) throw new Error(`${where} cannot be null; null values are omitted`);
  if (typeof v === 'number') {
    if (!Number.isFinite(v)) throw new Error(`${where} is not JSON-compatible: non-finite float`);
    return Number.isInteger(v) && v >= -(2 ** 63) && v < 2 ** 63 ? BigInt(v) : v;
  }
  if (typeof v === 'string' || typeof v === 'boolean' || typeof v === 'bigint') return v;
  if (Array.isArray(v)) return v.map((x) => literal(x, where));
  if (typeof v === 'object') return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, literal(x, where)]));
  throw new Error(`${where} is not JSON-compatible`);
}

// ---------- rules and plans ----------
type Evaluate = (r: TelemetryRecord, id: string | undefined) => Value;
const RULE_FIELDS = new Set(['source', 'sources', 'cast', 'default', 'value']);

/** compileMappingRule */
function compileRule(signal: Signal, configured: MappingRule): { evaluate: Evaluate; needsId: boolean } {
  const rule: MappingRuleObject = typeof configured === 'string' ? { source: configured } : configured;
  if (!rule || typeof rule !== 'object' || Array.isArray(rule)) throw new Error('mapping rule must be a source selector string or an object');
  for (const k of Object.keys(rule)) if (!RULE_FIELDS.has(k)) throw new Error(`unknown mapping rule field ${JSON.stringify(k)}`);
  const has = (k: keyof MappingRuleObject) => Object.hasOwn(rule, k) && rule[k] !== undefined;
  const source = typeof rule.source === 'string' ? rule.source.trim() : rule.source;
  const cast = typeof rule.cast === 'string' ? (rule.cast.trim().toLowerCase() as CastType) : rule.cast;
  let sources: string[] | undefined;
  if (has('sources')) {
    if (!Array.isArray(rule.sources)) throw new Error('sources must be a list of selectors');
    sources = rule.sources.map((s, i) => { const t = typeof s === 'string' ? s.trim() : ''; if (!t) throw new Error(`sources[${i}] is empty`); return t; });
  }
  if (has('source') && (typeof source !== 'string' || !source)) throw new Error('source is empty');
  if (sources && !sources.length) throw new Error('sources must contain at least one selector');
  if (has('source') && sources) throw new Error('source and sources cannot be used together');
  if (!has('source') && !sources && !has('value')) throw new Error('source, sources, or value is required');
  if (has('value') && (has('source') || sources || has('default'))) throw new Error('value cannot be combined with source, sources, or default');
  if (Object.hasOwn(rule, 'default') && rule.default === null) throw new Error('default cannot be null; null values are omitted');
  if (Object.hasOwn(rule, 'value') && rule.value === null) throw new Error('value cannot be null; null values are omitted');
  if (cast !== undefined && !CASTS.includes(cast)) throw new Error(`unsupported cast ${JSON.stringify(rule.cast)}; choose string, int, uint, float, boolean, timestamp, object, array, or any`);

  let value = has('value') ? literal(rule.value!, 'value') : undefined;
  let dflt = has('default') ? literal(rule.default!, 'default') : undefined;
  const srcs = sources ?? (has('source') ? [source as string] : []);
  const getters = srcs.map((s) => compileGetter(signal, s));
  const inputTypes: SelType[] = value !== undefined ? [typeOfValue(value)] : [...srcs.map(selectorTypeFor), ...(dflt !== undefined ? [typeOfValue(dflt)] : [])];
  if (cast) {
    for (const t of inputTypes) if (!castPossible(t, cast)) throw new Error(`cannot cast ${t} to ${cast}`);
    try { if (value !== undefined) value = castValue(value, cast); } catch { throw new Error(`value: ${conversionError(value!, cast).message}`); }
    try { if (dflt !== undefined) dflt = castValue(dflt, cast); } catch { throw new Error(`default: ${conversionError(dflt!, cast).message}`); }
  }
  const fallback = value ?? dflt;
  const needsId = srcs.some((s) => parseSelectorPath(s).base === 'record.id');
  return {
    needsId,
    evaluate: (r, id) => {
      for (const g of getters) {
        const v = g(r, id);
        if (v === undefined) continue;
        if (!cast) return v;
        try { return castValue(v, cast); } catch { throw conversionError(v, cast); }
      }
      return fallback;
    },
  };
}

const COLUMN = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** A compiled mapping for one signal (TeleScope's mappingPlan). */
export interface MappingPlan {
  readonly signal: Signal;
  /** Destination columns, sorted. */
  readonly columns: readonly string[];
  /** A telemetry record -> its row. Throws MappingError when a cast fails (TeleScope drops that row). */
  project(record: TelemetryRecord): Promise<Row>;
}

/** compileMappingPlan: validates `mapping` for `signal`. Throws MappingConfigError listing every problem. */
export function compileMapping(signal: Signal, mapping: Mapping): MappingPlan {
  const errors: string[] = [];
  if (!mapping || typeof mapping !== 'object' || !Object.keys(mapping).length) errors.push('at least one destination column is required');
  const cols: { name: string; evaluate: Evaluate }[] = [];
  let needsId = false;
  for (const name of Object.keys(mapping ?? {}).sort()) {
    let ok = true;
    if (!COLUMN.test(name)) { errors.push(`destination column ${JSON.stringify(name)} must be an unquoted ScopeDB identifier`); ok = false; }
    try {
      const c = compileRule(signal, mapping[name]!);
      if (ok) { cols.push({ name, evaluate: c.evaluate }); needsId ||= c.needsId; }
    } catch (e) {
      errors.push(`column ${JSON.stringify(name)}: ${(e as Error).message}`);
    }
  }
  if (errors.length) throw new MappingConfigError(errors);
  return {
    signal,
    columns: cols.map((c) => c.name),
    async project(record) {
      const id = needsId ? await recordId(signal, record) : undefined;
      const row: Row = {};
      for (const c of cols) {
        let v: Value;
        try { v = c.evaluate(record, id); } catch (e) {
          if (e instanceof MappingError) throw new MappingError(`column ${JSON.stringify(c.name)}: ${e.message}`);
          throw e;
        }
        if (v !== undefined && v !== null) row[c.name] = v;
      }
      return row;
    },
  };
}

/** recordID: hex sha256 of `<signal>\0` + json.Marshal(record) (TeleScope's deterministic row_id). */
export async function recordId(signal: Signal, record: TelemetryRecord): Promise<string | undefined> {
  let json: string;
  try { json = goJSON(record); } catch { return undefined; }
  const d = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(`${signal}\0${json}`));
  return [...new Uint8Array(d)].map((b) => b.toString(16).padStart(2, '0')).join('');
}

/** The result of converting one OTLP request. */
export interface RowsResult {
  rows: Row[];
  /** Records that failed the mapping and were dropped (TeleScope: cast_failed). */
  failed: number;
  /** The first few failure messages. */
  errors: string[];
}

/** Records -> rows by `plan`; rows that fail the mapping are counted, not thrown (as TeleScope does). */
export async function projectRecords(plan: MappingPlan, records: TelemetryRecord[]): Promise<RowsResult> {
  const rows: Row[] = [], errors: string[] = [];
  let failed = 0;
  for (const r of records) {
    try { rows.push(await plan.project(r)); } catch (e) {
      if (!(e instanceof MappingError)) throw e;
      failed++;
      if (errors.length < 5) errors.push(e.message);
    }
  }
  return { rows, failed, errors };
}

/** OTLP/HTTP JSON body -> rows, by `plan`. Throws OtlpDecodeError for a malformed body. */
export async function otlpToRows(plan: MappingPlan, body: unknown): Promise<RowsResult> {
  return projectRecords(plan, otlpToRecords(plan.signal, body));
}
