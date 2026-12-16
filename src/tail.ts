// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
//
// Tail consumer adapter: the TraceItems a Worker's `tail()` handler receives -> an OTLP/HTTP JSON logs request, which
// then goes through the mapping like any other OTLP body. Per trace item it makes one log record per:
//   - console.* call at or above `minLevel` (default: all levels);
//   - reported exception (event name "exception", with exception.type / .message / .stacktrace);
//   - invocation whose outcome is not "ok" and that reported no exception (e.g. exceededCpu, canceled).
// Attributes follow OpenTelemetry semantic conventions where one exists (http.request.method, url.path,
// http.response.status_code, server.address, rpc.method, messaging.destination.name, exception.*), and use the
// `cloudflare.` prefix otherwise. trace_id / span_id come from the request's W3C `traceparent` header, if any.
//
// Privacy: the URL query string is dropped unless `includeQueryString` is set (it often carries tokens and personal
// data). Nothing else is redacted by default: pass `transform` to filter or redact messages and attributes.

/** An attribute value; an integral number is written as an OTLP intValue, any other number as a doubleValue. */
export type AttributeValue = string | number | boolean;

/** A log record before it is written as OTLP; what `transform` receives and returns. */
export interface TailLogRecord {
  kind: 'log' | 'exception' | 'outcome';
  /** Unix milliseconds. */
  timeMs: number;
  severityNumber: number;
  severityText: string;
  message: string;
  attributes: Record<string, AttributeValue>;
  /** Event name; "exception" for exceptions. */
  eventName?: string;
  traceId?: string;
  spanId?: string;
}

export interface TailItemContext {
  scriptName: string;
  service: string;
  version?: string;
  /** The trace item as received. */
  item: Readonly<Record<string, unknown>>;
}

export type ConsoleLevel = 'debug' | 'info' | 'warn' | 'error';

export interface TailOptions {
  /** service.name: a fixed name, a scriptName -> service map, or a function. Default: the script name. */
  serviceName?: string | Record<string, string> | ((scriptName: string) => string);
  /** deployment.environment.name of the resource (left out when not set). */
  environment?: string;
  /** Extra resource attributes (they override the computed ones). */
  resourceAttributes?: Record<string, AttributeValue>;
  /** Lowest console level kept, or "off" for none. Default "debug" (everything). */
  minLevel?: ConsoleLevel | 'off';
  /** Keep the query string as `url.query`. Default false: it is dropped. */
  includeQueryString?: boolean;
  /** Message cut (UTF-8 bytes), default 4096; a cut record gets `log.truncated: true`. */
  maxMessageBytes?: number;
  /** exception.stacktrace cut (UTF-8 bytes), default 8192. */
  maxStackBytes?: number;
  /** Console lines read per trace item, default 256. */
  maxLogsPerItem?: number;
  /** Exceptions read per trace item, default 8. */
  maxExceptionsPerItem?: number;
  /**
   * Filter / redact hook, called for every record before the message is cut. Return the record (changed or not) to
   * keep it, or null / undefined / false to drop it.
   */
  transform?: (record: TailLogRecord, context: TailItemContext) => TailLogRecord | null | undefined | false;
  /** Instrumentation scope name, default "telescope-workers/tail". */
  scopeName?: string;
  /** observedTimeUnixNano (unix ms), default Date.now(). */
  now?: number;
}

/** An OTLP/HTTP JSON logs export request. */
export interface OtlpLogsRequest {
  resourceLogs: { resource: { attributes: OtlpKeyValue[] }; scopeLogs: { scope: { name: string }; logRecords: object[] }[] }[];
}
export interface OtlpKeyValue {
  key: string;
  value: { stringValue: string } | { boolValue: boolean } | { intValue: string } | { doubleValue: number };
}

const SEVERITY: Record<string, [number, string]> = { debug: [5, 'DEBUG'], info: [9, 'INFO'], log: [9, 'INFO'], warn: [13, 'WARN'], error: [17, 'ERROR'] };
const RANK: Record<string, number> = { debug: 0, info: 1, log: 1, warn: 2, error: 3, off: Infinity };
const ERROR: [number, string] = [17, 'ERROR'], WARN: [number, string] = [13, 'WARN'];
/** Outcomes that mean the client went away rather than the code failing: WARN. Other non-ok outcomes: ERROR. */
const WARN_OUTCOMES = new Set(['canceled', 'responseStreamDisconnected', 'clientDisconnected']);
const METHODS = new Set(['GET', 'HEAD', 'POST', 'PUT', 'DELETE', 'CONNECT', 'OPTIONS', 'TRACE', 'PATCH', 'QUERY']);

type Obj = Record<string, any>; // eslint-disable-line @typescript-eslint/no-explicit-any
const isObj = (v: unknown): v is Obj => !!v && typeof v === 'object';
const str = (v: unknown, max: number) => (typeof v === 'string' ? v.slice(0, max) : undefined);
const ms = (v: unknown) => (typeof v === 'number' && Number.isFinite(v) && v > 0 && v < 1e14 ? Math.trunc(v) : undefined);

/** At most `max` UTF-8 bytes; a character split by the cut is dropped. */
export function cutBytes(text: string, max: number): { text: string; truncated: boolean } {
  const b = new TextEncoder().encode(text);
  if (b.length <= max) return { text, truncated: false };
  return { text: new TextDecoder().decode(b.subarray(0, max)).replace(/�$/, ''), truncated: true };
}
/** A console argument as text: strings as is, everything else as JSON when possible. */
function argText(v: unknown): string {
  if (typeof v === 'string') return v;
  if (v === undefined) return 'undefined';
  if (typeof v === 'bigint') return String(v);
  try {
    const j = JSON.stringify(v, (_k, x) => (typeof x === 'bigint' ? String(x) : x));
    return j === undefined ? String(v) : j;
  } catch { return String(v); }
}
/** W3C traceparent (version 00) -> ids; {} when absent, malformed or all zeros. */
export function parseTraceparent(tp: unknown): { traceId?: string; spanId?: string } {
  const m = /^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$/.exec(typeof tp === 'string' ? tp.trim().toLowerCase() : '');
  if (!m || /^0+$/.test(m[1]!) || /^0+$/.test(m[2]!)) return {};
  return { traceId: m[1], spanId: m[2] };
}
function header(h: unknown, name: string): unknown {
  if (!isObj(h)) return undefined;
  if (typeof h.get === 'function') { try { return h.get(name) ?? undefined; } catch { return undefined; } }
  for (const k of Object.keys(h).slice(0, 200)) if (k.toLowerCase() === name) return h[k];
  return undefined;
}

/** What a trace item says about its invocation: attributes every record of it carries, its trace, a short label. */
function invocation(it: Obj, o: TailOptions) {
  const e: Obj = isObj(it.event) ? it.event : {}, a: Record<string, AttributeValue> = {};
  let type = 'other', label = '', trace: { traceId?: string; spanId?: string } = {};
  if (isObj(e.request)) {
    type = 'fetch';
    const raw = typeof e.request.method === 'string' ? e.request.method.toUpperCase() : '';
    const method = METHODS.has(raw) ? raw : '_OTHER';
    a['http.request.method'] = method;
    let path = '';
    try {
      const u = new URL(String(e.request.url));
      path = u.pathname;
      a['url.scheme'] = u.protocol.replace(/:$/, '');
      a['server.address'] = u.hostname;
      if (o.includeQueryString && u.search.length > 1) a['url.query'] = u.search.slice(1);
    } catch {
      const s = String(e.request.url ?? '');
      path = s.split(/[?#]/)[0]!;
      if (o.includeQueryString) { const q = /\?([^#]*)/.exec(s)?.[1]; if (q) a['url.query'] = q; }
    }
    a['url.path'] = path;
    const status = e.response?.status;
    if (typeof status === 'number' && Number.isInteger(status)) a['http.response.status_code'] = status;
    trace = parseTraceparent(header(e.request.headers, 'traceparent'));
    label = `${method} ${path}`;
  } else if (typeof e.cron === 'string') {
    type = 'scheduled'; a['cloudflare.cron'] = e.cron.slice(0, 64); label = `scheduled ${e.cron.slice(0, 64)}`;
  } else if (typeof e.queue === 'string') {
    type = 'queue'; a['messaging.destination.name'] = e.queue.slice(0, 128); label = `queue ${e.queue.slice(0, 128)}`;
  } else if (typeof e.rpcMethod === 'string') {
    type = 'rpc'; a['rpc.method'] = e.rpcMethod.slice(0, 128); label = `rpc ${e.rpcMethod.slice(0, 128)}`;
  } else if (typeof e.mailFrom === 'string') {
    type = 'email'; label = 'email'; // the addresses are left out
  } else if (isObj(e.getWebSocketEvent) || typeof e.webSocketEventType === 'string') {
    type = 'websocket';
    const w = str(e.getWebSocketEvent?.webSocketEventType ?? e.webSocketEventType, 32);
    if (w) a['cloudflare.websocket.event_type'] = w;
    label = w ? `websocket ${w}` : 'websocket';
  } else if (e.scheduledTime !== undefined) {
    type = 'alarm'; label = 'alarm';
  } else if (Array.isArray(e.consumedEvents)) {
    type = 'tail'; label = 'tail';
  }
  const outcome = str(it.outcome, 64) ?? 'unknown';
  Object.assign(a, { 'cloudflare.event.type': type, 'cloudflare.outcome': outcome });
  const model = str(it.executionModel, 32), entry = str(it.entrypoint, 128);
  if (model) a['cloudflare.execution_model'] = model;
  if (entry) a['cloudflare.entrypoint'] = entry;
  if (it.truncated === true) a['cloudflare.tail.truncated'] = true;
  return { attrs: a, trace, label: label || type, outcome, at: ms(it.eventTimestamp) };
}

function kv(key: string, v: AttributeValue): OtlpKeyValue {
  if (typeof v === 'boolean') return { key, value: { boolValue: v } };
  if (typeof v === 'number') return Number.isSafeInteger(v) ? { key, value: { intValue: String(v) } } : { key, value: { doubleValue: v } };
  return { key, value: { stringValue: String(v) } };
}
const kvs = (o: Record<string, AttributeValue>) =>
  Object.entries(o).filter(([, v]) => v !== undefined && v !== null && (typeof v !== 'number' || Number.isFinite(v))).map(([k, v]) => kv(k, v));
const nanos = (t: number) => (BigInt(Math.trunc(t)) * 1_000_000n).toString();

function serviceOf(script: string, s: TailOptions['serviceName']): string {
  if (typeof s === 'string' && s) return s;
  if (typeof s === 'function') return s(script) || script;
  if (s && typeof s === 'object' && typeof s[script] === 'string') return s[script]!;
  return script;
}

/**
 * Tail consumer trace items -> one OTLP/HTTP JSON logs request (one resource per script and version), or null when
 * nothing is left to write.
 */
export function tailToOtlpLogs(items: readonly unknown[], o: TailOptions = {}): OtlpLogsRequest | null {
  const now = o.now ?? Date.now();
  const maxMsg = o.maxMessageBytes ?? 4096, maxStack = o.maxStackBytes ?? 8192, min = RANK[o.minLevel ?? 'debug'] ?? 0;
  const groups = new Map<string, { resource: Record<string, AttributeValue>; records: object[] }>();
  for (const raw of Array.isArray(items) ? items : []) {
    if (!isObj(raw)) continue;
    const it = raw as Obj;
    const script = typeof it.scriptName === 'string' && it.scriptName ? it.scriptName : 'unknown';
    const service = serviceOf(script, o.serviceName);
    const sv: Obj = isObj(it.scriptVersion) ? it.scriptVersion : {};
    const versionId = str(sv.id, 128), versionTag = str(sv.tag, 128);
    const version = versionTag || versionId || undefined;
    const context: TailItemContext = { scriptName: script, service, version, item: it };
    const inv = invocation(it, o);
    const records: object[] = [];
    const push = (r: TailLogRecord) => {
      const kept = o.transform ? o.transform(r, context) : r;
      if (!kept) return;
      const c = cutBytes(String(kept.message ?? ''), maxMsg);
      const attributes = { ...kept.attributes, ...(c.truncated ? { 'log.truncated': true } : {}) };
      const tr = {
        ...(typeof kept.traceId === 'string' && /^[0-9a-f]{32}$/.test(kept.traceId) ? { traceId: kept.traceId } : {}),
        ...(typeof kept.spanId === 'string' && /^[0-9a-f]{16}$/.test(kept.spanId) ? { spanId: kept.spanId } : {}),
      };
      records.push({
        timeUnixNano: nanos(kept.timeMs), observedTimeUnixNano: nanos(now), severityNumber: kept.severityNumber, severityText: kept.severityText,
        ...(kept.eventName ? { eventName: kept.eventName } : {}), body: { stringValue: c.text }, attributes: kvs(attributes), ...tr,
      });
    };
    const base = (kind: TailLogRecord['kind'], at: number | undefined, [sev, sevText]: [number, string], message: string, attrs: Record<string, AttributeValue>): TailLogRecord => ({
      kind, timeMs: at ?? inv.at ?? now, severityNumber: sev, severityText: sevText, message,
      attributes: { 'cloudflare.tail.kind': kind, ...inv.attrs, ...attrs }, ...inv.trace,
    });

    const xs = (Array.isArray(it.exceptions) ? it.exceptions : []).filter(isObj);
    for (const x of xs.slice(0, o.maxExceptionsPerItem ?? 8)) {
      const name = str(x.name, 128) || 'Error';
      const msg = typeof x.message === 'string' ? x.message : argText(x.message);
      const r = base('exception', ms(x.timestamp), ERROR, `${name}: ${msg}`, {
        'exception.type': name, 'exception.message': msg, ...(typeof x.stack === 'string' && x.stack ? { 'exception.stacktrace': x.stack } : {}),
      });
      r.eventName = 'exception';
      push(r);
    }
    if (inv.outcome !== 'ok' && !xs.length) {
      push(base('outcome', undefined, WARN_OUTCOMES.has(inv.outcome) ? WARN : ERROR, `${inv.outcome}: ${inv.label}`, {}));
    }
    if (min !== Infinity) {
      for (const l of (Array.isArray(it.logs) ? it.logs : []).slice(0, o.maxLogsPerItem ?? 256)) {
        if (!isObj(l)) continue;
        const sev = SEVERITY[l.level], rank = RANK[l.level];
        if (!sev || rank === undefined || rank < min) continue;
        const parts = Array.isArray(l.message) ? l.message.slice(0, 32).map((v: unknown) => argText(v)) : [argText(l.message)];
        push(base('log', ms(l.timestamp), sev, parts.join(' '), { 'cloudflare.console.level': l.level }));
      }
    }
    if (!records.length) continue;
    const key = `${service}\0${version ?? ''}\0${script}`;
    let g = groups.get(key);
    if (!g) {
      g = {
        resource: {
          'service.name': service, ...(version ? { 'service.version': version } : {}),
          'cloud.provider': 'cloudflare', 'faas.name': script, ...(versionId ? { 'faas.version': versionId } : {}),
          ...(o.environment ? { 'deployment.environment.name': o.environment } : {}), ...o.resourceAttributes,
        },
        records: [],
      };
      groups.set(key, g);
    }
    g.records.push(...records);
  }
  if (!groups.size) return null;
  const scope = { name: o.scopeName ?? 'telescope-workers/tail' };
  // exception.message / exception.stacktrace are bounded after the hook, as the message is
  for (const g of groups.values()) for (const r of g.records as { attributes: OtlpKeyValue[] }[]) {
    for (const a of r.attributes) {
      const limit = a.key === 'exception.stacktrace' ? maxStack : a.key === 'exception.message' ? maxMsg : 0;
      if (limit && 'stringValue' in a.value) a.value = { stringValue: cutBytes(a.value.stringValue, limit).text };
    }
  }
  return { resourceLogs: [...groups.values()].map((g) => ({ resource: { attributes: kvs(g.resource) }, scopeLogs: [{ scope, logRecords: g.records }] })) };
}
