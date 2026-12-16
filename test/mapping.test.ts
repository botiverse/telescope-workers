// The mapping engine: rule forms, selectors, casts and config errors, as TeleScope v0.4.1 defines them
// (mapping_rule.go, mapping_plan.go), and the Go formats the output depends on.
import { describe, expect, it } from 'vitest';
import { goJSON, goFormatG } from '../src/gojson';
import {
  castBoolean, castFloat, castInt, castString, castTimestamp, castUInt, compileMapping, MappingConfigError, otlpToRows,
  unixNanoStringToRFC3339, type Mapping,
} from '../src/mapping';
import { otlpToRecords, OtlpDecodeError } from '../src/otlp';

const LOG = {
  resourceLogs: [{
    resource: { attributes: [
      { key: 'service.name', value: { stringValue: 'api' } },
      { key: 'host.ip', value: { arrayValue: { values: [{ stringValue: '10.0.0.1' }, { stringValue: '10.0.0.2' }] } } },
      { key: 'retries', value: { intValue: '3' } },
      { key: 'ratio', value: { doubleValue: 1234567.5 } },
    ] },
    scopeLogs: [{ scope: { name: 'lib' }, logRecords: [{
      timeUnixNano: '1764835200120000000', severityNumber: 'SEVERITY_NUMBER_WARN', severityText: 'WARN', body: { stringValue: 'hi' },
      attributes: [{ key: 'code', value: { stringValue: '404' } }, { key: 'ok', value: { stringValue: 'true' } }, { key: 'nested', value: { kvlistValue: { values: [{ key: 'a', value: { intValue: 1 } }] } } }],
    }] }],
  }],
};
const map = async (mapping: Mapping, body: unknown = LOG) => otlpToRows(compileMapping('logs', mapping), body);

describe('rules', () => {
  it('shorthand, source, sources with fallback, default, value', async () => {
    const { rows } = await map({
      msg: 'log.message',
      svc: { source: 'resource.attributes["service.name"]' },
      first: { sources: ['resource.attributes["missing"]', 'scope.name'] },
      dflt: { source: 'resource.attributes["missing"]', default: 'none' },
      konst: { value: 'v1' },
      absent: 'resource.attributes["missing"]',
    });
    expect(rows[0]).toEqual({ msg: 'hi', svc: 'api', first: 'lib', dflt: 'none', konst: 'v1' });
  });
  it('array index and nested key paths', async () => {
    const { rows } = await map({
      ip0: 'resource.attributes["host.ip"][0]', ip9: 'resource.attributes["host.ip"][9]',
      ip: { sources: ['resource.attributes["nope"][0]', 'resource.attributes["host.ip"]'], cast: 'string' },
      a: 'log.attributes["nested"]["a"]',
    });
    expect(rows[0]).toEqual({ ip0: '10.0.0.1', ip: '["10.0.0.1","10.0.0.2"]', a: 1n });
  });
  it('casts', async () => {
    const { rows } = await map({
      code: { source: 'log.attributes["code"]', cast: 'int' },
      ucode: { source: 'log.attributes["code"]', cast: 'uint' },
      fcode: { source: 'log.attributes["code"]', cast: 'float' },
      ok: { source: 'log.attributes["ok"]', cast: 'boolean' },
      ratio: { source: 'resource.attributes["ratio"]', cast: 'string' },
      sev: { source: 'log.severity_number', cast: 'string' },
      ts: { source: 'log.timestamp_unix_nano', cast: 'timestamp' },
      obj: { source: 'log.attributes["nested"]', cast: 'object' },
      dint: { source: 'resource.attributes["missing"]', default: 7, cast: 'string' },
    });
    expect(rows[0]).toEqual({ code: 404n, ucode: 404n, fcode: 404, ok: true, ratio: '1.2345675e+06', sev: '13', ts: '2025-12-04T08:00:00.12Z', obj: { a: 1n }, dint: '7' });
  });
  it('a failed cast drops that row only (cast_failed) and is counted', async () => {
    const two = { resourceLogs: [{ scopeLogs: [{ logRecords: [{ attributes: [{ key: 'n', value: { stringValue: 'x' } }] }, { attributes: [{ key: 'n', value: { intValue: '2' } }] }] }] }] };
    const r = await map({ n: { source: 'log.attributes["n"]', cast: 'int' } }, two);
    expect(r.rows).toEqual([{ n: 2n }]);
    expect(r.failed).toBe(1);
    expect(r.errors[0]).toContain('column "n": string value "x" cannot be converted to int');
  });
  it('record and record.id', async () => {
    const { rows } = await map({ id: 'record.id', r: 'record' });
    expect(rows[0]!.id).toMatch(/^[0-9a-f]{64}$/);
    expect(goJSON(rows[0]!.r)).toBe(goJSON(otlpToRecords('logs', LOG)[0]!));
  });
});

describe('config errors (all reported at once)', () => {
  const errs = (signal: 'logs' | 'traces', m: unknown) => {
    try { compileMapping(signal, m as Mapping); } catch (e) { expect(e).toBeInstanceOf(MappingConfigError); return (e as MappingConfigError).errors; }
    return [];
  };
  it('rejects bad rules', () => {
    const e = errs('logs', {
      'bad-name': 'log.message',
      wrong_signal: 'span.name',
      unknown: 'log.mesage',
      both: { source: 'log.message', sources: ['log.message'] },
      neither: { cast: 'string' },
      value_and_default: { value: 'x', default: 'y' },
      bad_cast: { source: 'log.message', cast: 'date' },
      impossible: { source: 'log.attributes', cast: 'int' },
      index_object: 'log.attributes[0]',
      key_string: 'log.message["x"]',
      extra: { source: 'log.message', foo: 1 },
      bad_value: { value: 'abc', cast: 'int' },
    });
    expect(e).toHaveLength(12);
    expect(e.join('\n')).toMatch(/only valid for traces/);
    expect(e.join('\n')).toMatch(/unsupported logs source "log.mesage"/);
    expect(errs('traces', {})).toEqual(['at least one destination column is required']);
  });
});

describe('casts (Go semantics)', () => {
  it('string', () => {
    expect([castString(true), castString(10n), castString(1e21), castString(0.000001), castString({ b: 1n, a: [1.5] })]).toEqual(['true', '10', '1e+21', '1e-06', '{"a":[1.5],"b":1}']);
    expect(() => castString(NaN)).toThrow();
  });
  it('int / uint / float / boolean', () => {
    expect([castInt(' -5 '), castInt('+5'), castInt(3), castInt(9223372036854775807n)]).toEqual([-5n, 5n, 3n, 9223372036854775807n]);
    expect(() => castInt(9223372036854775808n)).toThrow();
    expect(() => castInt(1.5)).toThrow();
    expect(() => castUInt('-1')).toThrow();
    expect(() => castUInt(-1n)).toThrow();
    expect(castUInt('18446744073709551615')).toBe(18446744073709551615n);
    expect([castFloat('1e3'), castFloat(2n), castFloat('.5')]).toEqual([1000, 2, 0.5]);
    expect(() => castFloat('1e400')).toThrow();
    expect([castBoolean('T'), castBoolean('0'), castBoolean(false)]).toEqual([true, false, false]);
    expect(() => castBoolean('yes')).toThrow();
  });
  it('timestamp', () => {
    expect(castTimestamp('2025-12-04T09:00:00.5+01:00')).toBe('2025-12-04T08:00:00.5Z');
    expect(castTimestamp('1000')).toBe('1970-01-01T00:00:00.000001Z');
    expect(castTimestamp(-1n)).toBe('1969-12-31T23:59:59.999999999Z');
    expect(() => castTimestamp('2025-02-30T00:00:00Z')).toThrow();
    expect(() => castTimestamp(1.5)).toThrow();
  });
});

describe('OTLP decoding', () => {
  it('rejects malformed values', () => {
    expect(() => otlpToRecords('logs', { resourceLogs: [{ scopeLogs: [{ logRecords: [{ traceId: 'xyz' }] }] }] })).toThrow(OtlpDecodeError);
    expect(() => otlpToRecords('traces', { resourceSpans: [{ scopeSpans: [{ spans: [{ startTimeUnixNano: '-1' }] }] }] })).toThrow(OtlpDecodeError);
  });
  it('ignores a body of another signal', () => {
    expect(otlpToRecords('metrics', LOG)).toEqual([]);
  });
});

describe('Go formats', () => {
  it('RFC3339Nano UTC', () => {
    expect(unixNanoStringToRFC3339('1000')).toBe('1970-01-01T00:00:00.000001Z');
    expect(unixNanoStringToRFC3339('1764835200000000000')).toBe('2025-12-04T08:00:00Z');
    expect(unixNanoStringToRFC3339('9223372036854775808')).toBe('');
    expect(unixNanoStringToRFC3339('')).toBe('');
  });
  it('json.Marshal', () => {
    expect(goJSON({ b: 1n, a: '<&> ', c: [1.5, true, null] })).toBe('{"a":"\\u003c\\u0026\\u003e\\u2028","b":1,"c":[1.5,true,null]}');
    expect(goJSON('\ud800x')).toBe('"�x"');
    expect(goJSON(9007199254740993n)).toBe('9007199254740993');
    expect(goJSON({ 'é': 1n, z: 2n })).toBe('{"z":2,"é":1}');
  });
  it("FormatFloat 'g' -1", () => {
    expect([1.5, 100000, 1e6, 1234567, 0.0001, 0.00001, -2.5e-7].map(goFormatG)).toEqual(['1.5', '100000', '1e+06', '1.234567e+06', '0.0001', '1e-05', '-2.5e-07']);
  });
});
