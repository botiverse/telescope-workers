// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
//
// JSON exactly as Go's encoding/json (json.Marshal) writes it, which is what TeleScope uses for the NDJSON rows it
// sends to ScopeDB and for the row_id content hash:
//   - object keys sorted by their UTF-8 bytes;
//   - `<`, `>` and `&` escaped as <, > and &; U+2028 and U+2029 escaped;
//   - lone UTF-16 surrogates written as U+FFFD (Go's replacement for invalid UTF-8);
//   - integers (Go int64 / uint64) are `bigint` here and are written exactly;
//   - floats (Go float64) are `number`; JavaScript's shortest round-trip form equals Go's for every finite value
//     except -0, which Go writes as `-0`.

/** A value as TeleScope holds it: `bigint` for Go integers, `number` for Go float64. */
export type GoValue = null | boolean | number | bigint | string | GoValue[] | { [key: string]: GoValue | undefined };

const ESC = /[<>&\u2028\u2029]/g;
const ESC_MAP: Record<string, string> = { '<': '\\u003c', '>': '\\u003e', '&': '\\u0026', '\u2028': '\\u2028', '\u2029': '\\u2029' };

function quote(s: string): string {
  return JSON.stringify(s.toWellFormed()).replace(ESC, (c) => ESC_MAP[c]!);
}

const utf8 = new TextEncoder();
/** Go sorts map keys by their UTF-8 bytes; for ASCII keys that is the default JavaScript sort. */
function byteCompare(a: string, b: string): number {
  if (a === b) return 0;
  const x = utf8.encode(a), y = utf8.encode(b), n = Math.min(x.length, y.length);
  for (let i = 0; i < n; i++) if (x[i] !== y[i]) return x[i]! - y[i]!;
  return x.length - y.length;
}
const ASCII = /^[\x00-\x7f]*$/;
const sortKeys = (keys: string[]) => (keys.every((k) => ASCII.test(k)) ? keys.sort() : keys.sort(byteCompare));

/** json.Marshal. `undefined` object members are left out. Throws on a non-finite float (as Go does). */
export function goJSON(v: GoValue | undefined): string {
  if (v === null || v === undefined) return 'null';
  switch (typeof v) {
    case 'boolean': return v ? 'true' : 'false';
    case 'bigint': return v.toString();
    case 'number':
      if (!Number.isFinite(v)) throw new Error('json: unsupported value: non-finite float');
      return Object.is(v, -0) ? '-0' : JSON.stringify(v);
    case 'string': return quote(v);
  }
  if (Array.isArray(v)) return `[${v.map((x) => goJSON(x)).join(',')}]`;
  const o = v as { [key: string]: GoValue | undefined };
  return `{${sortKeys(Object.keys(o).filter((k) => o[k] !== undefined)).map((k) => `${quote(k)}:${goJSON(o[k])}`).join(',')}}`;
}

/**
 * strconv.FormatFloat(f, 'g', -1, 64), TeleScope's string cast of a float: the shortest round-trip digits, in
 * exponent form (at least two exponent digits) when the decimal exponent is < -4 or >= 6 (strconv/ftoa.go uses
 * precision 6 for that decision when the precision is the shortest possible), plain otherwise.
 */
export function goFormatG(f: number): string {
  if (Object.is(f, -0)) return '-0';
  if (f === 0) return '0';
  const [mant, expStr] = f.toExponential().split('e') as [string, string]; // shortest round-trip digits
  const exp = Number(expStr), digits = mant.replace('-', '').replace('.', ''), neg = f < 0 ? '-' : '';
  if (exp < -4 || exp >= 6) return `${mant}e${exp < 0 ? '-' : '+'}${String(Math.abs(exp)).padStart(2, '0')}`;
  if (exp >= digits.length - 1) return neg + digits + '0'.repeat(exp - digits.length + 1);
  if (exp >= 0) return `${neg}${digits.slice(0, exp + 1)}.${digits.slice(exp + 1)}`;
  return `${neg}0.${'0'.repeat(-exp - 1)}${digits}`;
}
