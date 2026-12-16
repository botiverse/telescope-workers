// Parity with ScopeDB TeleScope v0.4.1, against its own golden files (scopedbexporter/testdata/golden, copied
// unchanged into test/fixtures/telescope) and its shipped mapping (deploy/telescope.v0.2-compatible.yaml, copied
// unchanged into test/reference).
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { parse } from 'yaml';
import { goJSON } from '../src/gojson';
import { otlpToRecords, SIGNALS } from '../src/otlp';
import { compileMapping, otlpToRows } from '../src/mapping';
import { DEFAULT_MAPPINGS, DEFAULT_SCHEMA, DEFAULT_TABLES } from '../src/defaults';

const read = (rel: string) => readFileSync(new URL(rel, import.meta.url).pathname, 'utf8');
const fx = (rel: string) => JSON.parse(read(`./fixtures/telescope/${rel}`));
const yaml = parse(read('./reference/telescope.v0.2-compatible.yaml'));

describe('OTLP -> telemetry records (golden/v1, mapper_golden_test.go)', () => {
  for (const s of SIGNALS) it(`${s}: byte-identical to json.Marshal of the golden records`, () => {
    // Go's json.Marshal output of the golden records and ours, compared as bytes
    expect(goJSON(otlpToRecords(s, fx(`v1/${s}.otlp.json`)))).toBe(goJSON(fx(`v1/${s}.records.json`)));
  });
});

/** compatibility_test.go requireRecordContains: the golden v0.2 rows hold only part of `record`. */
function contains(want: unknown, got: unknown): void {
  if (want && typeof want === 'object' && !Array.isArray(want)) {
    expect(got).toBeTypeOf('object');
    for (const [k, v] of Object.entries(want)) { expect(got).toHaveProperty([k]); contains(v, (got as Record<string, unknown>)[k]); }
  } else if (Array.isArray(want)) {
    expect(Array.isArray(got) && got.length).toBe(want.length);
    want.forEach((w, i) => contains(w, (got as unknown[])[i]));
  } else expect(got).toEqual(want);
}

describe('records -> rows by the default mapping (golden/v0.2, compatibility_test.go)', () => {
  for (const s of SIGNALS) it(s, async () => {
    const { rows, failed } = await otlpToRows(compileMapping(s, DEFAULT_MAPPINGS[s]), fx(`v1/${s}.otlp.json`));
    expect(failed).toBe(0);
    const want = fx(`v0.2/${s}.rows.json`) as Record<string, unknown>[];
    expect(rows).toHaveLength(want.length);
    const records = otlpToRecords(s, fx(`v1/${s}.otlp.json`));
    rows.forEach((row, i) => {
      // row_id: sha256("<signal>\0" + json.Marshal(record)) (payload.go recordID)
      expect(row.row_id).toBe(createHash('sha256').update(`${s}\0${goJSON(records[i]!)}`).digest('hex'));
      expect(goJSON(row.record)).toBe(goJSON(records[i]!));
      contains(want[i]!.record, JSON.parse(goJSON(row.record)));
      const { row_id: _id, record: _r, ...cols } = row;
      const { record: _wr, ...wantCols } = want[i]!;
      // every other column, byte for byte as Go would write it
      expect(goJSON(cols)).toBe(goJSON(wantCols as never));
    });
  });
});

describe('DEFAULT_MAPPINGS is TeleScope v0.4.1 deploy/telescope.v0.2-compatible.yaml', () => {
  for (const s of SIGNALS) it(s, () => {
    expect(DEFAULT_MAPPINGS[s]).toEqual(yaml.signals[s].mapping);
    expect(yaml.signals[s].table).toBe(`scopedb.${DEFAULT_SCHEMA}.${DEFAULT_TABLES[s]}`);
  });
});

describe("TeleScope's example mapping (deploy/telescope.example.yaml) compiles and maps", () => {
  it('traces', async () => {
    const ex = parse(read('./reference/telescope.example.yaml'));
    const { rows } = await otlpToRows(compileMapping('traces', ex.signals.traces.mapping), fx('v1/traces.otlp.json'));
    expect(rows[0]).toMatchObject({ service: 'checkout', span_kind: 'server' });
    expect(Object.keys(rows[0]!).sort()).toEqual(Object.keys(ex.signals.traces.mapping).sort());
  });
});
