// A fake ScopeDB ingest endpoint and a fake ExecutionContext.
import { vi } from 'vitest';
import { gunzipSync } from 'node:zlib';

export type Call = { url: string; headers: Headers; rows: Record<string, unknown>[]; raw: string };

export function fakeScopeDB(status = () => 200) {
  const calls: Call[] = [];
  const fetch = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
    const headers = new Headers(init?.headers);
    const body = init?.body;
    const buf = typeof body === 'string' ? Buffer.from(body) : Buffer.from(body as ArrayBuffer);
    const raw = headers.get('content-encoding') === 'gzip' ? gunzipSync(buf).toString() : buf.toString();
    const rows = raw.split('\n').filter(Boolean).map((l: string) => JSON.parse(l));
    calls.push({ url: String(url), headers, rows, raw });
    const s = status();
    return new Response(s === 200 ? JSON.stringify({ status: 'committed', num_rows_inserted: rows.length }) : 'quota exceeded', { status: s });
  });
  return { calls, fetch: fetch as unknown as typeof globalThis.fetch };
}

export function fakeCtx() {
  const pending: Promise<unknown>[] = [];
  return { ctx: { waitUntil: (p: Promise<unknown>) => { pending.push(p); } }, done: () => Promise.all(pending) };
}
