# telescope-workers

Write OpenTelemetry data from a Cloudflare Worker to [ScopeDB](https://scopedb.io) without running a collector.

[TeleScope](https://github.com/scopedb/telescope) is ScopeDB's OpenTelemetry Collector distribution. Its
`scopedbexporter` turns OTLP logs, spans and metric data points into ScopeDB rows through a configurable mapping.
This library is a TypeScript port of that step, made for Workers: a pure library with no runtime dependencies. It
runs on the Web APIs Workers provide (`fetch`, `crypto.subtle`, `CompressionStream`). It contains:

- **OTLP to rows**: OTLP/HTTP JSON (`resourceLogs`, `resourceSpans`, `resourceMetrics`) becomes TeleScope's
  telemetry records, then rows by a TeleScope mapping. The output matches TeleScope's byte for byte (see
  [Parity](#parity-with-telescope)).
- **Mapping**: the same rule language as `signals.<signal>.mapping` in a TeleScope config. The default is the mapping
  TeleScope ships for the v0.2 table schema.
- **ScopeDB ingest client**: NDJSON appends to `/v1/catalog/databases/<db>/schemas/<schema>/tables/<table>/ingest`.
- **Tail consumer adapter**: a Worker's `tail()` events (console output, exceptions, failed invocations) become OTLP
  log records with OpenTelemetry semantic-convention attributes.
- **`createSink`**: an in-isolate buffer that flushes with `ctx.waitUntil`, and a ready OTLP/HTTP receiver.

Ported from **TeleScope v0.4.1** (its mapping code and golden test data are unchanged since v0.4.0).

## Usage

```ts
import { createSink, type Sink } from 'telescope-workers';

let sink: Sink | undefined; // one per isolate: requests share its buffer

export default {
  async fetch(request, env, ctx) {
    sink ??= createSink({
      endpoint: env.SCOPEDB_ENDPOINT, // secret
      apiKey: env.SCOPEDB_API_KEY, // secret
      database: 'telemetry', // tables: telemetry.otel.logs, .traces, .metrics
    });
    // POST /v1/logs, /v1/traces, /v1/metrics with OTLP/HTTP JSON
    return sink.handleOtlpRequest(request, ctx);
  },
  async tail(events, env, ctx) {
    sink ??= createSink({ endpoint: env.SCOPEDB_ENDPOINT, apiKey: env.SCOPEDB_API_KEY, database: 'telemetry' });
    await sink.tail(ctx, events);
  },
} satisfies ExportedHandler<Env>;
```

The library never reads `env`. The caller passes credentials in. Keep them in Wrangler secrets
(`wrangler secret put SCOPEDB_API_KEY`), never in `wrangler.jsonc`. [`examples/worker/`](examples/worker) is a
complete sink Worker. It has a bearer-token check on the OTLP endpoint, a redaction hook, and a producer config with
`tail_consumers`.

### Lower-level pieces

```ts
import { compileMapping, otlpToRows, DEFAULT_MAPPINGS, ingestRows, tailToOtlpLogs } from 'telescope-workers';

const plan = compileMapping('traces', DEFAULT_MAPPINGS.traces); // compile once; throws MappingConfigError
const { rows, failed, errors } = await otlpToRows(plan, otlpJsonBody); // throws OtlpDecodeError on a bad body
const result = await ingestRows(
  { endpoint, apiKey },
  { database: 'telemetry', schema: 'otel', table: 'traces' },
  rows,
); // never throws: { written, failed, errors }

const logsBody = tailToOtlpLogs(traceItems, { environment: 'production' }); // OTLP JSON, or null
```

`logsToRows(body, mapping?)`, `tracesToRows` and `metricsToRows` are one-call shortcuts. They compile the mapping on
every call. `otlpToRecords(signal, body)` returns the telemetry records (the `record` column) without a mapping.

## Configuration

### `createSink(options)`

| Option | Default | Meaning |
|---|---|---|
| `endpoint` | required | ScopeDB base URL. A path prefix is kept. |
| `apiKey` | required | Sent as `Authorization: Bearer <apiKey>`. |
| `database` | required | ScopeDB database. There is no default. |
| `schema` | `otel` | Schema of the tables. |
| `tables` | `{ logs: 'logs', traces: 'traces', metrics: 'metrics' }` | Table per signal. A value can also be `schema.table` or `database.schema.table`. |
| `mappings` | `DEFAULT_MAPPINGS` | Mapping per signal. Signals you leave out keep the default. |
| `flushMs` | `1000` | How long rows wait in the buffer. `0` sends at once. The maximum is 30000. |
| `maxRows` | `1000` | Rows per append. When a signal's buffer reaches this, it is flushed at once. |
| `maxBytes` | 4 MiB | Uncompressed NDJSON bytes per append. A single larger row is dropped. |
| `maxBufferedRows` | `10000` | Rows buffered per signal. More rows than this are dropped and reported. |
| `encoding` | `gzip` | `gzip` or `identity`. |
| `timeoutMs` | `20000` | Timeout per append. |
| `fetch` | global `fetch` | For tests, or to route through a service binding. |
| `tail` | `{}` | Default `TailOptions` for `sink.tail()`. |
| `onError` | `console.error` | Gets `{ signal, table, rows, message }` for each failed append or dropped batch. It never gets the API key. |

The sink has these methods:

- `ingest(ctx, signal, body)`: maps an OTLP body and buffers the rows.
- `enqueue(ctx, signal, rows)`: buffers rows you already mapped.
- `tail(ctx, events, options?)`: maps tail events and buffers the rows.
- `handleOtlpRequest(request, ctx, { maxBodyBytes? })`: an OTLP/HTTP receiver.
- `flush()`: sends the buffer now.
- `pending()`: the number of buffered rows per signal.

`handleOtlpRequest` behaves as OTLP/HTTP specifies:

- It returns 200 with `{}` when all records are accepted.
- It returns 200 with `{"partialSuccess": {...}}` when the mapping refused some records.
- It returns 400 for a malformed body, 404 for an unknown path, 405 for a method other than POST, and 413 when the
  body is too large (4 MiB by default, after decompression).
- It returns 415 for a content type other than `application/json`. Protobuf is not supported.
- It accepts `gzip` and `deflate` request bodies.

### Mappings

A mapping is an object from destination column to rule, the same as in a TeleScope YAML config:

```ts
const mapping = {
  ts: 'log.timestamp', // shorthand: a source selector
  service: { sources: ['resource.attributes["service.name"]', 'resource.attributes["service"]'], default: 'unknown', cast: 'string' },
  status: { source: 'log.attributes["http.response.status_code"]', cast: 'int' },
  ip: 'resource.attributes["host.ip"][0]', // key and index paths
  schema_version: { value: 'v1' }, // constant
  row_id: 'record.id', // sha256 content hash
  record: 'record', // the whole telemetry record
};
```

The source selectors are the same as TeleScope v0.4.1's (`SOURCE_SELECTORS` lists them): `record`, `record.id`,
`resource.*`, `scope.*`, `log.*`, `span.*`, `metric.*` and `datapoint.*`. A rule takes the first source that is
present. If none is present, it takes `default`. If there is no default, the column is left out. Then the value is
cast to one of `string`, `int`, `uint`, `float`, `boolean`, `timestamp`, `object`, `array` or `any`. A failed cast
drops that one record and counts it (TeleScope's `cast_failed`). A mapping with an error is refused at compile time.
`MappingConfigError.errors` lists every problem. To use a mapping from a TeleScope YAML file, parse the YAML yourself
and pass `config.signals.logs.mapping`. In constants (`value`, `default`), an integral `number` is an int and a
fractional one is a float. Use a `bigint` to make the type explicit.

**Default mapping.** TeleScope has no built-in mapping: its config must map every signal. `DEFAULT_MAPPINGS` is
TeleScope v0.4.1's `deploy/telescope.v0.2-compatible.yaml`, the mapping for ScopeDB's v0.2 `otel.logs`,
`otel.traces` and `otel.metrics` table schema. Its columns are:

- Columns for all signals: `schema_version`, `env`, `row_id`, `service`, `version`, `instance_id`, `k8s_*`,
  `container_name`, `host`, `host_ip` and `record`.
- Logs: `record_timestamp`, `observed_timestamp`, `trace_id`, `span_id`, `status`, `severity_number`, `message`,
  `source`, `exception_type` and `exception_message`.
- Traces: `start_timestamp`, `end_timestamp`, `duration_ns`, ids, `span_name`, `span_kind`, `status_code`,
  `http_*`, `url_path`, `peer_service`, `db_*`, `rpc_method` and `error_type`.
- Metrics: `record_timestamp`, `start_timestamp`, `metric_name`, `metric_type`, `temporality`, `unit`,
  `number_value` and `distribution`.

The tables must already exist with these columns.

### Tail consumer (`TailOptions`)

The adapter makes one log record for each of these:

- a `console.*` call;
- a reported exception (event name `exception`);
- an invocation whose outcome is not `ok` and that reported no exception, such as `exceededCpu`. When the client went
  away (`canceled`, `clientDisconnected`, `responseStreamDisconnected`), its severity is WARN. Otherwise it is ERROR.

| Option | Default | Meaning |
|---|---|---|
| `serviceName` | script name | `service.name`: a fixed string, a `{ scriptName: service }` map, or a function. |
| `environment` | not set | `deployment.environment.name`. |
| `resourceAttributes` | `{}` | Extra resource attributes. They override the computed ones. |
| `minLevel` | `debug` | The lowest console level kept, or `off` to keep none. Exceptions and outcomes are always kept. |
| `includeQueryString` | `false` | Keep the query string as `url.query`. **By default it is dropped**, because query strings often carry tokens and personal data. |
| `transform` | none | `(record, context) => record \| null`: redact or drop. It is called before the message is cut. |
| `maxMessageBytes` / `maxStackBytes` | 4096 / 8192 | UTF-8 cuts. A cut record gets `log.truncated: true`. |
| `maxLogsPerItem` / `maxExceptionsPerItem` | 256 / 8 | Limits per trace item. |

Resource attributes are `service.name`, `service.version` (the version tag, else its id), `cloud.provider`
(`cloudflare`), `faas.name` (the script name), `faas.version` (the version id) and `deployment.environment.name`.

Record attributes:

- **fetch** events: `http.request.method`, `url.scheme`, `server.address`, `url.path`, `url.query` (only with
  `includeQueryString`) and `http.response.status_code`.
- **Other event types**: `cloudflare.cron` for scheduled, `messaging.destination.name` for queue, `rpc.method` for
  RPC, and `cloudflare.websocket.event_type`. Email addresses are never copied.
- **Every record**: `cloudflare.event.type`, `cloudflare.outcome`, `cloudflare.execution_model`,
  `cloudflare.entrypoint`, `cloudflare.tail.kind` (`log`, `exception` or `outcome`) and `cloudflare.console.level`.
- **Exceptions**: `exception.type`, `exception.message` and `exception.stacktrace`.

`trace_id` and `span_id` come from the request's W3C `traceparent` header. The instrumentation scope is
`telescope-workers/tail`. With the default mapping, this name becomes the `source` column.

Apart from the query string, nothing is redacted by default. Use `transform` to scrub messages and attributes.

## Parity with TeleScope

`npm test` checks the port against TeleScope v0.4.1's own test data, copied unchanged into `test/fixtures` and
`test/reference`:

- **Records**: for each signal, the records made from TeleScope's golden OTLP input
  (`scopedbexporter/testdata/golden/v1`) are compared with the golden records. Both are serialized as Go's
  `json.Marshal` would write them, and the bytes must be identical.
- **Rows**: the default mapping, applied to the same input, must give TeleScope's golden v0.2 rows
  (`testdata/golden/v0.2`). Every column except `record` must match byte for byte. `record` is checked with
  TeleScope's own containment rule. `row_id` must equal `sha256("<signal>\0" + json.Marshal(record))`.
- **Default mapping**: `DEFAULT_MAPPINGS` must equal `deploy/telescope.v0.2-compatible.yaml`.

Rows keep Go's types: integers are `bigint`, floats are `number`. The included `goJSON` writes them as Go does:
sorted keys, HTML-safe escapes, and `-0`. Because of this, `row_id` hashes and NDJSON bodies are the ones TeleScope
would produce.

## Limits and differences from TeleScope

- **JSON only.** OTLP/HTTP protobuf and gRPC are not supported.
- **No durable queue and no retry.** Rows wait in the isolate's memory for up to `flushMs`. A failed append is
  reported to `onError` and dropped. If the isolate is evicted before the flush, buffered rows are lost. Delivery is
  at most once. TeleScope has a file queue and retries.
- **The OTLP response is sent before delivery.** `handleOtlpRequest` answers when the rows are buffered, so the
  sender never sees ScopeDB errors.
- **gzip instead of zstd.** TeleScope compresses with zstd by default. Workers cannot produce zstd, so this library
  uses gzip, which ScopeDB also accepts.
- **Table routes.** TeleScope accepts `table`, `schema.table` or `database.schema.table`. This library resolves the
  missing parts from `database` and `schema` itself.
- **Not ported**: TeleScope's processors and batching knobs, sample inspection, table-schema compatibility checks,
  the status endpoint and its self-telemetry. Static cast checks are ported. Checks against the live table schema
  are not.
- **Small cast differences**: `float` casts do not accept Go's hexadecimal float syntax. Integral JavaScript numbers
  in `value` and `default` are read as ints. In YAML, Go would read `1.0` as a float.

## Development

```sh
npm install
npm test          # vitest
npm run typecheck # tsc --noEmit (src, tests, example)
npm run build     # dist/: ESM + .d.ts
```

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). The mapping logic and the test fixtures come from
ScopeDB TeleScope (Copyright ScopeDB, Inc., Apache-2.0).
