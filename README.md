# telescope-workers

Write OpenTelemetry data from a Cloudflare Worker to [ScopeDB](https://scopedb.io) without running a collector.

[TeleScope](https://github.com/scopedb/telescope) is ScopeDB's OpenTelemetry Collector distribution. Its
`scopedbexporter` turns OTLP logs, spans and metric data points into ScopeDB rows through a configurable mapping.
This library is a TypeScript port of that step, made for Workers: a pure library with no runtime dependencies. It
runs on the Web APIs Workers provide (`fetch`, `crypto.subtle`, `CompressionStream`). It contains:

- **OTLP to rows**: OTLP/HTTP JSON or protobuf (`resourceLogs`, `resourceSpans`, `resourceMetrics`) becomes
  TeleScope's telemetry records, then rows by a TeleScope mapping. The output matches TeleScope's byte for byte (see
  [Parity](#parity-with-telescope)).
- **OTLP/HTTP protobuf decoder**: a small hand-written wire-format reader for the OTLP export requests (no protobuf
  library). It gives the same object the JSON path parses, so both paths make identical rows.
- **Mapping**: the same rule language as `signals.<signal>.mapping` in a TeleScope config. The default is the mapping
  TeleScope ships for the v0.2 table schema.
- **ScopeDB ingest client**: NDJSON appends to `/v1/catalog/databases/<db>/schemas/<schema>/tables/<table>/ingest`,
  compressed with zstd (as TeleScope sends them) or gzip. See [zstd](#zstd).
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
    // POST /v1/logs, /v1/traces, /v1/metrics with OTLP/HTTP JSON or protobuf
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
complete sink Worker. It has a bearer-token check on the OTLP endpoint, a redaction hook, zstd appends through
`node:zlib`, and a producer config with `tail_consumers`.

### Lower-level pieces

```ts
import { compileMapping, otlpToRows, DEFAULT_MAPPINGS, decodeOtlpProtobuf, ingestRows, tailToOtlpLogs } from 'telescope-workers';

const plan = compileMapping('traces', DEFAULT_MAPPINGS.traces); // compile once; throws MappingConfigError
const { rows, failed, errors } = await otlpToRows(plan, otlpJsonBody); // throws OtlpDecodeError on a bad body
const body = decodeOtlpProtobuf('traces', protobufBytes); // the same object as JSON.parse of the JSON form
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
| `encoding` | `zstd` if available, else `gzip` | `zstd`, `gzip` or `identity`: the append's `Content-Encoding`. zstd is available when `compress` is given or the runtime's `CompressionStream` supports zstd. `zstd` without either fails at `createSink`. |
| `compress` | none | A zstd encoder, `(bytes: Uint8Array) => Uint8Array \| ArrayBuffer` (or a promise of one). See [zstd](#zstd). |
| `timeoutMs` | `20000` | Timeout per append. |
| `fetch` | global `fetch` | For tests, or to route through a service binding. |
| `tail` | `{}` | Default `TailOptions` for `sink.tail()`. |
| `onError` | `console.error` | Gets `{ signal, table, rows, message }` for each failed append or dropped batch. It never gets the API key. |

The sink has these methods:

- `ingest(ctx, signal, body)`: maps an OTLP body and buffers the rows.
- `enqueue(ctx, signal, rows)`: buffers rows you already mapped.
- `tail(ctx, events, options?)`: maps tail events and buffers the rows.
- `handleOtlpRequest(request, ctx, { maxBodyBytes?, maxProtobufDepth? })`: an OTLP/HTTP receiver.
- `flush()`: sends the buffer now.
- `pending()`: the number of buffered rows per signal.

`handleOtlpRequest` behaves as OTLP/HTTP specifies:

- It accepts `application/json` and `application/x-protobuf` bodies, and answers in the same content type.
- It returns 200 with an empty export response (`{}` in JSON) when all records are accepted.
- It returns 200 with a `partialSuccess` export response when the mapping refused some records.
- It returns 400 for a malformed body, 404 for an unknown path, 405 for a method other than POST, and 413 when the
  body is too large (4 MiB by default, after decompression). Error bodies are a `google.rpc.Status`, in protobuf for a
  protobuf request.
- It returns 415 for any other content type, and for a content encoding other than `gzip`, `deflate` or none.

### OTLP/HTTP protobuf

`decodeOtlpProtobuf(signal, bytes, { maxBytes?, maxDepth? })` reads an `ExportLogsServiceRequest`,
`ExportTraceServiceRequest` or `ExportMetricsServiceRequest`. It returns what `JSON.parse` returns for the OTLP/HTTP
JSON form of the same request, and the rest of the library works on that object:

- Field names are the OTLP JSON names (`resourceSpans`, `timeUnixNano`, ...).
- Trace and span ids are lowercase hex. `bytesValue` is standard base64.
- 64-bit integers are decimal strings. 32-bit integers, enums and doubles are numbers.
- A field that is not on the wire is not in the object. The presence of oneof members (`AnyValue`, `asInt` /
  `asDouble`, the metric type) and of `optional` fields (`sum`, `min`, `max`) is kept.

It covers resources, scopes, attributes (`AnyValue` with arrays, kvlists and bytes), log records, spans with events,
links and status, and metrics of all five types with every data point field and exemplars. The field numbers are
those of [opentelemetry-proto](https://github.com/open-telemetry/opentelemetry-proto) **v1.10.0**, the version
TeleScope v0.4.1 builds with (its `pdata` v1.56.0 requires `go.opentelemetry.io/proto/slim/otlp` v1.10.0).

It follows protobuf's decoding rules: it skips unknown fields (groups too), reads packed and unpacked repeated scalars,
merges a repeated singular message, and keeps the last oneof member. Input is untrusted:

- Every varint, length and fixed-size value is checked against the end of its enclosing message.
- Input over `maxBytes` (default 4 MiB, the same as `maxBodyBytes`) is refused.
- Nesting deeper than `maxDepth` (default 64) is refused. OTLP needs about 10 levels, plus 2 for each nested
  `AnyValue` array or kvlist.
- Any problem throws `OtlpDecodeError` with the cause and the byte offset, for example
  `otlp: bad protobuf: length past end of message at byte 1`. `handleOtlpRequest` turns it into a 400.

### zstd

TeleScope sends ScopeDB appends compressed with zstd. **The Workers runtime has no zstd `CompressionStream`.** It
supports only `gzip`, `deflate` and `deflate-raw`, as the
[Cloudflare docs](https://developers.cloudflare.com/workers/runtime-apis/web-standards/) say. This was checked in
local workerd (wrangler 4.132.0, workerd 2026-11-23, and wrangler 4.173.1, workerd 2026-12-08):
`new CompressionStream('zstd')` throws `TypeError: The compression format must be either 'deflate', 'deflate-raw' or
'gzip'`. Node.js 26 has no zstd `CompressionStream` either.

But Workers' `node:zlib` (with `nodejs_compat`, which is on by default from compatibility date 2026-08-04) has a native
`zstdCompressSync`. Pass it as `compress`:

```ts
import { zstdCompressSync } from 'node:zlib'; // wrangler.jsonc: "compatibility_flags": ["nodejs_compat"]

createSink({ endpoint, apiKey, database: 'telemetry', compress: (body) => zstdCompressSync(body) }); // encoding: zstd
```

No package is needed. Without `nodejs_compat`, pass any other zstd encoder, for example one from a WebAssembly zstd
package. An async encoder is fine. Without `compress`, the library uses `CompressionStream('zstd')` if a future
runtime supports it (`nativeZstdAvailable()` tells you). Otherwise it uses gzip, which ScopeDB also accepts.
`resolveEncoding(options)` gives the encoding an append will use.

**Why the synchronous call is fine.** In Node.js, the callback form `zstdCompress` runs on a background thread pool.
A Worker isolate has no such pool, so `node:zlib`'s asynchronous functions compress on the same thread and then call
back. They take the same CPU time and hold the thread just as long. The cost is small. On log-like NDJSON, the
default zstd level compresses about 2 MB in under 3 ms (about 9:1), and gzip takes about 12 ms on the same data. An
append is at most 4 MiB before compression. Compression also runs in the flush, inside `ctx.waitUntil`, after the
response has gone back to the sender. It can delay other requests on the same isolate by a few milliseconds and does
not add latency to the request being answered.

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
- **Protobuf**: each golden OTLP input is encoded to protobuf, with protobufjs and the opentelemetry-proto v1.10.0
  `.proto` files (copied unchanged into `test/fixtures/opentelemetry-proto`). `decodeOtlpProtobuf` decodes it. The
  records must be byte-identical to the golden records. The NDJSON rows must be byte-identical to the rows the JSON
  path makes. The same check runs on extra inputs that reach values the golden files do not: uint64 and int64 extremes,
  nested arrays and kvlists, bytes, `-0` and empty messages.
- **Rows**: the default mapping, applied to the same input, must give TeleScope's golden v0.2 rows
  (`testdata/golden/v0.2`). Every column except `record` must match byte for byte. `record` is checked with
  TeleScope's own containment rule. `row_id` must equal `sha256("<signal>\0" + json.Marshal(record))`.
- **Default mapping**: `DEFAULT_MAPPINGS` must equal `deploy/telescope.v0.2-compatible.yaml`.

Rows keep Go's types: integers are `bigint`, floats are `number`. The included `goJSON` writes them as Go does:
sorted keys, HTML-safe escapes, and `-0`. Because of this, `row_id` hashes and NDJSON bodies are the ones TeleScope
would produce.

## Limits and differences from TeleScope

- **OTLP/HTTP only.** JSON and protobuf are supported. gRPC is not.
- **Protobuf details.** `AnyValue.string_value_strindex`, `KeyValue.key_strindex` (profiles dictionary references) and
  `Resource.entity_refs` are skipped: TeleScope's mapping does not use them for logs, traces or metrics. A NaN or
  infinite double is refused with a 400, as the JSON path refuses `"NaN"`. TeleScope could not write such a record
  either: Go's `json.Marshal` fails on it.
- **Request bodies** can be gzip or deflate, but not zstd. A zstd-compressed OTLP request gets 415.
- **No durable queue and no retry.** Rows wait in the isolate's memory for up to `flushMs`. A failed append is
  reported to `onError` and dropped. If the isolate is evicted before the flush, buffered rows are lost. Delivery is
  at most once. TeleScope has a file queue and retries.
- **The OTLP response is sent before delivery.** `handleOtlpRequest` answers when the rows are buffered, so the
  sender never sees ScopeDB errors.
- **zstd needs an encoder.** TeleScope compresses with zstd by default. Workers' `CompressionStream` cannot produce
  zstd, so the default here is gzip, which ScopeDB also accepts. Pass `compress` (for example `node:zlib`'s
  `zstdCompressSync`) to send zstd. See [zstd](#zstd).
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
ScopeDB TeleScope (Copyright ScopeDB, Inc., Apache-2.0). The protobuf field definitions come from opentelemetry-proto
(Copyright The OpenTelemetry Authors, Apache-2.0).
