// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
//
// telescope-workers: ScopeDB TeleScope's OTLP -> ScopeDB row mapping (ported from TeleScope v0.4.1), a ScopeDB
// ingest client (zstd / gzip), an OTLP/HTTP protobuf decoder, a Workers tail-consumer adapter and a buffered sink, with no runtime dependencies.

// OTLP/HTTP JSON -> TeleScope telemetry records
export { SIGNALS, OtlpDecodeError, otlpToRecords, logRecords, spanRecords, metricRecords, anyValue, attributesToMap } from './otlp.js';
export type { Signal, TelemetryRecord } from './otlp.js';

// OTLP/HTTP protobuf -> the OTLP/HTTP JSON shape
export { decodeOtlpProtobuf, encodeExportResponse, encodeRpcStatus, DEFAULT_MAX_PROTOBUF_BYTES, DEFAULT_MAX_PROTOBUF_DEPTH } from './protobuf.js';
export type { ProtobufDecodeOptions } from './protobuf.js';

// records -> rows by a TeleScope mapping
export {
  compileMapping, otlpToRows, projectRecords, recordId, castValue, castString, castInt, castUInt, castFloat, castBoolean, castTimestamp,
  formatRFC3339Nano, unixNanoStringToRFC3339, MappingConfigError, MappingError, SOURCE_SELECTORS,
} from './mapping.js';
export type { CastType, Mapping, MappingLiteral, MappingPlan, MappingRule, MappingRuleObject, Row, RowsResult } from './mapping.js';
export { DEFAULT_MAPPINGS, DEFAULT_SCHEMA, DEFAULT_TABLES } from './defaults.js';

// Go-compatible JSON
export { goJSON, goFormatG } from './gojson.js';
export type { GoValue } from './gojson.js';

// ScopeDB ingest
export { ingestRows, appendNdjson, ndjsonBatches, ingestUrl, parseTableRef, nativeZstdAvailable, resolveEncoding, DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES } from './scopedb.js';
export type { BatchLimits, Compressor, ContentEncoding, IngestResult, NdjsonBatch, ScopeDBOptions, TableRef } from './scopedb.js';

// Workers tail consumer
export { tailToOtlpLogs, parseTraceparent, cutBytes } from './tail.js';
export type { AttributeValue, ConsoleLevel, OtlpKeyValue, OtlpLogsRequest, TailItemContext, TailLogRecord, TailOptions } from './tail.js';

// buffered sink
export { createSink } from './sink.js';
export type { IngestSummary, OtlpRequestOptions, Sink, SinkError, SinkOptions, WaitUntil } from './sink.js';

import { compileMapping, otlpToRows, type Mapping, type RowsResult } from './mapping.js';
import { DEFAULT_MAPPINGS } from './defaults.js';

/** OTLP/HTTP JSON logs request -> rows (default mapping unless one is given). Throws OtlpDecodeError / MappingConfigError. */
export const logsToRows = (body: unknown, mapping: Mapping = DEFAULT_MAPPINGS.logs): Promise<RowsResult> => otlpToRows(compileMapping('logs', mapping), body);
/** OTLP/HTTP JSON traces request -> rows (default mapping unless one is given). */
export const tracesToRows = (body: unknown, mapping: Mapping = DEFAULT_MAPPINGS.traces): Promise<RowsResult> => otlpToRows(compileMapping('traces', mapping), body);
/** OTLP/HTTP JSON metrics request -> rows (default mapping unless one is given). */
export const metricsToRows = (body: unknown, mapping: Mapping = DEFAULT_MAPPINGS.metrics): Promise<RowsResult> => otlpToRows(compileMapping('metrics', mapping), body);
