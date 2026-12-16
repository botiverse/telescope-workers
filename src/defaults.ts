// Copyright 2026 telescope-workers authors. Licensed under the Apache License, Version 2.0.
//
// The default mapping: TeleScope v0.4.1's deploy/telescope.v0.2-compatible.yaml (Copyright ScopeDB, Inc., Apache
// License 2.0; see NOTICE), the mapping ScopeDB ships for the v0.2 `otel.logs` / `otel.traces` / `otel.metrics`
// table schema. TeleScope itself has no built-in mapping (every signal must be mapped in its config); this is the
// most complete one it ships. test/parity.test.ts checks this file against a verbatim copy of the YAML.
import type { Mapping } from './mapping.js';
import type { Signal } from './otlp.js';

const RES = (k: string) => `resource.attributes["${k}"]`;

/** Columns all three signals share; `attributes` is the signal's own attribute selector. */
function common(attributes: string): Mapping {
  return {
    schema_version: { value: 'v1' },
    env: {
      sources: [RES('deployment.environment.name'), RES('deployment.environment'), RES('env'),
        `${attributes}["deployment.environment.name"]`, `${attributes}["deployment.environment"]`, `${attributes}["env"]`],
      default: 'default',
      cast: 'string',
    },
    row_id: 'record.id',
    service: { source: RES('service.name'), cast: 'string' },
    version: { source: RES('service.version'), cast: 'string' },
    instance_id: { source: RES('service.instance.id'), cast: 'string' },
    k8s_pod: { source: RES('k8s.pod.name'), cast: 'string' },
    k8s_namespace: { source: RES('k8s.namespace.name'), cast: 'string' },
    k8s_cluster: { source: RES('k8s.cluster.name'), cast: 'string' },
    container_name: { source: RES('container.name'), cast: 'string' },
    host: { source: RES('host.name'), cast: 'string' },
    host_ip: { sources: [`${RES('host.ip')}[0]`, RES('host.ip')], cast: 'string' },
  };
}
const SA = (k: string) => `span.attributes["${k}"]`;

/** The default mapping per signal (TeleScope v0.4.1 deploy/telescope.v0.2-compatible.yaml). */
export const DEFAULT_MAPPINGS: Readonly<Record<Signal, Mapping>> = {
  logs: {
    ...common('log.attributes'),
    record_timestamp: 'log.timestamp',
    observed_timestamp: 'log.observed_timestamp',
    trace_id: 'log.trace_id',
    span_id: 'log.span_id',
    status: 'log.severity_text',
    severity_number: 'log.severity_number',
    message: 'log.message',
    source: {
      sources: ['log.attributes["source"]', 'log.attributes["event.source"]', 'log.attributes["log.source"]',
        RES('telemetry.sdk.language'), RES('telemetry.sdk.name'), 'scope.name'],
      cast: 'string',
    },
    exception_type: { source: 'log.attributes["exception.type"]', cast: 'string' },
    exception_message: { source: 'log.attributes["exception.message"]', cast: 'string' },
    record: 'record',
  },
  traces: {
    ...common('span.attributes'),
    start_timestamp: 'span.start_time',
    end_timestamp: 'span.end_time',
    duration_ns: 'span.duration_ns',
    trace_id: 'span.trace_id',
    span_id: 'span.span_id',
    parent_span_id: 'span.parent_span_id',
    span_name: 'span.name',
    span_kind: 'span.kind',
    status_code: 'span.status.code',
    http_method: { sources: [SA('http.request.method'), SA('http.method')], cast: 'string' },
    http_status_code: { sources: [SA('http.response.status_code'), SA('http.status_code')], cast: 'int' },
    url_path: { sources: [SA('url.path'), SA('http.target')], cast: 'string' },
    http_route: { source: SA('http.route'), cast: 'string' },
    peer_service: { sources: [SA('peer.service'), SA('server.address'), SA('net.peer.name')], cast: 'string' },
    db_system: { sources: [SA('db.system.name'), SA('db.system')], cast: 'string' },
    db_operation: { sources: [SA('db.operation.name'), SA('db.operation')], cast: 'string' },
    rpc_method: { source: SA('rpc.method'), cast: 'string' },
    error_type: { source: SA('error.type'), cast: 'string' },
    record: 'record',
  },
  metrics: {
    ...common('datapoint.attributes'),
    record_timestamp: 'datapoint.timestamp',
    start_timestamp: 'datapoint.start_time',
    metric_name: 'metric.name',
    metric_type: 'metric.type',
    temporality: 'metric.temporality',
    unit: 'metric.unit',
    number_value: 'datapoint.number_value',
    distribution: 'datapoint.distribution',
    record: 'record',
  },
};

/** The default schema and table names (as in the YAML: `<database>.otel.logs`, ...). The database has no default. */
export const DEFAULT_SCHEMA = 'otel';
export const DEFAULT_TABLES: Readonly<Record<Signal, string>> = { logs: 'logs', traces: 'traces', metrics: 'metrics' };
