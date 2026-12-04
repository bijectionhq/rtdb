---
title: Monitoring & Observability
---

XTDB offers a suite of tools & templates to facilitate monitoring and observability.
These include a **Healthz Server** for health checks, **Metrics** for performance insights, integrations with third-party monitoring systems and **Grafana** dashboards for visualizing the health and performance of XTDB nodes.

## Healthz Server

The Healthz Server is a lightweight HTTP server that provides health indicators and metrics, making it useful for monitoring in containerized and orchestrated environments.
It runs on a node that has a `healthz` block in its configuration.

### Configuration

``` yaml
healthz:
  # Port to run the Healthz Server on.
  # Default: 0, i.e. an available port chosen at startup (can be set as an !Env value).
  port: 8080
```

Anything that needs to reach the Healthz Server at a known address — a container health check, a Kubernetes probe, a Prometheus scrape target — needs the port set explicitly.
The XTDB container images and Helm charts set it to 8080.

### Health Routes

The following routes are exposed by the Healthz Server and can be used to monitor the node's status:

- `/healthz/started`: Indicates whether the node has completed startup.
    - A node starts with no database attached, and attaches each database only once it has recovered, so a started node has nothing to catch up on.
    - Recommended for [**startup probes**](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/#startup-probe).
- `/healthz/alive`: Confirms the application is running without critical errors.
    - A critical database that refuses to catch up, as after its log moved backwards, answers `503`.
    - The response carries `X-XTDB-Databases-Checked`, `X-XTDB-Databases-Unhealthy`, `X-XTDB-Databases-Writing` (the databases this node writes) and `X-XTDB-Unflushed-Bytes` (the bytes those writers hold outside a flushed block).
    - The probe never waits on work in progress, such as a block upload.
    - Suitable for [**liveness probes**](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/#liveness-probe).
- `/healthz/ready`: Signals that the node is ready to process requests.
    - Suitable for [**readiness probes**](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/#readiness-probe).

## Metrics

XTDB provides various metrics for monitoring the health and performance of its nodes.
These metrics are available via Prometheus and can also be integrated with cloud-based observability services.

### Prometheus Metrics

By default, XTDB nodes expose metrics in the [Prometheus](https://prometheus.io/) format.
These can be accessed at the following endpoint on the **Healthz Server**:

    <node_url>:<healthz_port>/metrics

Each family includes `# HELP` and `# TYPE` lines, with timer and distribution-summary maximums published as separate `_max` gauge families.
Metrics that relate to a specific database are tagged with `db=<database-name>` (v2.2+), so dashboards can slice per database on nodes serving more than one.

### Published metric families

The metrics endpoint and SQL metric catalog expose these core families (all tagged with `node-id`):

Queries and transactions

: `query.timer`, `query.error`, `query.warning` (queries opened from a plan with planning warnings), `tx.error`, `tx.op.timer`, `node.tx.submit`, `node.tx.execute`, `node.tx.await`, `pgwire.tx.latency`, `pgwire.total_connections`, `pgwire.cancelled_connections`, `pgwire.connections_refused`, and per-database (`db`) gauges `node.tx.latestCompletedTxId`, `node.tx.latestSubmittedMsgId`, `node.tx.latestProcessedMsgId`, and `node.tx.lag.MsgId`.

Replication and blocks

: `block.upload.timer` (leader block cut to durable `BlockUploaded` append), per-database (`db`) gauges `xtdb.log.leader` and `xtdb.block.last_upload_time`, and per-database follower replica metrics registered on a database's first follower observation:

  - `xtdb.replica.process.timer` (tagged `db` and `msg.type` in `ResolvedTx`, `TriesAdded`, `BlockBoundary`, `BlockUploaded`, `TriesDeleted`) — time to apply each replica record.
  - `xtdb.replica.block.buffer.timer` (tagged `db`) — boundary-to-upload duration for each adopted block on a follower.
  - `xtdb.replica.block.buffered.records` (distribution summary, tagged `db`) — count of records buffered behind a pending block on a follower.

Compaction and garbage collection

: `compactor.job.timer`, `compactor.jobs.available` (tagged `db`), and `xtdb.gc.tries.delete.timer` (time to delete each collected trie's data and metadata files).

Buffer pool and caches

: `memory-cache.pinnedBytes`, `memory-cache.evictableBytes`, `memory-cache.freeBytes`, and `memory-cache-misses` (reads sent from a buffer pool to its store).
  When a remote disk cache is configured: `disk-cache.pinnedBytes`, `disk-cache.evictableBytes`, `disk-cache.freeBytes`, `disk-cache.maxSizeBytes`, `disk-cache-misses`, `buffer-pool.network.read` (bytes downloaded or read around the cache), and `buffer-pool.network.write` (bytes uploaded through the cache).

Host and allocator

: `xtdb.allocator.root.memory.allocated`, `xtdb.allocator.root.memory.limit`, `system.cpu.count`, `system.cpu.usage`, `process.cpu.usage`, and `system.load.average.1m`.

### Cloud Integrations

XTDB nodes can be configured to report metrics to the following cloud-based monitoring services:

- [Azure Application Insights](../azure#monitoring)
- [AWS CloudWatch](../aws#monitoring)

## Grafana Dashboards

XTDB provides [pre-built Grafana dashboards](https://github.com/xtdb/xtdb/tree/main/monitoring/public-dashboards) for monitoring the health and performance of XTDB clusters and individual nodes.

For more information on how to set these up on Grafana, see the ["Monitoring XTDB with Grafana"](../guides/monitoring-with-grafana) guide.

## Tracing

XTDB supports distributed tracing using OpenTelemetry, providing introspection into query execution and performance.

Traces are sent via the OTLP (OpenTelemetry Protocol) HTTP endpoint to your tracing backend (e.g., Grafana Tempo, Jaeger, etc).

Tracing is disabled by default.

### Configuration

``` yaml
tracer:
  # -- required

  # Enable OpenTelemetry tracing.
  enabled: true

  # OTLP HTTP endpoint for sending traces.
  # (Can be set as an !Env value)
  endpoint: "http://localhost:4318/v1/traces"

  # -- optional

  # Service name identifier for traces.
  # (Can be set as an !Env value)
  # serviceName: "xtdb"

  # Enable tracing for queries. Default: true
  # queryTracing: true

  # Enable tracing for transactions. Default: true
  # transactionTracing: true
```

For more information on viewing and analyzing traces with Grafana, see the ["Monitoring XTDB with Grafana"](../guides/monitoring-with-grafana#distributed-tracing-with-tempo) guide.
