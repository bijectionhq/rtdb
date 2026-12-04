---
title: Configuration
---

<details>
<summary>Changelog (last updated v2.3.0)</summary>

v2.3.0: `compactor.automatic` removed from RTDB YAML

: The database writer in RTDB Multi plans [compaction](#compactor) deterministically.

  Delete `compactor.automatic` from your YAML before upgrading.
  RTDB refuses to start if the key is present, regardless of its value.

v2.3.0: `rowsPerBlock`, `blocksToKeep` and `garbageLifetime` removed

: A block is cut on age and unflushed bytes rather than on row count — see [Indexer](#indexer) — and the garbage collector keeps no window of its own — see [Garbage Collector](#garbage-collector).

  Previously `indexer.rowsPerBlock` cut a block after a number of rows, and `garbageCollector.blocksToKeep` and `garbageCollector.garbageLifetime` held superseded files for a fixed window.
  The indexer now cuts a block once its unflushed writes reach a byte budget, or once the oldest of them is `flushDuration` old.
  The collector reclaims superseded files without a configured retention window.

  Upgrade step: delete `indexer.rowsPerBlock`, `garbageCollector.blocksToKeep` and `garbageCollector.garbageLifetime` from your configuration; a node refuses to start with any of them set.

v2.3.0: the compactor writes a more compact, recency-branched historical format

: The compactor writes two changes to historical files:

  - Compacted historical data files store each entity's `_iid` once per run of its versions, rather than once per version.
    Current-tier files, where an entity usually has one version, stay as they were.
  - A historical file branches on recency within its week, so a query over a recent window reads that window's superseded rows rather than the whole week's.

  On v2.2.1 you can opt in early with `XTDB_COMPACTOR_221_OPT_IN=true`.
  It's off by default there, and with it off the compactor writes the same files as v2.2, so upgrading from v2.2 needs no extra steps.
  Every v2.2.1 node reads files written either way.

  Every node that compacts a database must write the same format, so opting in on v2.2.1 takes two rolls:

  1. Roll with the compactor off (`compactor.threads: 0`).
     Where several clusters write to the same database, every one of them finishes this roll before the next step starts anywhere.
  2. Roll again with the compactor on and `XTDB_COMPACTOR_221_OPT_IN=true`.

  A new cluster can set it from the start.

  Opting back out takes the same two rolls, with `XTDB_COMPACTOR_221_OPT_IN` unset in the second; v2.2.1 keeps reading the files it has already written.
  Earlier releases can't process those files, so rolling back to v2.2 is supported only on a database where `XTDB_COMPACTOR_221_OPT_IN` has never been set.

v2.2: blocks are flushed every 15 minutes

: A database too quiet to fill a block still writes one within 15 minutes — see [Indexer](#indexer).

  Previously `indexer.flushDuration` defaulted to `PT4H`.
  That interval bounds how much recent data lives only in the log, how long a starting node spends replaying the tail behind the last block, how stale a reader pointed at another deployment's storage can be, and — for an [external source](/ops/external-sources/overview) — how much upstream log its server has to retain.
  Four hours was a loose bound on all four.

  No upgrade steps: config that sets `flushDuration` explicitly is honoured unchanged.
  Expect more, smaller blocks on quiet databases, and correspondingly more compaction work.

v2.2: garbage collection is on by default

: Superseded object-store files are reclaimed without any configuration — see [Garbage Collector](#garbage-collector).

  Previously `garbageCollector.enabled` defaulted to `false`, so storage grew monotonically unless an operator opted in.
  Collection now runs on each database's indexing leader at block boundaries.

  No upgrade steps: existing config that sets `enabled` explicitly is still honoured, and a node started with GC enabled collects the backlog left by earlier versions.

v2.2: `remotes` replaces `logClusters`

: Named connections to external systems are now configured under [`remotes`](#remotes).

  Previously these lived under `logClusters`, which was scoped to transaction-log clusters. `remotes` generalises it to any external connection — Kafka clusters, cloud identities, Postgres databases, etc.

  `logClusters` is deprecated but still honoured: entries under both names are merged, so existing config keeps working — rename to `remotes` when convenient.

  The pre-existing `!Kafka` can simply be moved under `remotes` with no other changes.

v2.1: multi-database support

: The log and storage configurations were changed as part of 2.1's multi-db support.

  For more details on those changes, see the [Transaction Logs](config/log) and [Object Storage](config/storage) documentation.

</details>

XTDB nodes are configured using YAML files.

All config options have default values, it is therefore valid to not specify a config file or not specify any part of the top-level config.

## Log & Storage

The two main pluggable components of XTDB are [transaction logs](config/log) and [object storage](config/storage).

``` yaml
## transaction log configuration
log: !Local
  path: /path/to/log-file

## object store configuration
storage: !Local
  path: /path/to/storage-dir
```

By default XTDB will use an [in-memory transaction log](config/log#in-memory) and an [in-memory object store](config/storage#in-memory).

## Monitoring & Observability

XTDB provides a suite of tools & templates to facilitate [Monitoring & Observability](config/monitoring).

By default [healthz](config/monitoring#healthz-server), [monitoring](config/monitoring#metrics) & [tracing](config/monitoring#tracing) are disabled.

## Authentication

The Postgres wire-compatible server and the Flight SQL server both support [authentication](config/authentication), configured via the same authentication rules.

By default a [single root user](config/authentication#single-root-user-v22) named `xtdb` accepting any password is configured.

## Caching

XTDB has two caches for [object store](config/storage) data:

```yaml
# By default configured to use half the JVM's maximum direct memory
memoryCache:
  # Maximum size of the cache, in bytes.
  # Defaults to being calculated via `maxSizeRatio`
  maxSizeBytes: 1073741824

  # Maximum size of the cache, as a proportion of the JVM's maximum direct memory.
  # Ignored when `maxSizeBytes` is set.
  maxSizeRatio: 0.5 # default

# Required when using a remote object store, otherwise unused
# Defaults to being disabled
diskCache:
  # Directory in which to store cached files. Required.
  path: /path/to/disk-cache

  # Maximum size of the cache, in bytes.
  # Defaults to being calculated via `maxSizeRatio`
  maxSizeBytes: 10737418240

  # Maximum size of the cache, as a proportion of the filesystem's total space.
  # Ignored when `maxSizeBytes` is set.
  maxSizeRatio: 0.75 # default
```

## Remotes

`remotes` is a registry of named connections to systems XTDB authenticates against, including Kafka clusters and cloud providers.

You define a connection once here under an alias, then reference it by that alias from the parts of the config that use it — the [transaction log](config/log), [object storage](config/storage), and external sources.

Each entry maps an alias to a connection.
The tag, such as `!Kafka`, selects the remote type and determines its available fields.

```yaml
remotes:
  my-kafka: !Kafka
    bootstrapServers: "localhost:9092"

# ...then referenced by alias, e.g. by a Kafka transaction log:
log: !Kafka
  cluster: my-kafka
  topic: xtdb_topic
```

For the fields each remote type takes, and how a given component references its alias, see that component's documentation — e.g. [transaction log](config/log), [object storage](config/storage).

## Troubleshooting configuration

Config options to help an operator troubleshoot XTDB.

### Read-only Databases

Set all databases in the cluster to be in read-only mode.

By default set to false to have [databases](/about/dbs-in-xtdb) run in their configured modes.

```yaml
## Set to true to have *all* databases run in read-only mode
readOnlyDatabases: true
```

### Skip Databases

Set the configured databases as dormant (queriable but not accepting transactions).

By default an empty list or the result of splitting `!Env XTDB_SKIP_DBS` by `,`.

```yaml
skipDbs:
  - my_db
  - my_other_db
```

## Other configuration

### Postgres wire-compatible server

By default read-write Postgres wire-compatible server is started on localhost:5432.

``` yaml
server:
  # Host on which to start a read-write Postgres wire-compatible server.
  #
  # Default is "localhost", which means the server will only accept connections on the loopback interface.
  # Set to '*' to accept connections on all interfaces.
  host: localhost

  # Port on which to start a read-write Postgres wire-compatible server.
  #
  # Default is 0, to have the server choose an available port.
  # (In the XTDB Docker images, this is defaulted to 5432.)
  # Set to -1 to not start a read-write server.
  port: 0

  # Port on which to start a read-only Postgres wire-compatible server.
  #
  # The server on this port will reject any attempted DML/DDL,
  # regardless of whether the user would otherwise have the permission to do so.
  #
  # Default is -1, to not start a read-only server.
  # Set to 0 to have the server choose an available port.
  readOnlyPort: -1
```

A Postgres wire session starts in the time zone its client names in the startup `TimeZone` parameter.
Without one, it starts in the host's time zone, as the JVM finds it, whatever the node's `defaultTz` says.
That zone is the `TZ` environment variable where it is set, else the zone `/etc/localtime` links to or, for a copied file as in many container images, the file under `/usr/share/zoneinfo` with the same contents, falling back to `GMT`.
A `TZ` the JVM does not recognise gives the host's current offset, such as `GMT+01:00`.
The server reports that zone in the `TimeZone` parameter status, and it decides how casts between local and zoned dates and timestamps read.
Set `TZ=UTC` in the server's environment to keep sessions in UTC on a host configured for another zone.

#### Error SQLSTATEs

Over the Postgres wire protocol, RTDB maps errors to PostgreSQL SQLSTATE codes by explicit state, then by error kind, then by XTDB's category-and-code table:

`XX000` (internal error)

: Memory exhaustion (when a memory budget, byte limit, or allocator has no room), as well as internal faults, unavailable backends, busy errors, and not-found errors.
  Every error frame taking this fall-through `XX000` path is logged at `ERROR` on the server before it is sent, matching XTDB's Arrow out-of-memory handling.
  Conflicts reported as `XX000` are not logged as uncaught errors.

`53400` (configuration limit exceeded)

: Work that exceeds an operator-configured limit, such as `query.spillLimitBytes` (`rtdb.query/spill-limit`), a log message limit, or an OIDC response size limit.

`54000` (program limit exceeded)

: Work that exceeds a fixed implementation limit, such as compiled regular-expression size bounds, sort or plan size limits, or container offset limits.

`22003` (numeric value out of range)

: A numeric value that does not fit its target type, such as decimal precision overflow, an integer cell wider than its PostgreSQL wire type, or a time-value overflow.

Other errors keep XTDB's standard SQLSTATEs: for example, `0B000` for `xtdb/unindexed-tx`, `P0004` for `xtdb/assert-failed`, `0A000` for unsupported operations and stale prepared queries, `57014` for cancelled queries, `28P01` / `28000` / `42501` for authentication and authorization errors, `22P02` / `22P03` for invalid parameter representations, `25001` for `DISCARD` inside a transaction, and `08P01` for other caller (`incorrect`) errors.

### Flight SQL Server

By default a Flight SQL server is started on localhost, on a port the server picks; the XTDB Docker images pin it to 3000.

``` yaml
flightSql:
  # Host on which to start the Flight SQL server.
  #
  # Default is "127.0.0.1", which means the server will only accept connections on the loopback interface.
  # Set to '*' to accept connections on all interfaces.
  host: 127.0.0.1

  # Port on which to start the FLight SQL server.
  #
  # Default is 0, to have the server choose an available port.
  # (In the XTDB Docker images, this is defaulted to 3000.)
  # Set to -1 to not start a Flight SQL server.
  port: 0

  # How long a Flight SQL transaction may go without a call naming its handle before it is rolled back.
  # Advertised to clients as FLIGHT_SQL_SERVER_TRANSACTION_TIMEOUT.
  #
  # Default is "PT30M".
  transactionIdleTimeout: PT30M

  # How long a prepared statement may go without a call naming its handle before it is closed.
  # Advertised to clients as FLIGHT_SQL_SERVER_STATEMENT_TIMEOUT.
  #
  # Default is "PT30M".
  preparedStatementIdleTimeout: PT30M

  # How long a session may go without a call presenting its cookie before it is closed, with its connections.
  # A call presenting the cookie of a closed session fails with NOT_FOUND.
  #
  # Default is "PT30M".
  sessionIdleTimeout: PT30M

  # How long a session started by a call without a session cookie lasts if no later call presents its cookie.
  #
  # Default is "PT1M".
  sessionUnclaimedTimeout: PT1M

  # How long a query's page continuation stays redeemable after it is issued.
  # Presenting it later fails with rtdb/page-token-expired, and the client restarts the query.
  # Must be positive.
  #
  # Default is "PT15M".
  pageTokenTtl: PT15M
```

### Compactor

In RTDB Multi, the database writer plans compaction jobs deterministically.

The JVM compactor defaults to using roughly half the system's processor cores.

```yaml
compactor:
  # Number of threads to use for compaction.

  # Defaults to !Env XTDB_COMPACTOR_THREADS # or if that's not specified min(availableProcessors / 2, 1).
  # Set to 0 to disable the JVM compactor.
  threads: 4
```

### Indexer

Responsible for indexing transactions from the [transaction log](config/log).

Please consider reaching out at hello@xtdb.com if you feel the need to change any of these!

```yaml
indexer:
  # Set to false to disable indexing on the primary database (xtdb).
  #
  # Transactions are still accepted onto the log but are never processed,
  # so synchronous submits will hang waiting for a result that never arrives.
  # Submit with `async=true` to not hang.
  enabled: true # default

  # Number of operations the in-memory live-index buffers before reorganising them.
  # Low-level tuning, most deployments leave this alone.
  logLimit: 64 # default

  # The maximum size of a page in the in-memory live-index.
  # Low-level tuning, most deployments leave this alone.
  pageLimit: 1024 # default

  # ISO-8601 age at which a flush cut is due: once the oldest unflushed write
  # is this old, the current block is cut however little it holds.
  # A busy database cuts earlier, when its unflushed writes reach the byte budget.
  flushDuration: PT15M # default

  # Transaction ids to skip during indexing
  # Useful to work around a transaction that crashes the indexer.
  #
  # Applies to *all* databases on the node.
  #
  # Defaults to the `XTDB_SKIP_TXS` environment variable (a comma-separated list
  # of transaction ids, e.g. "12,15,16") if set, otherwise empty.
  skipTxs: []
```

### Garbage Collector

Reclaims object-store space by deleting files left behind once compaction has superseded them.

Runs on each database's indexing leader, at block boundaries.

```yaml
garbageCollector:
  # Set to false to retain superseded files indefinitely
  enabled: true # default
```

### Node ID

An identifier for the node. For example, used in [metrics](config/monitoring#metrics) and crash logging.

Defaults to `!Env XTDB_NODE_ID` otherwise is a short random string.

### Default TZ

Defaults to UTC.

On RTDB, set `RTDB_TZDB_FILE` to the path of an OpenJDK `tzdb.dat` file to replace the bundled time-zone database at runtime without rebuilding.

### Query execution and spill policy

On RTDB, a query's disk spill is unlimited by default for both server and embedded nodes, matching XTDB.
To cap the temporary disk space one query's spill files may hold at once, set `query.spillLimitBytes` in the node YAML or `RTDB_QUERY_SPILL_LIMIT_BYTES` in the environment:

```yaml
query:
  # Optional maximum bytes one query's spill files may hold at once.
  # Unset by default (unlimited). Set to 0 to refuse any spilling.
  spillLimitBytes: 1073741824
```

`query.spillLimitBytes` takes precedence over `RTDB_QUERY_SPILL_LIMIT_BYTES` when both are set.
A value of `0` refuses the first spilled byte, and any value that is not a non-negative integer fails startup.
A query that exceeds its configured spill limit fails with `rtdb.query/spill-limit` (SQLSTATE `53400`).

Spilling operators decide when to spill from their own configured memory shares rather than from free bytes in the node memory budget:

- `ORDER BY`, hash joins (build side), set operations (`INTERSECT`, `EXCEPT`, `UNION`), `WITH MATERIALIZED`, and ordered-set percentiles (`PERCENTILE_CONT`, `PERCENTILE_DISC`) spill to disk past their thresholds.
- `GROUP BY`, `DISTINCT`, and all other aggregate functions (including ordered `ARRAY_AGG`) keep their state in memory, matching XTDB.
  A query whose grouping or aggregate state exceeds the memory budget fails with a memory error (SQLSTATE `XX000`) rather than spilling.

Set `XTDB_JOIN_SPILL_THRESHOLD` (default `100000`) to control the build-row threshold above which join Bloom/IID pushdown filters are disabled; values of `0` or less disable those filters for nonempty builds, and non-integer values keep the default.

On RTDB, `--memory-limit` or `RTDB_MEMORY_LIMIT_BYTES` sets the allocation ceiling shared by the cache and query execution regions.
When neither is set, RTDB defaults to half of the memory available to the process: physical memory capped by the tightest cgroup memory limit (`memory.max` on cgroup v2 or `memory.limit_in_bytes` on cgroup v1), falling back to 1 GiB only when neither limit can be determined.

### RTDB node residency and admission

An RTDB `rtdb-multi node` admits a database it wakes, fails over or takes over against its open slots and its free execution memory.

- `--max-holdings N` caps how many databases the node writes at once.
  It defaults to the node's execution memory divided by 8 MiB, the estimated footprint of one awake idle database, and never less than 8 nor more than 4096: 64 for the default 512 MiB.
- Each activation also needs 8 MiB of execution memory free.
- Past either limit the node refuses the activation as overloaded (`AwakeState`), and the client is sent to the next node of its ring.
  The node never parks one database to admit another.
- `--park-after SECONDS` (default 300, and `0` disables it) parks a database nobody has used for that long and whose source has committed nothing in it, which frees its slot.
  Until then an idle database costs the node no periodic work: the node's background tasks visit a database only after it writes, and at its park.

## Ingest-only nodes (v2.2+)

An ingest-only node runs [external sources](external-sources/overview) and nothing else.

It has no query surface - no Postgres wire-compatible server, no Flight SQL server - making it useful for moving ingestion onto dedicated compute, away from the nodes serving queries.

For each configured database, the node joins that database's leader election and runs its external source when elected leader.

Started with the [`ingest` CLI command](#cli-toolsflags) — e.g. `docker run xtdb/xtdb ingest -f /config/xtdb.yaml`, or `args: ["ingest", "-f", "/config/xtdb.yaml"]` in Kubernetes — it takes its own top-level config file.

Each entry under `databases:` takes the same config as [`ATTACH DATABASE`](/about/dbs-in-xtdb#attachingdetaching-secondary-databases-v21) — `log`, `storage`, `externalSource`:

```yaml
remotes:
  src_kafka: !Kafka
    bootstrapServers: "localhost:9092"

# The databases to ingest into, keyed by name.
databases:
  kc_orders:
    log: !Kafka
      cluster: src_kafka
      topic: kc-orders-log
    storage: !Remote
      objectStore: !S3
        bucket: my-bucket
        prefix: kc-orders
    externalSource: !KafkaConnect
      remote: src_kafka
      topic: orders
      indexer: !Docs
        table: orders

# Required when any database uses a remote object store
diskCache:
  path: /var/cache/xtdb

# Serves /metrics and the liveness/readiness probes
healthz:
  port: 8080
```

The config also accepts [`memoryCache`](#caching), [`indexer`](#indexer), [`healthz`](config/monitoring#healthz-server) and [node ID](#node-id), with the same semantics as the regular node config.

`xtdb` is reserved for the primary database and can't be used as a database name here.

## Additional Concepts

### Using `!Env`

For certain keys, we allow the use of environment variables - typically, the keys where we allow this are things that may change **location** across environments.
Generally, they are either "paths" or "strings".

When specifying a key, you can use the `!Env` tag to reference an environment variable.
As an example:

``` yaml
storage: !Local
  path: !Env XTDB_STORAGE_PATH
```

Any key that we allow the use of `!Env` will be documented as such.

### CLI tools and flags

<details>
<summary>Changelog (last updated v2.3.0)</summary>

v2.3.0: `reset-compactor` and `export-snapshot` removed

: The [CLI tools](#cli-tools-flags) no longer include `reset-compactor` or `export-snapshot`.

  Both worked over block files: `reset-compactor` rebuilt the catalog from a block's L0 files, and `export-snapshot` copied one block's recoverable files.
  A database now recovers from its catalog root and the log above it, so there is no block to reset to or export.

  Remove any one-shot tasks or scripts that run either command; there is no replacement.

v2.1: top-level commands

: In v2.1, we changed the CLI to use top-level commands (not dissimilar to Git, for example).

  Previously, the playground and compact-only nodes were activated using optional flags - `--playground-port` and `--compact-only` respectively.

  `reset-compactor` and `export-snapshot` were also added in v2.1.
    
</details>

You can run various tools by passing arguments - either directly to the CLI or via Docker's arguments:

`node` (default, can be omitted)

: - `-f <file>`, `--file <file>`: specifies the configuration file to use.

`playground`

: Starts a playground - an in-memory server that will accept any database name, creating it if required.
  It serves both the Postgres wire protocol and [Flight SQL](#flight-sql-server), on every interface.
  Over Flight SQL, the database is named by the `x-xtdb-database` header or the session's `catalog` option.
  - `-p <port>`, `--port <port>` (default 5432): specifies the port to run the Postgres wire server on.
  - `--flight-sql-port <port>` (v2.2.1+, default 3000): specifies the port to run the Flight SQL server on.

`compactor`

: Starts a compactor-only node - useful for giving the compaction process more compute resources.
  - `-f <file>`, `--file <file>`: specifies the configuration file to use.

`ingest` (v2.2+)

: Starts an [ingest-only node](#ingest-only-nodes-v22) - runs the configured external sources, with no query surface.
  - `-f <file>`, `--file <file>`: specifies the configuration file to use.

`read-arrow-file <file>`

: reads an Arrow file and emits it as EDN

`read-arrow-stream-file <file>`

: reads an Arrow 'stream IPC format' file and emits it as EDN

e.g.

- Dockerfile: `CMD ["playground", "--port", "5439"]`
- docker-compose: `command: ["playground", "--port", "5439"]`
- Java uberjar: `java -jar xtdb.jar playground --port 5439`
- Clojure (with `xtdb-core` in your `deps.edn`): `clj -M xtdb.main playground --port 5439`

You can also pass `--help` to any of the commands to get command-specific help.
