# RTDB consolidation crate map

This inventory uses the bands from the consolidation work.
The current rules are in [RTDB crate architecture](crate-graph-target.md).

| Crate | Band | Role |
| --- | --- | --- |
| [`rtdb-columnar`](../../rust/crates/columnar/README.adoc) | base | Owns funded Arrow arrays, batches and column operations. |
| [`rtdb-format`](../../rust/crates/format/README.adoc) | base | Defines persisted encodings, trie layout, page formats and their readers. |
| [`rtdb-identity`](../../rust/crates/identity/README.adoc) | base | Issues and verifies node certificate identities. |
| [`rtdb-metrics`](../../rust/crates/metrics/README.adoc) | base | Records and exports runtime observations. |
| [`rtdb-observe`](../../rust/crates/observe/README.adoc) | base | Defines the passive observation ports and values used by folds and storage. |
| [`rtdb-text`](../../rust/crates/text/README.adoc) | base | Supplies the shared search tokenizer and text normalization. |
| [`rtdb-tls`](../../rust/crates/tls/README.adoc) | base | Handles key stores and TLS material used by process and source adapters. |
| [`rtdb-value`](../../rust/crates/value/README.adoc) | Foundation | Defines shared values, identities, time and errors. |
| [`rtdb-budget`](../../rust/crates/budget/README.adoc) | Foundation | Owns byte admission and runtime contracts. |
| [`rtdb-source-state`](../../rust/crates/source-state/Cargo.toml) | Foundation | Defines persisted source bindings, cursors, frontiers, faults, and lease state. |
| [`rtdb-record-decode`](../../rust/crates/record-decode/Cargo.toml) | Foundation | Provides pure exact value admission and Avro/JSON/Protobuf/primitive decoders. |
| [`rtdb-outbound`](../../rust/crates/outbound/Cargo.toml) | Storage and log | Provides verified rustls TLS, egress policy, HTTP client, and OAuth TokenSource Monitor. |
| [`rtdb-log`](../../rust/crates/log/README.adoc) | log | Owns database log framing, fencing, witnessed time and Logkeeper integration. |
| [`rtdb-store`](../../rust/crates/store/README.adoc) | store | Defines byte transport and conditional register operations. |
| [`rtdb-keys`](../../rust/crates/keys/README.adoc) | keys | Owns lineage keyrings, unit sealing and unit names. |
| [`rtdb-unit-store`](../../rust/crates/unit-store/README.adoc) | storage | Owns admitted byte access, unit storage and caches. |
| [`rtdb-expr`](../../rust/crates/expr/README.adoc) | fold | Evaluates typed scalar expressions and SQL values. |
| [`rtdb-fold-core`](../../rust/crates/fold-core/README.adoc) | fold | Decides log application, temporal visibility, erase masks and writer fences. |
| [`rtdb-fold-persisted`](../../rust/crates/fold-persisted/README.adoc) | fold | Owns the installed index, catalog folds, held snapshots and persisted reads. |
| [`rtdb-ordered-index`](../../rust/crates/ordered-index/README.adoc) | fold | Maintains and reads ordered secondary-index runs. |
| [`rtdb-plan`](../../rust/crates/plan/README.adoc) | fold | Owns logical plans, relational rewrites and funded cursor contracts. |
| [`rtdb-query`](../../rust/crates/query/README.adoc) | fold | Prepares and executes funded query plans and installs scan sources. |
| [`rtdb-query-columnar`](../../rust/crates/query-columnar/README.adoc) | fold | Owns funded Arrow layouts, projections, selections and IPC frames. |
| [`rtdb-query-functions`](../../rust/crates/query-functions/README.adoc) | fold | Binds and evaluates typed batch expression kernels. |
| [`rtdb-query-operators`](../../rust/crates/query-operators/README.adoc) | fold | Owns compiled operator templates, join filters and spill cursors. |
| [`rtdb-query-scan`](../../rust/crates/query-scan/README.adoc) | fold | Executes partition scans, page selection and bitemporal row resolution. |
| [`rtdb-search`](../../rust/crates/search/README.adoc) | fold | Builds and reads full-text search artefacts. |
| [`rtdb-spatial`](../../rust/crates/spatial/README.adoc) | fold | Builds and reads spatial index artefacts. |
| [`rtdb-sql`](../../rust/crates/sql/README.adoc) | fold | Parses and binds SQL into admitted operations and plans. |
| [`rtdb-vector`](../../rust/crates/vector/README.adoc) | fold | Builds and searches approximate nearest-neighbour index artefacts. |
| [`rtdb-xtql`](../../rust/crates/xtql/README.adoc) | fold | Binds XTQL forms into logical query plans. |
| [`rtdb-maintenance`](../../rust/crates/maintenance/README.adoc) | writer | Plans and executes compaction and derived-file maintenance. |
| [`rtdb-tx`](../../rust/crates/tx/README.adoc) | writer | Admits and replays database transactions through resolution ports. |
| [`rtdb-writer`](../../rust/crates/writer/README.adoc) | writer | Sequences, submits and flushes database writes. |
| [`rtdb-erasure`](../../rust/crates/erasure/README.adoc) | erasure | Executes reachability collection, physical erasure and custody retirement. |
| [`rtdb-reclaim`](../../rust/crates/reclaim/README.adoc) | erasure | Defines authenticated reclaim images, reachability decisions and retained floors. |
| [`rtdb-cell`](../../rust/crates/cell/README.adoc) | cell | Owns database placement, membership, routing and lifecycle within a cell. |
| [`rtdb-edge`](../../rust/crates/edge/README.adoc) | edge | Routes ingress and peer traffic to the selected cell member. |
| [`rtdb-adapter-server`](../../rust/crates/adapter-server/README.md) | serve | Serves the Adapter v1 Flight protocol through attachment and lifecycle ports. |
| [`rtdb-flight-sql`](../../rust/crates/flight-sql/README.adoc) | serve | Serves SQL and database actions over Arrow Flight. |
| [`rtdb-source`](../../rust/crates/source/Cargo.toml) | Ingestion | Owns closed `SourceKinds` registry, `SourceSupervisor`, fault classification, and mappers. |
| [`rtdb-source-kafka`](../../rust/crates/source-kafka/Cargo.toml) | Ingestion | Pure-Rust fetch-only Kafka source adapter over `rtdb-outbound` and `rtdb-source`. |
| [`rtdb-source-postgres`](../../rust/crates/source-postgres/Cargo.toml) | Ingestion | Passive PostgreSQL snapshot and `pgoutput` source adapter over `rtdb-outbound` and `rtdb-source`. |
| [`rtdb-native-api`](../../rust/crates/native-api/README.adoc) | serve | Defines the native database protocol and its shared Flight framing. |
| [`rtdb-node`](../../rust/crates/node/README.adoc) | serve | Assembles local database attachments and connects them to session services. |
| [`rtdb-pg-codec`](../../rust/crates/pg-codec/README.adoc) | serve | Encodes and decodes PostgreSQL values for the server and source. |
| [`rtdb-pgwire`](../../rust/crates/pgwire/README.adoc) | serve | Serves the PostgreSQL frontend protocol through the session host port. |
| [`rtdb-resolve`](../../rust/crates/resolve/README.adoc) | serve | Resolves submitted SQL and prepared writes at an admitted cut. |
| [`rtdb-auth`](../../rust/crates/auth/README.adoc) | serve | Owns credentials, workload authorization and trust-root following. |
| [`rtdb-session`](../../rust/crates/session/README.adoc) | serve | Owns connection state and caller-scoped reads and writes. |
| [`rtdb-azure`](../../rust/crates/azure/README.adoc) | backend | Implements byte storage against Azure Blob Storage. |
| [`rtdb-gcs`](../../rust/crates/gcs/README.adoc) | backend | Implements byte storage against Google Cloud Storage. |
| [`rtdb-s3`](../../rust/crates/s3/README.adoc) | backend | Implements byte storage against Amazon S3. |
| [`rtdb-store-fs`](../../rust/crates/store-fs/README.adoc) | backend | Implements byte storage using the local filesystem. |
| [`rtdb-ffi`](../../rust/crates/ffi/README.adoc) | process | Exposes the in-process RTDB service through a C ABI. |
| [`rtdb-filesystem-observer`](../../rust/crates/filesystem-observer/README.adoc) | process | Runs the filesystem ingestion observer process. |
| [`rtdb-host`](../../rust/crates/multi/README.adoc) | process | Assembles placed applications, listeners, backend providers and process lifetimes. |
| [`rtdb-identity-issuer`](../../rust/crates/identity-issuer/README.adoc) | process | Runs the certificate issuance entry point. |
| [`rtdb-multi`](../../rust/crates/multi-cli/README.adoc) | process | Launches Multi node, worker, ingress and control processes. |
| [`rtdb-conformance`](../../rust/crates/conformance/README.adoc) | test | Compares RTDB results with the reference implementation and SQL fixtures. |
| [`rtdb-e2e`](../../rust/crates/e2e/README.adoc) | test | Exercises deployed contracts across complete RTDB processes and providers. |
| [`rtdb-simulation`](../../rust/crates/simulation/README.adoc) | test | Supplies deterministic schedules and checks for RTDB protocols. |
| [`rtdb-testkit`](../../rust/crates/testkit/README.adoc) | test | Supplies shared fixtures for storage, logs and placed databases. |

## Shared boundaries

- `rtdb-observe` lets the storage and fold bands use observation ports without bringing in the concrete metrics runtime.
- `rtdb-pg-codec` lets the PostgreSQL source and server use the same encoding without depending on each other.
- `rtdb-store` owns the Store scope shared by the grant verifier and the Store protocol.
- `rtdb-unit-store` supplies the passive staging and read adapters used by fold and maintenance.
- `rtdb-reclaim` supplies reclaim decisions and evidence below the erasure driver.
- The cloud and local storage providers, Kafka and PostgreSQL source are separate packages.
- The KMS implementations remain available through KeyHome and the host AWS feature.
