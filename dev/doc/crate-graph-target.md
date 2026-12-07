# RTDB crate architecture

This is the dependency contract for the Rust workspace.
The layers below run from the foundation up to the process roots.
An arrow `A -> B` means A depends on B.
Dependencies point to the same or a lower layer, with the named exceptions under [Upward test dependencies](#upward-test-dependencies) and [Known violations](#known-violations).
Normal and build dependencies, including optional and target-specific declarations, must follow the permissions below.
An unlisted dependency is forbidden unless its exact edge is recorded under [Known violations](#known-violations).

## 1. Foundation

**Crates.** `rtdb-budget`, `rtdb-columnar`, `rtdb-crypto`, `rtdb-effects`, `rtdb-format`, `rtdb-geometry`, `rtdb-history`, `rtdb-observe`, `rtdb-pg-codec`, `rtdb-record-decode`, `rtdb-seal`, `rtdb-source-state`, `rtdb-sql-syntax`, `rtdb-text`, `rtdb-value`, `rtdb-wire`.

**Owns.** Shared identities, values, time values, effect ports, errors, budgets, columnar primitives, compatibility routines, tokenization and persisted encodings.
`rtdb-value` owns passive values, time, identities, numeric text and error values.
Its default features are empty, and Arrow-backed values opt in via `arrow`.
`rtdb-budget` owns memory admission, allocation lifetimes and page geometry.
`rtdb-crypto` owns canonical public keys, deterministic signed envelopes, AES-GCM and HKDF-SHA256.
`rtdb-effects` owns narrow host-effect ports (`Monotonic`, `WallClock`, `Entropy`, `CpuMeter`), constant keeper-clock skew (`Skew`, `Skewed`), and the sole paused-runtime builder (`deterministic::DeterministicEffects`).
`rtdb-history` owns the ordered entry sections, passive register contracts, canonical birth, and authenticated fork-filter opening.
`rtdb-format` owns generic schema framing, the trie encoding and layout, the immutable copy-on-write page codec, and the plaintext log record encoding in `log_record`.
`rtdb-geometry` owns the pure geometry kernel, coordinate spaces, WKB codec, exact and prepared predicates, envelopes, measures and spatial cover keys.
`rtdb-observe` defines observation traits and the values they carry.
`rtdb-pg-codec` encodes and decodes PostgreSQL values shared by the source and pgwire, using `rtdb-record-decode` primitives for source value admission.
`rtdb-record-decode` owns pure synchronous record decoders (Avro, JSON, Connect JSON, Protobuf, primitives), `Refusal`, exact-conversion primitives, closed WHATWG charsets, and the native locale-free timestamp grammar.
`rtdb-sql-syntax` owns the single RTDB SQL lexicon, lexer, recursive-descent + Pratt parser, exact RTDB-only AST, `ParseBudget`, and furthest-failure `SyntaxError`.
`rtdb-seal` owns pure cryptographic sealing constructions (`Frames` and `Record`), key-source typing (`KeySource`, `KeyMaterial<S>`, `Sealed<S>`) and consumer-built AAD `Binding` with no I/O or key storage.
`rtdb-source-state` owns kind-agnostic persisted source values (`SourceKindId`, `Mark`, `Cursor`, `Frontier`, `UpstreamId`, `DecodeEnvironment`, `UpstreamLease`, `PendingRelease`, `SourceBinding`), source-family schemas, and the passive `SourceRegister`.
`rtdb-wire` compiles all RTDB `.proto` definitions (`rtdb.error.v1`, `rtdb.session.v1`, `rtdb.gateway.v1`, `rtdb.v1`, `rtdb.admin.v1`, `rtdb.data.v1`, `rtdb.cell.v1`) and owns the single canonical `rtdb.error.v1.Error` codec.

**Forbidden knowledge.** Database operation, provider clients, scheduling, I/O and ambient clocks belong outside Foundation.
Observation recorders and exporters belong at the roots.

**Allowed dependencies.** Foundation only.

## 2. Storage and log

**Crates.** `rtdb-azure`, `rtdb-blob`, `rtdb-gcs`, `rtdb-identity`, `rtdb-identity-aws`, `rtdb-keys`, `rtdb-log`, `rtdb-net`, `rtdb-outbound`, `rtdb-read-tiers`, `rtdb-s3`, `rtdb-scratch`, `rtdb-store`, `rtdb-store-fs`, `rtdb-tls`, `rtdb-trust`, `rtdb-unit-store`.

**Owns.** `rtdb-blob` owns the provider-neutral byte-storage contract (`BlobStore` with required methods only, `BlobRetirement`, `ProviderProfile` with sum-type dimensions carrying `VersionInventory`/`RetentionHolds`/`LocalFiles`, `NamespaceId`, `StorageRoot`, disjoint `UnitSpace`/`ImmutableSpace`/`RegisterSpace`/`RetirementHandle`, content-addressed `publish`, tag-CAS `Register`, and `IoRegion`/`IoLane`/`ReadLease`/`ReadReservation`).
`rtdb-read-tiers` owns sealed-byte read tiers (`DiskCache` with its Active Object writer, concrete `ReadTiers`, unified Monitor `CacheBudget`, index-supplied `ViewKey`, and the peer client port) with no keys, no plaintext, and no TLS server.
`rtdb-store` owns conditional directory registers.
A create-only put claims an absent key.
A matching put replaces the value identified by the observed tag.
An immutable publication uses create-only and then compares the stored bytes if the key already exists.
S3 uses `If-None-Match: *` and `If-Match: <etag>`.
Azure uses the same HTTP headers for blob ETags.
GCS uses `x-goog-if-generation-match` with zero for creation and the observed generation for replacement.
The filesystem uses an atomic no-clobber publication, compares bytes after a conflict, and performs a tagged replacement under a cross-process lock.
`rtdb-log` owns ordered database log operations, fencing and witnessed time.
It also owns sealed log wire records and verifies their evidence, using lineage values from `rtdb-history`.
Its `database_scope` binds Logkeeper access to a pool and database.
Its `segment_log` reads retained segments and appends through the writer seat.
`rtdb-keys` owns `KeyService` (`GenerationState::{Live, Destroyed, Absent}`), `FaultyKeyService`, `KeyRetirement` (`KeyRetirement::faulty`), dense per-database `DatabaseKeys` (`destroy_series` under `RetirementGrant::condemned_series`), publication `UnitKeyrings`, `SecretVault`, lineage secret derivation, claims and protected-read tokens.
`rtdb-scratch` owns always-sealed local scratch storage over `rtdb-seal::Frames` under a process-only ephemeral key source.
`rtdb-unit-store` owns `UnitStore` (`UnitStore::open` and `UnitStore::open_provider`, which consumes `OpenedProvider`'s private `UnitSpace`), deterministic `Frames` unit sealing, `PlaintextTier`, create-only `UploadIntent` / `settle_intent`, plaintext delivery, and unit names.
`rtdb-trust` owns capability proofs, rights, root observations and signing custody ports.
`rtdb-identity` owns certificate identity.
`rtdb-identity-aws` implements AWS attestation, certificate issuance and the signed function URL client.
`rtdb-tls` supplies TLS material and validates certificate paths.
`rtdb-net` owns the `Network` port (`TcpNetwork`, `MemoryNetwork` running rustls mTLS over duplex streams), the passive stream fault decorator `faulty::Faulty<N>`, and the network contract suite.
`rtdb-outbound` owns verified outbound TLS/plaintext transport security, node egress policy (`EgressPolicy`/`Destination`), `NonZeroTimeout`, the rustls HTTP client, and the OAuth `TokenSource` Monitor.
`rtdb-identity` supplies the trust anchors and maps validated node certificates to subjects.
The `rtdb-log` Logkeeper adapter implements the identity subject codec for its transport.
Filesystem and cloud adapters carry bytes.

**Forbidden knowledge.** The Store byte contract is independent of page layout, lineage key material, catalog policy and transaction semantics.
Filesystem and cloud providers are leaves named only by Roots, including in tests.

**Allowed dependencies.** Foundation plus these named edges within this layer.

- `rtdb-keys -> rtdb-blob` for key-home error and object-key types.
- `rtdb-read-tiers -> rtdb-blob` for sealed-byte reads and `IoRegion` admission.
- `rtdb-unit-store -> rtdb-blob`, `rtdb-keys`, `rtdb-read-tiers`, and `rtdb-scratch` for unit sealing, opening, read tiers, and plaintext-tier spill.
- `rtdb-unit-store -> rtdb-store` for conditional storage of sealed units, `rtdb-trust` for signer custody, and `rtdb-log` for log evidence.
- `rtdb-trust` and `rtdb-store` may use `rtdb-log` for evidence in capability proofs and Store records.
- `rtdb-log -> rtdb-identity` for the Logkeeper subject codec.
- `rtdb-outbound -> rtdb-tls` for verified rustls certificate path validation.
- The host assembles certificate identity with the keeper transport.
- `rtdb-azure`, `rtdb-gcs`, and `rtdb-s3` may use `rtdb-blob`, `rtdb-keys`, and `rtdb-store` (with no dependency on `rtdb-unit-store`); `rtdb-store-fs` may also use `rtdb-unit-store` while `LocalStore` still bridges legacy test callers.

## 3. Index

**Crates.** `rtdb-fold-core`, `rtdb-fold-persisted`.

**Owns.** `rtdb-fold-core` calculates log-fold, temporal visibility, erase-mask and writer-fence decisions from supplied inputs.
`rtdb-fold-persisted` owns the installed catalog and live index, catalog pages, placed roots, persisted reads and snapshots.
It applies fold decisions to captured heads and exposes read metadata directly through `IndexHead` and `FoldMeta`.
It owns copy-on-write traversal and editing, with separate ports for reading pages and publishing each addressing scheme.

**Forbidden knowledge.** The index is independent of writer orchestration, compaction and erasure scheduling, query plans, database lifecycle and transport.

**Allowed dependencies.** `rtdb-fold-core` may depend on Foundation only.
`rtdb-fold-persisted` may use Foundation, the non-leaf crates of Storage and log, and `rtdb-fold-core`.

## 4. Write path

**Crates.** `rtdb-erasure`, `rtdb-maintenance`, `rtdb-reclaim`, `rtdb-tx`, `rtdb-writer`.

**Owns.** Transaction admission, replay, the resolution port and the funded decision clock live in `rtdb-tx`.
`rtdb-writer` sequences, applies, publishes and flushes database writes.
`rtdb-maintenance` plans and runs compaction and derived-file maintenance.
`rtdb-reclaim` owns reachability and reclaim decisions, and `rtdb-erasure` carries out physical erasure, collection and custody retirement.

**Forbidden knowledge.** Keep SQL syntax, planning, expression evaluation, query execution, connection policy and transport out of write application.
The writer takes a resolved transaction through the resolution port.

**Allowed dependencies.** Foundation, the non-leaf crates of Storage and log, and Index, plus these Write path edges.

- `rtdb-writer -> rtdb-tx` to admit and apply resolved records, and `rtdb-writer -> rtdb-maintenance` to run maintenance against captured state.
- `rtdb-tx -> rtdb-reclaim` for pending erase receipt admission and settlement, and `rtdb-writer -> rtdb-reclaim` for ledger recording and retirement decisions.
- `rtdb-erasure -> rtdb-reclaim` for reclaim decisions and evidence, and `rtdb-erasure -> rtdb-maintenance` for rewrites.

### Evaluation-core decision (cut-query)

The choice was whether write application required evaluation of defaults, checks or DML predicates.
If it did, a pure evaluation core under the Write path would let `rtdb-tx` or `rtdb-writer` depend on the necessary evaluator and plan contracts, with request resolution and SQL binding above the writer.
If it did not, all expression and plan use would move above the writer and application would consume resolved records.

`cut-query` chose the resolved-record boundary in `e6396b07b4`, following the analyzer move in `d342b91f65`.
The transaction-side plan use validated search analyzers, which belongs to `rtdb-text`.
The expression use bounded allocation for missing-document-ID diagnostics, which belongs to `rtdb-budget`.
`rtdb-resolve` evaluates against the captured read view and returns the resolved effects through `rtdb-tx`'s port.
The host supplies the resolver at database assembly, and the session calls it through the transaction batch port.
The lint therefore rejects Write path dependencies on `rtdb-eval`, `rtdb-plan` and the rest of Query engine.

## 5. Query engine

**Crates.** `rtdb-eval`, `rtdb-lang`, `rtdb-ordered-index`, `rtdb-plan`, `rtdb-query`, `rtdb-query-operators`, `rtdb-query-scan`, `rtdb-resolve`, `rtdb-search`, `rtdb-spatial`, `rtdb-sql`, `rtdb-vector`, `rtdb-xtql`.

**Owns.** `rtdb-sql` owns SQL syntax and binds it into `rtdb-plan` contracts.
`rtdb-xtql` binds XTQL into the same representation.
`rtdb-lang` owns the single definition of the RTDB query language below `rtdb-plan`: `FunctionCatalog`, closed callable identities, one module per callable family (`Body::{Compute, Effect}`), type promotion, `CastPlan`, `AggregateDef`, `Kernel`, `Operand`, lifts, `EvalContext`, session environment, pg-catalog lookup, spatial helper contracts, and value-level scalar operations.
`rtdb-eval` sits above `rtdb-plan` and owns the sole synchronous expression evaluator: `Program` (`Lowered | RowOnly` lowering, lazy run-constant slots, compiled regexes), single-owner `ProgramRun` over `ColumnBatch` returning `ChargedColumn`, funded `BoundParameters`, and unconditional `Immutable` bind-time folding.
`rtdb-plan` owns logical and physical plan shapes, relational rewrites, plan descriptions and the shared cursor contracts.
`rtdb-columnar` owns funded batch layouts, cursors, cells and selections, `rtdb-format` owns batch IPC framing, `rtdb-query-operators` owns physical operators, including grouping, aggregation, sort, windows, key extraction, output materialization and spill cursors, and `rtdb-query-scan` owns scan planning and row visibility resolution.
`rtdb-query` executes physical plans over captured snapshots and drives injected scan ports.
`rtdb-plan` binds table sources and scalar function identities and carries the scan access into the physical node.
`rtdb-query` normalizes the scan at admission and selects index work against each captured partition.
`rtdb-query-scan` receives the captured scan policy, evaluator and page source at open.
`rtdb-search`, `rtdb-vector`, `rtdb-spatial` and `rtdb-ordered-index` implement side-index read and build ports.
`rtdb-resolve` owns SQL submission checks, DML resolution over the transaction's captured read view and the receiver clock observation port used during resolution.

**Forbidden knowledge.** The executor, its role crates and its side-index plug-ins operate on bound values and plans, with SQL and XTQL syntax confined to binding and request resolution.
Keep writer orchestration, lifecycle and provider implementations out of query execution.

**Allowed dependencies.** Every crate in this layer may use Foundation.
The executor, query operators, scans, resolver and side-index plug-ins may also use Index and the named `rtdb-unit-store`, `rtdb-scratch` and `rtdb-store` ports for admitted page access and always-sealed spill.
Within this layer, the execution crates are `rtdb-eval`, `rtdb-lang`, `rtdb-plan`, `rtdb-query` and the `rtdb-query-*` crates listed above.

- `rtdb-plan -> rtdb-keys` derives the places and row keys a bound plan can read.
- `rtdb-plan -> rtdb-lang` uses the single query-language definitions (`FunctionCatalog`, `CastPlan`, callable identities, and `Volatility`).
- `rtdb-eval -> rtdb-lang` and `rtdb-eval -> rtdb-plan` bind and execute synchronous `Program`s over `rtdb-columnar` batches.
- `rtdb-sql -> rtdb-eval`, `rtdb-sql -> rtdb-lang`, `rtdb-sql -> rtdb-plan` and `rtdb-sql -> rtdb-xtql` supply expression folding, language definitions, plan binding and embedded XTQL binding respectively.
- `rtdb-xtql` may use `rtdb-lang` and `rtdb-plan` for shared language definitions, expression, schema and plan contracts.
- `rtdb-query-scan` may use `rtdb-eval` and `rtdb-plan` to evaluate batch expressions over `rtdb-columnar`.
- `rtdb-query-operators` may use `rtdb-eval`, `rtdb-lang` and `rtdb-plan` to build physical operator templates over `rtdb-columnar`.
- `rtdb-query`, `rtdb-resolve` and the side-index plug-ins may use the execution crates to run plans or implement execution and scan ports.
- `rtdb-resolve -> rtdb-sql` binds submitted SQL, and `rtdb-resolve -> rtdb-tx` implements the resolution port declared by the consumer of resolved writes.

## 6. Ingestion

**Crates.** `rtdb-source`, `rtdb-source-kafka`, `rtdb-source-postgres`.

**Owns.** `rtdb-source` owns the ingestion core: closed `SourceKinds` registry, `SourceSupervisor` Active Object, per-site fault classification and `UpstreamOutage`, `SourceStatus` Monitor, `Mirror` and `RowTransform`s, quarantine routing, lease-release dispatch, and the `SourceCredentials` port implementing `rtdb-tx::ingest::SourceRuntime`.
`rtdb-source-postgres` and `rtdb-source-kafka` are passive source adapters over `rtdb-source`, `rtdb-outbound`, `rtdb-record-decode`, and `rtdb-pg-codec`; they never depend on `rtdb-tx` or `rtdb-unit-store`.

**Forbidden knowledge.** Keep transaction application and query execution behind their owning ports.
Only Roots assemble `SourceKinds` with the concrete `rtdb-source-postgres` and `rtdb-source-kafka` adapters, including in tests.

**Allowed dependencies.** Foundation for all three crates.
`rtdb-source` uses `rtdb-keys`, `rtdb-outbound`, and `rtdb-tx` (for the writer-declared `rtdb-tx::ingest` port).
`rtdb-source-postgres` and `rtdb-source-kafka` use `rtdb-outbound` and `rtdb-source`.
Roots supply the concrete services (`Monotonic`, `WallClock`, `Entropy`, `IncidentSink`, `SecretVault`, `OutboundConnector`).

## 7. Control plane

**Crates.** `rtdb-cell`, `rtdb-edge`.

**Owns.** The cell owns database lifecycle, names, routes, members, timers and writer residency.
The cell owns the route, name, membership and due register records and the lifecycle retry records that arm due timers.
These registers use the byte-store CAS and tagged-read operations through the same register envelope used by the writer and fold.
The cell confirms database heads and owns the pool change feed’s source positions, scheduling and continuity checks.
`rtdb-cell` is the only crate that hands out database handles.
Its `database_handle` module owns capture, file reads, ordered reads, transactions, Store operations and delivery.
The cell’s lifecycle and agent modules drive placement, ranking, source scheduling and due work.
Due collection calls the writer storage port whose erasure implementation the host injects.
Session, protocols and edge access `rtdb-writer`, `rtdb-tx`, `rtdb-log`, `rtdb-fold-persisted` and `rtdb-keys` only through those handles.
A placed handle owns confirmed heads, ordered writes, applied progress, retention turns and the placement’s source and maintenance loops.
The cell supplies file reads, token and custody key checks, and protected delivery grants to the session.
The cell admits custody inspections and confirms derivative retirement against the authority of the original carrier.
The edge serves ingress and peer relay using the cell's routing contract.

**Forbidden knowledge.** Keep session and transaction state, client protocol translation and query execution out of control-plane policy.
The edge obtains ingress candidates, local name resolution and peer membership decisions through cell ports.

**Allowed dependencies.** `rtdb-cell` may use Foundation, non-leaf Storage and log, Index and Write path to carry out lifecycle work.
`rtdb-edge` may use Foundation, `rtdb-cell` for routing and `rtdb-identity` for peer authentication.

## 8. Data plane

**Crates.** `rtdb-auth`, `rtdb-session`.

**Owns.** `rtdb-auth` owns native credentials, OIDC authentication, `Principal`, rights-based authorization, and capability admission against `rtdb-trust`.
The cell implements `rtdb-trust`'s root-register and custody ports, supplying rotations, root sets, and pool signing keys.
`rtdb-session` owns connections, session state, transactions and reads through acquired database handles.
The session uses the cell for database lookup, attachment and lifecycle.
A placed attachment shares its database handle, files, memory, read tokens and clock across concrete query, write, feed, Store, custody, lifecycle and health ports.
Session admission binds a required right to the current attachment and selects its unscoped or labelled route.
The session sends buffered SQL and document writes to the injected resolver against a captured view.
Capability proofs and protected-read bindings come from their defining trust, log, Store and fold modules.
The session owns the prepared-statement cache, keyed by statement text, and the memory the cache retains.
Prepared statements keep a weak reference to the cache for rebinding and hand the executor a plan and captured context.
Catalog lookup recording and replay remain plan contracts in `rtdb-plan`.

**Forbidden knowledge.** Keep client framing, concrete backends and side-index implementations out of the session.
Database lifecycle, placement and kernel access go through the cell's contracts.

**Allowed dependencies.** `rtdb-auth` uses Foundation (`rtdb-budget`, `rtdb-crypto`, `rtdb-effects`, `rtdb-observe`, `rtdb-value`) and `rtdb-trust` only.
`rtdb-session` uses Foundation and the query engine for SQL and query execution, the cell and auth for lifecycle and admission, and the defining contracts in keys, log, Store, fold and transaction crates.
The concrete resolver and side-index plug-ins are supplied at assembly.

## 9. Protocols

**Crates.** `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-cell-api`, `rtdb-data-api`, `rtdb-flight-sql`, `rtdb-native-api`, `rtdb-pgwire`, `rtdb-xtdb-wire`.

**Owns.** Flight SQL, pgwire, `rtdb-data-api`, `rtdb-cell-api`, and the adapter server translate wire requests and responses at session and cell ports.
`rtdb-data-api` serves the `rtdb.data.v1` tonic gRPC protocol strictly through `rtdb-session` ports.
`rtdb-cell-api` serves the `rtdb.cell.v1` tonic gRPC protocol strictly through `rtdb-cell` ports with constructor-injected collaborators.
`rtdb-adapter-api` owns the generated `rtdb.data.v1` and `rtdb.cell.v1` messages and the passive Flight framing codec.
`rtdb-native-api` and `rtdb-adapter-api` own protocol messages and framing.
`rtdb-xtdb-wire` is the wire-layer compatibility leaf owning the passive Transit client codec; no engine crate depends on it.

**Forbidden knowledge.** Keep planning, query execution, kernel operations, runtime assembly and direct database state access out of protocol code.
Route data operations through the session and lifecycle operations through the cell.

**Allowed dependencies.** Foundation for all protocol crates.
The servers use auth, session and cell for admission and requests, and native-api and adapter-api for framing.
Their translators import passive capability, seal, custody, Store and transaction values from the crates that define those contracts.
Flight SQL and pgwire obtain SQL control classifications, result schemas and cursors through session ports.
`rtdb-pgwire` uses `rtdb-pg-codec` for PostgreSQL values.
`rtdb-native-api` may use `rtdb-plan` for schema values.

## 10. Roots

**Crates.** `rtdb-acceptance`, `rtdb-cloud-identity`, `rtdb-e2e`, `rtdb-ffi`, `rtdb-filesystem-observer`, `rtdb-host`, `rtdb-identity-issuer`, `rtdb-metrics`, `rtdb-multi`, `rtdb-node`, `rtdb-simulation`, `rtdb-source-import`, `rtdb-testkit`, `rtdb-xtdb-import`.

**Owns.** Roots wire parts together and own no library logic.

- `rtdb-acceptance` drives the RTDB binary black-box across RTDB-owned SQL/XTQL, client-driver, bitemporal history, recovery, and ingest acceptance tiers.
- `rtdb-cloud-identity` implements production cloud credential sources (AWS default chain, Azure managed identity and workload federation, GCP ADC, static) and developer token-file sources for `rtdb-s3`, `rtdb-gcs` and `rtdb-azure`.
- `rtdb-e2e` exercises deployed processes and providers through end-to-end scenarios.
- `rtdb-ffi` starts an embedded node and binds its runtime to the C ABI.
- `rtdb-filesystem-observer` connects the filesystem source to the observer runtime and its serving session.
- `rtdb-host` parses process configuration, selects concrete providers, connects cell and session ports to listeners, and manages startup, exporters and teardown.
  It assembles the node’s Logkeeper clients and schedules the keeper hint refresh.
- `rtdb-identity-issuer` launches the certificate issuer with its configured identity providers.
- `rtdb-metrics` installs concrete observers and exposes their measurements to process exporters.
- `rtdb-multi` dispatches the node, worker, ingress and control modes.
- `rtdb-node` exercises placed node assembly through shared fixtures.
- `rtdb-simulation` assembles deterministic clocks, schedules and fault inputs for protocol scenarios.
- `rtdb-source-import` is the offline compatibility tool translating legacy Java properties, JAAS, keystores, Connect converters/SMTs, and `SimpleDateFormat` patterns into typed RTDB source bindings and credentials.
- `rtdb-testkit` assembles shared fixtures for storage, logs and placed databases.
- `rtdb-xtdb-import` is the client-to-client migration tool reading XTDB history over pgwire, replaying grouped batches into RTDB at explicit system times, and verifying full target history against replayed source rows.

**Forbidden knowledge.** Keep database policy and reusable service implementations with their owning libraries, outside process assembly.
A library may name test support through dev-dependencies only.
The only incoming edges to other Roots are the exceptions below.

**Allowed dependencies.** Process roots and test support can assemble parts from every lower layer, including concrete provider and ingestion leaves.
`rtdb-metrics` uses Foundation to implement observation ports.

- `rtdb-multi`, `rtdb-ffi` and `rtdb-filesystem-observer` may use `rtdb-host` for shared process startup and teardown.
- `rtdb-host` may use `rtdb-cloud-identity` to wire cloud credential ports into provider leaves.
- Roots may use `rtdb-metrics` to install or inspect the concrete observation implementation.
- The `rtdb-node`, `rtdb-acceptance` and `rtdb-e2e` test harnesses may use other Roots through dev-dependencies to exercise real assembly.

## Upward test dependencies

Workspace tests may depend on `rtdb-testkit` and `rtdb-simulation` through dev-dependencies for shared fixtures and deterministic execution.
No other upward test dependency exists.

## Cross-cutting rules

- Foundation, the index fold and Query engine's decision and execution code are pure.
  Supply time, scheduling, transport and byte access through explicit values or ports.
  Roots inject effect implementations, including side-index implementations, into the consumers of those ports.
  The ordered index takes cache synchronization, branch decode scheduling and pack staging from the process root.
- Dev-dependencies may exercise roles in the same and lower layers, subject to the incoming restrictions on provider and ingestion leaves, Roots and test support.
  Keep crate-local helpers in tests and put shared fixtures in `rtdb-testkit`.
  Reach shared fixtures and simulation only through dev-dependencies.
  Production features cannot expose or activate test helpers.
- `#[path]` must stay within the owning crate, including in tests.
- `dev/lint-vocabulary.sh` runs the architecture ratchet in `tools/crate-graph/check.py`.
  The check compares workspace membership and layer order to the layers above, enforces Cargo declaration and literal module-path boundaries, and requires every known violation to still be present and to match `tools/crate-graph/inversions.allow`.
  Remove the known-violation row and its allowlist entry in the commit that removes the edge.
- The roots rule is **machine-checked** at the public entry-point boundary by [root_entrypoints.py](../../tools/crate-graph/root_entrypoints.py) in `dev/lint-vocabulary.sh`.
  Unrestricted `pub` declarations in process roots and library harness roots must have an explicit entry and reason in [root-entrypoints.allow](../../tools/crate-graph/root-entrypoints.allow).
  A public re-export identifies each individual name.
  Review the bodies of allowed entry points for assembly and port wiring.

## Review checks

- Purity beyond the zero-allowance source patterns in `tools/crate-graph/purity.py`, ambient std/tokio clocks, and the effect behavior of external libraries are **not machine-checked**.
  Review call paths for ambient clocks, I/O, randomness and task creation, and trace each effect to the narrow `rtdb-effects` port and its root-supplied implementation.
- Ownership within a crate, including traits-only observation and the use of plan and result-schema types as contracts, is **not machine-checked**.
  Review public signatures and their implementations for policy in the wrong layer and for access that bypasses the intended ports.
- Keeping SQL knowledge out of execution beyond the Cargo edge and keeping protocol code translation-only are **not machine-checked**.
  Trace a request from decode to the session or cell call and confirm planning and execution consume bound inputs below that boundary.
- Whether code or a Cargo feature provides test-only behavior is **not machine-checked** beyond the declared dependencies on test support.
  Review feature definitions and `cfg` gates for test helpers reachable from production.
- Generated or macro-expanded module paths are **not machine-checked**.
  Review the emitted module declarations for paths that leave their crate using the [Rust module path rules](https://doc.rust-lang.org/reference/items/modules.html#the-path-attribute).

## Known violations

The declared dependency edges below come from `tools/crate-graph/run.sh` (`edges.json` and `graph.txt`).

The dependency allowlist is empty.
