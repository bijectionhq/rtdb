# RTDB crate architecture

This is the dependency contract for the Rust workspace.
The layers below run from the foundation up to the process roots.
An arrow `A -> B` means A depends on B.
Dependencies point to the same or a lower layer, with the named exceptions under [Upward test dependencies](#upward-test-dependencies) and [Known violations](#known-violations).
Normal and build dependencies, including optional and target-specific declarations, must follow the permissions below.
An unlisted dependency is forbidden unless its exact edge is recorded under [Known violations](#known-violations).

## 1. Foundation

**Crates.** `rtdb-columnar`, `rtdb-format`, `rtdb-java-date`, `rtdb-observe`, `rtdb-text`, `rtdb-types`.

**Owns.** Shared identities, values, time values, errors, budgets, columnar primitives, compatibility routines, tokenization and persisted encodings.
`rtdb-format` owns the trie encoding and layout.
`rtdb-observe` defines observation traits and the values they carry.

**Forbidden knowledge.** Database operation, provider clients, scheduling, I/O and ambient clocks belong outside Foundation.
Observation recorders and exporters belong at the roots.

**Allowed dependencies.** Foundation only.

## 2. Storage and log

**Crates.** `rtdb-azure`, `rtdb-gcs`, `rtdb-identity`, `rtdb-keys`, `rtdb-log`, `rtdb-s3`, `rtdb-store`, `rtdb-store-fs`, `rtdb-tls`.

**Owns.** `rtdb-store` owns the object-store byte and register contracts.
`rtdb-log` owns ordered database log operations, fencing and witnessed time.
`rtdb-keys` owns lineage keys, sealing and admitted storage access.
`rtdb-identity` and `rtdb-tls` supply certificate identity and TLS material respectively.
Filesystem and cloud adapters carry bytes.

**Forbidden knowledge.** The Store byte contract is independent of page layout, lineage key material, catalog policy and transaction semantics.
Filesystem and cloud providers are leaves named only by Roots, including in tests.

**Allowed dependencies.** Foundation plus these named edges within this layer.

- `rtdb-keys -> rtdb-store` for conditional storage of sealed units.
- `rtdb-log -> rtdb-identity` for authenticated log transport.
- `rtdb-azure`, `rtdb-gcs`, `rtdb-s3` and `rtdb-store-fs` may use `rtdb-store` and `rtdb-keys` to implement the object and versioned-storage ports.

## 3. Index

**Crates.** `rtdb-fold`.

**Owns.** The live index, catalog and lineage folds, persisted index access and the snapshot and visibility contracts shared by readers and writers.
The fold calculates state and visibility from supplied inputs.
Persisted access runs through the lower-layer ports.

**Forbidden knowledge.** The index is independent of writer orchestration, compaction and erasure scheduling, query plans, database lifecycle and transport.

**Allowed dependencies.** Foundation and the non-leaf crates of Storage and log.

## 4. Write path

**Crates.** `rtdb-erasure`, `rtdb-maintenance`, `rtdb-reclaim`, `rtdb-tx`, `rtdb-writer`.

**Owns.** Transaction admission, replay and the resolution port live in `rtdb-tx`.
`rtdb-writer` sequences, applies, publishes and flushes database writes.
`rtdb-maintenance` plans and runs compaction and derived-file maintenance.
`rtdb-reclaim` owns reachability and reclaim decisions, and `rtdb-erasure` carries out physical erasure, collection and custody retirement.

**Forbidden knowledge.** Keep SQL syntax, planning, expression evaluation, query execution, connection policy and transport out of write application.
The writer takes a resolved transaction through the resolution port.

**Allowed dependencies.** Foundation, the non-leaf crates of Storage and log, and Index, plus these Write path edges.

- `rtdb-writer -> rtdb-tx` to admit and apply resolved records, and `rtdb-writer -> rtdb-maintenance` to run maintenance against captured state.
- `rtdb-erasure -> rtdb-reclaim` for reclaim decisions and evidence, `rtdb-erasure -> rtdb-maintenance` for rewrites, and `rtdb-erasure -> rtdb-tx` and `rtdb-erasure -> rtdb-writer` for ordered erasure and retirement operations.

### Evaluation-core decision (cut-query)

The choice was whether write application required evaluation of defaults, checks or DML predicates.
If it did, a pure evaluation core under the Write path would let `rtdb-tx` or `rtdb-writer` depend on the necessary evaluator and plan contracts, with request resolution and SQL binding above the writer.
If it did not, all expression and plan use would move above the writer and application would consume resolved records.

`cut-query` chose the resolved-record boundary in `e6396b07b4`, following the analyzer move in `d342b91f65`.
The transaction-side plan use validated search analyzers, which belongs to `rtdb-text`.
The expression use bounded allocation for missing-document-ID diagnostics, which belongs to the value in `rtdb-types`.
`rtdb-resolve` evaluates against the captured read view and returns the resolved effects through `rtdb-tx`'s port.
The session's database assembly supplies that resolver to the writer.
The lint therefore rejects Write path dependencies on `rtdb-expr`, `rtdb-plan` and the rest of Query engine.

## 5. Query engine

**Crates.** `rtdb-expr`, `rtdb-ordered-index`, `rtdb-plan`, `rtdb-query`, `rtdb-query-aggregate`, `rtdb-query-columnar`, `rtdb-query-functions`, `rtdb-query-operators`, `rtdb-query-scan`, `rtdb-resolve`, `rtdb-search`, `rtdb-spatial`, `rtdb-sql`, `rtdb-vector`, `rtdb-xtql`.

**Owns.** `rtdb-sql` owns SQL syntax and binds it into `rtdb-plan` contracts.
`rtdb-xtql` binds XTQL into the same representation.
`rtdb-plan` owns logical plans, relational rewrites and the shared cursor contracts.
`rtdb-expr` owns scalar built-in semantics, name normalization and the shared value and plain Arrow kernels.
`rtdb-query-functions` owns batch function selection, typed expression plans, funded parameter bindings and Arrow projection.
The batch plan chooses how to apply the evaluator's kernels to the admitted layout and input selection, so binding owns the batch strategy and the evaluator owns the built-in computation.
This is the function boundary recorded by `cut-query` in `73b329c932`.
`rtdb-query-columnar` owns funded batch layouts and selections, `rtdb-query-aggregate` owns grouping, aggregation, sort and windows, `rtdb-query-operators` owns physical operators and spill cursors, and `rtdb-query-scan` owns scan planning and row visibility resolution.
`rtdb-query` executes plans over captured snapshots and drives injected scan ports.
`rtdb-search`, `rtdb-vector`, `rtdb-spatial` and `rtdb-ordered-index` implement side-index read and build ports.
The search and vector plug-ins read their definition catalogs through fixed plans supplied by `rtdb-plan`.
`rtdb-resolve` owns SQL submission checks and DML resolution over the transaction's captured read view.

**Forbidden knowledge.** The executor, its role crates and its side-index plug-ins operate on bound values and plans, with SQL and XTQL syntax confined to binding and request resolution.
Keep writer orchestration, lifecycle and provider implementations out of query execution.

**Allowed dependencies.** Every crate in this layer may use Foundation.
The executor, query operators, scans, resolver and side-index plug-ins may also use Index and the named `rtdb-keys` and `rtdb-store` ports for admitted page access and spill.
Within this layer, the execution crates are `rtdb-plan`, `rtdb-expr`, `rtdb-query` and the `rtdb-query-*` crates listed above.

- `rtdb-sql -> rtdb-plan`, `rtdb-sql -> rtdb-expr` and `rtdb-sql -> rtdb-xtql` supply plan binding, scalar semantics and embedded XTQL binding respectively.
- `rtdb-xtql`, `rtdb-expr` and `rtdb-query-columnar` may use `rtdb-plan` for shared expression, schema and plan contracts.
- `rtdb-query-functions` may use `rtdb-expr`, `rtdb-plan` and `rtdb-query-columnar` to bind and run batch kernels.
- `rtdb-query-aggregate` and `rtdb-query-scan` may use the same expression, plan and batch crates as `rtdb-query-functions`, and may use `rtdb-query-functions` to evaluate batch expressions.
- `rtdb-query-operators` may use those expression, plan, batch and function crates and `rtdb-query-aggregate` to build physical operator templates.
- `rtdb-query`, `rtdb-resolve` and the side-index plug-ins may use the execution crates to run plans or implement execution and scan ports.
- `rtdb-resolve -> rtdb-sql` binds submitted SQL, and `rtdb-resolve -> rtdb-tx` implements the resolution port declared by the consumer of resolved writes.

## 6. Ingestion

**Crates.** `rtdb-kafka`, `rtdb-kafka-connect`, `rtdb-pg-codec`, `rtdb-pg-source`.

**Owns.** `rtdb-kafka-connect` and `rtdb-pg-source` turn upstream events into ingest requests.
`rtdb-kafka` provides the Kafka source client transport.
`rtdb-pg-codec` encodes and decodes PostgreSQL values shared by the source and pgwire.
The codec moves to Foundation once it drops its `rtdb-expr` dependency.

**Forbidden knowledge.** Keep transaction application and query execution behind their owning ports.
Only Roots name the Kafka transport and the Kafka Connect and PostgreSQL source adapter leaves, including in tests.

**Allowed dependencies.** Foundation for all four crates.
The source adapters may use non-leaf Storage and log crates for storage admission, credentials and transport support, and `rtdb-tx` for the ingest port.
Roots supply the concrete source transports.
`rtdb-kafka` may use `rtdb-tls` for broker TLS material.
`rtdb-pg-source` may use `rtdb-pg-codec` for PostgreSQL values.

## 7. Control plane

**Crates.** `rtdb-cell`, `rtdb-edge`.

**Owns.** The cell owns database lifecycle, names, routes, members and timers.
`rtdb-cell` is the only crate that hands out database handles.
Session, protocols and edge access `rtdb-writer`, `rtdb-tx`, `rtdb-log`, `rtdb-fold` and `rtdb-keys` only through those handles.
The cell admits custody inspections and confirms derivative retirement against the authority of the original carrier.
The edge serves ingress and peer relay using the cell's routing contract.

**Forbidden knowledge.** Keep session and transaction state, client protocol translation and query execution out of control-plane policy.
The edge obtains routes through the cell's port.

**Allowed dependencies.** `rtdb-cell` may use Foundation, non-leaf Storage and log, Index and Write path to carry out lifecycle work.
`rtdb-edge` may use Foundation, `rtdb-cell` for routing and `rtdb-identity` for peer authentication.

## 8. Data plane

**Crates.** `rtdb-session`.

**Owns.** Connections, authentication and session state, transaction state and reads through acquired database handles.
The session uses the cell for database lookup, attachment and lifecycle.
The session owns the prepared-statement cache, keyed by statement text, and the memory the cache retains.
Prepared statements keep a weak reference to the cache for rebinding and hand the executor a plan and captured context.
Catalog lookup recording and replay remain plan contracts in `rtdb-plan`.

**Forbidden knowledge.** Keep client framing, concrete backends and side-index implementations out of the session.
Database lifecycle, placement and kernel access go through the cell's contracts.

**Allowed dependencies.** Foundation, Query engine except side-index plug-ins, and `rtdb-cell` for lifecycle and database handles.

## 9. Protocols

**Crates.** `rtdb-adapter-server`, `rtdb-flight-sql`, `rtdb-native-api`, `rtdb-pgwire`, `rtdb-store-api`.

**Owns.** Flight SQL, pgwire and the adapter server translate wire requests and responses at session and cell ports.
`rtdb-native-api` and `rtdb-store-api` own protocol messages and framing.

**Forbidden knowledge.** Keep planning, query execution, kernel operations, runtime assembly and direct database state access out of protocol code.
Route data operations through the session and lifecycle operations through the cell.

**Allowed dependencies.** Foundation for all protocol crates.
The servers may use `rtdb-session` and `rtdb-cell` for requests, `rtdb-native-api` and `rtdb-store-api` for framing, and `rtdb-plan` for plan and result-schema values crossing the port.
`rtdb-pgwire` uses `rtdb-pg-codec` for PostgreSQL values.
`rtdb-native-api` and `rtdb-store-api` may use `rtdb-plan` for schema values, and `rtdb-store-api -> rtdb-native-api` shares native framing.

## 10. Roots

**Crates.** `rtdb-conformance`, `rtdb-e2e`, `rtdb-ffi`, `rtdb-filesystem-observer`, `rtdb-host`, `rtdb-identity-issuer`, `rtdb-metrics`, `rtdb-multi`, `rtdb-node`, `rtdb-simulation`, `rtdb-testkit`.

**Owns.** Process and harness entry points select implementations and connect ports.
`rtdb-host` shares process assembly, listener startup and teardown.
`rtdb-metrics` provides the concrete observation implementation.
`rtdb-simulation` supplies deterministic execution support and `rtdb-testkit` owns shared test fixtures.

**Forbidden knowledge.** Keep database policy and reusable service implementations with their owning libraries, outside process assembly.
A library may name test support through dev-dependencies only.
The only incoming edges to other Roots are the exceptions below.

**Allowed dependencies.** Process roots and test support can assemble parts from every lower layer, including concrete provider and ingestion leaves.
`rtdb-metrics` uses Foundation to implement observation ports.

- `rtdb-multi`, `rtdb-ffi`, `rtdb-filesystem-observer` and `rtdb-conformance` may use `rtdb-host` for shared process startup and teardown.
- Roots may use `rtdb-metrics` to install or inspect the concrete observation implementation.
- The `rtdb-node`, `rtdb-conformance` and `rtdb-e2e` test harnesses may use other Roots through dev-dependencies to exercise real assembly.

## Upward test dependencies

Workspace tests may depend on `rtdb-testkit` and `rtdb-simulation` through dev-dependencies for shared fixtures and deterministic execution.
These additional dev-dependencies exercise concrete implementations from a higher layer.

| From | To | Reason |
| --- | --- | --- |
| `rtdb-erasure` | `rtdb-search` | Exercise erasure with the search index audit implementation. |
| `rtdb-expr` | `rtdb-session` | Install the session's expression effects in evaluator tests. |
| `rtdb-query` | `rtdb-session` | Install the session's expression effects in executor tests. |
| `rtdb-query-operators` | `rtdb-session` | Install the session's expression effects in operator tests. |
| `rtdb-sql` | `rtdb-session` | Install the session's expression effects in SQL tests. |

## Cross-cutting rules

- Foundation, the index fold and Query engine's decision and execution code are pure.
  Supply time, scheduling, transport and byte access through explicit values or ports.
  Roots inject effect implementations, including side-index implementations, into the consumers of those ports.
- Dev-dependencies may exercise roles in the same and lower layers, subject to the incoming restrictions on provider and ingestion leaves, Roots and test support.
  Keep crate-local helpers in tests and put shared fixtures in `rtdb-testkit`.
  Reach shared fixtures and simulation only through dev-dependencies.
  Production features cannot expose or activate test helpers.
- `#[path]` must stay within the owning crate, including in tests.
- `dev/lint-vocabulary.sh` runs the architecture ratchet in `tools/crate-graph/check.py`.
  The check compares workspace membership and layer order to the layers above, enforces Cargo declaration and literal module-path boundaries, and requires every known violation to still be present and to match `tools/crate-graph/inversions.allow`.
  Remove the known-violation row and its allowlist entry in the commit that removes the edge.

## Review checks

- Purity beyond the source patterns in `purity.py` and the effect behavior of external libraries are **not machine-checked**.
  Review call paths for ambient clocks, I/O, randomness and task creation, and trace each effect to the port and its root-supplied implementation.
- Ownership within a crate, including traits-only observation, the use of plan and result-schema types as contracts, and assembly-only roots, is **not machine-checked**.
  Review public signatures and their implementations for policy in the wrong layer and for access that bypasses the intended ports.
- Keeping SQL knowledge out of execution beyond the Cargo edge and keeping protocol code translation-only are **not machine-checked**.
  Trace a request from decode to the session or cell call and confirm planning and execution consume bound inputs below that boundary.
- Whether code or a Cargo feature provides test-only behavior is **not machine-checked** beyond the declared dependencies on test support.
  Review feature definitions and `cfg` gates for test helpers reachable from production.
- Generated or macro-expanded module paths are **not machine-checked**.
  Review the emitted module declarations for paths that leave their crate using the [Rust module path rules](https://doc.rust-lang.org/reference/items/modules.html#the-path-attribute).

## Known violations

The declared dependency edges below come from `tools/crate-graph/run.sh` (`edges.json` and `graph.txt`).

| Kind | From | To | Fixing lane | Reason |
| --- | --- | --- | --- | --- |
| dev | `rtdb-flight-sql` | `rtdb-host` | `cut-wiring` | The protocol test starts a host directly. Exercise assembled processes from a test root. |
| dev | `rtdb-flight-sql` | `rtdb-metrics` | `cut-wiring` | The test creates a concrete recorder directly. Supply it from a shared test fixture. |
| dev | `rtdb-maintenance` | `rtdb-metrics` | `cut-wiring` | The test creates a concrete recorder directly. Supply it from a shared test fixture. |
| dev | `rtdb-maintenance` | `rtdb-store-fs` | `cut-wiring` | The test opens the filesystem provider directly. Supply a store from a shared test fixture. |
| dev | `rtdb-pgwire` | `rtdb-host` | `cut-wiring` | The protocol test starts a host directly. Exercise assembled processes from a test root. |
| dev | `rtdb-reclaim` | `rtdb-metrics` | `cut-wiring` | The test creates a concrete recorder directly. Supply it from a shared test fixture. |
| dev | `rtdb-reclaim` | `rtdb-store-fs` | `cut-wiring` | The test opens the filesystem provider directly. Supply a store from a shared test fixture. |
| dev | `rtdb-resolve` | `rtdb-metrics` | `cut-wiring` | The test creates a concrete recorder directly. Supply it from a shared test fixture. |
| dev | `rtdb-resolve` | `rtdb-store-fs` | `cut-wiring` | The test opens the filesystem provider directly. Supply a store from a shared test fixture. |
| dev | `rtdb-search` | `rtdb-metrics` | `cut-wiring` | The test creates a concrete recorder directly. Supply it from a shared test fixture. |
| dev | `rtdb-search` | `rtdb-store-fs` | `cut-wiring` | The test opens the filesystem provider directly. Supply a store from a shared test fixture. |
| dev | `rtdb-store-fs` | `rtdb-metrics` | `cut-wiring` | The test creates a concrete recorder directly. Supply it from a shared test fixture. |
| dev | `rtdb-writer` | `rtdb-search` | `cut-wiring` | Remove the unused search dependency left by the move of erasure tests. |
| normal | `rtdb-conformance` | `rtdb-testkit` | `cut-wiring` | Move fixture reuse behind a dev-dependency. |
| normal | `rtdb-edge` | `rtdb-store` | `cut-wiring` | Resolve routes and membership through the cell port. |
| normal | `rtdb-flight-sql` | `rtdb-expr` | `cut-wiring` | Move scalar evaluation and normalization behind the request port. |
| normal | `rtdb-flight-sql` | `rtdb-fold` | `cut-wiring` | The Control plane database-handle rule puts index and catalog access behind the cell-issued handle. |
| normal | `rtdb-flight-sql` | `rtdb-keys` | `cut-wiring` | The Control plane database-handle rule puts custody and delivery behind the cell-issued handle. |
| normal | `rtdb-flight-sql` | `rtdb-query` | `cut-wiring` | Put binding, parameters and execution behind the session port. |
| normal | `rtdb-flight-sql` | `rtdb-query-functions` | `cut-wiring` | Put binding, parameters and execution behind the session port. |
| normal | `rtdb-flight-sql` | `rtdb-sql` | `cut-wiring` | Put binding, parameters and execution behind the session port. |
| normal | `rtdb-flight-sql` | `rtdb-tx` | `cut-wiring` | The Control plane database-handle rule puts transaction submission and results behind the cell-issued handle. |
| normal | `rtdb-kafka-connect` | `rtdb-fold` | `cut-wiring` | Expose source position and binding through the ingest contract. |
| normal | `rtdb-kafka-connect` | `rtdb-kafka` | `cut-wiring` | Inject Kafka transport into the source adapter at the root. |
| normal | `rtdb-native-api` | `rtdb-fold` | `cut-wiring` | The Control plane database-handle rule puts access to index and catalog state behind the cell-issued handle. |
| normal | `rtdb-native-api` | `rtdb-keys` | `cut-wiring` | The Control plane database-handle rule puts access to delivery behind the cell-issued handle. |
| normal | `rtdb-native-api` | `rtdb-tx` | `cut-wiring` | The Control plane database-handle rule puts transaction operations behind the cell-issued handle. |
| normal | `rtdb-pg-codec` | `rtdb-expr` | `cut-query` | Move scalar wire conversions to the value or codec owner. |
| normal | `rtdb-pg-source` | `rtdb-expr` | `cut-query` | Use the shared scalar conversion instead of the evaluator for source timestamps. |
| normal | `rtdb-pg-source` | `rtdb-fold` | `cut-wiring` | Expose source position and binding through the ingest contract. |
| normal | `rtdb-pgwire` | `rtdb-metrics` | `cut-wiring` | Use observation ports with the recorder installed by a root. |
| normal | `rtdb-pgwire` | `rtdb-query` | `cut-wiring` | Put binding, parameters and execution behind the session port. |
| normal | `rtdb-pgwire` | `rtdb-query-functions` | `cut-wiring` | Put binding, parameters and execution behind the session port. |
| normal | `rtdb-pgwire` | `rtdb-sql` | `cut-wiring` | Put binding, parameters and execution behind the session port. |
| normal | `rtdb-query` | `rtdb-metrics` | `cut-wiring` | Use observation ports with the recorder installed by a root. |
| normal | `rtdb-query-operators` | `rtdb-metrics` | `cut-wiring` | Use observation ports with the recorder installed by a root. |
| normal | `rtdb-reclaim` | `rtdb-metrics` | `cut-wiring` | Use observation ports with the recorder installed by a root. |
| normal | `rtdb-session` | `rtdb-fold` | `cut-wiring` | The Control plane database-handle rule puts read-view capture behind the cell-issued handle. |
| normal | `rtdb-session` | `rtdb-keys` | `cut-wiring` | The Control plane database-handle rule puts storage and custody access behind the cell-issued handle. |
| normal | `rtdb-session` | `rtdb-log` | `cut-wiring` | The Control plane database-handle rule puts log evidence and witnessed cuts behind the cell-issued handle. |
| normal | `rtdb-session` | `rtdb-tx` | `cut-wiring` | The Control plane database-handle rule puts transaction submission and observation behind the cell-issued handle. |
| normal | `rtdb-session` | `rtdb-writer` | `cut-wiring` | The Control plane database-handle rule puts writer capabilities behind the cell-issued handle. |
| normal | `rtdb-store-api` | `rtdb-fold` | `cut-wiring` | The Control plane database-handle rule puts Store validation and fencing behind the cell-issued handle. |
| normal | `rtdb-store-api` | `rtdb-tx` | `cut-wiring` | The Control plane database-handle rule puts Store appends and receipts behind the cell-issued handle. |
| normal | `rtdb-writer` | `rtdb-metrics` | `cut-wiring` | Use observation ports with the recorder installed by a root. |

`cut-query` also owns the ordered-index effects recorded in `tools/crate-graph/purity.allow`.
The cache and replay code in `lib.rs`, `maintenance.rs` and `pack.rs` uses concrete runtime synchronization, `tree.rs` inspects the runtime, and `pack.rs` opens local spool files.
Move those effects behind caller-supplied ports.
