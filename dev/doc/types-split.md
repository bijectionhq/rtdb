# Split `rtdb-types` by ownership

W5a plans the final cut after the other interface waves.
The inventory below describes the source at `bc97d72603` and uses the layers in the [crate dependency contract](crate-graph-target.md).
The cut replaces the existing Foundation package with `rtdb-value` and `rtdb-budget` and moves the remaining code into existing owners.
Register both replacement package names in the dependency contract and graph checker at the cut.
Land the source, tests, imports, and manifests together for each boundary and remove the old package and its workspace entry by the end of the cut.
Consumers import the defining modules directly.

## Module and consumer map

Names in the destination and consumer columns omit the `rtdb-` prefix.
Consumers are crates with Rust references, including references through re-exports and optional features.
Parentheses mark consumers found only in test code.
A dash indicates no external Rust consumer.
Producer modules and tests within the old crate move with the items they exercise.
Local callers and non-Cargo references that affect a move are named separately.
Each row covers the source module in `rust/crates/types/src`, with nested file modules listed explicitly and private inline modules following their enclosing items.

| Module | Destination | Current consumers |
| --- | --- | --- |
| `lib` | remove the facade and move HostClock to budget | adapter-server, cell, flight-sql, fold, host, identity, keys, metrics, multi, native-api, observe, query, query-operators, session, store-fs, testkit, tx, writer (erasure). `HostClock` uses only. Paths through the old root are charged to the defining rows. |
| `adapter` | tx | adapter-server, cell, session, testkit, tx, writer (erasure) |
| `adapter_erase` | tx | adapter-server, cell, erasure, session, testkit, writer |
| `affinity` | value and delete unused candidate API | cell, keys. Only the shared rank is called across crates. |
| `allocation` | budget | expr, ffi, java-date, kafka, kafka-connect, plan, query, query-aggregate, query-columnar, query-functions, query-operators, resolve, session, sql (node, xtql) |
| `applied_cut` | log | adapter-server, cell, flight-sql, fold, format, session, testkit, tx, writer (e2e, erasure, maintenance, search). The persisted restore record goes to `format`. |
| `calendar` | value | columnar, expr, fold, format, java-date, kafka-connect, maintenance, ordered-index, pg-codec, plan, query-aggregate, query-columnar, query-functions, query-operators, query-scan, search, session, sql, xtql (conformance, node, query, tx) |
| `calendar_value` | value | columnar, expr, query-aggregate |
| `capability` | identity | adapter-server, cell, flight-sql, host, keys, native-api, session, store |
| `capability::tests` | identity | Moves with `capability`. |
| `catalog` | format | fold, format, maintenance, query (search) |
| `clojure_hash` | value | plan |
| `copy_format` | columnar | pgwire, plan, session, sql |
| `custody_release` | fold | cell, flight-sql, fold, host, keys, native-api, session, tx, writer. The key-side delivery refusal goes to `keys`. |
| `decimal_arrow` | value | columnar, expr, ffi, format, query-aggregate, query-columnar, query-functions, resolve, vector (native-api, pg-codec). Opt-in `arrow`. |
| `decimal_float` | value | columnar, expr, java-date, query-aggregate, query-operators |
| `decimal_text` | value | azure, expr, format, host, java-date, kafka-connect, pg-codec, plan, query-aggregate, xtql (conformance) |
| `epoch_timestamp` | value | Verification harness only. |
| `erase_predicate` | fold | adapter-server, erasure, fold, writer |
| `error` | value | adapter-server, azure, cell, columnar, edge, erasure, expr, ffi, filesystem-observer, flight-sql, fold, format, gcs, host, identity, java-date, kafka, kafka-connect, keys, log, maintenance, metrics, multi, native-api, observe, ordered-index, pg-codec, pg-source, pgwire, plan, query, query-aggregate, query-columnar, query-functions, query-operators, query-scan, reclaim, resolve, s3, search, session, spatial, sql, store, store-api, store-fs, testkit, text, tls, tx, vector, writer, xtql (conformance, e2e, node) |
| `feed_key` | log | adapter-server, cell, log, session, store |
| `fence_backed` | log | adapter-server, cell, store |
| `float_text` | value | expr, format, java-date, kafka-connect, pg-codec, pgwire, plan, query-aggregate, xtql |
| `frame_digest` | columnar | erasure, format, keys. Page frame hashing goes to `columnar`. See the cut details below. |
| `frame_header` | log | adapter-server, cell, keys, log, testkit, tx, writer |
| `future` | budget | flight-sql, resolve, session, tx, vector |
| `id` | value, keys, fold, and tx | adapter-server, cell, columnar, erasure, expr, ffi, flight-sql, fold, format, host, kafka-connect, keys, maintenance, native-api, ordered-index, pg-codec, pg-source, pgwire, plan, query, query-aggregate, query-columnar, query-operators, query-scan, reclaim, resolve, search, session, spatial, sql, testkit, tx, vector, writer, xtql (conformance, e2e, node) |
| `instant_text` | value | expr, ffi, flight-sql, format, java-date, ordered-index, query, query-functions, query-operators, query-scan, search, session, simulation, vector, xtql (conformance, node, query-aggregate, sql) |
| `interval_step` | value | `time` and the Verus interval mount. |
| `kernel` | budget | adapter-server, azure, cell, erasure, flight-sql, fold, format, gcs, keys, maintenance, native-api, ordered-index, query, reclaim, resolve, s3, search, session, spatial, store-api, store-fs, testkit, tx, vector, writer (node, query-scan). `Pos` and `WireBasis` go to `value`. |
| `lineage` | value, fold, store, and cell | adapter-server, cell, edge, erasure, fold, format, host, keys, store, testkit, tx, writer (e2e, node, session) |
| `list_value` | value | columnar, expr, ffi, format, kafka-connect, pg-codec, plan, query-columnar, query-functions, query-operators, query-scan, resolve, session, tx, vector, xtql (query) |
| `log_address` | log | adapter-server, cell, log, store, testkit, writer (simulation) |
| `logical` | value | cell, columnar, expr, ffi, flight-sql, fold, format, java-date, kafka-connect, maintenance, native-api, ordered-index, pg-codec, pg-source, pgwire, plan, query, query-aggregate, query-columnar, query-functions, query-operators, query-scan, resolve, session, sql, testkit, tx, vector, writer, xtql (conformance, erasure, node, search) |
| `lost_end` | log | cell, erasure, store, testkit (e2e) |
| `lru` | budget | cell, fold, keys, writer |
| `memory` | budget | adapter-server, cell, columnar, erasure, expr, ffi, filesystem-observer, flight-sql, fold, format, host, java-date, kafka, kafka-connect, keys, maintenance, metrics, native-api, ordered-index, pg-codec, pg-source, pgwire, plan, query, query-aggregate, query-columnar, query-functions, query-operators, query-scan, resolve, search, session, spatial, sql, store-api, store-fs, testkit, tls, tx, vector, writer, xtql (conformance, e2e, node, reclaim) |
| `murmur3` | value | columnar, expr, format, java-date, query-columnar (sql) |
| `numeric` | value | expr, java-date, pg-codec, query, query-aggregate, query-columnar, query-functions, query-operators (conformance) |
| `numeric_list` | value | columnar, expr, java-date, plan, vector |
| `object_keys` | columnar | cell, erasure, fold, format, keys, maintenance, ordered-index, query, query-operators, query-scan, reclaim, search, spatial, testkit, vector, writer (flight-sql, node, session, store-fs) |
| `object_sort` | query-aggregate | host, query, query-aggregate (sql) |
| `ordered` | value | cell, columnar, expr, ffi, flight-sql, fold, format, kafka-connect, maintenance, native-api, pg-codec, pg-source, pgwire, plan, query, query-functions, query-operators, query-scan, resolve, session, testkit, tx, writer, xtql (conformance, e2e, erasure, node, ordered-index, query-columnar, search, sql, vector) |
| `ordered_hex` | value | keys, reclaim, store, writer (format) |
| `page_layout` | columnar | columnar, keys |
| `pg` | value | edge, expr, pg-codec, pgwire, query, query-operators, session (node, plan, sql). Keep the shared PostgreSQL type vocabulary here. |
| `plaintext_delivery` | keys | cell, keys, query, session |
| `position` | value, budget, and s3 | cell, flight-sql, fold, format, host, keys, maintenance, ordered-index, query, query-scan, reclaim, resolve, s3, search, session, store, store-fs, testkit, tx, writer (ffi, node, sql, vector) |
| `range_evidence` | fold | query, resolve, session, tx |
| `read_tokens` | keys | cell, flight-sql, keys, session |
| `readset` | delete | Its crate-local tests. |
| `readset::tests` | delete | Only the deleted implementation. |
| `relation_types` | format | fold, query, resolve |
| `rtdb_v1` | native-api, value, log, keys, format, fold, and tx | cell, ffi, flight-sql, fold, format, keys, native-api, query, resolve, search, session, spatial, sql, tx, vector, writer (e2e, erasure, node) |
| `runtime` | budget | expr, query, query-aggregate, query-columnar, query-operators, session |
| `scalar_list` | value | columnar, expr |
| `scoped_hold` | fold | cell, flight-sql, fold, session, tx |
| `seal_pack` | log | adapter-server, cell, keys, writer |
| `sealed_frame` | log | adapter-server, cell, keys, log, writer (e2e) |
| `search_staging` | keys | keys, store-fs, testkit (flight-sql) |
| `source` | format and kafka-connect | adapter-server, cell, fold, kafka, kafka-connect, keys, multi, pg-source, store, testkit, tx, writer (erasure, host) |
| `spatial_geometry` | value | expr, spatial, tx |
| `store` | store | query, query-scan. See submodules for individual types. |
| `store::append` | store | cell, fold, store-api, testkit, tx (session) |
| `store::error` | store | azure, conformance, erasure, fold, gcs, keys, ordered-index, query-scan, reclaim, s3, search, store, store-fs, testkit, writer (flight-sql, maintenance, query) |
| `store::hold` | store | cell, flight-sql, session, writer |
| `store::key` | store | azure, conformance, erasure, fold, gcs, host, keys, maintenance, ordered-index, query, query-scan, reclaim, s3, search, store, store-fs, testkit, vector, writer (e2e, flight-sql, node, session) |
| `store::page_view` | store | erasure, fold, keys |
| `store::read` | store | cell, flight-sql, fold, session, store-api, tx, writer |
| `store::read::range` | store | `store::read` and the Verus retired Store range mount. |
| `store::scope` | store | flight-sql, session, store-api |
| `store::scope::prefix` | store | `store::scope`. |
| `store::writer` | store | cell, flight-sql, fold, session, store-api, testkit, tx, writer |
| `store_watch_drain` | store | flight-sql, session, writer |
| `tenant_access` | store | cell, session, store |
| `term` | format | format, tx (fold, resolve) |
| `terminal_memo` | log | log, store |
| `text_fingerprint` | text | expr, query-functions |
| `time` | value | cell, erasure, flight-sql, fold, format, maintenance, ordered-index, plan, query, query-scan, resolve, search, session, spatial, sql, testkit, tx, vector, writer (conformance, kafka-connect, native-api, node) |
| `timestamp` | value | adapter-server, cell, columnar, erasure, expr, ffi, flight-sql, fold, format, host, java-date, kafka-connect, keys, log, maintenance, native-api, ordered-index, pg-codec, pg-source, pgwire, query, query-columnar, query-operators, query-scan, reclaim, resolve, search, session, simulation, spatial, store, store-api, testkit, tx, vector, writer (conformance, e2e, node, query-aggregate, query-functions, sql) |
| `transaction_api` | tx | cell, flight-sql, host, native-api, resolve, session, testkit, tx, writer (conformance, node) |
| `transaction_api::request` | tx | cell, native-api, session |
| `transaction_api::settlement` | tx, reclaim, and budget | cell, erasure, fold, reclaim, session, testkit, tx, writer (adapter-server, node). Erasure receipt and deadline values go to `reclaim` and `budget` respectively. |
| `transaction_api::submission` | tx | ffi, format, resolve, session, tx (node, pgwire). `allocation_overflow` goes to `budget`. |
| `transaction_api::workload` | tx | cell, flight-sql, host, keys, session, tx, writer. `OriginalFamilyClaimScope` goes to `keys`. |
| `transit_value` | value | expr, ffi, format, pg-codec, plan, query, query-operators, resolve, sql, tx (node, pgwire, query-columnar, xtql) |
| `type_edn` | value | expr, format, java-date, pg-codec, plan |
| `tzdb` | value | `zone`, `tzdb::legacy`, and the build script. |
| `tzdb::legacy` | value | java-date. Also mounted by the build script. |
| `uri` | value | columnar, expr, format, pg-codec, plan, query-aggregate, query-columnar, query-functions, sql, tls, tx, xtql (query-operators) |
| `utf8` | value | azure, expr, kafka-connect, tls |
| `value` | value | cell, columnar, erasure, expr, ffi, flight-sql, fold, format, java-date, kafka-connect, maintenance, native-api, ordered-index, pg-codec, pg-source, pgwire, plan, query, query-aggregate, query-columnar, query-functions, query-operators, query-scan, resolve, search, session, sql, testkit, tx, vector, writer, xtql (conformance, e2e, node). Opt-in `arrow` until the packed-list representation is split. |
| `version` | budget | expr, ffi, flight-sql, multi (sql) |
| `writer_seal` | log | adapter-server, cell, erasure, keys, log, session, testkit, writer (e2e). Includes the checked continuity witness and its verification error. |
| `zone` | value | expr, flight-sql, format, java-date, pg-codec, plan, query-columnar, query-functions (conformance) |

## Foundation boundaries

`rtdb-value` owns passive, Arrow-independent time, identities, logical and ordered types, error values, scalar and text semantics, and the canonical read coordinates.
Keep the existing `arrow` feature opt-in with an empty default set.
Enable it explicitly at callers of packed lists, Arrow-backed `Value`, decimal Arrow conversions, and calendar values.
Retain the scalar/list feature boundary for this cut and keep the logical type and error paths usable with defaults disabled.
Move the timezone payload, its licenses, `build.rs`, the generated TZDB identity and the Java numeric and temporal fixtures with their definitions.
The current default enables Arrow and the crate also declares `logkeeper-contract`.
Remove that dependency from both Foundation packages once the keeper evidence leaves. [Current manifest](../../rust/crates/types/Cargo.toml)

`rtdb-budget` owns admission, allocation lifetimes, the shared kernel records and the caller-facing runtime ports.
It depends on `rtdb-value` for `Anomaly`, timestamps, IDs and zones.
Extract the existing `Pos` and 24-byte `WireBasis` into `rtdb-value` so time, value and log users can name positions directly.
Keep `LabelScope`, the typed kernel basis and the remaining kernel records in `rtdb-budget::kernel`.
Update the `Pos::from_zero_based_offset` inherent implementation with its type.
Keep `MemoryBudget` as the passive owner of byte admission and ancestor charges, `MemoryReservation` as the passive owner of a lease, `AllocationScope` as the passive owner of a call's retained allocations, and each `Lru` as the passive owner of its own cache order.
Keep the passive `HostClock` and `ExpressionEffects` ports in `runtime`, with implementations injected by the existing runtime assembly.
Keep runtime version selection and the one-time registration there as passive state, using the TZDB build identity from `value`.
Budget consumers use these canonical definitions in place of the old `columnar` budget re-exports and the `expr::EvaluationScope` alias.

Split `position` by what each coordinate addresses.
Keep `TxId`, `TransactionKey`, `TxBasis`, `TimeBasis`, physical revision and publication value shapes, and the `ServingPublication` prefix in `rtdb-value`.
Move the packed source and replica positions, storage epoch and version, and catalog cut and checkpoint coordinates to `rtdb-budget::kernel`.
Move `S3TombstoneTarget` and `S3TombstoneCondition` to `rtdb-s3` (Storage and log, backend leaf).
The S3 consumer is the sole caller of those tombstone shapes, so only Roots continue to name the backend.
Keep the revision and publication values shared by the Store byte port and format encoders in Foundation.

`rtdb-columnar` (Foundation) owns the shared file-layout contracts `page_layout`, `object_keys`, `frame_digest` and the COPY layout selections.
Merge page layout types with the existing layout module and put path grammar and page frame hashing with the shared layout contracts that format and keys both read.
The hash used by page directories and range caches has shared byte-layout semantics.
Keeper batch and plaintext-frame commitments remain in `rtdb-log`.
Keep the spatial encoding names, PostgreSQL logical types and pure OID naming in `rtdb-value` since planning, SQL, execution, the codec and protocols all consume the vocabulary.
The PostgreSQL codec is already in Foundation, but moving its descriptors into the full codec would put its format and columnar dependencies under planning.
Move `object_sort` to `rtdb-query-aggregate` (Query engine), where the sort variants are executed, and `text_fingerprint` to `rtdb-text` (Foundation), which the expression and function crates already name.

`rtdb-format` (Foundation) owns persisted catalog entries, schema declaration merges and replica term coordinates.
Keep the on-disk representations unchanged during relocation.
Keep `Iid`, `IidReader`, `EntityId`, `Keyword`, `TableRef`, `TypedRange`, `RangeRelation` and the passive `StatsSeed` in `rtdb-value`.
Move derivation of the stats seed, `LineageKeys`, `LineageSecret`, `LineageSecrets`, `ObjectNameKey` and `TableIids` into `rtdb-keys` (Storage and log).
The key provider owns lookup and derivation, and each derived key is a passive value.
Give columnar IID readers a call-scoped typed-handle-to-IID port implemented by `TableIids` and give statistics encoders the already-derived seed.
This keeps columnar and format below keys.
Move `PLACED_ATTEMPT_OUTCOME_TABLE` to the transaction owner and `FUNDED_RECEIPTS_TABLE` to the fold's system-table ownership.
Format helpers that match those table names take already-resolved table IDs or the table reference from their caller.
Keep the pure `ForkFilter` and `LineageDbId` values in Foundation, with ancestor state in the fold, drop-label length in the Store register schema and deployment name validation in the cell.
Move the pure shared rendezvous score, rank and golden vectors into `rtdb-value`.
The cell keeps its own candidate filtering and placement policy.
Delete the unused generic candidate walk, pressure and reservation API once the cut confirms it still has only crate-local test callers.
The peer cache in keys still consumes only rank and owns its cache target selection. [Peer cache selection](../../rust/crates/keys/src/storage/peer_cache/mod.rs)

## Log, Store and identity

Choose the existing `rtdb-log` crate (Storage and log) for the seal and log wire modules.
Their passive records, codecs and evidence checks already form one dependency group around Logkeeper and are consumed by the log itself.
A separate wire crate would add a package and a second log boundary.
`frame_header` takes the passive fork filter from Foundation.
`applied_cut` owns applied cuts, restore feed marks and authenticated proof checks.
Move the durable restore envelope and its structural decode to `rtdb-format::log_record`, using the existing `RestoreScope` and proof oneof fields as the format boundary.
At replay, convert the decoded payload to the log's proof inputs and require log authentication before applying the restore.
Format stays independent of Logkeeper.
The split separates a decoded record from evidence accepted by the log. [Restore record](../../rust/crates/format/src/log_record/wire.rs) [Proof authentication](../../rust/crates/types/src/applied_cut.rs)

`rtdb-store` (Storage and log) owns every `store::*` module, including the Store append and read contracts, the scope filter dependency, physical page-view contract, watch-drain proof and writer identity records.
Its byte port and watch proofs are passive caller-driven objects.
Store's typed directory registers consume the log's terminal and fence evidence, loss marker and feed-key rules.
Keep that edge confined to passive evidence and codecs, including the applied cut carried by a Store page.
The storage provider and byte traits remain behind the Store interface.
`TenantAccess` is the passive access policy carried in the named registration, so its definition and admission predicate belong with that register.
The cell still decides which name binding and provisioned state the session can use. [Named register](../../rust/crates/store/src/directory/registers/named.rs)

`rtdb-identity` (Storage and log) owns capability scopes, key and signature checking, the root set value, and the passive due signer.
It uses the log's feed interval vocabulary for capability coverage.
Place the typed grant-root snapshot codec and checked pool rotation with `rtdb-cell`, using Store's conditional register bytes and tag.
Move the CLI observation through the cell's grant-root contract too.
The same storage key and format version survive that ownership move.
Keep capability verification below session and protocol admission.
Move the three `rtdb-log::keeper` identity composition functions to the cell, where their consumers already construct and renew keeper transport.
The log consumes the injected Logkeeper transport and verifier, and the identity edge points towards the log only. [Grant roots](../../rust/crates/store/src/directory/registers/grant_roots.rs) [Keeper composition](../../rust/crates/log/src/keeper/tier.rs)

`rtdb-keys` owns read tokens, claim sealing and verification, the plaintext release check and its passive lease-backed permit, search staging ownership and the key-side custody refusal.
Keep the permits with the admission and key lifetimes they protect.
Callers use the proof values and checks through their read and cell ports.
The port supplies the check while the existing keyring owns retirement and any waiters.
Keep the cryptographic encodings and key derivation labels unchanged.

## Transaction, source and client boundaries

`rtdb-tx` (Write path) owns the passive transaction admission requests, options, receipts, timed settlement, funded authority and adapter mutation vocabulary.
The existing writer remains the active sequencer.
Keep `OriginalFamilyClaimScope` with the verifier in keys and `allocation_overflow` with the allocation owner in budget.
Move the `Erasure` receipt observation to `rtdb-reclaim` (Write path), whose decisions consume it.
Keep `EraseBy` as a passive kernel value shared by the fold and reclaim so the fold never depends on reclaim.
This removes the potential keys-to-transaction and format-to-transaction edges.
Adapter erase consumes the fold-owned erase predicate and log-owned writer seal.
Store append requests stay with Store and pass through the existing transaction and writer ports.
The server translates messages at those ports and receives decisions and receipts back as values.

`rtdb-fold` (Index) owns passive state transitions and state values for custody release, scoped holds, range evidence, erase predicates and ranked-build catalog state.
Keep custody registration, release state and the admission records with the same fold.
The cell owns when to invoke or schedule a custody action, and the session retains its per-call capture.
The transaction layer names the fold's shared validators and state values.
The cell's passive read and settlement contracts return those values to session and protocol translation.

Split `rtdb_v1` by meaning.
`rtdb-native-api` (Protocols) owns v1 capability and request names and the request/reply framing.
The canonical `Basis` is the wire encoding of the Foundation cut coordinate and the label scope remains in budget.
The position selector `At` goes to log, the valid-time selectors to fold, the written-basis column to format, and ranked declaration admission to tx.
Keep the ranked catalog names and `ranked_build_id` with the fold that reads and advances those builds.
Move claim bytes, footprint, verifier, branch validation and the scoped sealer to keys.
Move pinned checkpoint and dependent-custody records into the fold's custody contract, with protocol projection in native-api.
Expose semantic capability and operation selections from session and transaction ports and translate them to wire names and status codes at protocol assembly.
Lower-level tests should assert semantic variants and the protocol tests should assert the translation. [Former mixed v1 module](../../rust/crates/types/src/rtdb_v1.rs) [Stateless database contract](rtdb-v1.allium)

`rtdb-format::source` owns the passive persisted source binding and cursor/position vocabulary used by the source fold and its log codecs.
The cursor's comparison and advancement stay pure, with the fold owning advancement of the live cursor.
Pass a borrowed credential name to the key home lookup and keep credential contents in keys.
Make the Store source-watch register generic over the caller's serializable binding payload so its protected key, format and bytes stay the same.
Move `KafkaClusterConfig` to `rtdb-kafka-connect` (Ingestion leaf), which owns interpreting source settings.
The host supplies the broker transport and adapts those settings to the Kafka client's property inputs without either leaf naming the other.
Retain snapshot/stream cursor ordering, redelivery and durable confirmation across the interface. [Source contract](pgsrc.allium)

## Graph rehearsal and cut order

The baseline `whatif.py` run used Cargo's offline workspace metadata and the repository's graph and usage reports.
At `bc97d72603` it reports maximum normal dependency depth **11**, with zero upward edges.
The W5a projection replaces `types` with `value`, adds `budget -> value`, and includes the destination and former-consumer edges above.
It retains the old Foundation value edges as a conservative bound on depth even where the cut makes some redundant.
Two graph cuts are needed before the package split, in addition to moving keeper transport composition.

1. Remove `cell -> erasure` by injecting the specific collection and disposal callbacks through the cell's scheduling port at assembly.
   The cell supplies the identities and times and consumes progress values.
   The erasure implementation keeps the writer access it needs.
   This removes one hop in the cell-to-writer path without moving scheduling or collection state.
2. Remove `session -> resolve` by moving submitted value shapes to their `rtdb-tx` owners and moving the concrete `WriterBatch` and `SqlResolve` adapter to assembly.
   Fold the thin wrappers in `submission_input` into their underlying `TxOp`, `SqlArguments` and document types where the constructors enforce the same invariants.
   Put the concrete prepared SQL plan on the session side of the batch port or pass it as an opaque type parameter at assembly.
   The session keeps connection transaction state and calls that adapter through its existing placed-write seam.
   Query and planning use stays in session.
   This removes a separate equally deep path through the query executor. [Writer-batch seam](../../rust/crates/session/src/connection/placed_write.rs) [Current resolver binding](../../rust/crates/session/src/node_runtime/database.rs)

The injected erasure callbacks and resolver adapter are passive.
They perform work on demand and leave the cell and session as the owners of their scheduling and connection state.
Re-run the graph before the cut and confirm that the actual source and manifests have removed both edges or that intervening changes have retired the corresponding depth paths.

| Normal graph | Maximum depth | Upward edges |
| --- | ---: | ---: |
| Baseline | 11 | 0 |
| Proposed placement before both depth cuts | 12 | 0 |
| Proposed placement with both depth cuts | 11 | 0 |

The final projected critical path is `multi -> host -> adapter-server -> session -> cell -> writer -> maintenance -> fold -> format -> columnar -> budget -> value`.
The simulation feeds a projected `crates.json` into the repository's unchanged `whatif.py` and checks layer ranks separately with `ideal.py`.
This is a graph prediction from declared and proposed edges.
The current ratchet still requires named permissions for several downward and same-band edges.

| Proposed destination layer | Allowed directions in the cut |
| --- | --- |
| Foundation | `budget` uses `value`. Columnar and format use the two Foundation packages, and the text helper stays in the Foundation text crate. |
| Storage and log | `log` uses Foundation only. `store -> log` uses passive evidence and cut records. `identity -> log` uses feed intervals. `keys -> identity, log` uses signing and seal evidence, with the existing `keys -> store` byte port. S3 remains a leaf. |
| Index | Fold uses Foundation and the named storage and log contracts already below it. |
| Write path | Tx uses fold, log, keys and Store contracts. The existing `tx -> reclaim` edge carries reclaim decisions and erasure receipt observations. Writer remains downstream of tx. |
| Query engine | Query, query operators and scans use Store's named contract where needed. Query and resolve use fold evidence. The sort inherits the existing `query -> query-aggregate` edge. |
| Ingestion | Root assembly supplies the Kafka transport to Connect. Connect and PostgreSQL source consume Foundation source records and the existing lower ingress port. |
| Control plane | Cell consumes the grant, placement, source and serving contracts below it. The edge crate continues to use the cell and identity ports. |
| Data plane | Session operates through cell handles. Give it named value-only edges to fold, identity, keys, log, Store and tx for payloads crossing those handles. |
| Protocols | Allow adapter-server to name identity, log, Store and tx payloads. Allow Flight SQL to name fold, identity, keys, log, Store and tx payloads. Allow native-api to name fold, identity, keys and tx payloads. Allow store-api to name Store DTOs. Keep service calls on cell and session ports. |
| Roots | Assembly injects the runtime, erasure and resolver ports and supplies concrete transport and storage implementations. |

Every modeled production edge is downward or within its named layer.
Update the dependency contract and checker for these exact permissions with the moves and review imports to restrict cross-layer reach to the indicated contracts.
Re-declare test-only imports as dev-dependencies.
Move fixtures behind the tested owner's port when the test-only dependency would point upward.
Declare only the edges that the rewritten imports require.
Use `tools/crate-graph/whatif.py` before each production edge change and `tools/crate-graph/run.sh` after the move to confirm zero band inversions, no depth growth and zero unused, test-only or feature-only normal edges.

## Cutover checks

- Re-grep the workspace at the cut for the old package name, alias, paths and moved exports, including manifests, lockfile, bindings, fixtures and documentation.
  Move the thirteen integration-test targets under `types/tests` with the code they exercise.
  Keep allocation and boxed admission tests with budget.
  Split coordinate tests by their defining owners and keep calendar, numeric spelling, semantic, URI and UTF-8 fixtures with value.
  Retarget the old kernel dependency test to both Foundation packages with default features disabled and retain its Arrow-free standalone closure assertion.
- Repoint mechanical proof mounts and shell bindings by module path.
  Include the epoch timestamp composition harness, temporal and interval proofs, replica admission, Store ranges and append application, and the Store traces.
  Update the verification ownership and inventory tables and any hard-coded roots in `dev/lint-vocabulary.sh` and the graph tooling.
  Record non-mechanical proof work in `PROOF-TASKS.md`.
  Preserve the checked log proof, storage fence, custody and source confirmation invariants. [Multi contract](../../allium/rtdb-multi.allium) [Database contract](db.allium)
- Keep serialized names, tags, widths, coordinate/order rules, digest domains and accepted byte sequences unchanged for a relocation.
  If a persisted shape changes, use the next FORMAT, add its cutover row and decode-refusal test, and regenerate the persisted-name ledger with `python3 tools/crate-graph/persisted.py --write`.
  Any register-kind change updates `aws/terraform/rtdb-cluster/multi_registers.tf` in the same commit.
  Tests travel with the owning change and remain for the final verification pass.
