# RTDB architecture and crate taxonomy

This is the single crate taxonomy and dependency contract for the Rust workspace, paired with one architecture record and one Allium specification per subsystem.
The numbered dependency bands below run from Foundation up to Roots.
Storage and log and [Transport and trust](#transport-and-trust) are separate layers at the same checked rank.
An arrow `A -> B` means A depends on B.
Dependencies point to the same or a lower layer, with the named exceptions under [Upward test dependencies](#upward-test-dependencies) and [Known violations](#known-violations).
Normal and build dependencies, including optional and target-specific declarations, must follow the permissions below.
An unlisted dependency is forbidden unless its exact edge is recorded under [Known violations](#known-violations).

## Subsystem map

| Subsystem | Spec | Lean namespace | Record | Owning crates |
| --- | --- | --- | --- | --- |
| `rtdb` | [rtdb.allium](../../spec/rtdb.allium) | `RTDB.Env`, `RTDB.System` | [README.md](README.md) | workspace-wide guarantees and premises |
| `history` | [history.allium](../../spec/history.allium) | `RTDB.Core.History` | [history.md](history.md) | `rtdb-history`, `rtdb-format`, `rtdb-fold-core`, `rtdb-fold-persisted` |
| `writer` | [writer.allium](../../spec/writer.allium) | `RTDB.Writer` | [writer.md](writer.md) | `rtdb-writer`, `rtdb-tx`, `rtdb-resolve` |
| `shard` | [shard.allium](../../spec/shard.allium) | `RTDB.Shard` | [shard.md](shard.md) | `rtdb-shard`, `rtdb-shard-api`, `rtdb-shard-proof` |
| `read` | [read.allium](../../spec/read.allium) | `RTDB.Read` | [read.md](read.md) | `rtdb-database`, `rtdb-embedded`, `rtdb-fold-persisted`, `rtdb-query`, `rtdb-query-scan`, `rtdb-query-operators`, `rtdb-session` |
| `catalog` | [catalog.allium](../../spec/catalog.allium) | `RTDB.Catalog` | [catalog.md](catalog.md) | `rtdb-fold-persisted`, `rtdb-format` |
| `compaction` | [compaction.allium](../../spec/compaction.allium) | `RTDB.Reclaim.Compaction` | [compaction.md](compaction.md) | `rtdb-maintenance` |
| `reclamation` | [reclamation.allium](../../spec/reclamation.allium) | `RTDB.Reclamation` | [reclamation.md](reclamation.md) | `rtdb-reclaim`, `rtdb-erasure` |
| `control-plane` | [control-plane.allium](../../spec/control-plane.allium) | `RTDB.ControlPlane` | [control-plane.md](control-plane.md) | `rtdb-cell`, `rtdb-edge` |
| `trust` | [trust.allium](../../spec/trust.allium) | `RTDB.Trust` | [trust.md](trust.md) | `rtdb-crypto`, `rtdb-trust`, `rtdb-auth`, `rtdb-identity`, `rtdb-identity-aws`, `rtdb-outbound`, `rtdb-tls` |
| `log` | [log.allium](../../spec/log.allium) | `RTDB.Log` | [log.md](log.md) | `rtdb-log` |
| `storage` | [storage.allium](../../spec/storage.allium) | `RTDB.Storage` | [storage.md](storage.md) | `rtdb-blob`, `rtdb-seal`, `rtdb-keys`, `rtdb-unit-store`, `rtdb-read-tiers`, `rtdb-scratch`, `rtdb-store`, `rtdb-store-fs`, `rtdb-s3`, `rtdb-gcs`, `rtdb-azure` |
| `transaction` | [transaction.allium](../../spec/transaction.allium) | `RTDB.Transaction` | [transaction.md](transaction.md) | `rtdb-typed`, `rtdb-tx`, `rtdb-embedded`, `rtdb-session`, `rtdb-wire`, `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-flight-sql`, `rtdb-native-api`, `rtdb-pgwire` |
| `search` | [search.allium](../../spec/search.allium) | `RTDB.Search` | [search.md](search.md) | `rtdb-text`, `rtdb-search` |
| `ordered-index` | [ordered-index.allium](../../spec/ordered-index.allium) | `RTDB.OrderedIndex` | [ordered-index.md](ordered-index.md) | `rtdb-ordered-index` |
| `vector` | [vector.allium](../../spec/vector.allium) | `RTDB.Vector` | [vector.md](vector.md) | `rtdb-vector` |
| `spatial` | [spatial.allium](../../spec/spatial.allium) | `RTDB.Spatial` | [spatial.md](spatial.md) | `rtdb-geometry`, `rtdb-spatial` |
| `index` | [index.allium](../../spec/index.allium) | `RTDB.Index` | [index.md](index.md) | `rtdb-index`, `rtdb-value` (`index_key`) |

Query semantics (`RTDB.Query`, owned by `rtdb-sql-syntax`, `rtdb-lang`, `rtdb-plan`, `rtdb-eval`, `rtdb-sql`, `rtdb-xtql`) are hand-written Lean over bridge-translated `rtdb-plan` types with no Allium file.

External connectors submit data through RTDB's transaction surface and own upstream ingestion and its cursors.

## Shared terminology

| Type | Meaning |
| --- | --- |
| `rtdb_value::coord::Cut` | Database ID and history version used as a read or receipt basis. |
| `rtdb_writer::acknowledged::Cut` | Log number, writer epoch and expected final log position of one append group, checked on acknowledgement. |
| `rtdb_flight_sql::ticket::Cut` | Sealed ticket's choice of a snapshot token or database visibility times for a query. |
| `rtdb_fold_persisted::catalog::publish::ForkEdge` | Inherited catalog boundary with the predecessor's space, version and evidence digest. |
| `rtdb_unit_store::crypt::lineage::ForkEdge` | Per-child lineage manifest entry that pins parent roots for collection while the fork is open. |

## 1. Foundation

**Crates.** `rtdb-budget`, `rtdb-columnar`, `rtdb-crypto`, `rtdb-effects`, `rtdb-format`, `rtdb-geometry`, `rtdb-history`, `rtdb-index`, `rtdb-observe`, `rtdb-pg-codec`, `rtdb-seal`, `rtdb-sql-syntax`, `rtdb-text`, `rtdb-typed`, `rtdb-value`, `rtdb-wire`.

**Owns.** Shared identities, values, time values, effect ports, errors, budgets, columnar primitives, compatibility routines, tokenization and persisted encodings.
`rtdb-value` owns passive values, time, identities, numeric text, error values, diagnostic JSON and generic schema framing.
Its `cell_account` module owns the passive account identifiers, states and edit results used by cell administration and certificate admission.
Its `claim` module owns the bounded claim footprint and the `ClaimReads` accumulator for one transaction's reads.
Its `id` module owns `TableIids` and `RowIids`, and delegates keyed derivation to the lineage's keying implementation.
It owns the one error vocabulary: the `Kind` tree, the `Code` an owner declares bound to one kind in its `errors.rs`, and `Anomaly`, whose `code` is that typed `Code`; `Kind::code` names each kind's own `rtdb.error/<family>-<leaf>` code, which is the only code any carriage writes or decodes.
Its default features are empty, and Arrow-backed values opt in via `arrow`.
`rtdb-budget` owns memory admission, allocation lifetimes and allocation-shaped containers.
`rtdb-columnar` owns funded batch layouts, cursors, cells and selections, the Arrow schema translation bound (`ipc::schema_translation_bound`), and document normalization (`documents::{Documents, ArrowDocuments}`).
`rtdb-crypto` owns canonical public keys, deterministic signed envelopes, AES-GCM and HKDF-SHA256.
`rtdb-effects` owns the host-effect ports (`Monotonic`, `WallClock`, `Entropy`, `CpuMeter`), constant keeper-clock skew (`Skew`, `Skewed`), the production `SystemEffects`, and the paused-runtime builder `DeterministicEffects`.
`rtdb-history` owns the ordered entry sections, passive register contracts, canonical birth, fork selection and authenticated opening, history pins, physical erasure time bounds, and row-deadline slots.
`rtdb-format` owns the trie encoding and layout, table storage keys, the immutable copy-on-write page codec, and the structural `log_record` envelope and dedicated turn edit codec.
It also owns funded batch IPC framing, Arrow IPC page layout, funded diagnostics and their persisted JSON encoding.
`rtdb-geometry` owns the pure geometry kernel, coordinate spaces, WKB codec, exact and prepared predicates, envelopes, measures and spatial cover keys.
`rtdb-observe` defines observation traits and the values they carry.
`rtdb-pg-codec` encodes and decodes PostgreSQL values used by pgwire and other protocol and query consumers.
`rtdb-sql-syntax` owns the single RTDB SQL lexicon, lexer, recursive-descent + Pratt parser, exact RTDB-only AST, `ParseBudget`, and furthest-failure `SyntaxError`.
`rtdb-seal` owns pure cryptographic sealing constructions (`Frames` and `Record`), key-source typing (`KeySource`, `KeyMaterial<S>`, `Sealed<S>`) and consumer-built AAD `Binding` with no I/O or key storage.
It also owns the page and chunk descriptors consumed by the unit sealer.
`rtdb-text` owns text analysis, the text query grammar and BM25 scoring primitives shared by indexing and querying.
`rtdb-wire` generates message bindings for `rtdb.error.v1`, `rtdb.session.v1`, `rtdb.gateway.v1`, `rtdb.v1`, `rtdb.admin.v1`, `rtdb.shard.v1` and the signed-birth messages in `rtdb.history`.
It owns the canonical `rtdb.error.v1.Error` codec, which carries an anomaly by its kind alone (field 2 `code` is reserved) and decodes it holding its kind's own code.

`rtdb-index` owns projections, signed version-exact entries, exact additive summaries, index generations, text statistics epochs, derived-read witnesses and the passive AES-SIV read-token envelope.
`rtdb-typed` owns the portable typed table and query models and the shared typed commit judge.
Its serving contracts include managed read-index scope, speculative decision notices and the descendant binding probe port.
It adapts typed declarations and row images to the index model and executes cut-pinned queries through its section source.

**Forbidden knowledge.** Keep database operation, provider clients and database scheduling outside Foundation.
Foundation's value and decision code receives time as data or through a port, and `rtdb-effects` supplies the clock and runtime implementations.
Observation recorders and exporters belong at the roots.

**Allowed dependencies.** Foundation only.

## 2. Storage and log

The crate-graph check uses this numbered band for both layers.

**Crates.** `rtdb-azure`, `rtdb-blob`, `rtdb-gcs`, `rtdb-identity`, `rtdb-identity-aws`, `rtdb-keys`, `rtdb-log`, `rtdb-net`, `rtdb-outbound`, `rtdb-read-tiers`, `rtdb-reclaim`, `rtdb-s3`, `rtdb-scratch`, `rtdb-store`, `rtdb-store-fs`, `rtdb-tls`, `rtdb-trust`, `rtdb-unit-store`.

**Layer crates.** `rtdb-azure`, `rtdb-blob`, `rtdb-gcs`, `rtdb-keys`, `rtdb-log`, `rtdb-read-tiers`, `rtdb-reclaim`, `rtdb-s3`, `rtdb-scratch`, `rtdb-store`, `rtdb-store-fs`, `rtdb-unit-store`.

**Owns.** `rtdb-blob` owns the provider-neutral byte-storage contract (`BlobStore` with required methods only, `BlobRetirement`, `ProviderProfile` with sum-type dimensions carrying `VersionInventory`/`RetentionHolds`/`LocalFiles`, `NamespaceId`, `StorageRoot`, disjoint `UnitSpace`/`ImmutableSpace`/`RegisterSpace`/`RetirementHandle`, content-addressed `publish`, and `IoRegion`/`IoLane`/`ReadLease`/`ReadReservation`).
`rtdb-read-tiers` owns sealed-byte read tiers (`DiskCache` with its Active Object writer, concrete `ReadTiers`, the unified buffer-pool admission Monitor `CacheBudget`, and the peer client port) with no keys, no plaintext, and no TLS server.
The peer cache ranks validated cache lifetimes using the shared `rtdb-value::names::NodeId` and the existing compact UUID encoding.
`rtdb-store` owns the generic conditional register primitive.
A create-only put claims an absent key.
A matching put replaces the value identified by the observed tag.
An immutable publication uses create-only and then compares the stored bytes if the key already exists.
S3 uses `If-None-Match: *` and `If-Match: <etag>`.
Azure uses the same HTTP headers for blob ETags.
GCS uses `x-goog-if-generation-match` with zero for creation and the observed generation for replacement.
The filesystem uses an atomic no-clobber publication, compares bytes after a conflict, and performs a tagged replacement under a cross-process lock.
`rtdb-reclaim` owns reachability and disposal decisions and mints a `CondemnedSeries` only on a `Gone` verdict.
`rtdb-log` owns ordered database log operations, fencing, witnessed time, checked log-end witnesses and both halves of TERM-v1.
It also owns sealed log wire records and verifies their evidence, using lineage values from `rtdb-history`.
Its `database_scope` binds Logkeeper access to a pool and database.
Its `segment_log` reads retained segments and appends through the writer seat.
`rtdb-keys` owns `KeyService` (`GenerationState::{Live, Destroyed, Absent}`), `FaultyKeyService`, `KeyRetirement` (`KeyRetirement::faulty`), dense per-database `DatabaseKeys` (`destroy_series` requires a `CondemnedSeries`), publication `UnitKeyrings`, `SecretVault`, lineage secret derivation, claims and protected-read token key custody.
`rtdb-scratch` owns always-sealed local scratch storage over `rtdb-seal::Frames` under a process-only ephemeral key source.
`rtdb-unit-store` owns `UnitStore` (opened only by `UnitStore::open_provider`, which consumes `OpenedProvider`'s private `UnitSpace`), deterministic `Frames` unit sealing, `PlaintextTier`, create-only `UploadIntent` / `settle_intent`, plaintext delivery, unit names, and the persisted reclaim ledger (`reclaim_ledger`).
Filesystem and cloud adapters carry bytes.

**Forbidden knowledge.** The Store byte contract is independent of page layout, lineage key material, catalog policy and transaction semantics.
Filesystem and cloud providers are leaves named only by Roots, including in tests.

**Allowed dependencies.** Foundation plus these named edges.

- `rtdb-store -> rtdb-blob` for the byte-store contract and conditional-write outcomes.
- `rtdb-keys -> rtdb-blob` for key-home error and object-key types.
- `rtdb-reclaim -> rtdb-blob` for the object names its decisions judge.
- `rtdb-keys -> rtdb-reclaim` for the concluded disposal verdict that authorizes series retirement.
- `rtdb-read-tiers -> rtdb-blob` for sealed-byte reads and `IoRegion` admission.
- `rtdb-unit-store -> rtdb-blob`, `rtdb-keys`, `rtdb-read-tiers`, and `rtdb-scratch` for unit sealing, opening, read tiers, and plaintext-tier spill.
- `rtdb-unit-store -> rtdb-store` for conditional storage of sealed units and `rtdb-unit-store -> rtdb-log` for log evidence.
- `rtdb-log` may use `rtdb-store` and `rtdb-blob` for terminal registers.
- `rtdb-azure`, `rtdb-gcs`, `rtdb-s3` and `rtdb-store-fs` may use `rtdb-blob`, `rtdb-keys`, and `rtdb-store`, with no dependency on `rtdb-unit-store`.

## Transport and trust

**Layer crates.** `rtdb-net`, `rtdb-outbound`, `rtdb-tls`, `rtdb-trust`, `rtdb-identity`, `rtdb-identity-aws`.

**Owns.** `rtdb-net` owns the `Network` byte transport, name resolution, listener supervision and TLS handshakes over TCP and memory streams.
`NetStream` carries the presented chain, and the passive `faulty::Faulty<N>` decorator acts below TLS.
The member transport consumes the passive address contract from `logkeeper-proto` and maps its refusals to RTDB's error kinds.
`rtdb-outbound` owns verified outbound transport, external egress policy (`External`), exact infrastructure origins and typed instance metadata (`Infrastructure`), `NonZeroTimeout`, the pooled streaming HTTP client.
Its Smithy adapter admits AWS SDK requests under exact pinned HTTPS origins or separately granted EC2 or ECS metadata, using that same client.
`rtdb-tls` owns PEM key-material loading and the certificate path validation used by outbound HTTPS and node identity.
`rtdb-trust` owns capability proofs, rights, root observations and signing custody ports.
`rtdb-identity` owns node certificate identity, renewal, trust-anchor configuration and the mapping from validated node certificates to subjects.
It also owns the Logkeeper subject codec and reserved keeper pool.
`rtdb-identity-aws` implements AWS attestation, Private CA issuance and the signed function URL client.

**Allowed dependencies.** Foundation plus these named edges within or across the layers at this rank.

- `rtdb-outbound -> rtdb-net` for address resolution, admitted-address dialing and TLS handshakes.
- `rtdb-outbound -> rtdb-tls` for verified rustls certificate path validation.
- `rtdb-identity -> rtdb-tls` validates certificate chains and supplies TLS verifiers.
- `rtdb-identity -> rtdb-store` shares the cell account register declaration and codec between Control and the issuer.
- The AWS issuer uses the physical register namespace from `rtdb-blob` for read-only membership and pool-domain views.
- `rtdb-identity-aws -> rtdb-identity` implements certificate issuance and `rtdb-identity-aws -> rtdb-outbound` sends signed function URL and AWS credential-provider requests.
- `rtdb-azure`, `rtdb-gcs` and `rtdb-s3` use `rtdb-outbound` for the process-provided Infrastructure client and may use `rtdb-net` in transport contract tests.
- `rtdb-unit-store -> rtdb-trust` uses pool signer values for due-signing custody over the storage domain's wrapped key generations.

The host assembles certificate identity with the keeper transport.

## 3. Index

**Crates.** `rtdb-fold-core`, `rtdb-fold-persisted`.

**Owns.** `rtdb-fold-core` calculates log-fold, temporal visibility and erase-mask decisions from supplied inputs.
`rtdb-fold-persisted` owns the installed catalog and live index, catalog pages, placed roots, persisted reads and snapshots.
It stores the projections, signed version-exact entries, additive summaries and generations used by the shared `rtdb-index` model.
It applies fold decisions to captured heads and exposes read metadata directly through `IndexHead` and `DbHead`.
It owns copy-on-write traversal and editing, with separate ports for reading pages and publishing each addressing scheme.

**Forbidden knowledge.** The index is independent of writer orchestration, compaction and erasure scheduling, query plans, database lifecycle and transport.

**Allowed dependencies.** `rtdb-fold-core` may depend on Foundation only.
`rtdb-fold-persisted` may use Foundation, the non-leaf crates of Storage and log, and `rtdb-fold-core`.

## 4. Write path

**Crates.** `rtdb-erasure`, `rtdb-maintenance`, `rtdb-shard`, `rtdb-shard-api`, `rtdb-shard-proof`, `rtdb-tx`, `rtdb-writer`.

**Owns.** Transaction admission, replay, the resolution port and the decision pipeline live in `rtdb-tx`.
`rtdb-writer` sequences, applies, publishes and flushes database writes.
`rtdb-shard` is the intra-database shard runtime: home, shard writers, topology (split, merge, park), forks and restores across shards, catalog flush, placement policy and seat failover, and sharded reads (pinned cuts, ranked cuts, cut certificates).
It sits above `rtdb-writer` and below `rtdb-database`, `rtdb-cell` and `rtdb-host` and is specified in [shard.md](shard.md).
Host supplies the shard runtime factory to the registry in `rtdb-writer::runtime`, which owns the aligned pipeline and the authenticated selection.
A seated or followed attachment keeps one bundle generation until the checked prefix admits a placed catalog family.
The `ShardPlane` and `WriterShards` entry points still serve the existing ordered writer and placed capture paths.
`rtdb-shard-api` serves and calls the internal `rtdb.shard.v1.ShardPort` protocol between home and remote shard writers or followers (SHARD-v2 R4).
The placed front serves its methods on the common `rtdb-shard/1` ALPN when the host installs remote seats.
`rtdb-shard-proof` is part of the shard extension layer and owns the search for signed owner and Mark frames used by R79 proofs, and `admit_for_decision`, the one admission of a placed frame's version and time for a shard decision, and `PlacedCutVerifier`, the implementation of adapter-api's `CutVerifier` that host installs into the wire client and the adapter server: the one placed cut codec, which decodes a delivered placed certificate and encodes a carried one (`PlacedEvidence`) for the wire. It also owns the R79 placed verifier itself: `Certificate`, `AckRoster` and its verified roster, R79 admission (`verify`, with S1, CR3/CR4 and tenure), page reuse and `CertifiedVersionCut`. Base crates hold a certificate only as the opaque `PlacedEvidence` (a certified fork cut as `CarriedVersionCut`) and reach its content through the installed verifier or the shard runtime; `rtdb_history::certificate` keeps the single-log and embedded judge.
`rtdb-shard-proof` interprets the opaque operation payload and checks its canonical encoding, and the database-selected Home replay applies the placed operation.
The base log interface carries original operation bytes.
The installed interpreter projects transaction payloads for erasure and serving, and only the shard runtime dispatches operation kinds to the placement fold.
Host installs `RecordFacts` beside `FrameFacts`; it projects shares and custody for deadline and append decisions, and the aligned implementation refuses extension records.
The shard runtime owns scoped-erase publication, using the writer's erase ledger and mask publication operations.
The verified certificate supplies the caller role: a follower certificate, and a pool member that dials with no shard (an unseated member: the follower handles of a node's pool reads and seated followers), are `CallerRole::Follower`, which may make only `FOLLOWER_CALLS` (the read-lease calls, `CutTime`, and home's reads), never a call that writes, adopts, publishes or grants; a member that claims a shard is `CallerRole::Shard(id)` only where home's placement seats this node's writer of it, and any other claim is refused. A member of another pool is refused first (`admits_pool_node`).
A follower handle of a database with placed shards holds a port to home, attached when it is opened or on the first read that sees the placement placing a shard, so a handle opened before sharding gains it without being reopened; one port per database.
The writer opens its home front as it wakes and closes it on park or drop.
`rtdb-maintenance` plans and runs compaction and derived-file maintenance.
It declares the `JobWorkers` port that the cell implements for remote job dispatch.
`rtdb-erasure` carries out physical erasure, collection and key retirement using the decisions from `rtdb-reclaim`.

**Forbidden knowledge.** Keep SQL syntax, planning, expression evaluation, query execution, connection policy and transport out of write application.
The writer takes a resolved transaction through the resolution port.
`rtdb-writer` and `rtdb-tx` do not name the shard crate.
The shard runtime composes the aligned stream capabilities and the existing ordered writer operations.

**Allowed dependencies.** Foundation, the non-leaf crates of Storage and log, and Index, plus these Write path edges.

- `rtdb-writer -> rtdb-tx` to admit and apply resolved records, and `rtdb-writer -> rtdb-maintenance` to run maintenance against captured state.
- `rtdb-writer -> rtdb-reclaim` for ledger recording and retirement decisions.
- `rtdb-shard -> rtdb-writer` for the single-log writer, runtime contracts and existing `Plane` port, and `rtdb-shard -> rtdb-tx`, `rtdb-history`, `rtdb-fold-persisted`, `rtdb-log`, `rtdb-format` and `rtdb-value` for transactions, cuts, folds and log evidence.
- `rtdb-shard-api -> rtdb-shard` for the shard port's request and reply types, in place of any dependency on `rtdb-writer`.
- `rtdb-shard`, `rtdb-shard-api` and `rtdb-host` may use `rtdb-shard-proof` for placed evidence.
  `rtdb-adapter-server` and `rtdb-conformance` install it directly only in tests.
- `rtdb-shard-proof` uses base crates only, and `rtdb-adapter-api` for the `CutVerifier` interface it implements; adapter-api never names it.
- `rtdb-database`, `rtdb-cell` and `rtdb-host` may use `rtdb-shard` (sharded reads, seat intents and the shard node, assembly); `rtdb-writer` must not use `rtdb-shard`.
- `rtdb-erasure -> rtdb-reclaim` for reclaim decisions and evidence, and `rtdb-erasure -> rtdb-maintenance` for rewrites.

## 5. Query engine

**Crates.** `rtdb-eval`, `rtdb-lang`, `rtdb-ordered-index`, `rtdb-plan`, `rtdb-query`, `rtdb-query-operators`, `rtdb-query-scan`, `rtdb-resolve`, `rtdb-search`, `rtdb-spatial`, `rtdb-sql`, `rtdb-vector`, `rtdb-xtql`.

**Owns.** `rtdb-sql` owns SQL binding into `rtdb-plan` contracts over `rtdb-sql-syntax`.
`rtdb-xtql` binds XTQL into the same representation.
`rtdb-lang` owns the single definition of the RTDB query language below `rtdb-plan`: `FunctionCatalog`, closed callable identities, one module per callable family (`Body::{Compute, Effect}`), type promotion, `CastPlan`, `AggregateDef`, scalar compute kernels, `Operand`, lifts, `EvalContext`, session environment, pg-catalog lookup, spatial helper contracts, and value-level scalar operations.
`rtdb-eval` sits above `rtdb-plan` and owns the sole synchronous expression evaluator: `Program` (`Lowered | RowOnly` lowering, lazy run-constant slots, compiled regexes), single-owner `ProgramRun` over `ColumnBatch` returning `ChargedColumn`, funded `BoundParameters`, and unconditional `Immutable` bind-time folding.
`rtdb-plan` owns logical and physical plan shapes, relational rewrites, plan descriptions and the shared cursor contracts.
`rtdb-query-operators` owns physical operators, including grouping, aggregation, sort, windows, key extraction, output materialization and spill cursors.
`rtdb-query-scan` owns scan planning and row visibility resolution.
`rtdb-query-scan::side_index` owns the passive plug-in contract.
`rtdb-query` owns the registry and opens claims against the active declarations of the captured SQL partition.
The host assembles the registry from the installed plug-ins.
`rtdb-query` executes physical plans over captured snapshots and drives injected scan ports.
`rtdb-search`, `rtdb-vector`, `rtdb-spatial` and `rtdb-ordered-index` implement the SQL spec, claim and read ports for signed projections.
Signed readers repair from retained history inside the capture and propagate admission or unrecoverable read anomalies.
Bound SQL operands requiring exact evaluation keep their candidate IIDs in the signed sections.
`rtdb-resolve` owns SQL submission checks, DML resolution over the transaction's captured read view and the receiver clock observation port used during resolution.

**Forbidden knowledge.** The executor, its role crates and its side-index plug-ins operate on bound values and plans, with SQL and XTQL syntax confined to binding and request resolution.
Keep writer orchestration, lifecycle and provider implementations out of query execution.

**Allowed dependencies.** Every crate in this layer may use Foundation.
The executor, query operators, scans, resolver and side-index plug-ins may also use Index and their named storage ports for admitted page access, lineage IDs and always-sealed spill.
`rtdb-ordered-index` reads sections through the shared `rtdb-fold-persisted::index` port over the captured partition and its residency buffer pool (see [Forbidden edges](#forbidden-edges)).
Within this layer, the execution crates are `rtdb-eval`, `rtdb-lang`, `rtdb-plan`, `rtdb-query` and the `rtdb-query-*` crates listed above.

- `rtdb-plan -> rtdb-lang` uses the single query-language definitions (`FunctionCatalog`, `CastPlan`, callable identities, and `Volatility`).
- `rtdb-plan` derives a bound plan's places and claim footprints using Foundation types including `rtdb-value::id::RowKeying`, with `rtdb-keys` used in its tests.
- `rtdb-eval -> rtdb-lang` and `rtdb-eval -> rtdb-plan` bind and execute synchronous `Program`s over `rtdb-columnar` batches.
- `rtdb-sql` uses `rtdb-lang`, `rtdb-plan` and `rtdb-xtql` for language definitions, plan binding and embedded XTQL binding respectively.
- `rtdb-sql` uses `rtdb-eval` in execution tests for bound expressions.
- `rtdb-xtql` may use `rtdb-lang` and `rtdb-plan` for shared language definitions, expression, schema and plan contracts.
- `rtdb-query-scan` uses `rtdb-plan` for scan contracts and `rtdb-columnar` for batch access.
- `rtdb-query-operators` may use `rtdb-eval`, `rtdb-lang` and `rtdb-plan` to build physical operator templates over `rtdb-columnar`.
- `rtdb-query`, `rtdb-resolve` and the side-index plug-ins may use the execution crates to run plans or implement execution and scan ports.
- `rtdb-resolve -> rtdb-sql` binds submitted SQL, and `rtdb-resolve -> rtdb-tx` implements the resolution port declared by the consumer of resolved writes.


## 6. Database serving

**Crates.** `rtdb-database`, `rtdb-embedded`.

**Owns.** `rtdb-database` owns serving handles, followed replicas, captured reads and file access, typed reads and change pages, recorded erase status, and the node-local attachment catalog and its placement identities.
The cell supplies a scope checker when it opens a pool reader.
The serving handle keeps its writer private and cancels bound work when its last owner drops.
`rtdb-embedded` owns the passive in-process typed database, including its retained history, forks, family erase ledger and restores.

**Allowed dependencies.** `rtdb-database` uses Foundation, non-leaf Storage and log, Index, and the Write path, including `rtdb-shard` for sharded reads.
The cell, session and protocols use `rtdb-database` for its serving and placement contracts.
`rtdb-embedded` uses Foundation, including the shared judge and read models in `rtdb-typed` and the signed sections in `rtdb-index`.
Conformance drives `rtdb-embedded` through its typed entry points, and Adapter API and Host use it in tests.

## 7. Control plane

**Crates.** `rtdb-cell`, `rtdb-edge`.

**Owns.** The cell owns database lifecycle, names, routes, members, timers and writer residency.
The cell owns the class-based register records (`RegisterFamily`) and the lifecycle retry records that arm due timers.
Its directory continuations use the cell's bound on register-derived fields.
The cell serves archived owner cuts and gives live owner feeds a narrow port to register with Home and request a Mark.
The cell confirms database heads and owns the pool change feed's opaque positions, scheduling and continuity checks.
`rtdb-cell::seat::Seat` owns the writer's job supervision, fencing, parking and administration.
Every writer node registers `rtdb-cell::peer::idle_owner` on its authenticated peer listener.
`rtdb-cell::head_access::RemoteIdleBeacon` resolves the current Home and requests the Mark-only service through that listener.
`rtdb-wire` generates the base `Mark` messages, and the placed descriptor view is compiled within `rtdb-shard-api`.
The cell hands serving consumers a placed database through the `rtdb-database` attachment port.
The edge serves ingress using the cell's routing contract.
The cell owns the peer protocol, including adapter and shard relay admission.

**Forbidden knowledge.** Keep session and transaction state, client protocol translation and query execution out of control-plane policy.
The edge obtains ingress candidates, local name resolution and peer membership decisions through cell ports.

**Allowed dependencies.** `rtdb-cell` may use Foundation, non-leaf Storage and log, Index, Write path (including `rtdb-shard` for seat intents and the shard node) and Database serving to carry out lifecycle work.
It uses `rtdb-net` and `rtdb-identity` for peer connections and `rtdb-trust` for grants and signing contracts.
`rtdb-edge` may use Foundation, `rtdb-cell` for routing and `rtdb-identity` for peer authentication.
`rtdb-edge` uses the host's network and TLS configuration through `rtdb-net` for sockets, TLS and listener supervision.

## 8. Data plane

**Crates.** `rtdb-auth`, `rtdb-session`.

**Owns.** `rtdb-auth` owns native credentials, OIDC authentication, `Principal`, rights-based authorization, and capability admission against `rtdb-trust`.
`rtdb-session` owns connections, session state, SQL transaction orchestration, prepared-statement caching and held query delivery.

**Forbidden knowledge.** Keep client framing, concrete backends and side-index implementations out of the session.
Session gets placement, read admission and ordered submission from `rtdb-database`.

**Allowed dependencies.** `rtdb-auth` uses Foundation (`rtdb-budget`, `rtdb-crypto`, `rtdb-effects`, `rtdb-observe`, `rtdb-value`) and `rtdb-trust`, plus `rtdb-outbound` for the OIDC exchange.
`rtdb-session` uses Foundation and the query engine for SQL and query execution, `rtdb-auth` for authorization, and `rtdb-database` for placed serving.
Its direct contracts may include transaction requests, resolution and receipts from `rtdb-tx`, claim and lineage-key types from `rtdb-keys`, and log evidence from `rtdb-log`.
The concrete resolver and side-index plug-ins are supplied at assembly.

## 9. Protocols

**Crates.** `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-flight-sql`, `rtdb-grpc`, `rtdb-native-api`, `rtdb-pgwire`, `rtdb-xtdb-wire`.

**Owns.** `rtdb-grpc` owns listener admission, header login, request origin, the shared gRPC Status rendering helpers, the gRPC path router, Arrow Flight framing and HTTP/2 serving over the network listener.
The host assembles the router from the services it serves.
Request origin and the per-connection answer-egress fence travel as separate request extensions.
Data, Native and Flight SQL require the fence before dispatch.
`rtdb-wire` owns the conversion between a typed anomaly and its gRPC status metadata.
Flight SQL and pgwire translate SQL requests and responses at session ports.
`rtdb-adapter-server::data` serves `rtdb.data.v1` through placed database ports and pool routing.
`rtdb-adapter-server::cell` and `rtdb-adapter-server::admin` serve `rtdb.cell.v1` and `rtdb.admin.v1` through cell ports with constructor-injected collaborators.
The adapter bindings share one protocol module for request checks, refusals, evidence, and typed page projection.
`rtdb-adapter-api` generates and owns the `rtdb.data.v1` and `rtdb.cell.v1` messages.
`rtdb-adapter-api::typed` owns the typed message and Arrow row codecs.
Its client-side row codec writes self-contained Arrow IPC streams directly with `arrow_ipc::writer::StreamWriter`.
The adapter server reuses the same codec for typed row pages.
`rtdb-adapter-api` owns the three gRPC clients and their path tables, and its `AdminClient` reads and writes `rtdb.admin.v1` messages from `rtdb-wire`.
`rtdb-adapter-api::evidence` signs and verifies floor and purge receipts with the caller's pool signer or verification slot.
`rtdb-native-api` owns RPC translation for `rtdb.v1` over tonic.
It uses `rtdb-session` for admission, SQL and transaction serving, and `rtdb-database` serving contracts for change feeds, file reads and read delivery.
Arrow Flight carries Flight SQL only.
`rtdb-xtdb-wire` is the wire-layer compatibility leaf owning the passive Transit client codec; no engine crate depends on it.

**Forbidden knowledge.** Keep planning, query execution, kernel operations, runtime assembly and direct database state access out of protocol code.
Route SQL and native transactions through session, typed data and native feed and file reads through database serving, and pool lifecycle requests through cell.

**Allowed dependencies.** Foundation for all protocol crates.
`rtdb-adapter-api` uses `rtdb-trust` for the injected receipt signer and verification slot.
The servers use auth for admission and the relevant session, database serving or cell ports for requests.
Flight SQL reports the server version from `rtdb-lang`.
Flight SQL and pgwire obtain SQL control classifications, result schemas and cursors through session ports.
`rtdb-adapter-server` uses `rtdb-net::NetStream` to relay data and operator connections.
`rtdb-pgwire` uses `rtdb-pg-codec` for PostgreSQL values and `rtdb-net` for streams and SSLRequest TLS upgrades.

## 10. Roots

**Crates.** `rtdb-acceptance`, `rtdb-cloud-identity`, `rtdb-conformance`, `rtdb-deploy`, `rtdb-ffi`, `rtdb-host`, `rtdb-identity-issuer`, `rtdb-metrics`, `rtdb-cli` (the `rtdb` binary), `rtdb-xtdb-import`.

**Owns.** Roots select concrete implementations, assemble processes and provide operator and compatibility tools.

- `rtdb-acceptance` drives the RTDB binary black-box across RTDB-owned SQL/XTQL, client-driver, bitemporal history and recovery acceptance tiers.
- `rtdb-cloud-identity` implements production cloud credential sources (AWS default chain, Azure managed identity and workload federation, GCP ADC, static) and developer token-file sources for `rtdb-s3`, `rtdb-gcs` and `rtdb-azure`.
- `rtdb-conformance` owns the portable typed data conformance vectors exercised through the memory engine and live Data adapter.
- `rtdb-deploy` owns the configuration document `Config { deployment, process }` and the sealed `Deployment::{Cloud, Local}`.
  It selects and opens the real storage providers, `rtdb-cloud-identity` supplies their cloud credential implementations, and `rtdb-host` uses the filesystem provider's `AppleSync` setting in process configuration.
  `rtdb-deploy` also renders registers-bucket IAM from the register-family grant classes, with cell-wide statements for `aws/terraform/rtdb-cell` and pool-scoped node and worker statements for each `aws/terraform/rtdb-pool` root (control-plane record, "Deployment roots").
  The host assembles memory media, and a node presents its own identity on client listeners.
- `rtdb-ffi` starts an embedded node from a configuration document through `rtdb-deploy` (or ephemerally over `MemoryMedia`) and binds its runtime to the C ABI.
- `rtdb-ffi` uses `rtdb-session` for SQL classification, preparation, Arrow results, and writes.
- `rtdb-deploy` supplies the configured node's spec and providers, and `rtdb-host` supplies the ephemeral node settings over its own memory media.
- `rtdb-host` decodes a process's engine settings, connects cell and session ports to listeners, and manages startup, exporters and teardown over the `Providers` it is given; one `HostDriver` Active Object supervises each process and alone writes its `HostLifecycle` Monitor Object, and its passive `HostHandle` drains, kills and attaches databases.
  `assemble(ProcessSpec, Providers)` is the one way to obtain a running process; `Providers` is the only thing that differs between production and test, and `MemoryMedia` builds one cell's shared memory media and each process's `Providers` over them.
- `rtdb-identity-issuer` launches the certificate issuer with its configured identity providers and reads `rtdb-cell`'s create-only PoolDomain record for data-pool certificates.
- `rtdb-metrics` installs concrete observers and exposes their measurements to process exporters.
- `rtdb-cli` (the `rtdb` binary) runs the process its configuration document names (`rtdb run --config FILE`) and the operator verbs.
- `rtdb-xtdb-import` is the client-to-client migration tool reading XTDB history over pgwire, replaying grouped batches into RTDB at explicit system times, and verifying full target history against replayed source rows.

**Forbidden knowledge.** Keep database policy and reusable service implementations with their owning libraries, outside process assembly.
The only incoming edges to Roots are the exceptions below.

**Allowed dependencies.** Process roots can assemble parts from every lower layer, including concrete providers.
`rtdb-metrics` uses Foundation to implement observation ports.

- `rtdb-cli` and `rtdb-ffi` may use `rtdb-deploy` to decode the configuration document and open a deployment's providers.
- `rtdb-cli`, `rtdb-ffi`, `rtdb-deploy` and the bench workspace's `rtdb-filesystem-observer` may use `rtdb-host` for shared process startup and teardown.
- `rtdb-deploy` may use `rtdb-cloud-identity` to wire cloud credential ports into provider leaves.
- Roots may use `rtdb-metrics` to install or inspect the concrete observation implementation.
- The `rtdb-acceptance` test harness may use other Roots through dev-dependencies to exercise real assembly.

## Upward test dependencies

No upward test dependency exists.

## Forbidden edges

Each edge below is forbidden under every dependency kind (normal, build and dev), whether its target is a workspace or an external crate.
The layer permissions alone would admit some of them, so each is its own rule in `tools/crate-graph/ideal.py`, and no entry under [Known violations](#known-violations) can exempt one.

| Source | Target | Reason |
| --- | --- | --- |
| `rtdb-adapter-server` | `rtdb-session` | The adapter uses placed database contracts. |
| `rtdb-flight-sql` | `rtdb-fold-persisted` | The session provides the protocol translator's read ports. |
| `rtdb-flight-sql` | `rtdb-store` | The database serving layer owns access to stored objects. |
| `rtdb-native-api` | `rtdb-fold-persisted` | The session provides the protocol translator's read ports. |
| `rtdb-native-api` | `rtdb-store` | The database serving layer owns access to stored objects. |
| `rtdb-ordered-index` | `rtdb-store` | Section objects are reached only through the ordered-index section media. |
| `rtdb-ordered-index` | `tokio` | Runtime and file access go through ports the host implements. |
| `rtdb-session` | `rtdb-cell` | Session uses the database attachment contract. |
| `rtdb-session` | `rtdb-fold-core` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-fold-persisted` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-store` | The database serving layer owns access to stored objects. |
| `rtdb-session` | `rtdb-writer` | The database serving layer provides session's read and write ports. |

## Cross-cutting rules

- Foundation's value and decision code, the index fold and the Query engine's decision and execution code are pure.
  Supply time, scheduling, transport and byte access through explicit values or ports.
  Roots inject effect implementations, including side-index implementations, into the consumers of those ports.
- `#[path]` must stay within the owning crate, including in tests.
- `dev/lint-vocabulary.sh` runs `tools/crate-graph/check.py`, `tools/crate-graph/root_entrypoints.py`, schema/proto checks, `verification/rtdb/check_verus_bindings.py`, and `verification/rtdb/shell_gate.py`.

## Known violations

The declared dependency edges below come from `tools/crate-graph/run.sh` (`edges.json` and `graph.txt`).

The dependency allowlist is empty.
