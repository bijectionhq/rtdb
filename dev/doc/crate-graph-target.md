# Target crate graph

This is the endgame shape the crate-graph migration moves toward.
The measured current state, the ranked fixes and the module-level mapping are in [crate-graph.md](crate-graph.md).
The kernel bands are IDEAL §13's eight modules; the query, serve, process and test bands surround them.

## Rules

1. A crate depends only on lower bands; `tools/crate-graph/` enforces this with a shrinking allowlist of today's inversions.
2. The pure crates (base, value, columnar, format, fold, plan, expr, query) carry no tokio, I/O or clock; effects enter through traits declared low and implemented by leaves.
3. Concrete backends (S3, GCS, Azure, filesystem, Kafka, Postgres) are leaves named only by the process crates.
4. Only `rtdb-node` and `rtdb-edge` wire parts together, and nothing depends on them; the keeper process belongs to Logkeeper.
5. Each crate has one role and a §12 name.
6. Test helpers live in testkit crates reached through dev-dependencies, never behind a production feature.
7. Each crate exposes one façade from `lib.rs`; the rest is `pub(crate)`.

## Graph

Solid arrows point from a crate to what it depends on.
Dotted arrows are leaves plugged in by the process crate, and the wire link to the keeper.
Transitive edges are omitted.

```mermaid
flowchart TB
  subgraph P["Processes · wiring only"]
    NODE["rtdb-node (bin)"]
    EDGEBIN["rtdb-edge (bin)"]
    KEEPER["keeper (Logkeeper repo)"]:::ext
  end

  subgraph W["Protocols"]
    PG["rtdb-pgwire"]
    FL["rtdb-flight-sql"]
    NA["rtdb-native-api"]
    SA["rtdb-store-api"]
    AD["rtdb-adapter-server"]
    FFI["rtdb-ffi"]
  end
  SES["rtdb-session<br/>connections · tx model · auth"]
  RESOLVE["rtdb-resolve · pure<br/>submission checks · transaction resolution"]

  subgraph K["Kernel · IDEAL §13"]
    direction TB
    EDGE["8 · edge<br/>routing · SNI splice · certs"]
    CELL["7 · cell<br/>names · routes · members · timers · lifecycle"]
    ERA["6 · erasure · rtdb-erasure<br/>ledger · footprint · patch · puncture · audit"]
    WR["5 · writer<br/>admit · sequence · append · flush · compact · GC"]
    TX["rtdb-tx<br/>admission · replay · resolution port"]
    FOLD["4 · fold · pure<br/>catalog · read law · locators · rank · admit"]
    KEYS["3 · keys<br/>lineage keys · keyrings · K_S · GGM · successors"]
    STORE["2 · store<br/>objects · CAS registers · key home · KMS port"]
    LOG["1 · log<br/>segments · fence · seal · head · Checkpoint"]
  end

  subgraph Q["Query · pure"]
    QRY["rtdb-query<br/>executor + extension trait"]
    EXPR["rtdb-expr"]
    SQL["rtdb-sql"]
    XTQL["rtdb-xtql"]
    PLAN["rtdb-plan"]
    subgraph IDX["Side-index plug-ins"]
      SRCH["rtdb-search"]
      VEC["rtdb-vector"]
      SPA["rtdb-spatial"]
    end
  end

  subgraph F["Foundation · pure"]
    FMT["rtdb-format<br/>files · pages · roots · trie · L8 gate"]
    COL["rtdb-columnar"]
    VAL["rtdb-value"]
    BASE["rtdb-base<br/>ids · iid · Cut · errors · witness time"]
    OBS["rtdb-observe (traits)"]
  end

  subgraph L["Leaves · named only by processes"]
    S3["rtdb-s3"]; GCS["rtdb-gcs"]; AZ["rtdb-azure"]; FS["rtdb-store-fs"]
    KMSA["kms-aws"]; KMSF["kms-file"]
    KAF["source-kafka"]; PGS["source-postgres"]
    PROM["observe-prometheus"]
  end

  subgraph T["Test only"]
    TK["rtdb-testkit"]; SIM["rtdb-simulation"]; CONF["rtdb-conformance"]; E2E["rtdb-e2e"]
  end

  NODE --> PG & FL & NA & SA & AD & SES & CELL
  NODE -. plugs in .-> S3 & GCS & AZ & FS & KMSA & KMSF & KAF & PGS & PROM & SRCH & VEC & SPA
  EDGEBIN --> EDGE
  LOG <-. wire protocol .-> KEEPER

  PG & FL & NA & SA & AD & FFI --> SES
  SES --> CELL & SQL & XTQL & QRY
  SES --> RESOLVE

  EDGE --> CELL
  CELL --> ERA
  ERA --> WR
  WR --> FOLD
  WR --> TX
  RESOLVE --> TX & SQL & QRY
  FOLD --> KEYS
  KEYS --> STORE
  STORE --> BASE
  WR --> LOG & STORE
  FOLD --> FMT

  QRY --> FOLD & EXPR & PLAN
  SQL & XTQL --> PLAN
  EXPR --> COL & VAL
  SRCH & VEC & SPA -- implement ext trait --> QRY

  FMT --> COL & BASE
  PLAN --> VAL
  COL --> BASE
  VAL --> BASE
  LOG --> BASE

  S3 & GCS & AZ & FS -- ObjectStore --> STORE
  KMSA & KMSF -- Kms --> STORE
  KAF & PGS -- ExternalSource --> WR
  PROM -- Observer --> OBS

  TK -- fakes --> STORE & LOG
  SIM & CONF & E2E --> NODE & TK

  classDef ext fill:#eee,stroke:#999,stroke-dasharray:4 3;
  classDef pure fill:#eef7ee,stroke:#4a4;
  classDef kernel fill:#eef2fb,stroke:#46a;
  classDef leaf fill:#fbf3e6,stroke:#c84;
  class FOLD,QRY,EXPR,SQL,XTQL,PLAN,FMT,COL,VAL,BASE,OBS,RESOLVE pure;
  class EDGE,CELL,ERA,WR,KEYS,STORE,LOG kernel;
  class S3,GCS,AZ,FS,KMSA,KMSF,KAF,PGS,PROM leaf;
```

## Edges that carry the design

### Writer and transaction dependency audit

The writer sequences and applies resolved records through `rtdb-tx`, whose `Resolve` port receives a captured predecessor and returns the resolved transaction.
`rtdb-resolve` implements that port and owns SQL submission checks, DML planning and expression evaluation against the transaction's read view.
The writer has no direct expression or plan imports.
Transaction application used `rtdb-plan` to validate ranked search analyzer names and `rtdb-expr` to size the Transit diagnostic for missing document IDs in the value and Arrow paths.
Analyzer validation belongs to the passive analyzer vocabulary in `rtdb-text`, and the retained allocation bound belongs to the passive value in `rtdb-types`.
Resolved writes carry their effects into the writer band; the serve-band resolver evaluates the expressions over its captured read view before returning those effects.

### Dependency boundaries

- The writer sequences DML through the `Resolve` port in `rtdb-tx`, with the implementation supplied by the session's database assembly.
  The writer's own reads go through fold's read interface.
- Query depends on fold and never on the writer; the writer exposes its live state to readers through the same fold interface.
- Store knows nothing of erasure or reclamation: ledger state lives in fold and ledger acts in erasure.
- The store is a leaf of the kernel: it depends on base only and knows no page, record or key format ([fix 12](crate-graph-fixes-10-12.md#fix-12-what-the-store-knows-of-pages)).
- Of keys, the store knows only the key home as a place and the KMS port; sealing, keyrings and page layout are keys' ([fix 10](crate-graph-fixes-10-12.md#fix-10-what-the-store-may-know-of-keys)).
- Keys sits above store and below fold, so fold knows which key seals a unit without holding key material.
- Search, vector and spatial implement query's extension trait and are registered by `rtdb-node`.
- Protocols reach the kernel through the session, and the session resolves names through the cell.
- Store request validation and grant admission share the passive key-scope value in `rtdb-types::store::scope`.

### Process assembly

`rtdb-host` owns the shared startup and shutdown of a placed node, including its listeners and the cell services it joins.
The server handle exposes bound resources, and the server driver owns their run and teardown choices.
The `rtdb-multi` launcher and `rtdb-ffi` both call this library.

### Runtime observations

`rtdb-types::runtime` owns the host effect port used by expression evaluation and batch cooperation.
The host supplies the implementation through the existing session installer, and the foundation can yield a wakeup when a caller runs without an installed host.

`rtdb-metrics` owns the opt-in authority, point execution and simulation recordings.
The host reads the sealing store’s retry counters into its metrics registry.

### Query crates

The serve-band session owns the node’s SQL syntax and prepared-plan cache.
The passive cache owns the retained memory and counters.
Prepared statements borrow the cache through a weak reference for rebinding, and query execution receives a plan and a captured context.
Catalog lookup recording and replay remain passive plan contracts in `rtdb-plan`.

- `rtdb-query-aggregate` owns aggregate result typing, scalar reducers, Arrow reduction layouts, funded grouped accumulators, percentile ranks and the aggregate batch cursor.
  Types are passive values, scalar accumulators are caller-owned transients, and the passive cursor receives expression and spill work from the executor.
  Grouping and joins share batch equality keys, equality hashes and funded hash indexes.
  Keys are passive views, and each passive index owns its admitted buffers.
  Sorting owns stable batch ordering, bounded prefix selection and run merging.
  A passive sort retains funded batches and advances its spill runs on the caller's task through a spill port.
  TimSort and the legacy merge sort order caller-funded position buffers.
  Passive window cursors partition and rank admitted batches and can reuse a proven input ordering.
- `rtdb-query-columnar` owns funded Arrow batches, selected rows, layouts and float-vector packing.
  Batches and selections are passive values that share their charges with retained views.
  Batch operators receive budget and cancellation checks from the caller.
  Borrowed scalar and ordered Arrow keys serve both sorting and equality indexes.
  Funded result schemas publish batches that retain the reservations of borrowed Arrow columns.
  The shared Arrow IPC codec frames batches for delegated scans and spill replay.
  The cross-join cursor retains its left pages and advances its right input on the caller’s task.
- `rtdb-expr` owns scalar built-in semantics, name normalization and the shared value and plain Arrow kernels.
  Kernel inputs, outputs and function identities are passive values.
- `rtdb-query-functions` owns batch function selection, typed expression plans, funded parameter bindings and Arrow projection.
  Each bound plan chooses how to apply the evaluator's kernels to the admitted layout and input selection.
  Bound plans and comparable cells are passive values.
  Parameter bindings are passive, and a monitor protects each lazily decoded Arrow cell.
  Evaluation receives a session timezone and clock reading with its input.
  Arrow expression projections borrow parameters, a session value and funded batch work from the executor.
  Builder transients admit scalar columns and can demote them to funded row values.
- `rtdb-plan` owns funded rows and pages with passive cursor contracts and scan counters.
  Row and page charges live with the passive objects that retain them.
  The planner owns relational rewrites, cardinality estimates, join ordering and optimizer column identifiers.
  It identifies the source scan and eligible equality terms for join pushdown.
  The planner calls passive ports for statistics and the set of tables whose scans evaluate MATCH.
  Identifier allocation is a passive transient scoped to preparation.
- `rtdb-query-operators` owns compiled schemas, operator templates, funded plan descriptions and spill files.
  Spill readers and writers advance on the caller's task and retain their file's charge.
  Column expression cursors evaluate against passive session and correlated-row inputs supplied by the executor.
  The passive batch join owns its funded build table and replay state, and the executor opens its probe input.
  Passive batch cursors limit, unnest and combine funded input batches on the caller’s task.
  Build-side join filters use admitted probe-table statistics and publish funded Bloom and IID candidates.
  Its passive compilation cache retains reservations across executions.
  System-table definitions and catalog bindings are passive values, and their Arrow page builders are caller-owned transients.
- `rtdb-query-scan` owns IID page planning, merge ordering, identity predicate narrowing, page metadata tests and resolved batch projection for scans.
  The scan task plan and queue are passive, caller-owned transients.
  The point and range paths use the same IID prefix decisions and the same passive scan-source port.
  A partition cursor owns page planning, bitemporal resolution, late materialization and batch gathering.
  The executor supplies the captured basis and residual evaluator and opens the retained metadata sidecar on request.
  The scan projects funded retained transaction metadata alongside resolved events.
  The scan file advances funded prefetches and decodes projected pages on the caller’s task.
  Delegated requests and IID prefixes are passive values, and the funded Arrow IPC frame writer is caller-owned.
  The executor opens fragment scans at the admitted basis and the node supplies dispatch.
  A passive scan cursor drains local partitions and dispatched fragments in scan order and accounts for their work.
  The scan contract owns candidate IID selections and passive search and ordered scan ports.
  Candidate and prepared-query values are passive, and ordered streams advance on their caller’s task.
  The ranked scan monitor tracks outstanding work and funded winners for caller-run partition tasks.
- `rtdb-query` implements the scan-source port over the funded page reader and buffer pool.
  `rtdb-fold::persisted` owns persisted reads and physical trie diagnostics.
  The node and other capture owners supply it when constructing a database snapshot for execution.
- `rtdb-query` assembles physical scans over index snapshots and drives prepared queries and cursors.
  The executor chooses page tasks and coordinates visibility, projections and extensions through the injected scan source.
  The executor supplies persisted scan sources to the partition cursor.

### Store contract values

`rtdb-store` owns the passive `ObjectStore` byte port, preconditions, read requests, provider observations and digests in the store band.
The byte port and keys use the foundation’s validated object names and typed storage failures.
The storage module of `rtdb-keys` composes that byte port with reservations, catalog custody, sealed unit writes and retirement in the keys band.
The values are passive and shared by object-store callers and implementations.

### Filesystem object storage

`rtdb-store-fs` is a backend leaf, wired by `rtdb-host`, for immutable files, segments and checkpoint publication.
File windows and checkpoint staging are passive handles, and the shared mapping table and local catalog locks are monitors.
The store runtime supplies I/O admission, recovery custody and the conditional ledger interface.

### Remote object storage

`rtdb-keys::storage::remote` is the passive keys-band adapter for provider byte reads, conditional publication and ledger exchange.
Azure, GCS and S3 supply the provider clients and version-specific settlement operations at the backend band.
The host selects each configured leaf and supplies the I/O region that admits and drains its operations.

### Reclamation

`rtdb-reclaim` owns authenticated ledger state, reachability, erasure images and grant decisions in the erasure band.
The storage runtime supplies revision compare-and-swap and the deletion capability used to settle a grant.

### Erasure page codec

`rtdb-erasure` owns the passive codec for payload-free slots, padded replacement blocks and metadata rebuilt from surviving rows.
The format and trie codecs sit in the foundation band and supply the Arrow and trie encodings the patch uses.

### Unit cryptography

`rtdb-keys` owns the passive cipher and unit codec, the leased keyring reader and the publication keyring being assigned.
The latter monitors assignment while the one publication acquires and renews its keyring.
`rtdb-types` supplies the passive patched object view and the page and chunk descriptors, and `rtdb-columnar` locates them in Arrow IPC.
`rtdb-keys::storage::unit_store` is the passive keys-band adapter for unit reads and writes through an object store.
Its plaintext cache retains opened bytes and their charges under the read owner.

### Cache adapters

`rtdb-keys::storage` owns the passive buffer pool and peer client and the disk cache monitor, which coalesces fetches of the same bytes.
The runtime cache adapter sits with unit I/O in the keys band while it forwards the composed store capabilities.

## God objects and the primitives that replace them

Measured at `813756eeed` by counting inherent methods, trait methods, struct fields and parameters outside test modules.
Each entry names the target shape; the cut follows the object's role, and the behaviour it sheds moves to the subsystem whose question it answers.

### Capability flags become types

`ObjectStore`, `ServingDriver` and `storage::Log` carry 22 `supports_*`, `requires_*`, `permits_*` and `needs_*` methods between them.
Each is a runtime question about a state the types could have ruled out.
A capability is a value the caller holds or does not hold: `Option<Arc<dyn Feed>>`, or a backend type that only implements the trait it can honour.
A caller that needs a capability takes it as a parameter, so a backend without it cannot be passed.

### `storage::ObjectStore` (83 methods) becomes five primitives

The trait mixes bytes with policy: publication addresses, catalog admission and leases, search staging, erasure custody, the reclamation ledger and memory reservation.
The target is `get(key, range)`, `put(key, bytes, Precondition)`, `delete(key, Precondition)`, `list(prefix, after)` and `head(key)`, with `Precondition = Absent | Version(v) | Any`.
Reservation is a `BufferPool` wrapper around `get`, sealing is a `keys` wrapper around `put` and `get`, and the policy methods move to fold, erasure, search and the catalog that ask them.
The S3, GCS, Azure and filesystem leaves implement only the five primitives, which is what keeps them leaves.
The read side has its first cut: the eight byte reads are now `read_object(key, ObjectRead)` and `observe_object(key, ObservedRead)`, described in [object-store-reads.md](object-store-reads.md).

### `node::ServingDriver` (65 methods) splits by role

One trait carries every verb of every frontend.
The target is one capability per role: `Reader` (query at a cut), `Writer` (submit and transact), `Feed` (changes and watch), `StoreSurface` (store reads, watches and holds), `Custody` (receipts and releases) and `Lifecycle` (erase, holds and the purge floor).
A frontend is handed the capabilities it serves, and a database that lacks one passes `None` rather than answering `false`.

### Logkeeper owns the database log

`rtdb-log::keeper` adapts keeper discovery and the per-pool client to the database log.

The writer appends and reads through the `rtdb-log` capability over Logkeeper.
`DbLog::drop_covered` takes the checkpoint that covers the segment it drops.

### `index::FoldMeta` (168 methods, 31 fields) becomes a product of sub-folds

FoldMeta is rightly one value, because a reader must see one generation of it, but it is one fold over several unrelated concerns.
It is now a struct of independent sub-values, each folding the effects it cares about:

- `Head`: the cut and the witnessed bound.
- `Lineage`: lineage, fork edge, depth, ancestors, caps, `succeeds_loss`, restores and kept names.
- `StoreFence`: the store history floor, the last store reading, the store-writer fences and the Store holds.
- `Custody`: groups, the newest revocation and the used placements.
- `Retention`: scoped holds, pins, fork pins and the history window.
- `Erasure`: the open erases' deadlines and the closed position.
- `Definitions`: each table's definition history and the basis of the newest catalog change.
- `Attachments`: the attached databases.
- `FormatFloor`: the writer format floor.
- `Source`: the external source's binding, cursor, replay floor and reinstated entities.

`FoldMeta::apply` dispatches each effect to the sub-fold it changes, told the head it applies at.
`Witnessed` is the one effect that changes two, `Head` and `Retention`, and both changes land in the one value `apply` returns.
The root encoding goes through `FoldMetaWire`, so the sub-folds change no persisted byte.
Each sub-fold is provable on its own, and the Verus `fold` area can split along the same lines (P7).

### `db::MultiDatabase` (238 methods in 21 files, 32 fields) dissolves

It holds a writer's seat and epoch, tokens, custody, catalogs, parking, the exact mirror, ledger reads and the upload gate at once.
Its field groups give the cut, and the cut is the `rtdb-db` dissolution of [crate-graph.md](crate-graph.md) §7:

- the writer, an Active Object owning the seat, the epoch, append and flush;
- the fold state, passive, the FoldMeta above;
  it is already one value, the replayed `Committed`, set and cleared whole; the erase-ledger reads outlive it and the unrooted mark lasts one root, so neither joins it;
- custody and erasure, a passive service over the fold, with collection and erase passes in `rtdb-erasure`;
- the park lifecycle, a sealed `Seated | Parking | Parked` replacing the `parking`, `seat` and `assigned` fields.

### Thin protocol services and transaction resolution

`flight-sql::Service` (141 methods) and `tx::OpenTransaction` (141) were measured at their protocol and resolution boundaries.
A protocol service decodes, calls the session and encodes.
The Flight listener dispatches SQL, native actions and Store actions independently after call admission.
The listener owns transport fences and holds the session and call leases through delivery.
`rtdb-native-api` supplies Arrow IPC framing, retained buffers and status encoding to the Flight protocols.
The session and writer own the work behind that boundary.
`rtdb-adapter-server` serves adapter v1 and owns the database routes for its exchanges.
`rtdb-adapter` owns the shared frames and exchange codecs.
The process registers the exchange with Flight through its call port.
`rtdb-native-api` owns the `rtdb.v1` and `rtdb.admin.v1` messages in the protocol band.
It identifies native actions and tickets, lowers transaction messages to writer inputs, and encodes replies, cuts and protocol error details.
The administration schema imports the native database schema for shared basis and error messages.
Administration dispatch calls the host’s deployment authority, lifecycle port and custody reclamation callback.
`rtdb-store-api` owns the `rtdb.store.v1` messages and the release handshake in the protocol band.
The Store API identifies and decodes each Store action, lowers append requests and writer fences, validates key ranges against the granted scope, and encodes append outcomes.
The executable append predicate keeps the source path mounted by the Verus proofs.

`OpenTransaction` in `rtdb-resolve` is the passive aggregate root for resolution of one transaction.
`TransactionWrites` owns its staged writes, and `TransactionReads` owns the base read and opens each query against the current overlay.
`TransactionSql` resolves SQL mutations and document patches.
`TransactionDocuments` admits direct document puts and inserts, and `TransactionGrants` reads and stages footprint grants.
`TransactionReceipts` is the passive part for recording and retiring outcomes and retry receipts.
The root supplies the decision time and clock evidence, dispatches source operations, and finishes the transaction.

### Missing value types

Functions with many parameters are missing a value type that the callers build once.
The first ones have landed: `CacheRead` for the disk cache's read, `Backfill` for the epoch-index backfill, `StoreResolve` for `tx::resolve_store`, `RankedQuery` for `PartitionRankSource::open`, `TrieInput` and `RunDocuments` for the logical search lane, and `FileSpec` and `TreeExtras` for the search file writers.
`NearestPartitionRank` is the passive value for ranking one nearest-query partition with its overlay shadows and ordinal.
`TreeFileSpec` is the passive value for locating a search tree root and checking its index identity, version and columns.
`OwnedRankQuery` is the passive value for ranking one owner’s selected text partitions at a requested valid time and result window.
`RunDescription` is the passive value describing a written logical run and the source it covers.
`RecordedSearch` is the passive value for opening a catalogued search artefact against its definition and identity.
`OwnedCorpusQuery` is the passive value for reading one owned search path’s corpus at a held valid time.
`L0Source` is the passive value for locating the catalogued level-zero blocks of a logical run.
`LivePostingInput` is the passive value for a live segment’s analyzed column and row range, with its prepared tokens when available.
`SearchBuild` is the passive value for building a trie’s search file from its data object and analyzed columns.
`LiveMatchQuery` is the passive value for matching one live column at its captured snapshot.
`NativeVectorPath` is the passive value naming the declared index that a native vector shortlist opens.
`PreparedPath` is the passive value pairing an owned relation and its spatial path with the region prepared for refinement.
`PageProjection` is the passive value for a spatial page’s selected columns and its optional probe with deferred fields.
`RangeSelection` is the passive value for the retained identities and document layout of a spatial range page.
`OpsDecisionInput` is the passive value for judging an ordinary transaction’s requirements, guards and arms at its assigned cut.
`AdapterResolve` is the passive value for resolving one adapter submission and its retained receipt at the reserved position.
`StoreApplyInput` is the passive value for choosing one Store append’s outcome from its clock verdict, deciding reads and selected arm.
`AppointmentResolve` is the passive value for judging a funded appointment command and its prior receipt at the assigned cut.
`WriterChangeResolve` is the passive value for deciding or replaying one Store writer change at its reserved position.
`FundedDecisionInput` is the passive value for staging a funded request with its frame, authority and record limit.
`TimedStorePair` is the passive value for previewing a companion append and its timed effect at adjacent positions.
`TimedStoreDecisionInput` is the passive value for staging a timed effect with its frame, cutoff and derive work capacity.
`FoldedDeltaAdmission` is the passive value for checking that an original presence delta belongs to the live fold’s exact base.
Functions elsewhere in the workspace with eight or more explicit parameters take their value types as each subsystem changes.

### SQL binding composes passive objects

`StatementBinder` dispatches statement forms and the binding entry point assembles the prepared result.
`QueryBinder` lowers relations using `QueryBindings`, which owns the CTE scope and temporal settings for one statement.
`ExpressionBinder` lowers expressions and binds nested queries through `BindQuery`, reusing the enclosing bind's state.

- `PlanIds` owns plan identifiers and parameter types, including IDs allocated by inline XTQL.
- `ColumnBindings` owns column visibility, correlation captures and inferred grouping demand.
- `LiteralAdmission` owns the statement's admitted literal cache.
- `PlanningReport` owns the accumulated errors and notices.

Window and wildcard binding use these owners to produce projections in binding order.
Mutable binder state is scoped to the preparation call.

### `rtdb-types`' domain records move with their owners

- The base and value modules share the `rtdb-types` foundation crate.
  Civil dates, instants, time-zone rules and their pinned data, Clojure string and symbol hashes, and decimal rounding to binary64 supply both the value vocabulary and compatibility code.
  Callers that only use kernel types disable the optional Arrow value representations.
- `rtdb-java-date` owns the legacy OpenJDK formatters, Clojure collection compatibility, and SQL temporal literal parsing.
  The `legacy-date` feature builds the locale tables for the legacy formatter and host-date consumers.
  Arrow calendar value admission lives with `Value`, and the SQL frontend adapts parsed date and timestamp literals into values.
- Ordered Store change-feed and fixed-range decisions live in `rtdb-fold`.
- `placed_attempt` and `assertion` live in the writer.
  Format owns the placed admission codec and the landing coordinates shared by storage and search.
- Trace sinks and events live in `rtdb-metrics`.
- The directory sync handle lives in `rtdb-store` and is shared by registers and filesystem storage.

## Fold crate cuts

`rtdb-fold::snapshot` owns the passive holds attached to a captured read and the monitor for snapshot-local memos.
Delivery can retain the holds independently of the captured rows.

`rtdb-fold::table_catalog` supplies the passive admission budget and owned reservations that bound unpublished writer bytes.

`rtdb-fold::live` owns the passive live index, staged writes, frozen blocks, row batches and revision proofs.
The caller-owned transient relation packs those batches while holding stable row addresses for its published prefixes.

`rtdb-fold::io` also writes derived files and submits their publication or retirement.
The passive derived-catalog port supplies the input objects and the files a rebuild replaces.

The catalog decision belongs to `rtdb-fold::table_catalog`.
Builders submit derived publications through the passive port in `rtdb-fold::artefact_contracts` to the writer that owns the catalog.
Maintenance plans artefact builds and retirements from the held trie inventory.

`rtdb-fold::artefact_contracts` owns the passive artefact definitions, jobs, input descriptions and staged-file measurements.
The build contract takes those values when it prepares an artefact against a captured catalog.
The composed partition supplies its read, database and staged write types through the artefact view port.
`rtdb-fold` defines the serving-search value and deltas shared by the live index and builders.

`rtdb-fold::meta` owns the passive applied cut and the fold-metadata product with its lineage, custody, retention, erasure, definitions, source and Store sub-folds.
The in-flight erasure check compares the passive captured erase basis with the current masks and folded erase history.
The fold addresses rows through the table registry's passive oid lookup.
A read keeps its typed mask memo with the fold-metadata version it read.

`rtdb-fold::store` owns the passive Store resolver, its cut-scoped view, and the index over retained writes.
The Store row port and table identities live with fold metadata so the prefetched read set can supply rows to the resolver.

`rtdb-fold::store_writer` is the passive sub-fold of Store writer claims, fences and handoffs.
Its history encodes as the position-keyed map in the fold-metadata wire image.
The writer admission predicate keeps its mounted source path until its Verus bindings move together.

`rtdb-fold::table_catalog` owns the passive table registry, definition history and statistics.
The paged catalog supplies inherited erase coordinates when the registry decides which sketches to drop.

`rtdb-erasure::footprint` owns the passive locators for erased versions in each file and for catalog sketch pages.
The paged catalog implements the sketch lookup declared by `rtdb-fold` and supplies the page still exposed at the erase's position.

`rtdb-fold::ledger` implements the passive erase-ledger storage adapter and its masking mark leases.
It supplies lineage masks through the fold's ledger read port.

`rtdb-fold::erase_mask` holds the passive erase and revocation masks, the per-table erase coordinates and the remasking port.
The read fold applies those masks, while the erasure band writes and reads the ledgers that supply them.
`rtdb-types::lineage` owns the passive ancestor coordinate and format decodes the custody group cell.

`rtdb-fold::io` implements the fold's copy-on-write page storage port over the store.
Its pooled and fresh page adapters are passive objects.
Artefact builders use the index to decode Arrow input and account for its pages.
`rtdb-keys::storage::artefact_io` owns the passive local staging and download adapters and their funded reads.

`rtdb-fold::inventory` owns the passive resident trie inventory, including recovery naming, search manifests and page overlays.
The derived-file I/O adapter projects the borrowed inventory through the publication port.

`rtdb-fold::pages` owns the passive paged catalog, including the root image and publication steps.

The root image accepts the fold metadata and its schema names through a port in `rtdb-fold`.
The fold metadata also supplies recorded custody revocation positions for catalog taints.
The catalog reads pages through the byte store and supplies opaque sketches to the storage adapter for sealing.
The paged catalog derives top-page names, and storage owns the conditional root registry and disposal records.
The composed head supplies the passive output-sketch reader, which uses the published trie descriptor and the catalog's transient read budget.

### Remaining fold composition

`rtdb-fold::live` owns the passive transaction buffer and its single-writer staging state.
The captured snapshot implements the transaction base port that supplies the initial cut, lineage, table presence and overlay composition.

`rtdb-fold::snapshot` owns captured read views over the passive trie inventory and live row segments.
The snapshot cap and read admission share the fold's history-window refusal.

`rtdb-fold::persisted` owns the passive file adapter and read sets that service point, range and retained batch-time lookups.
The head supplies the capture and makes the requested tables resident through the read basis port.
The writer supplies the retained batch lookup when opening a fork at a time.

`rtdb-fold` owns the installed `HeadState` and the read that composes it with the requested cut.
The composed partition supplies its snapshots to artefact builders.

## Sequencing

- Wave 1, under way: the equivalence moves of [crate-graph.md](crate-graph.md) §6 fixes 1 and 3–7 and 9, plus the upward-edge ratchet.
- Wave 2, after the joint M4 pass is green: the Multi split into cell, edge and process (landed as `rtdb-cell`, `rtdb-edge` and `rtdb-multi`), Kafka Connect out of the log backend (landed as `rtdb-kafka-connect`), `rtdb-db` dissolved into writer, erasure and log, and the §13 crate names.
- Wave 3, after M4: fixes 10–12, which are design changes — the store and format cut, where admission compiles SQL, and whether store may know page formats, decided in [crate-graph-fixes-10-12.md](crate-graph-fixes-10-12.md) — then the session out of `node` and the side indexes as plug-ins.
- Interface refinements: the FoldMeta sub-folds and the ten-parameter value types are equivalence changes and run with wave 1; the `ObjectStore` primitives, the `ServingDriver` roles and the capability types run with wave 2; the single log follows Logkeeper API-v1; `MultiDatabase` dissolves with `rtdb-db`.

### Wave 4 · session extraction

`rtdb-session` owns the passive SQL session and its per-command settings, submission permits and commit results.
The session crate owns the passive registry for leased sessions and handles, and takes its time source from its caller.
The client session owns its selected catalog, placement and connection membership.
The session crate owns the listener-lifetime keys for credential binding, tickets and the Store drain proof.
Flight decodes credential headers and delegates credential verification to the authenticator.
Its read-drain monitor holds the count of outstanding replies and wakes close once the last reply releases its lease.
The serving host supplies attachment lookup and connection construction through the session backend.
The session reads its clock, captures its basis and submits through `SessionService`.
The node supplies typed query captures and open transactions through the passive `SessionCapture` and `TransactionWrite` ports.

### Wave 5 · side-index plug-ins

Search, vector, spatial and ordered indexes supply their read or build ports through node wiring.
The erasure audit receives the persisted search-file inspector independently of which indexes the node builds or accelerates.
`rtdb-fold::io` declares the passive `SearchAudit` port for this inspection.
`SearchRunAudit` reads the persisted search format on the audit caller's task and owns no state.
