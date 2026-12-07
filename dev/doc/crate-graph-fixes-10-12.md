# Crate-graph fixes 10 to 12

These are the design decisions for the three rows of [crate-graph.md](crate-graph.md) §4 that were classed *Design*.
Each section gives the decision, the module placement as `from → to` lists, the role of every object it moves or reshapes, the edges it removes, the ordered commit slices that implement it, and the risks.
The vocabulary for roles is the `xtdb-object-boundaries` skill's: an Active Object owns a choice among ready events, a passive object completes on its caller's coroutine, and a Monitor Object is passive state that callers wait on.
Measured at `9cc0b6c4e4`; nothing was built, and the depth figures are read off the §5 simulation, so each slice reruns `tools/crate-graph/whatif.py` before it lands.

The three decisions compose with two pieces of work already planned:
- the cut of `ObjectStore` to five primitives, `get`, `put(Precondition)`, `delete`, `list` and `head` ([crate-graph-target.md](crate-graph-target.md), "becomes five primitives");
- the SEAL-ALL type shape of [custody-seal-audit.md](custody-seal-audit.md), in which the leaves and `keys` alone hold a writing `RawStore`, and every crate above `keys` writes through `UnitStore` as a `SealedUnit` or a `Passthrough`.

## Fix 10: what the store may know of keys

### Decision

The store knows bytes, names and places, and nothing of what the bytes mean.
It holds exactly two pieces of key knowledge, both of them §13's:
- **The key home as a place.**
  `KeyHome` is a store type for the two unversioned key-home buckets, distinct from the data store's `RawStore`.
  It refuses a bucket that has ever had a versioning configuration and a configuration that names the data bucket, as `PageKeysFromGgmSeed` in `allium/rtdb-multi.allium` requires.
  It offers the five primitives as its own methods and does not implement `RawStore`, so no read tier, disk cache, peer cache, pack or export path can be handed one.
  The store does not know that what it holds there are lineage keys and keyrings.
- **The KMS port.**
  `Kms` wraps and unwraps opaque bytes under a named KMS key, and the KMS leaves implement it.
  The store does not know that what it wraps is a lineage key.

Everything else about keys belongs to `keys` (`rtdb-crypt`), the only crate above the leaves that holds a writing `RawStore` and the only crate that holds a `KeyHome`.
Because no generic cache or read tier can wrap a `KeyHome`, every lease bounded by `L_KEY` over it — the `K_S` cache, the keyring lease `PublicationKeys::assign` takes, and the `B` mark lease — lives in one explicit typed lease cache in `rtdb-crypt`, with its bound a named parameter and no second cache anywhere.
The store never names a cipher, a nonce, a `Seal`, a `SealedUnit`, a keyring, a generation, `L_KEY`, a page layout, a sealed or plaintext key family, a plaintext cache or delivery window, or whether an object is sealed: `StoredObject` loses its `sealed` field and `sealed_under`, and `get_expecting_sealed` becomes `UnitStore::open` in `keys`.
The read tiers and the disk cache keep objects as stored, so the store caches ciphertext without knowing it is ciphertext.
The store knows nothing of erasure either: grants, condemned keys, ledgers and the `reclaim` names go to the erasure band, and a provider's version delete is `delete(key, Precondition::Version(v))`, which erasure calls under its own grant.

`format` is cut along the same line.
The store takes the bucket layout, `keys` takes the unit of encryption, and every other module of `format` is the fold's.

### Placement

Into the store (`rtdb-storage`):
- `format::keys::{StorageRoot, storage_root, require_readable_version, CURRENT_STORAGE_VERSION}` → `storage::layout`
- the shared `keyhome::Kms` port, implemented by the KMS leaves
- the shared `keyhome::KeyHome`, a typed handle the process opens separately from the data store

Into keys (`rtdb-crypt`):
- `store::keys` (`DatabaseKeys`) → `crypt::database_keys`
- `store::token_keys` (`StoredTokenKeys`) and its helper `read_versioned_bytes` → `crypt::token_keys`
- `storage::sealing::{cipher, unit, unit_store, keyrings, publication, plaintext_cache, delivery, object}` and `EncryptingStore` → `crypt::sealing`
- `format::page_layout` (`PageLayout`, `Chunk`, `ChunkOf`, `ObjectForm`, `FIXED_PAGE_BYTES`) → `crypt::page_layout`; its error code `rtdb.format/page-layout` is a persisted name and keeps its spelling
- `format::envelope::seal_header` → `crypt::seal_header`
- `storage::object_store::StoredUnit` and `format::publication::sealed_under` → `crypt::sealing::unit_store`, as `put_unit`'s result

Into erasure (`rtdb-reclaim`):
- the leaves' use of `reclaim::{Settled, deletion::GrantedDeletion}` → `reclaim::deletion`, over `delete(key, Precondition::Version(v))`

Into the process band:
- the leaves' reading of `format::generated::xtdb::{aws, azure, gcp}` → process wiring builds each leaf's own options value from the config message, so a leaf names no `format` type

Deleted:
- `store::objects` (all but `read_versioned_bytes`, which went into `store::token_keys`) and `store::gc`, which nothing outside `rtdb-store` names (landed)
- `rtdb-store` itself, once its re-exports of `rtdb-storage` are named directly by `db` and `node`

Injected rather than moved:
- `storage::local_catalog::terminal_name` reads `format::keys::is_compacted_primary_file`; the writer passes that test to `LocalStore` when it opens one, so the local catalog stops knowing which fold files are terminal.

The authenticated ledger, root admissions and grant-driven allocation and retirement live in `rtdb-reclaim`.
The store supplies the byte CAS, provider deletion and I/O lifetime ports.
S3, Azure and GCS receive a provider-scoped key from the store after the ledger has verified the grant.

### Roles

The opener holds the passive `KeyRetirement` capability for one key service and fixes the type of grant it accepts.
The reclaim kernel's `CondemnedKey` implements the lower `RetirementGrant` port and still requires the exact grant from committed ledger state.

- `DatabaseKeys` is a passive value: a key service handle and two ids, with no state that outlives a call.
- `StoredTokenKeys` is passive. Its `hint` is a monotone cache of the newest generation it has read; nobody waits on it, so it is not a monitor.
- `EncryptingStore` is today a passive `ObjectStore` wrapper. It moves whole, then dissolves into `ClassicObjectKeys` as the `Seal::Classic` source of a `Sealer` and into the `UnitStore` implementation (SEAL-ALL commit 5), both passive.
- `UnitStore`, `Sealer`, `UnitKeyrings`, `PublicationKeys` and the plaintext cache are passive: each completes on its caller's coroutine, and each cache entry expires with the `L_KEY` lease of the keyring that opened it.
- `PlaintextView` and `PlaintextDelivery` are passive values scoped to one read.
- `KeyHome` is a passive handle to a place, and `Kms` is a port; both are implemented by leaves.
- `LocalErasureCustody` and `KafkaPrefixRetirement` are passive services of the erasure band.

No object in this fix owns a `select`, so none of the moves changes who decides what happens next.

### Edges removed and depth

- `store → crypt`, `store → format`, `store → storage`: gone with `rtdb-store`.
- `storage → crypt`: gone once sealing has moved and fix 3 has taken `storage::reclaim::deletion`.
- `storage → format`: every reference outside the page modules goes (`keys`, `envelope`, `log::proto`, `entity_history`, `term_directory`, `sealed_under`); the page modules are fix 12's.
- `s3`, `gcs`, `azure → format`: gone, and the leaves depend on `rtdb-storage` and base only.
- `crypt → storage` is new and points down (keys → store), which §13 allows.

`rtdb-store` (depth 5 through `storage`) leaves the graph.
`rtdb-crypt` goes from depth 1 after fix 3 to one more than `rtdb-storage`, which is where §13 puts keys.
With fix 12, `rtdb-storage` falls from depth 4 to the depth of its deepest base dependency.

### Commit slices

Each slice carries its own tests and reruns `persisted.py --check`, `stalerefs.py --check` and `ideal.py --check`, lowering the stale-reference baseline if the count falls.
Slices 1 to 3 are equivalence moves; slice 4 onwards follows the five-primitive cut.

1. `tidy(store)`: delete `store::gc` and every item of `store::objects` except `read_versioned_bytes`; name `rtdb_unit_store::{ObjectStore, ObjectKey, MemoryStore, LocalStore, StoredObject, ObjectVersionHold}` directly in `db` and `node`.
2. Landed (2026-12-04): `rtdb-crypt` owns `DatabaseKeys` and `StoredTokenKeys` with `read_versioned_bytes`.
   `rtdb-store` is retired.
   The ledger checks the committed grant and confirms the returned generation around a caller-supplied key destruction function, which removes the remaining production `storage → crypt` edge.
3. `refactor(crypt,storage)`: move `format::page_layout` and `format::envelope::seal_header` into `rtdb-crypt`, then `storage::sealing` whole into `crypt::sealing`.
   Deferred (2026-12-04): `ObjectStore` still takes `ObjectForm` and exposes unit operations, and storage still depends on format.
   After slice 2, making either storage or format depend on crypt closes a production crate cycle.
   The five-primitive store cut and the separation of sealing from the remaining format-specific calls are still required.
   Before the module moves, cut the remaining references from `storage`.
   - `IoRegion::inherit_reading` stops wrapping `PlaintextView::inherit`, and the call sites compose the two;
   - `open_reclamation_ledger` and its `Cipher` parameter leave the `ObjectStore` trait with fix 3;
   - `CachedStore` and `RemoteStore` drop `get_expecting_sealed`, whose callers already go through `UnitStore`.
4. Dropped (2026-12-04): placed databases use lineage custody and Logkeeper after the classic runtime deletion in `51d06f2e54` and `aaa96b6b2f`.
   The classic enrollment and retirement implementations have been removed.
   The `ObjectStore` signature still names `LocalErasureCustody`.
5. Landed (2026-12-04): `storage::layout` owns the bucket layout, and local catalog and batch callers supply the terminal-name check.
   The process already constructs provider options directly.
   Classic config deletion left the provider protobuf conversions with test-only callers, so the conversions are retired.
6. Revised (2026-12-04): the process opens the shared `keyhome::KeyHome` and supplies `keyhome::Kms` to the lineage and segment key services.
   Key buckets implement the key-home-specific port and the S3 wiring verifies that each bucket has never been versioned.
   Keep those shared types as the key-home boundary.
   Moving the RTDB lease owners into `rtdb-crypt` and checking that boundary still wait for the SEAL-ALL split of `RawStore` from `UnitStore`.

### Risks

- **Cycle while moving.** `crypt → storage` and `storage → crypt` coexist until fix 3 and slice 3 land; slice 2 must not go first, and `ideal.py --check` catches it if it does.
- **Persisted names.** The sealing modules carry unit-envelope versions, error codes and key prefixes; a move keeps them byte for byte, and `persisted.py --check` fails on any rename.
- **Sealing coverage during the move.** Moving `EncryptingStore` must not change which keys it seals; the e2e no-unsealed-object scenario and SEAL-ALL commit 7 are the guard, and slice 3 runs the sealing unit tests where they now live.
- **`KeyHome` as a separate type** refuses a key home reached through the data store's handle.
  Slice 6 starts by listing every place that opens the key home today (`crypt::custody`, the domain storage `rtdb-multi` opens, `never_versioned` in `rtdb-s3`); where one shares the data store's handle, refusing it is a behaviour change and lands as `fix:` with its own test.
- **Work in flight.** w5-iface is rewriting `ObjectStore` while slices 3 to 6 move its sealing wrappers; slices 1 and 2 can land now, and slice 3 onwards rebases on the five-primitive cut rather than racing it.

## Fix 11: where admission compiles SQL

### Decision

Resolution leaves the writer's crate, and the writer calls it through a port it declares.
`rtdb-tx` declares `Resolve`, a trait whose `resolve` method takes a logged source transaction, the snapshot it resolves against (durable ⊕ staged, read-your-writes), its reserved position and the predecessor head its transaction key is assigned after, and returns the resolved transaction or a refusal; the ports it may read are the implementation's own.
A new crate, `rtdb-resolve`, implements it: it parses, plans and runs the statements, and it is the only crate of the writer band that names `rtdb-sql` or `rtdb-query`.
`rtdb-node` builds the implementation and hands it to the writer as `Arc<dyn Resolve>`, the shape `Collection` already has: a port the writer's `DomainStorage` holds and the erasure band implements.

SQL is compiled where it is resolved, in sequence, on the leader.
A statement's plan depends on the catalog at its position in the stream, which includes tables earlier transactions of the same batch create, and its changes depend on the state at that position; only the resolver holds both.
The session keeps the static pre-check it runs at submit (`prepare_submission`: syntax, allocation bound, statement kind), now named from `rtdb-resolve`, and it decides nothing the resolver later relies on.

§13 names `admit` twice, and the two meanings stay apart:
- the fold's `admit` is IDEAL §9's pure budget function, which already lives in the fold as `rtdb_fold_persisted::table_catalog::Admission`;
- the writer's `admit` is the act of resolving a transaction in sequence, which `rtdb-tx`'s pipeline performs by calling `Resolve`.

`rtdb-resolve` sits in the writer band, ranked above `rtdb-tx`, because it reads the transaction vocabulary `rtdb-tx` owns (`TxOp`, `SourceTransaction`, `TransactionResult`, `DecisionClock`).
It joins `PURE` in `tools/crate-graph/purity.py`: no runtime, file system or clock of its own, and every effect it has enters through a port the writer passes.

The spatial edge goes without a move of its own:
- `spatial::path_geometry_encoding` reads a declared encoding out of a catalog cell; the parse becomes `SpatialGeometryEncoding::parse_declared(Option<&str>)` beside the enum in `rtdb-types`, and the resolver reads the cell;
- `spatial::require_path_ready` becomes a method of a path-extension trait that `rtdb-query` declares and `rtdb-spatial` implements, registered by `rtdb-node` beside the scan accelerators, so resolution names no side index.

### Determinism of replay

Replay never resolves.
The replica log carries `ResolvedTx`, the resolved changes, and a follower or a recovering node applies them through `decode_replica`; that is what makes replay deterministic, and it does not depend on where resolution runs.
Resolution runs again on the same input only where no earlier result was ever durable: a new leader resolving a source record its predecessor resolved but did not append, or an archived replay.
Even so, `Resolve`'s signature fixes everything a decision reads, so the obligation "the same logged input and the same snapshot give the same decision" is stated at one boundary:
- the snapshot is passed in, at the predecessor's head, with the staged transactions;
- time is the transaction key's system time and what the decision clock observes, and every observation is recorded in the resolved transaction;
- authorization, the world-constraint archive and the path extensions are ports, and none reads the node's clock;
- `MutationPlans`, the resolver's plan memo, is reused only when the prepare options match and the transaction's own catalog answers the planning's lookups the same, so a hit and a miss decide alike.

### Placement

Out of `rtdb-tx` into `rtdb-resolve`:
- `resolver` (less `TxResolver`), with `OpenTransaction`, `TransactionBuffer`, `ResolveContext`, `Footprint`, `Attempt`, `ErasureAdmission`, `MutationPlans` and every `resolver::*` submodule except `footprint_grant` and `footprint_grant_state`
- `submission` (`prepare_submission`, `PreparedDml`, `ScheduledOperation`)
  The session cut later moves `PreparedDml` to `rtdb-sql` and the generic `ScheduledOperation` to `rtdb-tx`.
- the two `hosted_control` modules that read through `rtdb-query`, `replay_rank` and `retired_family`; the rest of `hosted_control` is the control vocabulary and stays

Staying in `rtdb-tx`, the writer's own:
- `TxResolver` (the staged queue and the RESOLVED head), `transact` (the pipeline, `db_writer`, `receipts`), `decision_clock`, `system_time`, `values`, `source`, `replica`, `adapter`, `ipc`, `inspection`, `idempotency_window`, `bounded_retry`, `replay_submission`, `guard_attribution`, and the `Resolve` port (new)

Out of `rtdb-query` into the fold (`rtdb-fold`):
- `query::read_set` (`ReadKey`, `ReadSet`, `CountRange`, `prefetch`), so the pipeline's prefetch and `rtdb-db`'s and `rtdb-replication`'s reads of it stop naming `rtdb-query`
- `read_set` reads persisted tries through `query::scan`'s reader (`trie_events_in`, `trie_events_admitted`, `KeyedTrie`, `trie_predecessor`, over `route_pages`, `read_metadata` and `DataFileReader`) and `query::entity_history`, so it moves only after that reader is the fold's own, the `PageReader` of fix 12

Out of `rtdb-tx` into the erasure band (`rtdb-reclaim`), behind a port `rtdb-tx` declares:
- `resolver::{footprint_grant, footprint_grant_state}`, the footprint grant a resolved transaction needs before it stages, as §7 maps them

Out of `rtdb-spatial`:
- the parse in `path_geometry_encoding` → `SpatialGeometryEncoding::parse_declared` in `rtdb-value` (landed; later replaced by `rtdb_value::spatial_geometry::SpatialValue`)
- `require_path_ready` → the path-extension trait in `rtdb-query` (`PathExtension`), implemented in `rtdb-spatial` (`SpatialPathExtension`) and held by `ResolveContext::path_extension`; a context without one finds no spatial path ready (landed)

w5-iface's split of `OpenTransaction` lands inside this placement: the passive buffer (`TransactionBuffer`), the resolution context (`ResolveContext`) and `Footprint`, `Attempt` and `ErasureAdmission` all move to `rtdb-resolve` together.
`ErasureAdmission` stays with resolution rather than going to the erasure band, because the resolver writes it while it resolves and the erasure band sits above the writer; what the erasure band owns is the footprint grant decided after resolution.

### Roles

- `transact::pipeline` is the writer's Active Object, and keeps its `select` over submissions and read-back; nothing in this fix moves it.
- `TxResolver` is passive state owned by the pipeline: the queue is read only by the transaction resolving behind it, on the pipeline's coroutine.
- The `Resolve` implementation is passive and stateless but for `MutationPlans`, a memo behind a lock that nobody waits on.
- `OpenTransaction`, `TransactionBuffer`, `Footprint` and `ErasureAdmission` are transients owned by one call to `resolve`, never read mid-flight, and handed over complete as the `ResolvedTx`.
- `Attempt` is passive state with one writer, the resolver: it sets the placed attempt and the clock slot when it opens the transaction, and sets the clock slot again before `finish_source` once the transaction commits.
- `ResolveContext` is a passive value built once per database.
- The footprint grant and the spatial path extension are passive services behind ports.

### Edges removed and depth

- `tx → sql` (41 production references), `tx → query` (132) and `tx → spatial` (2) go.
- `db → query` and `replication → query` lose their `prefetch` and `ReadSet` references; their remaining fold reads (`entities_ever`, `erased_pages_of`, `predicate_iids_of`, `visit_full_trie_events`) are the same kind of move and follow it.
- New: `resolve → tx`, `resolve → sql`, `resolve → query` and `node → resolve`, all pointing down or within the writer band.

§5 puts `rtdb-tx` at depth 9, and at 7 once `tx → spatial` goes.
Without `query` and `sql`, its depth is set by `rtdb-fold` and `rtdb-expr`, and its closure loses the SQL front end and the query engine, most of the 331k lines it pulls today.
`rtdb-resolve` takes the depth `rtdb-tx` has today, and nothing below the serve band depends on it except through the port.

### Commit slices

Slices 1 to 4 are equivalence moves; slice 5 is a crate move under an unchanged port; slice 6 moves code into the erasure band.
Each slice updates the Verus `area.json` bindings that name the files it moves (`sql_resolution_candidate`, `owned_flight_decision`, `prepared_landing_basis`, `temporal_admission`, `reclaim_kernel`), which `dev/lint-vocabulary.sh` checks.

1. `refactor(types,spatial,tx)`: `SpatialGeometryEncoding::parse_declared` in `rtdb-types`; the resolver reads the cell and parses with it.
2. `refactor(query,spatial,node,tx)`: the path-extension trait in `rtdb-query`, implemented by `rtdb-spatial`, registered by `rtdb-node` into `ResolveContext`; delete `tx → spatial`.
3. Landed (2026-12-04): the fold owns `PageReader`, the persisted-trie reads and the read set.
   The move uses the existing funded buffer pool and keeps the query clock and point tracing in the executor.
   The five-primitive store cut can replace the reader’s storage adapter independently.
   Both the writer and the database call the fold directly, and the deleted replication crate needs no re-point.
4. `refactor(tx)`: declare `Resolve` in `rtdb-tx`, and route `TxResolver` and the pipeline through an implementation of it that wraps today's resolver, still inside the crate.
   Landed: `tx::resolve` declares `Resolve`, `ResolveRequest`, `PredecessorHead`, `ResolveInput` and `ResolveOutcome`, and `SqlResolve` in `resolver` implements it.
   The request is the snapshot, the reserved position `at`, the predecessor head (its key, its receipt clock, whether transactions are staged, the system-time lead) and one input: a source transaction, a source abort, a database operation, an external writer's transaction, or an interactive commit's funded refusal.
   The key is not an input: the resolver assigns its system time from the predecessor head and the request.
   A second method, `head_receipt_time`, reads the receipt clock the head installed, which `TxResolver` seeds when a term claims the role.
   `TxResolver`'s methods still take `&ResolveContext` and build `SqlResolve` from it and their plan memo for each call, so the replication driver's calls are unchanged.
5. `refactor(resolve,tx,node)`: create `rtdb-resolve` with the modules placed above, have `rtdb-node` inject it, delete `tx → sql` and `tx → query`, add the crate to `ideal.py` (writer band, above `rtdb-tx`) and to `purity.py`'s `PURE`.
   What slice 4 left for it:
   - the port's vocabulary stays in `rtdb-tx` but is defined in `resolver.rs`: `ResolvedTx` (with a private constructor), `SourceFailure`, `WriterPublication`, `TransactionWriter` and `WriterResult` move to tx-owned modules, with what `rtdb-resolve` must call made public;
   - `TransactionWriter::write` takes `&mut OpenTransaction`, which moves, so the external input needs a write surface `rtdb-tx` declares and `OpenTransaction` implements;
   - `TxResolver`'s methods take the node-built `Arc<dyn Resolve>` in place of `&ResolveContext`, which changes the replication driver's calls, and the local-interactive preflight reads a budget other than `context.memory`;
   - the plan memo moves from `TxResolver` into the implementation, so it lives for the database rather than the leader term;
   - the resolver reaches `rtdb-tx` internals that become public surface: `system_time::{assign, TimeReq, time_refusal}`, `source::{Operation, SourceGuard}` and `SourceTransaction`'s crate-private fields;
   - `verification/run.py` mutates the `self.smooth(log_time)` line of `Resolving::db_op` by path, so it follows the file.
   Slice 5 moves the resolver, submission pre-check, funded predecessor reads and SQL writer batches into `rtdb-resolve`.
   The classic replication driver was removed, so node constructs the database-scoped `SqlResolve` for its live SQL batches and the source-resolution fixtures inject the same implementation through `Arc<dyn Resolve>`.
   The footprint grant decisions and options stay in `rtdb-tx`, while the grant driver that operates on the open transaction follows the resolver.
   Writer prefetch still reaches `rtdb-query` until the read-set move in slice 3.
6. `refactor(reclaim,tx)`: move the footprint grant into `rtdb-reclaim` behind the port `rtdb-tx` declares.

### Risks

- **Churn.** `tx/src/resolver.rs` is 18k lines that w5-iface is splitting now; slice 5 moves files only after w5-iface's split has landed, and moves them whole.
- **A clock reading not recorded.** Moving `DecisionClock` behind the port must not hide a reading the resolved transaction does not carry; slice 4's tests resolve a timed transaction twice from the same input and compare the resolved bytes.
- **The plan memo.** A kept plan reused across a catalog change would make a hit and a miss differ; slice 5 keeps the memo's catalog-lookup check and its test.
- **Persisted names.** The resolver's error codes (`rtdb.tx/…`, `rtdb.owned/…`) are persisted names and keep their spelling in the new crate.
- **Verification paths.** About a hundred references in `verification/` name `tx/src/resolver`; each slice updates them in the same commit, or the lint fails.

## Fix 12: what the store knows of pages

### Decision

The store knows no page format, and §13's store is a leaf of the kernel: `rtdb-storage` depends on base crates only.
Every module of `storage` that reads a fold format moves to the fold.
The store keeps the byte-level machinery for objects, ranges, versions and memory.
No `store → fold` codec edge is accepted, and the target graph drops `store → log`, which nothing in the store needs.

What decides it is what each module asks of a format:
- the disk cache, read tiers and peer cache keep ciphertext objects as stored, in blocks and extents, and the one format question they ask, whether a fetched frame matches its digest, is a hash any layer can own;
- `cow_pages` and `input` interpret bytes as the fold's trees and Arrow files, which is the fold's question;
- `pack` is the local catalog's segment container, written and read only by `segments`, `publication_batch` and the local store, so it stays in the store;
- the page reads left on `ObjectStore` (`SealedPages`, the `ObjectForm` parameters) are fold reads that the five-primitive cut takes off the trait; the scan and point projections and checkpoint column nullness are deleted, since no store produced them, and `search_staging_owner` has left the trait for the `SearchStaging` capability.

### Placement

Into the fold:
- `storage::cow_pages` (`ObjectPageStore`, `FreshPages`) → `rtdb-index-io`; the search crate depends directly on the adapters (landed)
- The `AllocatedPages` test fixture lives in `rust/crates/reclaim/src/ledger/allocated_pages.rs` and exercises allocation through `AllocationWriter` and `rtdb_fold_persisted::cow_tree::AllocatedPageStore`.
- `storage::input` (the artefact lanes' object input reads over Arrow IPC) → `rtdb-index-io`, beside the copy-on-write page adapters (landed)
- the page projections of `ObjectStore` → a passive `PageReader` in `rtdb-fold` over `get(key, range)` and `UnitStore::open`, as the read half of the five-primitive cut

Into base:
- `format::page_directory::frame_digest` → `rtdb-types`, called by `page_directory` and by the disk cache's frame check
- `storage::object_store::ReadReservation` → base beside `IoRegion` (fix 4), so the log's ranges name no store type

Staying in the store:
- `object_store` (the five primitives), `cache` (`BufferPool`), `disk_cache`, `read_tiers`, `pack`, `peer_cache`, `remote`, `remote_catalog`, `remote_version_step`, `segments`, `durability`, `read_lease`, `write_vectored`, `local_catalog`, `publication_batch`, `io_lane`, `error`, `cache_metrics`
- `cache` takes a store-owned object version in place of `format::log::proto::PublishedObjectVersion`, and the fold caller converts

### Roles

- `ObjectPageStore` is passive: it writes one build's directory pages on its caller's coroutine and keeps their allocation receipts until publication.
- `PageReader` and the input reads are passive.
- The disk cache stays a Monitor Object: a reader waits on another reader's fetch of the same object through its `Claims` signal, and it stays in the store.
### Edges removed and depth

The normal `storage → format` edge is gone.
Durable object addresses and staging identities are passive values in `rtdb-types`, and Arrow page layout is a passive parser in `rtdb-columnar`.
The fold adapts allocated pages and publication overlays, and publication writers encode the store's sealed-page receipt at their own wire boundary.

- `storage → format` (45 production references at the §3 count) goes entirely: fix 10 takes the key, envelope and sealing references, and this fix takes `cow_tree`, `page_directory`, `page_layout`, `search_manifest`, `ipc` and `log::proto`.
- `storage → reclaim` loses `cow_pages`' references, and `storage → crypt` its last, the log's sealing.
- The Kafka client stack serves Kafka Connect after the classic Kafka log backend was retired.
- No new edge points up: the fold already depends on the store, and `rtdb-log` gains no dependency outside the log band and base.

`rtdb-storage` falls from depth 4 to one more than its deepest base dependency, and its closure loses `format`, `trie`, `crypt` and `reclaim`.
`rtdb-kafka` declares the passive `EnvironmentPatterns` port for whole-name allowlist matching.
`rtdb-kafka-connect` supplies the Java Pattern implementation to both its source consumer and dead-letter producer, so the client stack keeps its provider semantics without a dependency on the expression engine.

### Commit slices

The remaining slices concern the store and the fold.
Each slice reruns `ideal.py --check` and deletes the allowlist lines it clears.

1. `refactor(types,format,storage)`: move `frame_digest` to `rtdb-types`, and give `cache` its own object version value.
2. `refactor(index,storage,query,search)`: move `cow_pages` to `rtdb-fold`.
3. `refactor(index,storage,maintenance,search,vector,spatial)`: move `input` to `rtdb-fold`.
4. Dropped: `pack` has no reader outside the store, and moving it to `rtdb-format` would add `store → fold` references rather than remove them.
The page projections leave `ObjectStore` with the five-primitive cut, not as a slice of this fix.

### Risks

- **Persisted names.** The pack index keeps its existing encoding, and `persisted.py --check` guards its names.
