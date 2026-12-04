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
The store never names a cipher, a nonce, a `Seal`, a `SealedUnit`, a keyring, a generation, `L_KEY`, a page layout, a sealed or plaintext key family, a plaintext cache or delivery window, or whether an object is sealed: `StoredObject` loses its `sealed` field and `sealed_under`, and `get_expecting_sealed` becomes `UnitStore::open` in `keys`.
The read tiers and the disk cache keep objects as stored, so the store caches ciphertext without knowing it is ciphertext.
The store knows nothing of erasure either: grants, condemned keys, ledgers and the `reclaim` names go to the erasure band, and a provider's version delete is `delete(key, Precondition::Version(v))`, which erasure calls under its own grant.

`format` is cut along the same line.
The store takes the bucket layout, `keys` takes the unit of encryption, and every other module of `format` is the fold's.

### Placement

Into the store (`rtdb-storage`):
- `format::keys::{StorageRoot, storage_root, require_readable_version, CURRENT_STORAGE_VERSION}` → `storage::layout`
- the `Kms` port, out of `crypt::service`'s calls to the KMS → `storage::kms`
- `KeyHome` (new) → `storage::key_home`

Into keys (`rtdb-crypt`):
- `store::keys` (`DatabaseKeys`) → `crypt::database_keys`
- `store::token_keys` (`StoredTokenKeys`) and the helper `store::objects::read_versioned_bytes` → `crypt::token_keys`
- `storage::sealing::{cipher, unit, unit_store, keyrings, publication, plaintext_cache, delivery, object}` and `EncryptingStore` → `crypt::sealing`
- `storage::sealing::classic::{ClassicKeyVault, ClassicObjectKeys, KafkaFrameKeys}` → `crypt::sealing::classic`
- `format::page_layout` (`PageLayout`, `Chunk`, `ChunkOf`, `ObjectForm`, `FIXED_PAGE_BYTES`) → `crypt::page_layout`; its error code `rtdb.format/page-layout` is a persisted name and keeps its spelling
- `format::envelope::seal_header` → `crypt::seal_header`
- `storage::object_store::StoredUnit` and `format::publication::sealed_under` → `crypt::sealing::unit_store`, as `put_unit`'s result

Into erasure (`rtdb-reclaim`):
- `storage::sealing::classic::{local_erasure, kafka_retirement, kafka_references}` (`LocalErasureCustody`, `LocalErasureEnrollment`, `KafkaPrefixRetirement`) → `reclaim::classic`
- the leaves' use of `reclaim::{Settled, deletion::GrantedDeletion}` → `reclaim::deletion`, over `delete(key, Precondition::Version(v))`

Into the process band (`rtdb-config`):
- the leaves' reading of `format::generated::xtdb::{aws, azure, gcp}` → `rtdb-config` builds each leaf's own options value from the config message, so a leaf names no `format` type

Deleted:
- `store::objects` (all but `read_versioned_bytes`) and `store::gc`, which nothing outside `rtdb-store` names
- `rtdb-store` itself, once its re-exports of `rtdb-storage` are named directly by `db` and `node`

Injected rather than moved:
- `storage::local_catalog::terminal_name` reads `format::keys::is_compacted_primary_file`; the writer passes that test to `LocalStore` when it opens one, so the local catalog stops knowing which fold files are terminal.

### Roles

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

Each slice carries its own tests and reruns `persisted.py --check`, `stalerefs.py --check` and `ideal.py --check`, deleting the allowlist lines it clears.
Slices 1 to 3 are equivalence moves; slice 4 onwards follows the five-primitive cut.

1. `tidy(store)`: delete `store::gc` and every item of `store::objects` except `read_versioned_bytes`; name `rtdb_storage::{ObjectStore, ObjectKey, MemoryStore, LocalStore, StoredObject, ObjectVersionHold}` directly in `db` and `node`.
2. `refactor(crypt,store)`: move `DatabaseKeys` and `StoredTokenKeys` with `read_versioned_bytes` into `rtdb-crypt`, and delete `rtdb-store`.
   It needs `storage → crypt` gone first, or `crypt → storage` closes a cycle, so it waits for fix 3 and slice 3.
3. `refactor(crypt,storage)`: move `format::page_layout` and `format::envelope::seal_header` into `rtdb-crypt`, then `storage::sealing` whole into `crypt::sealing`.
   Before the module moves, cut the four places the rest of `storage` names it:
   - `IoRegion::inherit_reading` stops wrapping `PlaintextView::inherit`, and the call sites compose the two;
   - `open_reclamation_ledger` and its `Cipher` parameter leave the `ObjectStore` trait with fix 3;
   - the local and read-only logs stop naming `ClassicKeyVault`, because they take sealed bytes (fix 12, slice L2);
   - `CachedStore` and `RemoteStore` drop `get_expecting_sealed`, whose callers already go through `UnitStore`.
4. `refactor(reclaim,crypt)`: move `storage::sealing::classic::{local_erasure, kafka_retirement, kafka_references}` into `rtdb-reclaim`, so `crypt` names no erasure type.
5. `refactor(storage)`: move the bucket layout from `format::keys` into `storage::layout`, inject the local catalog's terminal test, and give the leaves options values that `rtdb-config` builds.
6. `refactor(storage,crypt)`: introduce `KeyHome` and the `Kms` port, and move the key-home and KMS reads and writes of `crypt` onto them.
   This lands with SEAL-ALL commit 6, which splits `RawStore` from `UnitStore`, so the key home is never reachable as a `RawStore`.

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
`rtdb-tx` declares `Resolve`, a trait whose one method takes a logged source transaction, the snapshot it resolves against (durable ⊕ staged, read-your-writes), its transaction key and the ports it may read, and returns the resolved transaction or a refusal.
A new crate, `rtdb-resolve`, implements it: it parses, plans and runs the statements, and it is the only crate of the writer band that names `rtdb-sql` or `rtdb-query`.
`rtdb-node` builds the implementation and hands it to the writer as `Arc<dyn Resolve>`, the shape `Collection` already has: a port the writer's `DomainStorage` holds and the erasure band implements.

SQL is compiled where it is resolved, in sequence, on the leader.
A statement's plan depends on the catalog at its position in the stream, which includes tables earlier transactions of the same batch create, and its changes depend on the state at that position; only the resolver holds both.
The session keeps the static pre-check it runs at submit (`prepare_submission`: syntax, allocation bound, statement kind), now named from `rtdb-resolve`, and it decides nothing the resolver later relies on.

§13 names `admit` twice, and the two meanings stay apart:
- the fold's `admit` is IDEAL §9's pure budget function, which already lives in the fold as `rtdb_index::catalog::pressure::Admission`;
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
- the two `hosted_control` modules that read through `rtdb-query`, `replay_rank` and `retired_family`; the rest of `hosted_control` is the control vocabulary and stays

Staying in `rtdb-tx`, the writer's own:
- `TxResolver` (the staged queue and the RESOLVED head), `transact` (the pipeline, `db_writer`, `receipts`), `decision_clock`, `system_time`, `values`, `source`, `replica`, `adapter`, `ipc`, `inspection`, `idempotency_window`, `bounded_retry`, `replay_submission`, `guard_attribution`, and the `Resolve` port (new)

Out of `rtdb-query` into the fold (`rtdb-index`):
- `query::read_set` (`ReadKey`, `ReadSet`, `CountRange`, `prefetch`), which reads only `rtdb-index`, `rtdb-storage` and `rtdb-temporal`, so the pipeline's prefetch and `rtdb-db`'s and `rtdb-replication`'s reads of it stop naming `rtdb-query`

Out of `rtdb-tx` into the erasure band (`rtdb-reclaim`), behind a port `rtdb-tx` declares:
- `resolver::{footprint_grant, footprint_grant_state}`, the footprint grant a resolved transaction needs before it stages, as §7 maps them

Out of `rtdb-spatial`:
- the parse in `path_geometry_encoding` → `rtdb_types::SpatialGeometryEncoding::parse_declared`
- `require_path_ready` → the path-extension trait in `rtdb-query`, implemented in `rtdb-spatial`

w5-iface's split of `OpenTransaction` lands inside this placement: the passive buffer (`TransactionBuffer`), the resolution context (`ResolveContext`) and `Footprint`, `Attempt` and `ErasureAdmission` all move to `rtdb-resolve` together.
`ErasureAdmission` stays with resolution rather than going to the erasure band, because the resolver writes it while it resolves and the erasure band sits above the writer; what the erasure band owns is the footprint grant decided after resolution.

### Roles

- `transact::pipeline` is the writer's Active Object, and keeps its `select` over submissions and read-back; nothing in this fix moves it.
- `TxResolver` is passive state owned by the pipeline: the queue is read only by the transaction resolving behind it, on the pipeline's coroutine.
- The `Resolve` implementation is passive and stateless but for `MutationPlans`, a memo behind a lock that nobody waits on.
- `OpenTransaction`, `TransactionBuffer`, `Footprint` and `ErasureAdmission` are transients owned by one call to `resolve`, never read mid-flight, and handed over complete as the `ResolvedTx`.
- `Attempt` is an immutable value once the transaction opens.
- `ResolveContext` is a passive value built once per database.
- The footprint grant and the spatial path extension are passive services behind ports.

### Edges removed and depth

- `tx → sql` (41 production references), `tx → query` (132) and `tx → spatial` (2) go.
- `db → query` and `replication → query` lose their `prefetch` and `ReadSet` references; their remaining fold reads (`entities_ever`, `erased_pages_of`, `predicate_iids_of`, `visit_full_trie_events`) are the same kind of move and follow it.
- New: `resolve → tx`, `resolve → sql`, `resolve → query` and `node → resolve`, all pointing down or within the writer band.

§5 puts `rtdb-tx` at depth 9, and at 7 once `tx → spatial` goes.
Without `query` and `sql`, its depth is set by `rtdb-index` and `rtdb-expr`, and its closure loses the SQL front end and the query engine, most of the 331k lines it pulls today.
`rtdb-resolve` takes the depth `rtdb-tx` has today, and nothing below the serve band depends on it except through the port.

### Commit slices

Slices 1 to 4 are equivalence moves; slice 5 is a crate move under an unchanged port; slice 6 moves code into the erasure band.
Each slice updates the Verus `area.json` bindings that name the files it moves (`sql_resolution_candidate`, `owned_flight_decision`, `prepared_landing_basis`, `temporal_admission`, `reclaim_kernel`), which `dev/lint-vocabulary.sh` checks.

1. `refactor(types,spatial,tx)`: `SpatialGeometryEncoding::parse_declared` in `rtdb-types`; the resolver reads the cell and parses with it.
2. `refactor(query,spatial,node,tx)`: the path-extension trait in `rtdb-query`, implemented by `rtdb-spatial`, registered by `rtdb-node` into `ResolveContext`; delete `tx → spatial`.
3. `refactor(index,query,tx,db,replication)`: move `query::read_set` to `rtdb-index`.
4. `refactor(tx)`: declare `Resolve` in `rtdb-tx`, and route `TxResolver` and the pipeline through an implementation of it that wraps today's resolver, still inside the crate.
5. `refactor(resolve,tx,node)`: create `rtdb-resolve` with the modules placed above, have `rtdb-node` inject it, delete `tx → sql` and `tx → query`, add the crate to `ideal.py` (writer band, above `rtdb-tx`) and to `purity.py`'s `PURE`.
6. `refactor(reclaim,tx)`: move the footprint grant into `rtdb-reclaim` behind the port `rtdb-tx` declares.

### Risks

- **Churn.** `tx/src/resolver.rs` is 18k lines that w5-iface is splitting now; slice 5 moves files only after w5-iface's split has landed, and moves them whole.
- **A clock reading not recorded.** Moving `DecisionClock` behind the port must not hide a reading the resolved transaction does not carry; slice 4's tests resolve a timed transaction twice from the same input and compare the resolved bytes.
- **The plan memo.** A kept plan reused across a catalog change would make a hit and a miss differ; slice 5 keeps the memo's catalog-lookup check and its test.
- **Persisted names.** The resolver's error codes (`rtdb.tx/…`, `rtdb.owned/…`) are persisted names and keep their spelling in the new crate.
- **Verification paths.** About a hundred references in `verification/` name `tx/src/resolver`; each slice updates them in the same commit, or the lint fails.
