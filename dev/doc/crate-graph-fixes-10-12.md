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
