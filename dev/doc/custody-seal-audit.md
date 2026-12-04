# Custody transfer and SEAL-ALL audit

Read-only audit of `origin/main` at `4537029fbc`.
Nothing was built or run; every claim below is from reading the code and the specs, and the defects are unverified by a test.
Paths are relative to `rust/crates/` unless they start with `allium/` or `dev/`.

## Part 1: CUSTODY-XFER

### Scope

A custody transfer is any step after which a different party (a writer, a database id, a pool, a successor) acts on a database's data or on the keys that seal it.
The audit covers ten paths: writer seat handover, park, pool move, fork, restore, declared loss, custody placement, custody release, custody revocation with key destruction, and the native checkpoint transfer behind `custody_transfers` and `inherited_custody`.
The specs read were `allium/rtdb-multi.allium` (`RestoreInPlace`, `ForkPinsReleased`, `CustodyKeysInTheKeyHome`, `MissingKeyNeedsAnExplanation`, the erasure invariant), `dev/doc/db.allium` (fork child fold, `FreshRead`), `dev/doc/gc.allium` and `dev/doc/rtdb-v1.allium`.

### The FoldMeta custody state

`index/src/fold_meta.rs:496-504` holds five custody fields: `custody`, `custody_transfers`, `inherited_custody`, `latest_custody_revocation` and `used_custody_placements`.
`custody` is a map of `CustodyGroup` records with origin, creation, revocation, original occurrence, reservations and releases (`index/src/fold_meta/custody.rs:37-56`).
`used_custody_placements` is a grow-only set that refuses placement-id reuse (`index/src/fold_meta/custody_placement.rs:225-226`, `:326-327`, `:389`).
`latest_custody_revocation` is the basis of the newest revocation, set in `Custody::revoke_group` (`index/src/fold_meta/custody.rs:324-337`).
`custody_transfers` and `inherited_custody` are the source and destination halves of the native checkpoint transfer (`index/src/fold_meta/custody_transfer.rs`).
Every mutation goes through `FoldMeta::apply` (`index/src/fold_meta.rs:720-734`), so each effect is a pure fold of a committed log record and replays deterministically.

### Path by path

#### 1. Writer seat handover (wake, failover, planned move)

- One atomic decision: the head-register CAS that installs `Hot{writer}` (`db/src/multi/seat.rs:20-33`, `cell/src/lifecycle.rs:299`).
- Durable before acting: yes, the new writer opens from the `Won` the CAS returned, and `Won::failover` walks fenced predecessors checking each fence certificate (`db/src/multi/seat.rs:42-80`).
- Fence against two writers: the segment fence (keepers refuse appends to a fenced segment) plus the writer epoch the CAS assigns; a planned move fences its own segment first (`db/src/multi/park.rs:97-108`).
- A stale writer can still run object-store side effects that are not log appends: key destruction and revocation records in `db/src/multi/reclaim.rs:108-158` check only the local `authority()` (`db/src/multi.rs:1246-1255`).
  This is safe because each such effect is derived from the committed fold and is monotone (a destroyed key stays destroyed, a revocation is never undone).
- Erasures and key destruction reach the new writer: `adopt_writer` re-arms every obligation the fold owes on each wake (`cell/src/lifecycle.rs:379-393`).
- Crash: every reclaim pass recomputes from the folded state (`db/src/multi/reclaim.rs:1-4`); `custody_settled` is an in-memory memo that resets to "owed" on restart.

#### 2. Park

- One atomic decision: the `Cold` seal (`db/src/multi/park.rs:112-130`).
- Durable before acting: the owed timers are armed before the seal (`cell/src/lifecycle.rs:481-485`), so the parked database's obligations exist before nothing runs for it.
- Fence: the writer fences its own segment before the seal and refuses `rtdb/park-tail-moving` if the fence recovered past the root (`db/src/multi/park.rs:78-84`).
- Crash between arm and seal leaves the head `Hot` with extra timers, which settle against the head they find; deterministic.

#### 3. Pool move A to B

- One atomic decision: `End{successor: B}` in A's register (`cell/src/lifecycle.rs:666-698`), checked by B before `adopt` (`:701-718`).
- Fence: A's head is `End`, so every A node answers `Elsewhere`; B's adopt is idempotent on `Exists`.
- Obligations do not follow: the park inside `move_db_out` arms the owed timers in A's registers, and A's `Sweep` on an `End` head with a successor goes to `backstop_disposal`, which returns without acting and the marker is cleared (`cell/src/timers.rs:344-353`, `:398-399`).
  B re-arms only when a writer next wakes there (`cell/src/lifecycle.rs:379-393`).
  See defect D2.

#### 4. Fork

- One atomic decision: the parent's `Fork` record in its own log, which folds a pin on the child's basis root (`ForkPinsReleased`), then the child's `Cold{ForkRoot}` head created by `DatabaseLog::adopt_fork`.
- Durable before acting: the `Fork` and `ForkEdge` timers are armed before the child head exists (pattern in `cell/src/lifecycle.rs:1087-1094`), and the birth root is put before `Log::adopt` (`multi/src/agent.rs:910-918`).
- Fence: the child is a distinct database id with its own head; the parent and child never write the same log.
  They share custody group keys under `lineage/<lineage>/custody/<origin>/<group>` (`CustodyKeysInTheKeyHome`), and the vault lets only the origin destroy one (`crypt/src/custody.rs:66-68`, `db/src/multi/reclaim.rs:146`).
- Erasures reach the child by descent; revocations reach it through the parent's revocation records and a `Revoke` due item armed on every descendant (`db/src/multi/reclaim.rs:108-137`, walk in `db/src/domain/lineage.rs:216-231`), and the child revokes in its own fold (`db/src/multi/reclaim.rs:71-86`).
- The fold copies the parent's custody groups through `CustodyGroup::in_child_at` (`index/src/fold_meta/custody.rs:121-133`) and resets `custody_transfers`, `inherited_custody` and `latest_custody_revocation` (`index/src/fold_meta/fork_child.rs:34-37`), as `dev/doc/db.allium:3434` requires.
  A capped fork keeps reservations and the original occurrence placed after the cap; see defect D4.

#### 5. Restore

- One atomic decision: the `Restored` record under the writer's own epoch (`RestoreInPlace`).
- `FoldMeta::restored` keeps `custody_transfers`, `inherited_custody`, `latest_custody_revocation` and `used_custody_placements` whole (`index/src/fold_meta/restore.rs:91-160`), and `CustodyGroup::restored_at` keeps every group created before the cut as it stands, revocation and releases included (`index/src/fold_meta/custody.rs:137-141`).
  That satisfies `RevocationsNeverRevert` (`allium/rtdb-multi.allium:222`).
- It also keeps reservations and originals placed after the cut; see defect D4.

#### 6. Declared loss

- One atomic decision: `seal(End{successor: D′, lost})`, the CAS Logkeeper refuses `NotLost` when a quorum fence lands (`cell/src/lifecycle.rs:1008-1025`).
- Durable before acting: `D′` is created as a `DeclaredLoss` fork held from service, its `Fork` and `ForkEdge` timers armed first (`cell/src/lifecycle.rs:1087-1100`); the name moves only after the seal.
- Fence: the lost writer cannot append without a quorum; a refused seal disposes of `D′` like an abandoned fork.
- `D′` folds `succeeds_loss` (`db/src/replay.rs:315-319`) but nothing in custody reads it: `CustodyVault::owns` is "origin equals my own id" (`crypt/src/custody.rs:58-68`) and `custody_erase_by` filters on the same (`index/src/fold_meta/custody.rs:265-270`).
  A `Sweep` owed by `D` on an `End{lost}` head is dropped by `backstop_disposal` (`cell/src/timers.rs:398-399`).
  See defect D1.

#### 7. Custody placement (reserve, activate, derived)

- One atomic decision per step: `ReserveCustodyPlacement` and `ActivateCustodyOccurrence` are separate committed fold effects (`index/src/fold_meta/custody_placement.rs:318-392`).
- Fence: `used_custody_placements` refuses a reused destination or link, and activation requires the exact reservation commitment, carrier and link digests (`:233-250`).
- The checks and the insert run in the same `apply`, so a crash between reserve and activate leaves a pending reservation the next activation completes or nothing uses; deterministic.

#### 8. Custody release (Private, Promoted, Cancelled, Disposed)

- One atomic decision per phase, folded through `FoldMetaEffect::CustodyRelease` (`index/src/fold_meta.rs:731`).
- Fence against two Original writers: `CustodyWriterFence`, a `Guard::Version` on the Original writer's row that must still carry the fenced write at its valid time and now (`tx/src/transact/custody_release.rs:7-60`).
- A fork child holds live releases as drained, so its own revocation does not wait on them (`index/src/fold_meta/custody.rs:143-148`).

#### 9. Custody revocation and key destruction

- One atomic decision: the `RevokeCustodyGroup` fold effect (`index/src/fold_meta/custody.rs:297-309`), idempotent.
- Durable before acting: the revocation record is written and the masking mark advanced before any key is destroyed (`db/src/multi/reclaim.rs:139-158` calls `record_revocations` first), so a descendant that meets the missing key finds the explanation `MissingKeyNeedsAnExplanation` demands.
- Two parties at once: any number of writers may destroy the same key; the destroy is idempotent and fold-derived.
- Reach: own groups are destroyed by the origin; inherited groups are only hidden (`CustodyKeysInTheKeyHome`).
- Crash: a failed destroy arms a `Revoke` due item (`db/src/multi/reclaim.rs:45-67`); the pass recomputes from the fold.
  The gaps are when the origin ends before the destroy lands (D1, D3) or moves pool (D2).

#### 10. Native checkpoint transfer (`custody_transfers`, `inherited_custody`)

- The source half is a two-step fold: `(None, None)` enrols a `Forward` with no destination, then `(Some(destination), Some(prior, None))` records the destination (`index/src/fold_meta/custody_transfer.rs:110-160`); dependents are enrolled and disposed after (`custody_transfer/dependent.rs:300-330`).
  Each step is checked and applied in one `apply`, so a crash leaves a fold that replays to the same state.
- It is not reachable: `Transact::native_custody_transfer` and `Transact::native_dependent_custody` (`tx/src/transact.rs:248-262`) have no caller, wire decoding rejects both ops (`tx/src/transact.rs:454-461`), and the node refuses them with `rtdb/native-checkpoint-command` (`node/src/multi_serving.rs:1244-1246`).
- `inherited_custody` is never set to `Some` anywhere: it is `None` in `FoldMeta::new` (`index/src/fold_meta.rs:570`), reset by `fork_child`, and passed through by `restored`.
  So `native_destination_scope` (`custody_transfer/dependent.rs:25-36`) always refuses and `require_local_custody` always passes.
  See defect D5.

### Defects, ranked

1. **D1, high: a group whose origin is lost or ended before its key destroy lands is never crypto-erased within a bound.**
   `D′` succeeds `D` but `CustodyVault::owns` and `custody_erase_by` key on the fold's own database id (`crypt/src/custody.rs:66-68`, `index/src/fold_meta/custody.rs:265-270`), so a group `D` created, revoked in `D`'s acknowledged suffix or by `D′` through `revoke_inherited`, keeps its key until the whole family is disposed (`db/src/domain/lineage_secrets.rs:98-103`).
   `D`'s own owed `Sweep` is dropped on its `End{lost}` head (`cell/src/timers.rs:344-353`, `:398-399`).
   The fold still hides the rows, so no read leaks; the obligation that fails is the legal bound on key material.
   Fix: let the declared successor of a lost origin own that origin's groups (`with_origins` maps the lost id to `D′`), and give `custody_erase_by` the same rule.
   Fixed in `538d2899b2`, `adee66a136` and `2dab06fb12`: an owed destroy is a create-only `collection/custody-due/` record keyed by the key and owned by the lineage, which collection executes once the origin's masking mark names the revocation.
2. **D2, medium-high: a pool move drops owed `Sweep` items (revoked-key destroy, Store closure scan) until the next wake in the destination pool.**
   The obligations are armed in A's registers by the park inside `move_db_out` (`cell/src/lifecycle.rs:681-686`), A's `Sweep` on `End{successor}` does nothing (`cell/src/timers.rs:351-352`, `:398-399`), and `adopt_moved` arms nothing in B (`cell/src/lifecycle.rs:701-718`).
   Fix: `adopt_moved` re-arms the obligations the `End`'s root owes in B, or the `Sweep` on an `End{successor}` forwards to the successor pool.
   Fixed in `05c05de976`: `adopt_moved` re-arms each pending `Sweep`, `PinExpiry`, `Erasure` and `Collect` marker in the successor pool.
3. **D3, medium: a drop disposes without settling an owed key destroy.**
   `end` parks and seals `End` (`cell/src/lifecycle.rs:609-650`); the `Sweep` then goes to disposal, and the disposal pass (`db/src/domain/collection.rs:763`) destroys no custody key.
   If a descendant still reads the family, the lineage key stays too, so a group the dropped origin revoked keeps its key for as long as any family member lives.
   Fix: the drop runs a reclaim pass under the turn before the `End` seal, or disposal destroys every revoked group the ended origin owns.
   Fixed in `538d2899b2`: disposal executes the family's owed destroys before the lineage key goes, and refuses to dispose while one stays owed.
4. **D4, medium: a capped fork and a restore keep custody placements made after their cut, and the fold still lets them be activated.**
   `in_child_at` documents reservations as kept "only to refuse a reuse" (`index/src/fold_meta/custody.rs:120`), but it clones `original` and `reservations` whole (`:143-148`), and `check_custody_occurrence` accepts any pending reservation with no cut check (`index/src/fold_meta/custody_placement.rs:233-250`).
   `restored_at` does the same (`index/src/fold_meta/custody.rs:137-141`).
   A capped child can activate a reservation whose reserving transaction it does not hold, and a post-cut `original` blocks the child from placing its own.
   Whether the resolver refuses earlier is unverified.
   Fix: filter `original` and each reservation's activatability by the cap, keeping only the ids in `used_custody_placements`.
   Fixed in `24d47571f4`: `CustodyGroup::placed_as_of` keeps only the placements made at or before the cut.
5. **D5, low (spec drift and dead verified state): native checkpoint transfer is fold scaffolding with no producer.**
   `dev/doc/rtdb-v1.allium:10-24` describes private Multi custody transfer and inherited native custody as live, and `dev/doc/db.allium:3570` lists custody transfer in the masking class (`db/src/db_log.rs:563-564`), but nothing can submit one (path 10).
   Either wire it behind the provider or mark the rtdb-v1 lines as running ahead of the code and delete `inherited_custody` until a producer exists.
   Fixed in `7bde848cc3`: the transfer's fold state, effects and ops are deleted, and `rtdb-v1.allium` no longer describes it.

### Spec and code disagreements

- `allium/rtdb-multi.allium:142` says the forks a lost database took before its loss count as its successor's descendants, but `record_revocations` arms `Revoke` only on `descendants(D′)`, which walks `D′`'s own manifest children (`db/src/domain/lineage.rs:216-231`); the pre-loss forks of `D` are children of `D`.
  They still read `D`'s ledger, so only the wake signal is missing.
- `allium/rtdb-multi.allium:250` says only the origin's revocation destroys a key, and is silent on a lost origin; with `:142` and `:204` (the declared successor issues the lost root's family-wide erase), the intended rule is probably that `D′` inherits the origin's authority (D1).
- `index/src/fold_meta/custody.rs:120` against its own body (D4); `dev/doc/db.allium:3438` versions custody groups at the cut but not their placements, which the spec does not say.
- `dev/doc/rtdb-v1.allium:10-24` against path 10 (D5).
- `allium/rtdb-multi.allium:261` says there are no key generations, while `dev/doc/rtdb-v1.allium:7` and `:12` speak of a database's key generation, and `CustodyResponseAdmission::key_generation` exists for the classic engine only (`index/src/fold_meta/custody_release.rs:99-101`).
  Both hold, for different engines; the specs should say which engine each sentence is about.

## Part 2: SEAL-ALL

### What "current key generation" means here

Multi has no key generations (`allium/rtdb-multi.allium:261`): a unit is sealed under its publication's keyring, which is sealed under the fork family's lineage key (`storage/src/sealing/keyrings.rs:1-8`, `:339-382`).
The classic engine does have them: `crypt` names a `ServiceGeneration` per domain (`crypt/src/bucket.rs:287-300`), and the crash log and native checkpoint envelopes seal under a constant `DATA_GENERATION = 1` (`node/src/database/tokens.rs:18`, `crypt/src/envelope.rs:67`).
So "sealed under the domain's current key generation" is, in Multi, "sealed under a keyring of a live lineage, checked within `L_KEY`", and in Classic, "sealed under the vault's live generation".
The design below carries either as one `Seal` value.

### How sealing is decided today

`UnitStore` decides at runtime by key prefix: `KeyFamily::of` parses the first segment and refuses a key in no family (`storage/src/sealing/unit_store.rs:34-89`), and `KeyFamily::sealed` splits the families (`:90-99`).
Sealed: `~objects/`, `catalog/`, `data/<d>/erase-ledger/`, `data/<d>/patches/`.
Passthrough: `~rtdb-v1/`, `roots/`, `db/<db>/roots/`, `lineage/`, `unrooted/`, `family/`, `disposed/`, `collection/`, `tags/`.
`put`, `put_file`, `put_unit` and `put_unit_file` pass a passthrough family to the inner store and seal the rest through `sealed_upload`, which also needs a handle from `UnitStore::sealing` (`:526-591`, `:271-286`).
Since SEAL-ALL commit 6, `put`, `write` and `put_file` pass a passthrough family and refuse a sealed one, and only `put_unit` and `put_unit_file`, given a `UnitName`, seal.
`create_allocated` and `put_private_file` are not overridden, so their trait defaults refuse (`storage/src/object_store.rs:682-690`).
The e2e test from `211d664721` (`e2e/tests/scenarios.rs:443`) lists the same passthrough families literally at `:551-554`, and runs only the Multi path.
The classic node never meets `UnitStore`: `EncryptingStore` (`storage/src/sealing/mod.rs:535`) seals every key when a classic vault is configured and nothing otherwise (`node/src/resources.rs:543-618`).

### Inventory of production write sites

Classes: SEALED (through a sealer), PASSTHROUGH (a named plaintext family), CONFIG (sealed only when the classic vault is configured), UNCLEAR.
Wrapper delegation inside `ObjectStore` implementations and non-`ObjectStore` receivers are excluded.

| Site | Writes | Class |
| --- | --- | --- |
| `db/src/domain.rs:286` | `disposed/<db>` tombstone | PASSTHROUGH |
| `db/src/multi/roots.rs:457` | `db/<db>/roots/<lsn>` root object | PASSTHROUGH |
| `db/src/multi/roots.rs:483` | birth root object | PASSTHROUGH |
| `db/src/domain/versioned.rs:53` | `roots/`, `lineage/`, `unrooted/` registers | PASSTHROUGH |
| `db/src/domain/tags.rs:93` | `tags/` upload tag | PASSTHROUGH |
| `db/src/domain/lineage_secrets.rs:42` | `family/<db>` | PASSTHROUGH, through the raw store from `:109` |
| `db/src/domain/collection.rs:824` | `collection/disposal-sealed/<db>` | PASSTHROUGH |
| `db/src/domain/collection/retirements.rs:80`, `:152` | retirement records, puncture seals | PASSTHROUGH |
| `db/src/domain/erasure.rs:67` | erasure patch | SEALED |
| `db/src/domain/erase_ledger.rs:230`, `:306`, `:327`, `:349`, `:392`, `:421`, `:491`, `:497` | revocation records, markers, selections, ledger pages and entries | SEALED |
| `replication/src/flush.rs:260` | catalog delta pages | SEALED in Multi, CONFIG in Classic |
| `replication/src/flush.rs:311`, `:320` | L0 data, meta and run index | SEALED in Multi, CONFIG in Classic |
| `replication/src/crash_log.rs:151` | crash logs | SEALED by the caller, generation 1 |
| `replication/src/serving/source.rs:96` | `~rtdb-v1/<db>/source-admission-key`, a raw 32-byte secret | UNCLEAR, see S1 |
| `replication/src/driver/intake.rs:802` | `skipped-txs/<pos>` payload | UNCLEAR, see S2 |
| `index/src/derived.rs:53` | derived artefact, classic publication branch | CONFIG |
| `index/src/derived.rs:59` | derived artefact | SEALED in Multi, CONFIG in Classic |
| `index/src/catalog/pages.rs:684` | sketch catalog page | SEALED in Multi, CONFIG in Classic |
| `maintenance/src/allocation.rs:77` | compaction output | SEALED |
| `maintenance/src/rewrite.rs:77` | rewritten or successor object | SEALED |
| `crypt/src/token_keys.rs` | token key wrapped by the key service | PASSTHROUGH |
| `store/src/objects.rs:110`, `:116` | writer object | SEALED by the caller; no production caller outside `store` |
| `node/src/database/tokens.rs:87` | `database_id` marker | CONFIG |
| `ordered-index/src/maintenance.rs` (`publish`), through `index/src/derived.rs:59` | ordered-index pack: its pages and checkpoint | SEALED, derived artefact family |
| `search/src/lane/forward.rs:66` | `tables/.../*.bin` search artefact | CONFIG, a family `UnitStore` would refuse |
| `index/src/cow_pages.rs:46` | term-directory pages | CONFIG |
| `storage/src/log/mod.rs:506` | offloaded replica-log payload | CONFIG |
| `storage/src/sealing/classic.rs:141` | classic vault anchor | PASSTHROUGH, raw store |
| `storage/src/reclaim/ledger.rs:393` | reclaim ledger revision (`create_ledger_revision`) | PASSTHROUGH |
| `storage/src/reclaim/allocate.rs:164` | `create_allocated` | no production constructor of `AllocationWriter` |
| `s3/src/terminal.rs:116`, `:117` | terminal enrollment, cell namespace marker | PASSTHROUGH, raw store |

### Defects in sealing, ranked

1. **S1, high: a raw secret is stored plaintext in a family whose name says it is wrapped.**
   `replication/src/serving/source.rs:90-100` puts a freshly generated `SourceAdmissionKey` as 32 raw bytes under `~rtdb-v1/`, which `KeyFamily` passes through as `WrappedTokenKey` (`storage/src/sealing/unit_store.rs:47-48`).
   On a classic node without a vault it is plaintext at the provider, and under `UnitStore` it would be too.
   Fix: wrap it through the key service as `crypt/src/token_keys.rs` does, or keep it in the key home.
   Fixed in `31b26e5f94`: source admissions are sealed under a key service generation, and no raw secret is stored.
2. **S2, medium: skipped-transaction payloads, which can hold row data, have no family.**
   `replication/src/driver/intake.rs:802` writes `skipped-txs/<pos>`: plaintext on a classic node without a vault, refused under `UnitStore`.
   Not fixed: the classic replication driver alone writes it, and a Multi node never does; it goes with classic, blocked on deleting `replication/src/driver/intake.rs`.
3. **S3, medium: a seal does not re-check its keyring or lineage.**
   `PublicationKeys::assign` reuses the keyring cached on the first object (`storage/src/sealing/keyrings.rs:360-365`), and `ensure_lineage` checks the lineage live once per process (`:290-297`), while reads check their lease before every use (`:1-8`).
   A unit can be sealed under a lineage destroyed after the publication began; collection then deletes it, but it is written.
   Fixed in `d4ec1d3137`: each object after a publication's first leases its keyring, and the keyring read checks the lineage.
4. **S4, medium: classic sealing is all or nothing by configuration.**
   Search artefacts, term-directory pages and replica payloads have no family and are plaintext whenever no vault is configured, and the e2e test does not reach them.
   The ordered index left this list when its pages and checkpoints became derived packs, sealed under their publication's keyring; its out-of-catalog manifests, cleanup markers and pages are gone.
5. **S5, low: `write_birth` bypasses `UnitStore`** (`db/src/domain/lineage_secrets.rs:109`), so the family check never runs for it; the family is passthrough, so nothing leaks.

### Proposed type shape

The rule: no crate above `keys` can name a write that is neither a `SealedUnit` nor a `Passthrough`, and the only way to build a `SealedUnit` is to seal under a live seal.

In the target graph `keys` sits above `store` (`dev/doc/crate-graph-target.md:46`, `:95-96`, `:134`), so `store` cannot name `SealedUnit`.
The two designs compose by giving the five primitives to the leaves and to `keys` only:

```rust
// store: the leaves implement exactly this (crate-graph-target.md "becomes five primitives").
pub enum Precondition { Absent, Version(Version), Any }
pub trait RawStore: Send + Sync {
    async fn get(&self, key: &ObjectKey, range: Option<Range<u64>>) -> Result<Bytes>;
    async fn put(&self, key: &ObjectKey, bytes: Bytes, precondition: Precondition) -> Result<Version>;
    async fn delete(&self, key: &ObjectKey, precondition: Precondition) -> Result<()>;
    async fn list(&self, prefix: &ObjectKey, after: Option<&ObjectKey>) -> Result<Vec<StoredObject>>;
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject>;
}

// keys: the only crate that holds an Arc<dyn RawStore> for writing.
pub enum Seal { Unit(UnitSeal), Classic(ServiceGeneration) }

/// A unit sealed under a live seal: only `Sealer::seal` builds one; its fields are private to `keys`.
pub struct SealedUnit { name: UnitName, ciphertext: Bytes, seal: Seal, sha256: [u8; 32], length: u64, pages: u32 }

/// The sealed families, each built from typed parts, never parsed from a string.
pub enum UnitName { Object(ObjectName), CatalogPage(CatalogPageName), EraseLedger(LedgerName), ErasurePatch(PatchName) }

/// The plaintext families, each with the precondition its writes take, so a caller cannot choose the wrong one.
pub enum Passthrough {
    Tombstone(DbId),                         // disposed/, Absent
    RootObject(DbId, Lsn),                   // db/<db>/roots/, Absent
    Register(RegisterName, Version),         // roots/, lineage/, unrooted/, family/, Version
    UploadTag(TagName),                      // tags/, Absent
    Collection(CollectionName),              // collection/, Absent
    WrappedKey(DbId, WrappedKeyName, Wrapped), // ~rtdb-v1/, Absent; `Wrapped` only from the key service
    LedgerRevision(StoreLedgerRevision),     // reclaim ledger, Absent
}

/// One publication's sealer: holds a lease on a live keyring (Multi) or generation (Classic), re-checked per seal.
pub struct Sealer { /* PublicationKeys or ClassicObjectKeys */ }
impl Sealer {
    pub async fn seal(&self, name: UnitName, form: ObjectForm, plaintext: Plaintext) -> Result<SealedUnit>;
}

/// What every crate above keys writes through.
pub trait UnitStore: Send + Sync {
    async fn put_unit(&self, unit: SealedUnit) -> Result<StoredUnit>;          // Precondition::Absent
    async fn put_passthrough(&self, object: Passthrough, bytes: Bytes) -> Result<Version>;
    async fn open(&self, name: &UnitName, expected: &ExpectedObject) -> Result<Bytes>; // get_expecting_sealed
}
```

Why it is enforced by types:

- `SealedUnit` and `Wrapped` have private fields, so outside `keys` a value of either exists only because a `Sealer` or the key service made it.
- `Sealer::seal` re-checks its lease against `L_KEY` before each seal, which closes S3 and makes "under the current key" a property of the constructor.
- `UnitName` and `Passthrough` replace `KeyFamily::of` on the write path: a key in no family cannot be built, so `UnsealedKeyFamily` stops being a runtime error; `KeyFamily::of` stays for listing, collection and the e2e check.
- A classic node without a vault gets a `Sealer` it cannot build: it holds only `Passthrough`, so its index, search and log payloads need a family or a vault, which turns S2 and S4 into compile errors rather than configuration.
- The one escape, `RawStore::put`, is reachable only from `keys` and the leaves; the crate-graph ratchet from `4ab909bc7d` extends to refuse a new dependent of `RawStore` writes.
- Reads compose the same way: `BufferPool` wraps `get` for reservation, and `UnitStore::open` wraps `get` for opening, as `crate-graph-target.md:154` asks.

### Call sites that change

- To `Sealer::seal` plus `put_unit`: `db/src/domain/erasure.rs:67`, the eight `db/src/domain/erase_ledger.rs` sites, `replication/src/flush.rs:260`, `:311`, `:320`, `index/src/derived.rs:53`, `:59`, `index/src/catalog/pages.rs:684`, `maintenance/src/allocation.rs:77`, `maintenance/src/rewrite.rs:77`, `replication/src/crash_log.rs:151`, `store/src/objects.rs:110`, `:116`.
- To `put_passthrough`: `db/src/domain.rs:286`, `db/src/multi/roots.rs:457`, `:483`, `db/src/domain/versioned.rs:53`, `db/src/domain/tags.rs:93`, `db/src/domain/lineage_secrets.rs:42`, `db/src/domain/collection.rs:824`, `db/src/domain/collection/retirements.rs:80`, `:152`, `crypt/src/token_keys.rs`, `storage/src/reclaim/ledger.rs:393`, `storage/src/sealing/classic.rs:141`, `s3/src/terminal.rs:116`, `:117`.
- Needing a family or a seal decision first: `replication/src/serving/source.rs:96` (S1), `replication/src/driver/intake.rs:802` (S2), `node/src/database/tokens.rs:87`, `search/src/lane/forward.rs:66`, `index/src/cow_pages.rs:46`, `storage/src/log/mod.rs:506`.
- Removed: `create_allocated` and `storage/src/reclaim/allocate.rs:164`, which has no production constructor; `put_private_file` and the `put_*_with_publication` pair fold into `put_unit`'s returned `StoredUnit`.
- Wrappers: `UnitStore` and `EncryptingStore` become the two `Sealer` sources; `CachedStore` and `PinnedReads` become `RawStore` wrappers.

### Commit plan

Each commit carries its own tests.

1. `tidy(storage)`: introduce `Passthrough` with typed constructors and fixed preconditions, and route the passthrough sites through it while `KeyFamily::of` still checks; an equivalence change.
2. `refactor(storage)`: introduce `UnitName`, `SealedUnit` and `Sealer` over `PublicationKeys`, and move the Multi sealed sites to `put_unit(SealedUnit)`.
3. `fix(storage)`: `Sealer::seal` re-checks its keyring and lineage lease (S3), with a test that seals after the lineage is destroyed mid-publication.
4. `fix(replication)`: wrap the source-admission key (S1) and give skipped-transaction payloads a sealed family (S2).
5. `refactor(storage)`: make `ClassicObjectKeys` a `Sealer` source producing `Seal::Classic`, move the node, search, term-directory and replica-payload sites to it, and name the vault-less deployment's plaintext families explicitly (S4).
6. `refactor(storage)`: split `RawStore` (the five primitives) from `UnitStore`, drop the write methods from the upward `ObjectStore` surface, and extend the crate-graph ratchet; this runs with wave 2 of `crate-graph-target.md`.
7. `test(e2e)`: extend the no-unsealed-object scenario to a classic node with a vault, keeping its literal family list.

Commit 3 landed as S3 (`d4ec1d3137`), and the sealer now leases per unit through it; commit 4 landed as S1 (`31b26e5f94`).
Commit 1 landed as `d0159ede67`: `Passthrough` writes each plaintext family under a constructor that fixes its root.
Every plaintext object, register revisions included, is a publication: a register holds values, not leases, so a swap that finds its own bytes succeeds, and a caller that acts on a won swap as an exclusive claim puts its identity in the bytes.
Commit 2 landed as `4b9cc07bf2`: inside `UnitStore`, a sealed family reaches the inner store only as a `SealedUnit` a `Sealer` built; callers above storage still name units by `ObjectKey`.
`EncryptingStore`'s `put` override is gone (`1a9a2879e6`): a retry skips only over an object it sealed itself and that opens to identical plaintext, and otherwise refuses with an incident counted under `rtdb.storage.refused_retry` (`4cbd487cfc`).
Commit 5 has no Multi part left: under `UnitStore` a write to a key in no family already refuses `UnsealedKeyFamily`, and its classic sealer goes with classic.
S2 is resolved by deleting classic, and is blocked on the deletion of `replication/src/driver/intake.rs`; commit 7, the classic e2e check, is dropped for the same reason.
Commit 6 landed in slices without splitting the trait.
`put_unit` and `put_unit_file` take a `UnitName` and have no default, so every store says what a unit write is: a leaf stores the bytes as given through `rtdb_keys::storage::raw_unit`, the unit store seals them, and a wrapper forwards them (`2e283c288e`).
The db's erase ledger, progress records and erasure patches (`52e5b5596f`) and the flush's catalog delta pages (`dd3c49a8e8`) name their units, and the unit store then refuses a sealed family's `put`, `write` and `put_file`, so from above storage a sealed family reaches a provider only sealed.
`tools/crate-graph/sealed.py` fails the pre-push check on production code outside `storage` that names `raw_unit`.
What is left of it is the type split the proposal draws: `UnitName` is still parsed from an `ObjectKey` rather than built from typed parts, the refusal of a raw write is at run time in the unit store rather than absent from the upward trait, and the classic paths (`EncryptingStore`, `index/src/derived.rs`'s search-publication branch, the crash log) still write through `put`, and go with classic.
The write surface they build on is `ObjectStore::write(key, bytes, Precondition)`, which every leaf and wrapper implements; `put` is `write` under `Precondition::AbsentOrIdentical`, and the typed `create_ledger_revision` and `create_allocated` are `write` under `Precondition::Absent`.
`Precondition` has only the two variants a leaf honours today; `Version(v)` joins it with the first leaf that compare-and-swaps, since every register is a chain of create-only revisions.
`Passthrough` and `put_unit(SealedUnit)` therefore sit over `write`, choosing the precondition per family, and no family key is named on the trait.

The custody defects get their own commits ahead of these: D1 (`fix(db)`: a declared successor owns its lost origin's groups), D2 (`fix(multi)`: `adopt_moved` re-arms owed items), D3 (`fix(multi)`: a drop settles owed key destroys before `End`), D4 (`fix(index)`: placements after a cap or restore cut are not activatable), and D5 (`docs(dev)` or `tidy(index)`, as decided).
Each needs the Allium update of the spec it touches: `rtdb-multi.allium` for D1 to D4 and `rtdb-v1.allium` for D5.
