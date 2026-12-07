# Bounded writer cutover (EG-W3): the implementation contract

Status: adopted by the owner on 2026-12-03 as a hard cutover.
There is no backward compatibility: no production data exists, so on-disk formats, log records and public Rust APIs change freely.
Governing design: Logkeeper `endgame-ideal/IDEAL.md` draft 4 §3–§5 (fold, read law, storage) and [authority specification](https://github.com/bijectionhq/logkeeper/blob/1b70ea771670b4d2bbfd5f5058e2e665fe4edf01/docs/endgame/SPEC-r4-authority.md) (SPEC revision 4) §6 (GC by reachability) and §8.2 (what survives from revision 3), for steps W3-1 to W3-10.
This contract was first written against revision 3 `SPEC.md` §6 and [storage engine design](https://github.com/bijectionhq/logkeeper/blob/1b70ea771670b4d2bbfd5f5058e2e665fe4edf01/docs/endgame/3-storage-engine.md) §2.2–2.10, which revision 4 supersedes; revision 4 keeps the fold, the read law and storage unchanged except where it names a change.
This file is the contract every implementing lane writes against.
Where it names a signature, implement that signature; where it names a deletion, delete.
Compilation and tests run once, at the end of the cutover; until then, write code that is meant to compile against this contract and say in the commit body what you could not check.

## 1. The invariant

Writer memory is bounded by configuration, never by data size or history length.

| Writer state | Bound |
| --- | --- |
| Live index (unflushed rows) and replay tail | `U` = `Limits::unpublished_bytes` |
| Rows prefetched for one decision (`ReadSet`) | reserved from `U` at admission, released at apply |
| In-flight pipeline | batch size × pipeline depth (existing `CAPACITY`) |
| Catalog top page and leaf page cache | the database's share of node `cache_bytes` |
| Level-0 files per table | `Limits::l0_files_per_table` |
| Batch times, receipts | none in memory: system tables `rtdb$batches`, `rtdb$receipts` |

Nothing may hold every row, every version, every receipt or every batch time of a database in memory.
`BranchIndex`, `RunPack`, `hydrate_cold_sql`, `LOG_CHECKPOINT_RECORDS`, `SqlCheckpoint`, `branch_snapshot` and in-database branches are deleted.

## 2. One engine

Both modes run one path: admit → assign time → prefetch reads → resolve → append → absorb into the live index → flush cut → `RootPublish`.
Default mode (`rtdb-replication` driver) and the Multi writer (`rtdb-db`) share the flush, the catalog, admission and open.

### 2.1 Admission (`rust/crates/fold-persisted/src/table_catalog/pressure.rs`)

```rust
pub struct Limits { pub unpublished_bytes: u64, pub l0_files_per_table: u32 }
pub enum OverloadCause { UnpublishedBytes, CompactionBacklog }
/// Err(UnpublishedBytes) iff unpublished + batch > l.unpublished_bytes;
/// Err(CompactionBacklog) iff max_l0 >= l.l0_files_per_table (max over the tables the batch touches).
pub fn admit_bytes(unpublished: u64, batch: u64, max_l0: u32, l: &Limits) -> Result<(), OverloadCause>;
```

* `admit_bytes` runs before time assignment, any prefetch, any append, any ledger write and any charge.
* A refusal is `Anomaly::overloaded(cause)` (§3.1): category `Busy`, code `rtdb/overloaded-unpublished-bytes` or `rtdb/overloaded-compaction-backlog`.
  State is unchanged: no log record, no receipt, no charge.
* On `Ok` the caller takes an `Admission` (§2.5) that reserves the batch's bytes from the database's `U` budget; a committed batch never fails for memory.
* `unpublished` is the live index's retained bytes plus the bytes of admitted batches not yet absorbed.

### 2.2 Live index (`rust/crates/fold-persisted/src/live/transaction.rs`)

New operations, all pure over the immutable `LiveIndex`:

```rust
impl LiveIndex {
    /// The live index split at `hi`: rows at or below `hi` are frozen for a flush cut.
    pub fn freeze(&self, hi: TransactionKey) -> Result<FrozenLive>;
    /// Drops exactly the rows at or below `hi` (FL-1, FL-2); rows above stay.
    pub fn absorb(&self, hi: TransactionKey) -> Result<LiveIndex>;
    /// Every live event of `iid` in `table`, newest first.
    pub fn point(&self, table: &TableRef, iid: Iid, memory: &Arc<MemoryBudget>) -> Result<Vec<StoredEvent>>;
    /// Highest position written per table since the last absorb: the catalog's `lastWrite`.
    pub fn last_writes(&self) -> &BTreeMap<TableRef, TransactionKey>;
    /// System time of every live batch above the last absorb (the unflushed part of `rtdb$batches`).
    pub fn batch_times(&self) -> &BTreeMap<u64, Timestamp>;
}
pub struct FrozenLive { /* the tables with rows in (flushed, hi], their pages */ }
impl FrozenLive {
    pub fn hi(&self) -> TransactionKey;
    pub fn tables(&self) -> impl Iterator<Item = (&TableRef, &Arc<LiveTable>)>;
}
```

The block-numbered model (`BlockIndex`, `seal_block`, `next_block`, `sealed`) is replaced by positions: a live index is "everything above `flushed`", and a flush absorbs at `hi`.

### 2.3 Flush cut (`rust/crates/writer/src/flush_cut.rs`)

```rust
pub struct FlushPolicy { pub bytes: u64, pub max_age: Duration }
pub struct FlushOutputs { pub publications: Vec<Publication>, pub publish: RootPublish, pub pages: CatalogDelta }
/// Writes L0 files for each table with lastWrite > flushed, equal to the rows of (flushed, hi].
pub async fn flush_cut(frozen: &FrozenLive, catalog: &BoundedCatalog, store: &Arc<dyn ObjectStore>,
                       memory: &Arc<MemoryBudget>) -> Result<FlushOutputs>;
```

A flush cut:
1. freezes the live index at `hi`;
2. for each table with `lastWrite > flushed`, writes L0 trie files (the code moved out of `BlockStore::produce_with_search`) and the `rtdb$batches` rows of the tail;
3. appends one `Publish{inputs = [], tail = Some((flushed, hi)), outputs}` per table, in table order;
4. writes the changed catalog pages and appends one `RootPublish{through = hi, root = top page digest, fold = σ_cat, t_through, ..}`;
5. once every table with live rows at or below `hi` has folded its `Publish`, absorbs the live index at `hi` (absorbing at the first table's `Publish` would hide the other tables' rows until theirs folds);
6. trims the log through the previous `RootPublish` (K = 2 recovery roots).

Policy triggers a cut when live bytes reach `FlushPolicy::bytes` (default `U / 2`), when the oldest live batch is older than `max_age`, and on park or fork.
`admit_bytes` refuses only when flushing falls behind.
`image_complete`: an `RootPublish` is admitted only if `∀ t, lastWrite_t ≤ flushed_t ≤ through`; otherwise it is refused at `admit` (`rtdb-fold`).

### 2.4 Bounded catalog (`rust/crates/fold/src/catalog/{publish,pages}.rs`)

```text
TableCat := { live: Name ⇀ LiveFile,   -- LiveFile = the published proto File descriptor; FileMeta is derived from it
              life: Name ⇀ (Pos, Option<Pos>), flushed: Pos,
              last_write: Pos, last_erase: Option<Pos>, floor: Pos, retired: Option<Pos> }
```

* `publish.rs`: the bounded fold of `Publication`, `Removed`, batch touches and ERASE per 3-storage-engine §2.8, with `decide` returning `Applied | AlreadyApplied | InputNotLive | TailMismatch | ErasedSincePlan(e) | InvalidErasureWitness | OutputNotFresh | RemovedLive(name)`.
  The `applied` list and the `erased` list are deleted.
* `pages.rs`: the paged Merkle catalog.
  The top page holds fold metadata (`intake_hw`, `history_floor`, `armed`, `t_through`), the references of the schema and stats pages, the roots of `rtdb$batches` and `rtdb$receipts`, and per table oid the `TableCat` scalars plus the digest of its leaf subtree.
  The schema page holds each table's oid, name, slug and column types, and the name-bearing part of `FoldMeta`.
  The stats page holds each table's row count and the marks of its sketch drops and changes; each table's per-column HLL sketches live in a sketch page of its own, which the top page names by the digest of its sealed bytes as stored, and no other catalog page holds a sketch.
  Leaf pages hold `live`/`life` entries paged by `(table, IID partition prefix)`.
  Every page has a fresh name; edges carry digests; `σ_cat` is the top page's digest.
  A flush or `Publish` rewrites only pages on the paths of changed keys.

```rust
pub struct BoundedCatalog { /* top page + per-table TableCat scalars; leaves through PageCache */ }
pub struct PageCache { /* LRU of decoded leaf pages, bounded by the database's cache share */ }
pub struct CatalogDelta { pub pages: Vec<(ObjectName, Bytes)>, pub top: Digest }
impl BoundedCatalog {
    pub async fn install(root: ObjectRef, store: &Arc<dyn ObjectStore>, cache: Arc<PageCache>) -> Result<Self>;
    pub fn decide(&self, at: Pos, p: &Publication) -> Decision;
    pub fn step(&self, at: Pos, e: &CatalogEvent) -> Result<Self, CatalogRefusal>;
    /// Loads the table's leaf pages into the cache if absent; the TrieCatalog view for scans and point reads.
    pub async fn tries(&self, table: &TableRef) -> Result<Arc<TableTries>>;
    pub fn l0_count(&self, table: &TableRef) -> u32;
    pub fn write_delta(&self, since: &BoundedCatalog) -> Result<CatalogDelta>;
    pub fn top_digest(&self) -> Digest;
}
```

`TrieCatalog` survives as the per-table file view handed to scans (`TableTries`); it is no longer the persisted root.
`BlockCatalog`, `TableBlock`, `block_key`, `BlockBoundary`, `BlockUploaded` and `TriesAdded` are deleted; compaction publishes `Publish{inputs, outputs}`, and GC appends `Removed{names}`.

### 2.5 Reads during resolve (`rust/crates/fold-persisted/src/persisted/read_set.rs`)

Resolve is synchronous and deterministic over a prefetched read set, as in Calvin: the writer first computes what a request reads, fetches it asynchronously within its reservation, then decides.

```rust
pub enum ReadKey {
    Point { table: TableRef, iid: Iid },                 // every version of one entity
    Range { table: TableRef, lo: Vec<u8>, hi: Vec<u8> }, // Store key ranges and index-key ranges
    Count { table: TableRef, range: CountRange },        // count constraints: an aggregate, not rows
    Receipt { namespace: Option<[u8; 32]>, key: Vec<u8> },
    BatchTime { pos: u64 },                              // time_map::lookup
}
pub struct Admission { /* holds the MemoryReservation taken at admit_bytes */ }
pub struct ReadSet { /* ReadKey -> fetched events / count / receipt / time, all charged to the Admission */ }
/// Head reads use class = Live ∪ L0 ∪ Current; older exact cuts read with the system-time cap.
pub async fn prefetch(head: &HeadState, keys: &BTreeSet<ReadKey>, at: Cut, admission: &mut Admission) -> Result<ReadSet>;
```

* Point reads go live index → the L0 files whose iid prefixes admit the iid → one Current file per level, all through the scan's own pruning.
* A read set that would exceed its reservation refuses `Overloaded{UnpublishedBytes}` before any effect; a request's read set is a stated per-transaction limit.
* Requests whose reads depend on earlier reads (derives, address-close folds) resolve in rounds: resolve reports `NeedReads(keys)`, the writer prefetches and re-runs; each round is charged to the same admission.
* Whole-table predicates (`Unchanged` over a table region, `require_history_conforms`, index declarations over existing rows) become `Range` reads over the table's key range; their cost is the range read, bounded by the per-transaction limit.

```rust
// rust/crates/fold-persisted/src/head.rs
pub struct HeadState { pub snapshot: Snapshot, pub catalog: Arc<BoundedCatalog>, pub meta: Arc<FoldMeta> }
```

`FoldMeta` holds the bounded writer metadata that today lives in `BranchIndex`'s non-row maps: table definitions, custody groups and placements, store-writer fence and handoff, scoped holds, lineage.
Each map has a typed budget (G20) and refuses `Busy` when full; anything that grows with rows moves to a system table.

### 2.6 System tables

| Table | IID | Rows | Replaces |
| --- | --- | --- | --- |
| `rtdb$batches` | order-preserving encoding of `pos` | `{pos, t, labels}` per batch, written by the flush from the tail | `BranchIndex.times` |
| `rtdb$receipts` | `hash(namespace ‖ key)` | `StoredReceipt` | `TransactState.receipts` |

`time_map::lookup(pos)` (`rust/crates/fold-core/src/temporal/time_map.rs`) answers from `LiveIndex::batch_times` above `flushed`, otherwise by a predecessor point read in `rtdb$batches`.
Receipt redaction on ERASE is an ordinary update of `rtdb$receipts`.

### 2.7 Transactions (`rust/crates/tx`)

`TransactState` becomes:

```rust
pub struct TransactState { head: HeadState, pending: Option<Pending>, pending_erasure: Option<TxKey> }
impl TransactState {
    pub fn read_keys(&self, request: &Transact, scope: Option<&LabelScope>) -> BTreeSet<ReadKey>;
    pub fn resolve(&self, request: &Transact, reads: &ReadSet, position: u64, now: Timestamp,
                   features: &[&str], claims: &dyn ClaimVerifier) -> Result<Resolved>;
    pub fn apply(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>>;
}
pub enum Resolved { Decided(Resolution, Arc<StagedWrite>), NeedReads(BTreeSet<ReadKey>) }
```

* Effects become writes on a `TransactionBuffer` over `HeadState::snapshot` plus the in-flight `StagedWrite`s (`Snapshot::with_staged`); the pipeline's speculative state is that list, not a cloned index.
* Receipts are written to `rtdb$receipts` in the same `StagedWrite`; retry lookups read them through the `ReadSet`.
* In-database branches are deleted (OD-ST2): `Fork`, `Renew`, `Drop` and `merge` refuse `Unsupported` with code `rtdb/branches-retired`; `"branches"` leaves `FEATURES`. Forks are EG-W4 sharing forks.
* `RowImage::expires_at` becomes a put interval followed by a delete interval at write time; `written` is the `_rtdb_written_basis` column; custody payloads are encrypted cell values.

### 2.8 Reads by serving (`rust/crates/node`, `flight-sql`, `server`)

* At the head: `HeadState::snapshot` (live index plus current catalog), handed to the query engine as `DatabaseSnapshot { partitions: vec![snapshot] }`.
* At an old cut: the snapshot of the current catalog with `with_system_time_cap(t_c)` (`t_c` from `time_map::lookup`), plus log slices above the reader's root; no per-cut snapshot is built and there is no `SnapshotCache`.
* Label visibility (π_L) is a scan-time filter: a row version is visible iff `Visibility::label(cells) ∈ scope.labels`; the projected basis of a cut is the number of visible batches at or below it, counted in `rtdb$batches` by its `labels` column.
* Change feeds (`changes`, watches) read `rtdb$batches` and the files of `(since, cut]` below the trim floor and the log above it (W3-10).

### 2.9 Open

Every open, follower catch-up and promotion is: read the newest `RootPublish` at or below the head, `BoundedCatalog::install(root)`, then replay the log from `through + 1`.
The replay tail is at most `U` bytes (TB-1), so open time and memory do not depend on data size.

### 2.10 Log records (`rust/crates/format/src/log_record.rs`)

`Record::Checkpoint` and `Record::RankedCatalog` are deleted.
`Record::Publish(PublishRecord)` (the `proto::Publication` with full `File` descriptors, built by `Record::publish(&kernel::Publication, Vec<publication::File>)` and read back with `PublishRecord::into_parts() -> (kernel::Publication, Vec<FileMeta>)`; `ChainedBody::Publication` carries the same record), `Record::RootPublish(kernel::RootPublish)` and `Record::Removed { names: Vec<ObjectName> }` are added; `Record::Tx` is the batch.
Manifests (`Manifest`, `ReservedManifest`, `VerifiedManifest`) are deleted; the catalog root replaces them.

## 3. Shared types

### 3.1 Errors (`rust/crates/store`)

```rust
pub enum OverloadCause { UnpublishedBytes, CompactionBacklog }   // re-exported by rtdb-fold-core::catalog::pressure
impl Anomaly { pub fn overloaded(cause: OverloadCause) -> Self; pub fn overload_cause(&self) -> Option<OverloadCause>; }
```

### 3.2 Kernel (`rust/crates/budget/src/kernel.rs`)

* `Entry::Removed(Removed { names: Vec<ObjectName> })`, a non-batch entry folded only by the catalog.
* `RootPublish` gains `t_through: Time`.
* `format` gains `TryFrom` both ways between `kernel::Publication` and `proto::Publication`, and a proto `Removed`.

### 3.3 Point lookup (`rust/crates/format/src/trie/metadata.rs`, `rust/crates/format/src/bloom.rs`)

```rust
pub fn select_point_pages<'a>(pages: &'a [PageSummary], iid: Iid) -> Vec<&'a PageSummary>;
// PageSummary gains iid_filter: Option<Bloom>, built and probed through one position function:
pub fn value_positions(iid: &Iid, bits: u32) -> [u32; K];
```

## 4. Lanes for this cutover

| Lane | Owns | Builds |
| --- | --- | --- |
| foundations | `types`, `format`, `trie`, `temporal`, `fold` | §3, §2.6 `time_map`, `image_complete` in `fold::install` |
| catalog | `index` (all of it) | §2.1, §2.2, §2.4, `HeadState`, `FoldMeta`; deletes `branches*` last |
| reads | `query` | §2.5 `ReadSet`/`prefetch`, scan-time π_L filter; deletes `branch_snapshot.rs` |
| tx | `tx` | §2.7 |
| engine | `replication`, `maintenance` | §2.3 `flush.rs`, default-mode driver on flush cuts and `admit_bytes`, open per §2.9, compaction and GC as `Publish`/`Removed` |
| writer | `db` | the Multi switch: `db/src/multi/flush.rs`, admission, open per §2.9; deletes X2–X4, X15 |
| serving | `node`, `flight-sql`, `server`, `multi`, `search` | §2.8 |

The ST-15 absence gate holds at the end: `git grep -n 'BranchIndex\|hydrate_cold_sql\|RunPack::build\|LOG_CHECKPOINT_RECORDS\|branch_snapshot' -- rust/crates` is empty.

## 5. Where `branches` types go

Every lane uses these paths; the catalog lane creates them.

| Today | After |
| --- | --- |
| [`BranchCut { basis, system_time }`](https://github.com/bijectionhq/rtdb/blob/347d99dc19f48e671dcd15e5e10dd7e63616b51b/rust/crates/fold/src/branches.rs#L33) | `rtdb_value::coord::TimedCut { basis, system_time }` |
| [branch Store module](https://github.com/bijectionhq/rtdb/blob/347d99dc19f48e671dcd15e5e10dd7e63616b51b/rust/crates/fold/src/branches/store.rs) (`KeyRange`, `StoreRead`, `StorePage`, `StoreWriterClaim`, `StoreWriterHandoff`, derive helpers) | retired with the Store v1 exit at format 245 |
| custody, store-writer, scoped-hold, lineage and definition types in `branches.rs` and `branches/**` | `rtdb_fold_persisted::meta::*`, same names, held by `FoldMeta` |
| `visible_version`, `project` (`branches/visibility.rs`) | unified into `rtdb_fold_core::temporal` (`project_label`) |
| `RowImage`, `BranchEvent` | deleted: rows are `StoredEvent` (`rtdb_format::data`) |
| `BranchIndex`, `BranchView`, `BranchData`, `BranchEffect`, `Branch`, `MAIN_BRANCH`, `At`, `Layer`, `VisibleHistory` | deleted |
| `BranchEffect::{Write, Erase, Declare}` | `TransactionBuffer::{put, delete, erase, declare_table}` |
| other `BranchEffect` variants | `FoldMetaEffect` in `rtdb_index_meta`, applied by `FoldMeta::apply` |
| `the former v1 basis and main-branch exports` | `Basis` stays; `MAIN_BRANCH` is deleted |

## 6. Entry points for park and wake

Other lanes call storage only through these names on `MultiDatabase` (`rust/crates/writer`).

```rust
/// Runs flush cuts until image_complete holds at the head, then appends a second RootPublish at the same `through`.
/// Admission refuses new batches with `Busy rtdb/parking` while it runs.
pub async fn park(&mut self) -> Result<Parked>;
pub struct Parked { pub through: Pos, pub root: ObjectRef, pub publish_at: Pos }
/// Wake and failover go through `open_writer` (§6.1): install the root the seal won, then replay the segments above it.
```

### 6.1 The writer on the head register (IDEAL draft 4 §2, SPEC r4 §3)

```rust
/// A Hot head this node's CAS installed. `root` is the Cold head it woke from, or on a failover what `Won::failover`
/// finds; `tail` the fenced segments holding the records between `root` and `segment`, oldest first.
pub struct Won { pub log: Arc<dyn Log>, pub db: DbId, pub version: HeadVersion, pub segment: SegmentId,
                 pub root: ColdImage, pub tail: Vec<SegmentId> }
/// From the `Hot{segment, writer, genesis}` head the CAS returned, walks `Log::genesis` predecessors down to the newest
/// root object (`newest_cold`).
impl Won { pub async fn failover(log: Arc<dyn Log>, store: &dyn ObjectStore, db: DbId, won: Versioned) -> Result<Won>; }
pub async fn open_writer(&mut self, won: Won) -> Result<Pos>;
/// Stops, flushes, fences its own segment and cuts a root exact at the recovered end.
pub async fn park_cold(&mut self) -> Result<ColdParked>;
pub struct ColdParked { pub cold: ColdImage, pub due: Vec<Due> }
/// seal(Cold { root, through }); on TailBeyondRoot { end } it folds to `end` and seals again, at most three times.
pub async fn seal_parked(&mut self, parked: ColdParked) -> Result<Versioned>;
/// A parked database's restore: one CAS to a catalog-only root, on a database with no writer.
pub async fn restore_cold(&mut self, log: &dyn Log, db: DbId, time: Timestamp) -> Result<(Versioned, Restored)>;
/// A fork child's Cold head: from a hot parent's fork point, or from a parked parent's root with its edge opened first.
/// `ForkPoint.depth` and `ColdImage::depth()` track forks since the last materialized ancestor.
impl ForkPoint { pub fn cold(&self, parent: Uuid) -> Result<ColdImage>; }
pub async fn fork_cold(&mut self, parent: &ColdImage, child: &str, cap: Option<Timestamp>) -> Result<ColdImage>;
/// Written by the child's creator before the child's head: the child's root object at position zero.
pub async fn put_birth_root(store: &dyn ObjectStore, child: Uuid, cold: &ColdImage) -> Result<()>;
/// Fresh reads for a reader: the head's segment's query.
pub fn read_fresh(&mut self, probe: FreshProbe);
```

`Log` is `rtdb_log::keeper::log::Log`, the local mirror of Logkeeper's phase 1+2 API.
A writer appends only to the segment of the head it observed its own CAS install.
A hot restore is `restore_to`, an append under the writer with no seal; to park afterwards, run `restore_to`, then `park_cold`, then `seal_parked`.
Every root is also an object `db/<db>/roots/<through>` carrying `last_masking` and the fork depth, written and tagged before the `RootPublish` that names it, and `newest_root(store, db)` finds the newest by one listing.
A fork child's `ForkRoot` is its object at position zero, so `newest_cold` finds every root a head ever held, which a genesis names by digest alone.
`due` kinds are `rtdb_cell::registers::due::DueKind`: a parked database owes `Erasure`, `Sweep` and `Collect`; `Dispose` is armed by a drop.
A writer trims its log at least once an epoch from its periodic `flush`, with no timer.

## 7. One position space

Every batch of a database is ordered by its log position, and its transaction id is that position: `tx_id = Pos`.
This holds for source SQL writes, native decisions and external intake alike, in both modes.
Flush tails, `last_write`, `flushed`, `through`, `LiveIndex::freeze`/`absorb` and `HeadState::step`'s `hi` are all positions in that one space, so a flush tail absorbs exactly the rows it names.
No second counter (serving position, source position, block index) orders writes; `BlockIndex` and `NO_BLOCK` are deleted.

## 8. Fold metadata is part of the root

`FoldMeta` is persisted in the catalog's top page (a metadata subtree under it when large), its definitions, attached databases and pin names in the schema page, and restored by `BoundedCatalog::install`, so every open, wake and follower catch-up resumes the same custody, store-writer, scoped-hold, lineage and definition state.
`RootPublish.fold` is `σ_cat` over the top page digest and the fold metadata (intake high-water mark, history floor, armed keys), never the bare root digest.
The flush writes the `rtdb$batches` rows `{pos, t, labels}` of its tail from `FrozenLive::batches()`.
Reads never take an admission from `U`: a serving read reserves from its own read budget.

### 7.1 Reserving the position

The leader is the only sequencer of its database's log.
Every record it appends (a resolved batch, a NoOp, a `Publish`, a `Removed`, an `RootPublish`, a control record) takes its position from one `Sequencer::reserve() -> Reservation { pos }` before the work that depends on that position starts.
A batch reserves when its resolution starts, so its staged rows carry `tx_id = pos` from the beginning.
The appender writes reservations strictly in `pos` order through a reorder buffer: a completed reservation waits until every lower position is completed or abandoned.
An abandoned reservation (a refused, failed or cancelled resolution) is completed as a NoOp at its position, so the log never has a gap and never reorders.
Admission (`admit_bytes`) runs before `reserve`, so a refusal consumes no position.
In the Multi writer the log `Lsn` is already reserved this way (`Append { at: Lsn }`); default mode adopts the same sequencer.
`FoldImage.intake_hw` is the external-source cursor only; the root's transaction id is `through`.

## 9. Fork and restore at any point in the history window (EG-W4, notes for SPEC r3)

`MultiDatabase::restorable_range() -> Result<RestorableRange { from, through }>` gives the system times a database can be forked or restored at, through its head system time.
`from` is the later of the read floor and the time of the first batch at or above the store history floor, so a restore at `from` never refuses its own point.
It reads the folded head and its batch times, with no flush and no hold.
`MultiDatabase::fork_point(time) -> ForkPoint { at, root, cap }` flushes and holds the newest root, as `retained_root(None)` does, and returns `cap = Some(time)` when `time` is below the root's head.
It refuses `rtdb/basis-retired` below `from`.
The control plane writes the point into the child's genesis and then pins it with `fork(child, at)`.

The genesis `ForkOrigin` gains `cap: Option<i64>`, in microseconds, which is `Timestamp`'s encoding; `None` is an uncapped fork at the root.
`Forked { parent, at, root, cap }` repeats it, on wire `Fork.cap` (optional int64, tag 4).
A fork child's first writer records the birth root's cap in `Forked` (`open_writer`).

The child resolves the cap to the parent's last batch at or before it by bisecting the root's `rtdb$batches` times, and builds its fold metadata with `FoldMeta::fork_child` at that cut.
Its definitions and custody groups are those set by the cut.
Custody placements used, the store history floor and last reading, and the format floor are unversioned, so it takes the root's.
The store floor never drops below what the root's files hold, which is why `from` respects it; the last store reading only keeps the child's store clock from going back, and the child's own readings are later than the root's anyway.
`FoldMeta.fork_caps` records each cap, `ForkCap { at, position, system_time }`, and a grandchild keeps its parent's caps beside its own.

A file is an ancestor's when the child's catalog admitted it at or before a cap's `at`, and it is read under the lowest such cap.
The cap goes by origin, and the child's own files are never capped.
Compaction drops an inherited input's events above its cap as each page decodes, before every other merge rule.
A capped file above level 0 that no merge takes is rewritten alone at the next epoch.
Reads apply the cap per event, from the fork's first record: `CatalogTrie.fork_cap` carries it, and `CatalogTrie::hides` skips an assertion above it, never an erase.
The scan, primary point reads, entity-history reads, transaction reads (`ReadSet`) and both change feeds skip hidden events before temporal resolution, so a point read continues to the older version.
Buffer-pool pages stay keyed by file and shared with the parent: the filter runs in resolution, never on a cached page.
Page and file statistics over hidden events only widen, but a capped file's recency counts versions its hidden events closed, so a capped file's summaries carry no recency and selection prunes nothing by time while one is current.
Derived indexes stand aside while the view is capped (`TrieCatalog::fork_capped`), and relation adoption refuses a capped source.
`ForkMaterialized { at }` (wire tag 32) is background cleanup: the writer appends it after a job or a reclaim pass leaves no inherited file.

A restore is in place: `MultiDatabase::restore_to(time, keep_undone: Option<String>) -> Result<Restored { cap, at, root, kept: Option<KeptFork { child, name }> }>` and `last_restored() -> Option<Restored>`, which the agent's `Holding::restore_to(as_of_micros, keep_undone: Option<String>) -> Restored { cap, at, root, kept: Option<Kept { db_id, name }> }` calls.
It fences itself: it runs under the writer's own epoch with the database held throughout, flushes and publishes the head (`fork_point`), and appends `Restored { cap, position, at, root, kept }` (wire tag 35), classified as masking.
`keep_undone` names the fork that keeps the undone head: its database id is derived from the database, the name and `at`, and folding the same record pins the head's root for it, so no kept fork exists without its name and two restores keeping one name keep two forks.
A retry of a restore that landed reads the kept fork from `last_restored`.
The writer refuses `rtdb/name-taken` when an earlier restore's kept fork, still pinned, holds the name; the control plane checks every other database's names when it binds the name, and creates the kept fork's log from the basis `{parent, at, root, cap: None}`.
It needs the writer, so the agent seals the writer epoch after it.
A restore cannot be undone; the kept fork can be read.
Folding it applies `FoldMeta::restored`: definitions as set by the cap, custody groups created after the cap dropped unless revoked or released, every revocation, transfer, release and grant kept, a `ForkCap` at the record's position so every file admitted before it reads under the cap, and a `Restore` kept for the change feeds (the newest `MAX_RESTORES`).
Folding it also advances the catalog to the record's position, so the root published after it plans from there, and the writer refuses only a compaction publish planned at a catalog position below the record, whose job read the files uncapped.
`restore_to` appends the record only from a `FlushedPoint`, the head `flushed_point` leaves flushed into its published root with the database held, so replay's `rtdb/restore-unflushed` refusal never meets a record the writer wrote.
The feeds mark the first batch above a restore with it (`ChangedBatch.restored`, `AppliedBatch.restored`, `ChangeGroup.restored`), and refuse `rtdb/feed-restored`, carrying the cap, to a consumer resuming inside what it undid.
Over Flight, a metadata-only frame whose `app_metadata` is `ChangesFrame { restored: ChangesRestored { position, cap_micros, at } }` precedes that group's rows, and is sent for a progress-only request too.
The lifecycle's `RestoreAt` and `Restore` requests are the control plane's, over `Holding::restore_to`.

`MultiDatabase::pin_time(name, time, expires)` appends `HistoryPin { name, time, expires }` (wire tag 33), folded into `FoldMeta.pins`, and `release_pin(name)` appends `HistoryPinReleased` (tag 34).
`expires` is brought within 35 days of `time`, a pin stops holding once the folded head reaches it, and `FoldMetaLimits.pins` (64) bounds the map.
A pin holds the read floor (`fold_publish` lowers its target to the oldest pin), the compaction horizon and the Store purge floor, so `fork_point(pin time)` works while it holds.
There is no export: `rtdb.admin.v1.ExportCheckpoint` and its `export_pin`/`open_export` read lease are deleted, and a copy kept longer is a fork.
The held bytes are not counted apart: what a pin keeps lies in historical files, which owned usage already reports as history bytes, and there is no storage admission to charge them to.

The child's ancestor cursor starts at the cut's position.
So the child applies every parent erasure notice after the cut, those inside the pinned root included, whose markers the cap hides.
`Ancestor.start` records where each cursor began, and a capped fork rewinds every inherited ancestor cursor to its start.

## 10. Decided, after M4

Decided by the owner on 2026-12-03.
Nothing in this section is implemented unless it says so; the specs are `verification/kernel/6-erasure.md` §2.0 and `allium/rtdb-multi.allium` (deferred specifications).

### 10.1 Family-wide erase

The default erase covers the issuing database and all its descendants, through the issuer's erase ledger and its erase job.
A family-wide erase is one verb that erases a subject in every database of the lineage family: its ancestors, its siblings and their descendants.
It requires the lineage root database's authority, so a test fork can never erase production: the adapter's `FAMILY` erase refuses `Forbidden` from any other database.
The declared successor of a lost root holds the root's authority, since every ancestor it has was declared lost and succeeded by it.
It is the default erase issued by the lineage root, whose descendants are the whole family.

### 10.2 Pins

No history pin outlives `W_max`, the 35-day maximum history window; the fold refuses a longer one with `rtdb/pin-out-of-window`.
Long-term snapshots are parked forks: ordinary databases, billed for the bytes they keep, reached by erasure as descendants, and never holding the parent's floor.
A fork edge is the child's own reference to the files it reads, not a history pin: it holds neither the parent's history floor nor its compaction horizon (`compaction_horizon`, `rust/crates/tx/src/replay.rs`, reads history pins alone).
In substance it is the child's data.
It lasts as long as the child needs it, until the child's own registered root takes over the reference or the child is disposed.
Erasure reaches it: the parent's erases by descent, the child's own by the child's condemnation of the inherited files its rewrite supersedes.
It is billed to the child: a parked fork's bytes include the inherited files its basis pin holds.
Nothing counts any database's bytes for billing today, so this lands with the billing of parked forks.

### 10.3 Erasure verification

Scheduled right after M4.
An erasure is not complete until a targeted check passes: the catalog's IID prefixes locate the candidate pages and objects, and each is decrypted to confirm the IID is absent.
Only then may old keys be destroyed or the erasure be marked complete.
A miss is an incident, raised while δ_e still has weeks left.
A weekly sampled sweep covers every reachable page.
Each locator gets a property test.

### 10.4 Roadmap after M4, in order

Design: Logkeeper `endgame-ideal/IDEAL.md` draft 4 §6.

1. Shared-keyring successors: replacement pages are recorded in the keyring every fork reads through, scoped by lineage.
   This replaces erasure notices, notice cursors, inherited deadlines and fork wake-ups.
2. Per-erasure verification (§10.3).
3. Page-level keys derived from a GGM seed per publication, with puncture replacing the destruction of a whole generation.

## 11. IDEAL draft 4, items 5b and 8

Design: `endgame-ideal/IDEAL.md` draft 4 §4, §5, §7 and the L8 format law.
Each entry lands with the change it describes.

### 11.1 Stale outputs are refused at publish (§4)

The catalog refuses every publication planned before its table's latest erase, or consuming or extending a file admitted before it, unless it witnesses that erase.
The check is shape-agnostic, so ordinary compactions, horizon rewrites, cap rewrites and re-seals all go through it; a re-seal takes only untainted files and plans at its root's `through`, so it never needs the witness.
Derived publications now take the same check: they cannot carry a witness, so one adding files over tainted data is refused, and the artefact and search lanes treat that refusal as an outcome and plan again over the erasure rewrite's output.
Per table is enough: an erase names entities of particular tables, and a publication only rewrites one table's files.

### 11.2 Fork order (§7) and the collection race (§5, T4)

A fork opens its edge in the parent's lineage manifest, `lineage/<parent>` in the domain store, by compare-and-swap, and only then reads its root: `MultiDatabase::fork_root(parent_root, child, from)` for an awake parent and `MultiDatabase::cold_fork_point(parent_root, child, from)` for a parked one do both, so the order cannot be broken from outside.
A child inherits the parent's newest root whose system time reaches the cut, read as of the cut: a parked parent's root, or an awake parent's newest retained root, or else one its writer flushes through the head while it keeps writing.
Its head is adopted on Logkeeper's `RootBasis::Fork` naming the parked root, or the root an awake parent's head continues.
The lifecycle closes the edge once the child binds or aborts, and on a refused root; a disposal sweeps the manifest.
Collection still walks every database's registered roots, a superset of the walk through edges §5 describes, so T4 holds with edges listed after the deletions are computed; a collector that walks only a database's family through its edges, for L9, is a later step.

### 11.3 Collection order (§5)

The pass computes what it would delete, the candidate ledger's due set, before it walks the roots registered since, and every fork opens its edge before it reads its root (11.2).
Its walk covers every database's registered roots, so every descendant, through ended databases whose pins wait for their children, is covered without following edges.
The one deletion of something a current root names is an erase's condemned copy, from its destroy time, and only when no database outside the eraser's family reaches it: T4 holds for every other file.

### 11.4 The format gate (L8)

A member advertises `reads_up_to`, the highest record and page format its build reads, in place of a configured list; the `--formats` flag is gone.
`rtdb_cell::records::PoolSnapshotRecord::format_minimum` (and `rtdb_cell::membership::pool::PoolMembership::format_minimum`) is the lowest `reads_up_to` over a pool's unexpired members, whatever their role or state.
`rtdb_writer::FormatGate::pool_reads()` is the port a writer asks.
`rtdb_cell::databases::writer_storage` installs the pool format gate alongside its commit-time obligations and directory registers.
A writer raises its log's floor only once the gate admits the build's format, and otherwise refuses the writer epoch `rtdb.fold/format-gate-closed` (Busy).
Every on-disk encoding change raises `rtdb_format::FORMAT_VERSION`, and with no backward compatibility the lowest format a build reads is the one it writes.
The register of formats:

| Format | Brought |
| --- | --- |
| 1 | iids derived without a key; refused. |
| 2 | keyed iids; refused. |
| 3 | tagged sealing handles, roots written before their `RootPublish` and carrying the fork depth, log entries whose signed header folds the previous append's keeper-witnessed interval and acks, root objects and `Cold` root bytes in root format 2 (any `ColdRoot`, with the fork depth and a `ForkCut` of `Head`, `AsOf` or `DeclaredLoss`), `ColdImage` and catalog-only park roots, the sealed schema and stats pages, salted directory pages, no entity directory, a collection registry without tombstones, 4-byte iid prefixes in file summaries, and transactions carrying entity ids; refused. |
| 4 | meta-file value blooms and stats-page column sketches hashed under the lineage's stats seed (`StatsSeed`, HKDF label `rtdb/stats/v1`) rather than the unkeyed JVM seed; refused. |
| 5 | fold metadata naming custody placements, custody reservations and scoped holds by table oid and keyed iid, and their commitments binding the row by its iid; log entries whose signed header folds every not yet folded append's keeper-witnessed interval and acks, each named by the last position its append committed; the `Beacon` log record (wire tag 36); and timed Store effects that are pending until their terminal; refused. |
| 6 | catalog top pages stored as `catalog/<database id>/<seq>-<hex(ObjectNameKey::name(σ_cat))>`, the digest keyed by the lineage's object-name key rather than in plaintext; refused. |
| 7 | erasure notices naming their tables by catalog oid and their subjects by keyed iid, and transactions carrying an erase by iid; refused. |
| 8 | fold metadata naming a restore's kept fork by its id alone, the fork's name held in the sealed schema page with the other named state; refused. |
| 9 | root objects and `Cold` root bytes in root format 3, whose empty root and `ForkRoot` carry the history window the database is born with, and every database's birth root written as its root object before its head; refused. |
| 10 | `store.keys` nominations stored under their key's keyed iid rather than its first 16 bytes; refused. |
| 11 | catalog page format 5, whose schema page records the oid allocator's high-water mark, and oids that follow transaction order and are renewed when a dropped table is redeclared; refused. |
| 12 | stats pages that fold each flush's row counts, column types and column sketches as its `Publish` is folded; refused. |
| 13 | stats pages whose table loses every column sketch when an erase of it is folded, and gains none from a flush tail that began before that erase; refused. |
| 14 | retirement records under `collection/retired/<db>/<at:020>-<root digest prefix>` (JSON, record format 1: `at`, `root`, `retired`, `added`), lineage manifests carrying `parent` and `children` beside the fork edges, root registries recording which registered root is not yet published, and upload-tagged root objects (§11.13); refused. |
| 15 | `Publish` records whose publication names its table by the oid the table registry gave it (`table_oid`, field 11), never by name; refused. |
| 16 | sealed meta files whose byte-column statistics carry, beside the bloom, the least and greatest 64-byte prefix of the column's values on each page (`bytes.min`, `bytes.max`); refused. |
| 17 | `HistoryPin` records carrying the feed cursor a feed hold was taken from (`after`, field 4), and fold metadata whose pins carry it and the position of the record that set them; refused. |
| 18 | table slugs, and so every keyed object path under `tables/<slug>/`, that are the decimal oid the table was first registered under, never its name; refused. |
| 19 | root objects and `Cold` root bytes in root format 4, whose root of the database's own carries the Logkeeper log's chain digest at its `through` when a `Cold` head names it (a park's or a cold restore's) and none when a flush cut it; refused. |
| 20 | units sealed per page under their publication's keyring, whose header names the fork family's lineage, the keyring and the unit's object in it in place of a key generation; catalog page format 6, whose top page names no key generation; publications naming no keys; catalog pages written once under their publication's keyring; keyrings carrying per-page successors and punctures, patch objects holding replacement file descriptors, and the erase ledger's entries and pages in place of erasure notices; log records sealed under the keepers' epoch key of the appending pool, narrowed to the database, in place of a key generation; an erase armed by an `EraseRecorded` record (field 37) in place of `KeyRotate`, `KeyRetirement`, `GrantAnchor` and `GrantKey`, whose fields 6, 9 and 27 are retired; fold metadata whose fork ancestors carry no erasure-notice cursors and which keeps no successor cursors or grants; `σ_cat` as `rtdb.fold.catalog.v2`, without the armed key generations; refused. |
| 21 | compaction and rewrite outputs' sealed meta files whose schema metadata carries the union of their pages' column sketches (`rtdb.column_sketches`), and stats pages whose table regains, when a rewrite absorbing an erase is folded, the sketches its outputs carry; refused. |
| 22 | transaction records of version 16, which carry an adapter submission's submit frame beside the transaction, and receipts carrying the adapter outcome the frame records; refused. |
| 23 | derived-file records, search runs, term directories and derived retirements that name a definition by the ordinal its catalog row took from the oid allocator and an encoding (fields `definition_ordinal`, `encoding`), never by the index's name, whose `definition_id` field is reserved; artefact object keys `…/<kind>/<ordinal>~<encoding>-v<version>.bin`; ranked declarations carrying their ordinal; refused. |
| 24 | schema pages recording the ordinal the oid allocator gave each definition version as its write was applied, keyed by its catalog scope, `_id` and version; definition rows and ranked declarations that carry no ordinal; refused. |
| 25 | stats pages punctured by an erase job and replaced, for the issuer's subtree, by a successor on the page's own leaf naming a patch of the page without the erased tables' sketches; custody response admissions in the fold metadata whose `key_generation` is absent for a Multi read; refused. |
| 26 | root objects and `Cold` root bytes in root format 5, which carry no log chain digest: a `Cold` head's chain and its Logkeeper `RootBasis` (`Segment`, `Reroot`, `Empty`) are the one copy, against which a root is checked by digest and position; a cold re-root names the leaf digests of the records it folds; Logkeeper log format 7 (`82749f98`), whose fence replies are signed by keepers' CA-bound identities; refused. |
| 27 | erase selector records as one create-only object per issuer and key digest (`data/<domain>/erase-ledger/selectors/<issuer>/<sha256 of key>`) holding the selector's digest, where a directory of one empty object per digest stood; audit records (`data/<domain>/erase-ledger/audited/<issuer>/<position>/<sha256 of object key>`) naming each object an erase's audit read clean; refused. |
| 28 | root objects and `Cold` root bytes in root format 6, whose `ForkRoot` names the parent root object's digest and the parent's last masking position at the cut; fork children adopted on Logkeeper's `RootBasis::Fork` at the parent root's `through`, whose own log continues the parent's positions from there rather than from one; refused. |
| 29 | the `SketchesDropped` log record (field 38), naming each table whose column sketches it drops by oid with the latest inherited erase time it covers; catalog page format 7, whose stats page records on each table the position and erase time of its last drop; stats pages a reader reads through their successor only once punctured; refused. |
| 30 | root objects and `Cold` root bytes in root format 7, whose `ForkRoot` names the `through` of the parent root its head's `RootBasis::Fork` names, which may be below the root the child inherits; fold metadata carrying the offset from a fork child's log positions to its application positions; refused. |
| 31 | catalog page format 8, whose top page names each table's sketch page by oid and digest, a sealed unit of its own the erase job punctures without a successor, and whose stats page records on each table its sketch generation and holds no sketch; no stats page successor; refused. |
| 32 | catalog page format 9, whose top page names each sketch page by the digest of its bytes as stored, sealed, rather than of its plaintext, so a punctured page's digest confirms no guessed register; the writer stores sketch pages before it encodes the root, and every replica takes their digests from the root that names them; refused. |
| 33 | search tree locators, in derived-file records' stats and in search runs, that name the root by byte range alone (`v15:`/`v16:` then length, offset, metadata and body lengths), with no digest of the root's plaintext, term synopsis or inline root; the sealed unit a root is read from authenticates it; refused. |
| 34 | run index records (`RunIndex`) carrying the point prefix length alone, whose prefix and whole-file plaintext digests (fields 2 and 3) are reserved; a meta file is authenticated by its sealed frames and its publication's digest of its sealed bytes; refused. |
| 35 | publication summaries and trie details whose `TemporalMetadata` valid-time bounds are widened outward to a 35-day grain (`rtdb_format::catalog_time`), system-time bounds exact; summaries without `recency_upper` (field 4 reserved); search artefact stats carrying one lifespan section over the file's, widened to the same grain; refused. |
| 36 | column sketches whose cells register under SipHash-2-4, keyed by the 128-bit HLL key of the lineage's stats seed, of the cell's canonical unkeyed hash, and value blooms seeded from that seed's `rtdb/stats/v2` derivation; sketch pages and meta files of format 35 hold other registers and bits; refused. |
| 37 | `store.group_counts` rows and `CountGroup` effects naming each group by HMAC-SHA256, under the lineage's `rtdb/counted-group/v1` key, of its table, constraint and group key; format 36 rows held the group key itself; refused. |
| 38 | replica logs whose writer may append a `SketchesDropped` kernel record (`SequencedKernelRecord` field 11) naming each table by oid with the erase time the drop covers, before it cuts a root over a sketch page it cannot read; a format 37 reader has no such record; refused. |
| 39 | catalog page format 10, whose schema page records with each definition version the catalog row that put it, by relation and IID, and the system time a later event on the row ended it, and holds no version ended at or below the root's history floor; format 38 schema pages record ordinals alone; refused. |
| 40 | lineage manifests whose `born_of` names the parent and how the database was born of it (`Fork` or `DeclaredLoss`), in place of a bare `parent`; with the parent's `children`, that record is the only loss link, so a declared-loss successor's birth `ForkRoot` retires like any other birth root; refused. |
| 41 | the IDEAL §12 vocabulary on the wire and in error codes: a root's publication is `RootPublish` (`Record::RootPublish`, `ChainedBody::RootPublish`, proto `CheckpointPublish`), its errors `rtdb/publish-*` and its admission limit `unpublished_bytes` (`rtdb/overloaded-unpublished-bytes`, `OVERLOAD_DIMENSION_UNPUBLISHED_BYTES`); refused. |
| 42 | erase-job uploads tagged `tags/<issuer>/erase-pending/...` until the job's keyring swap names them, then `tags/<issuer>/erase-named/...`; a format 41 collector would read neither as a tag; refused. |
| 43 | the IDEAL §12 vocabulary on disk: the single appender is the writer (`rtdb/*writer*` error codes, the adapter's `NotWriter` refusal, the SS8 grant's `writer_attempt` control column), and a unique key's holding entity its occupant (the owned-unique `occupant` column); refused. |
| 44 | the masking `Punctured` log record (wire field 39: issuer, erase position), which a writer appends for each erase of its chain whose job punctured, and the erase ledger's `punctured/<issuer>/<position>[/<database>]` records; a format 43 reader has no such record.; refused. |
| 45 | erasure patches named `data/<domain>/patches/<issuer>/<position:016x>-<id>`, so that a file's successors name the erase that condemned it; a format 44 patch name carries no position; refused. |
| 46 | the IDEAL §12 vocabulary on disk: the database's record stream is its log (`rtdb/log-*` error codes, the `log/LOG` and `log/REPLICA_LOG` paths, the `owned.*-log` labels other than the `owned.log` segment shared with Bijection's store, the epoch and record seal labels `rtdb/log/epoch/v1` and `rtdb/log/record/v1`, the adapter's `rtdb.adapter.v1.log` label, and every proto field named for it); refused. |
| 47 | written: the lineage manifest, the unrooted-publication manifest and the `roots/<database>` registry each lead with a format byte (1), which a reader checks before it reads the body and refuses at any other value (`rtdb/lineage-manifest-format`, `rtdb/unrooted-manifest-format`, `rtdb/root-registry-format`). |
| 48 | the IDEAL §12 vocabulary on disk: a database's history is named by its database id (`DatabaseId`, every `database_id` proto and JSON field, the `database-id` error codes, headers and paths, and the token claim `database_id`), the adapter messages' stale reserved field names dropped; refused. |
| 49 | unit envelope format 3: a unit's frames are its pages (`rtdb_columnar::page_layout`), a columnar file's schema, dictionary and record-batch blocks and footer, else 64 KiB runs, each page one keyring leaf, and a record-batch page split into one chunk per top-level column sealed under the page key's `chunk_key` for that column; the header carries a chunk table; a publication's `SealedUnder` records its unit's `pages` (field 4), which a reader requires; refused. |
| 50 | IDEAL §0 log and roots: the database's records go to the log as plaintext, sealed by the log client under per-segment keys (no RTDB epoch keys or record seal); a root object (format 8) carries its `RootBasis` (a `Committed` or `Sealed` checkpoint, a fork's or a re-root's); fold metadata drops `log_offset`, since a fork child's log positions are its fold's; refused. |
| 51 | a declared-loss successor's root names the database it succeeds: a cold root's empty variant carries an optional lost-database id (8 bytes, or 24 with it), and a `DeclaredLoss` fork cut carries the lost database's 16-byte id; fold metadata gains `succeeds_loss`; refused. |
| 52 | erase selection records as one create-only sealed object per issuer and key digest (`data/<domain>/erase-ledger/selections/<issuer>/<sha256 of key>`) beside the selector record, holding the keyed iids an adapter erase resolved to and those of its keys that named nothing, and the cut it resolved at, never an id; refused. |
| 53 | a field the positional (bincode) encodings reach is always written: a table definition's `erasable` (in a transaction record's effects and, CBOR, in fold metadata), an erase op's `permit_digest`, a custody response admission's `key_generation` and a fact close policy's `log_erasure` (in the canonical request); refused. |
| 54 | a `store.keys` nomination is stored under the keyed iid of its key's row in the store table rather than one derived for `store.keys`, so an erase of the row names its nomination by the same iid and the erase ledger, the erase job and its audit reach the key index; refused. |
| 55 | the erase job records each landing of punctures that no keeper witness judged as a create-only sealed object (`data/<domain>/erase-ledger/unjudged/<issuer>/<position:016x>/<landing>`), and `<landing>.judged` beside it once a later pass's witness judged it against `erase_by − L_KEY`; a format 54 job would leave a landing unjudged; refused. |
| 56 | fold metadata carries the log holds applied and not released (`log_holds`, by id: `from` and an optional `until`), so a root carries them and a writer opened from it keeps every hold; a format 55 root drops them; refused. |
| 57 | a catalog leaf records, for each file's lifetime, the database id whose catalog admitted it (`producer`), so that a fork or restore cap judges a file another database id admitted by its data-through and one of its own (a cap rewrite included) by its admission; refused. |
| 58 | a pending flush cut carries its writer's committed seal over its `FlushCut`, in a `CutSeal` log record (field 40) the writer appends once the `FlushCut` commits, so a writer after a failover builds the cut's `Committed` checkpoint from the predecessor's seal; refused. |
| 59 | the fold prunes a log hold once a folded keeper witness reaches its `until`, and an `Unhold` of a hold no longer held changes nothing; a format 58 reader would fault on an `Unhold` a format 59 writer appended after such a prune, and fold a different hold set; refused. |
| 60 | log holds are gone: the log has no `Hold` or `Unhold` record (wire fields 18 and 19), fold metadata no `log_holds`, and a covered segment drops whatever holds a database has, since a root is the pin; a format 59 log or root could carry a hold this writer would neither fold nor honour; refused. |
| 61 | a flush cut's root covers the committed tip `T` its `FlushCut` follows, not the `FlushCut` itself, and the `FlushCut` carries its writer's committed seal over `T`, from which any later writer checkpoints `T`; the `CutSeal` record (field 40) is gone; a format 60 reader would cut roots at the `FlushCut`; refused. |
| 62 | each database records its custody revocations under `erase-ledger/revoked/<database>/<position>`, which every descendant reads with its ancestors' ledgers and masks, and its writer revokes the group in its own fold; a format 60 node reads no such record, so a descendant it serves would read an ancestor's revoked unplaced rows; refused. |
| 62, masking marks | no format change: each database's writer advances `masking-mark/<domain>/<database>` in the directory's registers before acknowledging an erase or revocation, and a descendant lists an ancestor's ledgers only once its mark moves; a build of format 62 without marks acknowledges erases no mark names, so a pool runs one or the other, and a writer of the marked build opening a database advances its mark over everything its ledgers hold. |
| 63 | the JVM literal S3 key layout is gone: `S3JvmLiteralObjectStoreConfig` and the `keyLayout` YAML field no longer decode, and every S3 store spells its keys percent-escaped; a format 62 block could name a secondary database whose object store is the literal type, which this build cannot open; refused. |
| 64 | an adapter erase's first answer records the frame digest of its cut create-only under `erase-ledger/frames/<database>/<sha256(key)>`, which a retry answers from and whose presence without a receipt refuses the retry `KeyExpired`; a format 63 node reads no such record, so it would answer a retry with no frame identity or erase again under an expired key; refused. |
| 65 | a database's fold carries its external source's binding and cursor (`FoldMetaEffect::BindSource`, `AdvanceSource`), so the cursor forks, restores and erases with the database (`dev/doc/multi-external-sources.md`); a format 64 node would drop the cursor from a root it reads and ingest again from upstream's start; refused. |
| 66 | each file's summary lists the custody groups its rows hold (`Summary.custody`, field 7), each table's catalog top-page entry records the join of its live files' lists, and a custody revocation taints only the tables whose list may hold the group; a format 65 node taints every table at a revocation, so the two would fold different catalogs from one log, and its descriptors carry no list; refused, with catalog pages at page format 11. |
| 67 | fold metadata keeps the newest restore it drops past `MAX_RESTORES` (`evicted_restore`), from which a changes cursor below the floor learns the last restore it missed; a format 66 node drops the field when it rewrites a root, so a later `CursorExpired` would confirm no restore where one was folded; refused. |
| 68 | a classic node's source admissions are sealed under a key service generation, never under the raw admission key a format 67 node stored at `~rtdb-v1/<db>/source-admission-key`; a format 68 node refuses a source record sealed under that key as `rtdb/source-admission`, and a node with persistent storage and no key service no longer attaches default native serving |
| 69 | each adapter erase attempt records the head it commits above, create-only under `erase-ledger/attempts/<database>/<sha256(key)>`, before it transacts, and a retry with no receipt erases only once the log shows no transaction under its key since the first attempt; a format 68 node writes no such record and would erase again after a commit whose frame record never landed; refused. |
| 70 | a fork at a cut below its root, and a restore to a cut, fold each custody group with exactly the placements made at or before the cut (`CustodyGroup::placed_as_of`); a format 69 node keeps the placements after the cut, so the two would fold different custody state from one log; refused |
| 71 | an erase ledger entry names its scope and, for an erase by predicate, the digest of its request key, whose predicate is sealed under its own key in the key home at `erase-ledger/predicates/<database>/<digest>`; each database of the scope records its resolution of the predicate under `erase-ledger/resolved/<database>/<position>/…`; a format 70 node reads neither, so a descendant it serves would read its own rows the predicate names; refused. |
| 72 | a source binding carries `bound_at`, the position of the record that bound it, and `AdvanceSource` names the `bound_at` its batch was read under, so a batch read before a rebind is refused; the writer issues `BindSource` and `AdvanceSource` as its own transactions (`dev/doc/multi-external-sources.md`); a format 71 node decodes an `AdvanceSource` without `bound_at`, so it would misread a record this build appends; refused. |
| 73 | a custody revocation taints only the files whose custody index may hold its group, not every file of a table that may, and steps no table's `last_erase`; catalog pages at page format 12 record each table's outstanding revocations, which only a rewrite planned at or after the revocation with no output listing the group clears; a format 72 node would fold different catalogs from one log; refused. |
| 74 | the native checkpoint custody transfer is gone: fold metadata has no `custody_transfers` or `inherited_custody`, `FoldMetaEffect` loses `NativeCustodyTransfer` and `NativeDependentCustody`, and `Op` loses its two native custody tags, so every later variant of both encodings takes a lower tag; a format 73 log decodes those later records as other variants; refused. |
| 75 | each erase ledger entry records its issuer's source cursor at the erase (`Entry::source_cursor`), and the fold keeps `source_replay_below`, the furthest cursor any binding of the source read, so that a replay below an erase drops what the erase removed (`dev/doc/multi-external-sources.md`); a format 74 node drops both when it rewrites a root or an entry, so a later replay would resurrect an erased row; refused. |
| 76 | a file summary past its listed custody bound excludes the groups its writer filtered (`Summary.custody_excluding`, field 8), a publication records its plan's filter set (`Publication.filtered_custody`, field 12), and catalog pages at page format 13 record each table's exclusion and the revocation position a rewrite carried onto its outputs; an output of any group no longer clears a revocation, so a format 75 node would admit publications this one refuses and fold different catalogs from one log; refused. |
| 77 | a source cursor and position carry their phase: a Postgres position is `Snapshot { lsn, batch_seq }` or `Stream { lsn }`, a binding records `snapshot_until`, the high-water mark below which a partitioned log read from its start is a snapshot, `AdvanceSource` names the entities a stream-phase put reinstated against the erases that had removed them, and the fold keeps them as `source_reinstated` (`dev/doc/multi-external-sources.md`); a format 76 node decodes the old `Lsn { lsn, snapshot_completed }` cursor and drops both, so a later snapshot would resurrect an erased row or drop a reinstated one; refused. |
| 78 | each erase ledger entry records the `T_INFLIGHT` its erase was admitted under (`Entry::inflight_micros`), which its receipt states and every read that misses the erase is held to, and an erase by predicate that names no row of its issuer records `Effect::EraseScope` and an entry naming its table with no pages, which each descendant resolves against its own rows; a format 77 node cannot decode either, and would hold a missed erase to the cell's bound now rather than the one its receipt stated; refused. |
| 79 | a source can be rebound and unbound: a `BindSource` on a database that runs a source replaces its binding, and `UnbindSource`, a new writer-only `Op` and `FoldMetaEffect` variant appended after every other, stops it (`dev/doc/multi-external-sources.md`); a format 78 node refuses the rebind and cannot decode the unbind; refused. |
| 80 | an erase patches pages rather than replacing files (`dev/doc/erase-page-patch.md`): a successor on a data page's own leaf names a page of an Arrow IPC patch unit `patches/<issuer>/<position>-<id>.pages` of the same plaintext length, one on the first page of a metadata object names a CBOR metadata patch `….meta` holding a file with only the rebuilt metadata and run index, the patched pages are punctured alone and the metadata and derived files whole, and a reader's view of a file carries `SealedUnder.overlay`, which a published descriptor refuses; a format 79 node reads a page successor as a whole-file successor and decodes the patch as a replacement descriptor; refused. |
| 81 | ordered indexes are derived files: each maintenance pass publishes a pack, a derived file of kind `ordered-index` holding the pages it wrote and its checkpoint, recorded on the table's newest live tries with its span in the record's `stats`, and the out-of-catalog `ordered-index/v2/…` manifests, cleanup markers and pages are no longer written or read (`dev/doc/db.allium`: `OrderedIndexReplay`); a format 80 node ignores the packs and maintains its own `ordered-index/v2` tree outside the catalog, which no collection, erasure or fork reaches; refused. |
| 82 | a CBOR metadata patch `….meta` records, beside the file holding the rebuilt metadata, a file holding the derived files of the view it was built over (`MetadataPatch.dropped`), and a reader that follows it drops exactly those, keeping a derived file published on the patched file since, where a format 81 reader dropped every derived file of a patched file; the erase audit reads what each patch of the issuer's dropped rather than the original's derived files (`dev/doc/erase-page-patch.md`); a format 81 node decodes a format 82 patch as an 81 one and drops derived files readers must read, and a format 82 node cannot decode a format 81 patch; refused. |
| 83 | a session's SQL and document writes to a Multi database are decided by its writer as `rtdb.v1.Transact` requests, and `DROP INDEX` / `DROP SEARCH INDEX` record a `Declaration::DropIndex`, a new declaration variant appended after every other, which removes the table's ordered or ranked index of that name; a format 82 node cannot decode the drop; refused. |
| 84 | The format crate drops the unused Arrow IPC point-value index and its two Prost message types. The writer refuses earlier format floors. |
| 85 | a lineage manifest (format 2) records a fork child's birth with its cut, `Birth::Fork { at, as_of }`, which `seal_terminal` reads to check that its successor is a direct fork at the expected cut wherever the successor is placed (`rtdb_unit_store::crypt::lineage::child_birth`); a format 84 node writes and reads format 1 manifests, whose fork birth names no cut, and a format 85 node refuses them `rtdb/lineage-manifest-format`; refused. |
| 86 | the classic engine is gone, and its persisted names with it: the replication crate's error codes and `crashes/` keys, the classic node's codes, and ATTACH and DETACH DATABASE, whose source-log `attach_database` and `detach_database` records, resolved transaction `db_op`, chained `control` kernel record and messages are reserved, and whose `FoldMetaEffect::{AttachDatabase,DetachDatabase}` and catalog attached databases are dropped; a chained frame carrying the retired `control` record is refused; a format 84 node can still hold attached databases in its catalog and fold their records; refused. |
| 87 | Removes owner-scoped relation operations, registries, worlds, overlays, proposal settlement and hosted Root controls; reserves replica field 1002, `tables_retired`; a resolved transaction targeting the retired owner namespace is refused before Arrow decode; a format 86 history is below the readable floor. |
| 88 | each derived file a `Publish` adds records `planned` (`Publication.DerivedFile.planned`, a `PlannedMark` of the erase ledgers its build was planned under, newest entry by issuer), which the writer stamps as it appends the record and a job's worker as it replies, and a log record or job reply adding a derived file without one is refused (`a_publish_adding_a_derived_file_with_no_planned_mark_is_refused`); the erase pass holds a derived file its footprint reaches whose mark predates the erase, whatever its file's content reads, and its audit fails while a database of the subtree still reads one (`dev/doc/erase-page-patch.md`); a format 87 node neither writes nor reads the mark, so an artefact built before an ancestor's erase and published after its patch is never covered; refused. |
| 89 | Logkeeper HEADS-v1's batch seal names its batch's start and the chain there (`last ‖ previous_last ‖ previous ‖ chain ‖ commit ‖ signature`, 152 bytes, signed under `logkeeper/batch/v2`), so a `FlushCut` carries 152 seal bytes (`rtdb_format::log_record::BATCH_SEAL_BYTES`), and so do the exact seals kept beside erase receipts (`erase-ledger/seals`) and EXACT submit receipts (`adapter-seals`) and the checkpoints in a root object's basis; a format 88 node writes 112-byte seals, which a format 89 node cannot check against their batch (`a_flush_cut_carrying_a_format_88_seal_is_refused`), and Logkeeper refuses its log and head values below `LOG_FORMAT` 15; refused. |
| 90 | a disposal writes its final retirement record before its `disposed/<db>` tombstone, so the tombstone says the record was written, and `collection/disposal-sealed/<db>` is gone; the tombstone itself goes last, once the database has left its lineage and no registry pins it, and an id with no tombstone, no root object and no release reads as a finished disposal (`dev/doc/gc.allium` `TombstoneCollection`); a format 89 node tombstones before it records, so a format 90 node finding its tombstone without the record would sweep without settling it, and a format 89 node finding a collected id would dispose it again (`a_format_89_store_whose_tombstones_predate_their_disposal_records_is_refused`); refused. |
| 91 | an erase ledger page records each subject with the event ordinal of its erase in the erasing transaction (`Page.subjects`, `(iid, ordinal)` pairs), and every reader masks a ledger erase through `(t_e, ordinal)` rather than its whole system time, so a put the same transaction orders after the erase stays visible in a descendant's read, the erase pass, a merge's scoped erases and the adapter resolver (`an_entry_records_each_subjects_erase_ordinal_and_one_whose_page_records_none_is_refused`); a format 90 node writes pages of bare iids, which a format 91 node refuses as corrupt, and cannot decode a format 91 page; refused. |
| 92 | Retires the classic Kafka log error names with the backend. Kafka Connect continues to use the native Kafka client, configuration and TLS stack. Format 91 is below the readable floor. |
| 93 | Retires the classic Local and memory log backends, their sealed record slots, and the checkpoint replica reference records used for prefix retirement. Placed databases use Logkeeper segments. Format 92 is below the readable floor. |
| 94 | Retires the classic object key vault and its enrollment and sealing paths. The format registry drops their error names. Format 93 is below the readable floor. |
| 95 | a database's hard suspension is recorded on its suspension register `suspension/<cell>/<db>` (`rtdb_store::directory::registers::suspension::SuspensionRecord`, register format 1), which every wake, failover, handoff seal and teardown reseal reads before it seals the database `Hot`, so a writer opened while it is suspended commits nothing but an erase; a format 94 node neither reads nor writes the register, so it would seal a suspended database `Hot` with a writer that commits, and the pool's format gate keeps it from holding one, and a register value of another format is refused (`a_suspension_record_round_trips_and_another_register_format_is_refused`); refused. |
| 96 | Retires the chained table-drop record and reserves its field number 10 and name `drop_tables`. The catalog no longer folds that event, and a frame carrying only the retired body is refused. Format 95 is below the readable floor. |
| 97 | Ordered-index pack spans and manifests bind the captured table erase mask. The writer carries pack references in L0 compaction outputs, and an ordered-index rebuild can witness the erase it masked with `Publication.ordered_index_erase`. The decoder refuses earlier spans and an erase witness on other publications. Format 96 is below the readable floor. |
| 98 | Adds the `quarantine/<cell>/<db>` register (register format 1), which preserves the first writer equivocation with its segment genesis and seals. Writers check it before append or recovery, and the adapter refuses a new write as `WriterQuarantined` (reason 45). |
| 99 | A quarantine record carries a pending, verified or accepted state. The verified state records the exact keeper-verified recovery bound. A record without a state is refused. |
| 100 | Disposal tombstones live at `disposed/<database>/<version>` and hold the parent id, or the database's own id for a founder. A parent persists the child ids of pins it will deregister under `collection/released-pins/<parent>/`. Format 99 and unversioned tombstones are refused. |
| 101 | Successful create and fork retry records carry their directory serving scopes. Receipts without a scope are refused. |
| 102 | Folded restores retain their scope transition and the cut time for retry. The restore retry reply carries both scopes and evidence of the surviving cut. Format 101 roots and old restore receipts are refused. |
| 103 | Drop records and successful retry replies carry the first caller label. A deadline-only record or reply is refused. |
| 104 | The directory head object stores its writer installation epoch beside the canonical Logkeeper head. In-place segment rolls preserve the epoch in the same CAS. Earlier head records are refused. |
| 105 | Lifecycle replies encode the database id and writer epoch as a nested scope reference. The suspension register stores that reference by database id. Flat scope receipts and suspension records from the previous format are refused. |
| 106 | The sealed adapter evidence archive keeps the original batch seal and digest of committed frames before segment disposal. Its cut encoding begins with `RTDB-CUT\x01` and refuses earlier bytes. Format 105 roots are below the readable floor. |
| 107 | The folded restore receipt keeps the surviving cut’s original frame digest and Exact batch seal where retained. Format 106 roots are refused. |
| 108 | Version 2 of the birth name and lifecycle retry registers records reserved database and history identities, exact principal grants and a default tenant deny in the database's birth name record. Fork retry receipts require Exact evidence and an inline genesis. Fork expiry replaces the receipt by CAS with a durable refusal. Format 107 stores and version 1 of those register envelopes are refused. |
| 109 | Cold root format 9 records an optional child-owned catalog, the exact selected cut, and the checkpoint root bytes in a filtered fork's birth root. Format 108 stores and cold root format 8 are refused. |
| 110 | Drop requests and receipts bind to the original writer epoch. Format 109 stores, requests carrying only a database id, and drop records missing the scope field are refused. |
| 111 | Restore requests and cell acts identify the serving epoch and the exact surviving cut. Format 110 stores and timestamp-only Restore requests and acts are refused. |
| 112 | The head register stores the recorded cut's batch time and frame digest beside its scope and head. Format 111 head registers are refused. |
| 113 | Parked-seal and terminal-seal registers use envelope format 2 with typed Exact and FenceBacked evidence. Format 112 stores and format 1 seal registers are refused. |
| 114 | A rewind commits a masking Restored frame under its successor scope and publishes the original Exact seal with the retry receipt before exposing the new head. The previous Restored log tag, head registers before envelope format 3, and catalog roots on a synthetic re-root basis are refused. |
| 115 | Head register envelopes carry a unique write tag and public transitions are published through the hashed head-change feed. Older head and restore envelopes are refused. |
| 116 | Due timers use format 2 per-subject registers and split queue prefixes. The live register decoder refuses format 1. With old writers stopped, the pool runner imports outstanding format 1 timers before firing the new queue. |
| 117 | Immutable `RTDB-SEALS\x01` packs replace per-position cut objects and per-submit seal objects. Version 2 of the root registry publishes the folded positional floor for archive reclamation. Earlier pack, registry and writer formats are refused. |
| 118 | Parked source subscriptions and pool offsets use format 1 source-watch registers. The decoder refuses unknown formats. Existing source timers restore a watch from the folded cursor. |
| 119 | Root and checkpoint publications require the aggregate reader lease floor. The old Store Hold log record at tag 17 and format 118 checkpoints without the floor are refused. |
| 120 | Cold root format 10 retains the selected prefix or range. The child's first committed batch carries that filter in `Forked` at log tag 42, and the adapter's `Forked` receipt carries the same selection on replay. The reader refuses log tag 25, cold root format 9 and format 119 stores. |
| 121 | Named deadline slots and retry receipts use versioned registers, and the head-change feed carries versioned Due entries. Timer index keys can carry a generation suffix. Readers refuse unknown deadline record and event formats. |
| 122 | Birth registers use format 3 with immutable feed keys. Logkeeper format 16 binds the key in every head, segment genesis and checkpoint header. Ordered pool feed state uses format 2, and the adapter accepts range cursors. Readers refuse older birth, genesis and feed encodings. |
| 123 | Name and route registers use format 2 under versioned, SHA-256-sharded keys. Membership snapshots have conditional version reads. Readers refuse old route and name envelopes. |
| 124 | Lineage manifests use format 3, with child membership in individually keyed, append-only index entries and disposal markers. Format 2 manifests with embedded children are refused. |
| 125 | Checkpoint publications bind the Store writer-history cutoff. Cold roots use format 11 and fold metadata carries a digest of retired writer fences. Older publications and cold roots are refused. |
| 126 | Terminal register format 2 carries a cause including a split's ordered filtered children. Logkeeper format 17 carries the split end, and the head-change feed publishes it as kind 14. Readers refuse format 125 stores and terminal registers written with format 1. |
| 127 | Hosted lineage keys use RLP1 envelopes carrying their birth cell and pool. The node wraps each family key locally under a key derived from that pool’s KEK. Its KEK lives in both key-home buckets under `lineage-kek/<cell>/<pool>`. Readers refuse the preceding KMS-wrapped lineage envelopes. |
| 128 | Family birth records use format 2 and identify the founder directly. A materialized fork folds a depth of zero and closes its active edge. Readers refuse unframed family records and pre-cutover fold formats. |
| 129 | Lifecycle retry receipts use format 3 under their pool and retry deadlines use the pool timer namespace. Readers refuse older receipt envelopes. |
| 130 | Terminal register format 3 retains the original pool and name beside the decision. Readers refuse format 129 stores and terminal registers written with format 2. |
| 131 | The format-1 pool grant root register records the root set version, each root activation version, and a unique CAS write id. The pool head feed adds a versioned RootsRotated entry on its pool control shard. Readers refuse unknown register and rotation event formats, and writer formats below 131. |
| 132 | Fold metadata requires the ordered custody placement high-water mark. Older metadata missing the counter is refused. |
| 133 | A sharing fork records a format-1 reverse birth-root reference before writing its birth root. Readers refuse references of other formats. |
| 134 | The format-2 pool grant root register includes the built-in due root and its activation version. Each generation's independently wrapped signing key lives in the pool's key home. Readers refuse format-1 root snapshots and version-zero due tickets. |
| 135 | Segment evidence pack format 2 preserves a fork’s original first frame and its singleton batch seal. Readers refuse format 1. |
| 136 | Birth registers use envelope format 4 and attached forks publish their name and tenant grants under `fork-attachment/<pool>/<db>` in envelope format 1. Readers refuse format 3 birth records and unknown attachment formats. |
| 137 | Reverse birth-root references use format 2 and survive the child’s first root publication. Readers refuse references written in format 1. |
| 138 | Logkeeper batch/v3 signs a 184-byte seal with a position-bound plaintext root. RTDB uses an erasable record envelope containing a randomly salted payload, segment evidence pack format 3, scoped head format 5 and cold root format 12. Readers refuse format 137, plaintext log entries and packs that expose a fork's original frame. |
| 139 | Logkeeper head format 19 carries an opaque host annex. RTDB scoped head format 6 and private restore format 3 preserve the last lifecycle seal version alongside the writer epoch. The annex stores the inclusive restorable cut. Readers refuse format 138 and the previous head encodings. |
| 140 | Frame header format 2 carries a salted fork-filter digest, with the selection inside the erasable birth payload. The adapter reserves the former cleartext filter fields on `Forked`. Readers refuse format 139 stores and version 1 frame headers, including those in stored frames, archived evidence and fork receipts. |
| 141 | Scoped restore records and stored receipts carry a cut proof for genesis, an Exact batch, a fork birth or a declared-loss basis. Adapter restore evidence carries the same alternatives, with the fork's selection represented by its hiding digest in the birth proof. Readers refuse format 140 stores, version 1 log record envelopes and version 1 restore retry receipts. |
| 142 | Logkeeper format 20 stores an ordered list of split successors with fixed 32-byte filter digests. Terminal register format 4 stores the same digests, and cold root format 13 seals the staged selection under the birth record key. Readers refuse format 141 stores, Logkeeper format 19 heads, terminal register format 3 and cold root format 12. |
| 143 | Scoped head format 7 includes the checked declared-loss basis alongside fork birth evidence. A pool adoption publishes the evidence and committed floor annex with the destination head. Readers refuse format 142 stores, scoped head format 6 and private restore wrapper format 3. |
| 144 | Deadline registers and edit receipts use envelope format 2, and the head-change feed carries version 3 Due entries. Readers refuse format 143 stores, format 1 deadline registers and receipts, and version 2 Due entries. With old writers stopped, retire the old deadline state, receipts and timer invitations before re-arming deadlines under fresh retry keys. |
| 145 | Erase acknowledgements carry the ledger entry position and the masking mark observed after key publication and mark advancement. Readers refuse format 144 stores and acknowledgements missing either field. |
| 146 | Scoped head format 8 and private restore format 5 retain an unpublished head transition identifier across quiet writes. Pool repair lanes discover format 1 intents and publish committed transitions in shard batches. Shard state format 3 records the in-flight batch and a measured append rate. Readers refuse format 145 stores and the previous scoped head, restore and shard state encodings. |
| 147 | Head feed summary format 1 records the latest publication watermark per top-level subtree. Shard batches leave durable rollup invitations. Caught-up watch intervals carry a watermark checkpoint alongside their shard positions. Readers refuse format 146 stores and unknown summary formats. |
| 148 | Timer registers use format 3 for marker indexes, queue invitations and publication summaries, with a format 1 versioned shard map. Readers refuse format 147 stores and format 2 timer indexes. With writers stopped, retire old split keys, queue invitations and subject indexes, then re-arm outstanding obligations in the new queues before admitting traffic. |
| 149 | Deadline registers and receipts use format 3 with a stable expiry on each edit decision. The pool arms a timer for that expiry before publishing the receipt. Readers refuse format 148 stores and format 2 deadline registers and receipts. With writers stopped, retire the old registers and outstanding deadline timers before re-arming named deadlines under fresh retry keys. |
| 150 | Authenticated reclaim ledger format 3 includes a database-bound history section with certified catalog, replica and source ranges, source inventory and per-cut intake watermarks. Reclaim grants, trims and generation clipping read those facts from their CAS revision. Readers refuse format 149 stores and reclaim ledger format 2. |
| 151 | Head feed shard state format 4 fences split children during a fold into their parent. A version 1 fold record carries the sealed child sequence ranges. A later split opens each child above its previous sealed tail. Readers refuse format 150 stores, shard state format 3 and incomplete fold records. |
| 152 | The pinned Logkeeper uses segment wire `0xE8`, keeper WAL `LKSEGW26`, manifest `LKCUT007` and slot `LKSLOT07`. The keeper refuses the previous encodings at open, and RTDB refuses format 151 stores. Logkeeper head records retain format 20. |
| 153 | Lifecycle retry expiry uses format 3 timer invitations in the shared shard map. Readers refuse format 152 stores. With writers stopped, retire the fixed retry-expiry queues and arm the retained retry records in the shared queues using their original expiry. |
| 154 | The pinned Logkeeper writes segment wire `0xE7`, keeper WAL `LKSEGW27`, manifest `LKCUT008` and slot `LKSLOT08`. The checkpoint persists the feed generation and retains advances by scope and feed key. The keeper refuses the previous encodings, and RTDB refuses format 153 stores. Logkeeper head records retain format 20. |
| 155 | Timer shard maps use format 2 with split generations, and summaries use format 4 with a retired-generation fence. Readers refuse format 154 stores, format 1 shard maps and format 3 summaries. With writers stopped, retire the old map and summaries and re-arm the outstanding timers against the new topology. |
| 156 | A version 1 database evidence manifest indexes sealed packs by position and immutable object name. Readers refuse format 155 stores and unknown manifest encodings. |
| 157 | Source watch uses envelope format 2 for the versioned stream index, observation checkpoints and generation-scoped waits. Readers refuse format 156 stores and format 1 checkpoints. |
| 158 | Lifecycle retry records use format 4 and fork retry keys begin with their issuance time in big-endian Unix milliseconds. The version 1 pool watermark covers expired issuance times and replaces the retained expired fork records. Readers refuse format 157 stores and format 3 retry envelopes. |
| 159 | Lineage manifests use format 4 with a live-child count and a recoverable membership edit. Disposal deletes the child's entries from the parent indexes. Readers refuse format 158 stores and format 3 lineage manifests. |
| 160 | Evidence packs use format 4 and may begin at any signed batch boundary in their segment. A roll or park seals the tail after already indexed packs. Readers refuse format 159 stores and whole-segment packs in format 3. |
| 161 | Deadline receipt expiry invitations use the database's timer index and a dotted operation suffix. Readers refuse format 160 stores and the former receipt timer keys. |
| 162 | Placed reclaim uses an authenticated format 1 revision in `placed-reclaim/<domain>/<database>`. The revision binds the installed writer, certified frame keys and dependencies, catalog and intake cuts, erase arms and physical reclaim decisions. Readers refuse format 161 stores. |
| 163 | Source watch format 3 indexes each wait by database before publishing it to the stream. Readers refuse format 162 stores and format 2 checkpoints. With nodes stopped, re-encode checkpoints and stream indexes and build the database index from outstanding waits before opening the cell. |
| 164 | Placed reclaim format 2 authenticates a folded prefix, completed key puncture and applied erase settlement in the database's existing register. Readers refuse format 163 stores and format 1 placed reclaim registers. |
| 165 | Route format 3 identifies each route generation and the original claimant when a node created it. Name format 3 records the database in moved rows and holds a retiring name while control deletes its route generation. Before opening the cell, rewrite the retained name and route rows and build the database's binding index, including former pools. Readers refuse format 164 stores and format 2 routes and names. |
| 166 | Adapter watch sessions carry pool-feed registrations and replies. Unary pool watch reads one page and reserves its former wait field. Upgrade pool-watch clients and nodes together. Readers refuse format 165 stores. |
| 167 | Head feed publication intents use format 2 under `headfeed-pending/<pool>/v2/<point>/<id>`. The point names the feed shard's position on the live node ring. Scoped heads (format 9), private restores (format 6) and feed shard state (format 5) carry the ring position alongside the intent UUID. Readers refuse format 166 stores and the previous head, restore, intent and shard-state encodings. With admissions stopped, finish outstanding publications and shard edits with the old build, then stop the old nodes. Re-encode head and private restore envelopes with empty intent pointers and re-encode the settled shard states. Recreate retained feed entries containing heads in the new encoding at the same sequence positions before admitting traffic. |
| 168 | Head feed summaries use format 2 under `headfeed-summary/<pool>/current/<root>`, and summary marks use format 2 with changed feed keys. Peer summary notices carry the key set and range checkpoints use a format 2 cursor prefix. Readers refuse format 167 stores and the previous summary, mark, cursor and notice encodings. With admissions stopped, finish outstanding head publications and drain summary marks with the old nodes. Stop the old nodes and remove the pool-wide summary before starting the new nodes. Resume clients from fresh positions after reconciling their selected ranges. |
| 169 | Same-pool peers send arm and cancel notices for exact timer invitations. Upgrade nodes together. Readers refuse format 168 stores. Durable timer keys and values retain their encodings. |
| 170 | Register disposal uses the `register_disposal` invitation in its drop pool and a peer act on an advertised control replica. Readers refuse format 169 stores. With admissions stopped, drain the old register disposal queue with the old nodes and control processes. Stop them and verify that the old prefix is empty before upgrading together. For any residual request, use its stored pool and database key to re-arm the invitation through the normal timer register write path at deadline zero before removing the old key. |
| 171 | Adapter transaction records use version 17 with version 2 Submit frames, and retained Applied receipts and replies carry effective deltas and crossing outcomes. |
| 172 | A history pin renewal records the original hold position. The adapter adds unary Unhold. Readers refuse format 171 stores. Upgrade adapter clients and nodes together before enabling releases. |
| 173 | Adapter terminal split orders and receipts carry an optional source cut, and terminal register format 5 retains it with the decision. Readers refuse format 172 stores and format 4 terminal registers. Upgrade adapter clients and nodes together. |
| 174 | Adapter watch-session memory refusals carry `OVERLOAD_DIMENSION_WATCH_SESSION_BYTES` (12) in `Refusal.OverloadDimension`. Every other share-bytes overload keeps `OVERLOAD_DIMENSION_SHARE_BYTES`. Upgrade watch-session clients and nodes together. Readers refuse format 173 stores. |
| 175 | Pool head replay adds the version 1 current-head index under `headfeed-current/<pool>/<root>/<key>-<db>`. Head-feed shard state uses version 6. Readers refuse format 174 stores and version 5 shard state. For an existing cell, stop admissions and drain publications before installing a complete baseline of published heads, including terminal heads, and converting shard state. Start clients with fresh feed positions after cutover. |
| 176 | Terminal seal requests and receipts carry an explicit retention duration in seconds. Terminal register format 6 carries the duration and keeper-witnessed expiry through sealing and drop. Readers refuse format 175 stores, format 5 terminal registers and terminal requests or receipts without a duration. Upgrade adapter clients and nodes together. |
| 177 | Pool watch and `feed_position` carry bounded `row_selections` (`Capabilities.max_row_selections`) with `RowChange` pages, cold-start and `CursorExpired` selected prefix snapshots, and custody and erase masking applied before prefix filtering. Readers refuse format 176 stores. Upgrade adapter clients and nodes together. |
| 178 | Pool head replay serves the pinned transition span and names its blocking shard floor on history loss. Numbered entries use the v1 envelope with the previous writer epoch. Shard state uses v7 with the durable replay floor and retained fold coordinates. Pending publications and current snapshots use v3 and v2 respectively. Readers refuse earlier formats. Stop admissions and drain publications and folds on the old build, then re-encode settled shard states with their tails as the initial replay floors and seed the new snapshot encoding with every current head, including terminal heads. Upgrade adapter clients and establish fresh sampled baselines before admitting traffic. |
| 179 | The head annex carries the restorable floor and row-deadline index roots. The annex decoder refuses the floor-only encoding. During cutover, re-encode each nonempty annex with its existing floor and absent index roots. |
| 180 | The row-deadline index stores version 1 slot and fired entries in immutable pages under `due/<pool>/row-deadlines/<db>`. The fired index uses `(fired_at_millis, event_id)` order. |
| 181 | Log frame headers are version 3 (SHARD-v1 F2). The kind byte flags the frame's coordinates: its version's offset from its log position, its shard stream with the shard and home epochs, and its ordinal at its version. Each is present only when it differs from its N = 1 value, so a database that never split writes none. A terminal names its original by version. Readers refuse format 180 stores and version 2 headers. Adapter frame evidence carries the version 3 header, so upgrade adapter clients and nodes together. |
| 182 | The version 2 head annex can reserve candidate row-deadline roots against a log position and its signed frame commitment. Readers refuse version 1 annexes. Re-encode nonempty annexes with their current floor and index roots and no reservation. |
| 183 | Log record payloads are sealed as keyring units named `log-records/<db>/<stream>/<version>/<ordinal>` (SHARD-v1 F3). The name is the unit's associated data, so a frame's payload binds its database, stream, version and ordinal, never its log position, and a puncture or erase addresses the frame by those coordinates. A database that never split seals every frame at stream 0 and ordinal 0, with its version equal to its position. Readers refuse format 182 stores. |
| 184 | The head feed can publish version 1 row-due notices with the head CAS that advances the fired index. The decoder refuses the named-deadline notice format for a row-due notice. |
| 185 | Peer feed notice streams use `WatchFeedInterval`, `WakeFeedInterval` and `RenewFeedSplit` with bidirectional `FeedFilterUpdate` registration and broker-side filtering by feed-key interval and database key. Broker ownership splits hot key intervals across the pool ring and admits subscriber streams and filters by bytes instead of a fixed stream cap. Readers refuse format 184 stores and legacy `WatchFeedShard`/`WakeFeedShard` peer frames. Upgrade pool nodes together. |
| 186 | Version 3 head annexes retire the active row-deadline root and retain the fired root in the terminal head CAS. Resolve outstanding reservations at their Exact cut before cutover. Re-encode nonempty version 2 annexes and omit the active slot root for terminal heads. Readers refuse version 2 annexes and format 185 stores. |
| 187 | The adapter adds unary `rtdb.adapter.v1.sealed_changes` for paged, Exact changes reads over `(C, terminal]` on a terminally sealed database within its retention hold. Readers refuse format 186 stores. Upgrade adapter clients and nodes together. |
| 188 | The pool's due queue accepts addressed row-deadline invitations with individual event subjects. Upgrade pool nodes together before enqueuing row deadlines. Readers refuse format 187 stores. |
| 189 | Adapter Submit version 3 and adapter transaction records version 18 carry addressed row-deadline mutation receipts. Readers refuse version 2 frames, version 17 adapter records and format 188 stores. Upgrade clients and nodes before admitting row-deadline mutations. |
| 190 | The adapter carries row-due events and signed tickets on row watch pages, pending dues on prefix snapshots, and Exact pending row due pages with bound continuations. Readers refuse format 189 stores. Upgrade clients and nodes before admitting row watches and pending row due reads. |
| 191 | Version 3 frame headers carry a signed version offset (SHARD-v1 F2): the kind byte's high bit marks a negative offset, whose bytes are its magnitude. A nonnegative offset keeps its bytes, so an aligned stream writes the same headers as format 190. In stage 1 home appends the shard streams in arrival order, and a frame appended after a later version carries a negative offset. Readers refuse format 190 stores. |
| 192 | Pool watches carry a shard-bound keeper owner cursor in every seal feed position. The adapter rejects the retired per-keeper cursor tags. Readers refuse format 191 stores. **Deploy blocker:** do not roll out format 192 until Logkeeper's owner forwarding, checkpoint replication and split/membership hand-off are on main and verified (see VERIFY-DEBT). |
| 193 | Pool watches resolve Logkeeper's ranges by interval and persist one cursor per range birth. The cursor carries terminal successor starts until every selected merge predecessor has drained. The adapter rejects cursors without a range birth and readers refuse format 192 stores. |
| 194 | Pool head replay selects the writers that advanced through one expired Logkeeper range floor using exclusive positions keyed by source generation. Completed repair returns that cursor for the caller to adopt after evidence verification. Readers refuse format 193 stores and keeper repair refuses cursors without source vectors. Upgrade Logkeeper and RTDB together, vendor the adapter wire, and obtain fresh sampled baselines before admitting feed reads. |
| 195 | Keeper replay reaches the sampled source horizon through certified Logkeeper successor ranges while returning only the requested floor for adoption. Keeper continuations bind the logical range and source position. Readers refuse format 194 stores and retired keeper continuation tokens. Upgrade the Logkeeper pin and vendor the adapter wire together, then sample fresh positions before serving keeper repair. |
| 196 | Version 4 frame headers tag their birth payload (`Created` binding `database_id`, `history_id` and birth `writer_epoch`, or `Forked`), empty birth roots (format 14) carry caller-reserved `history_id`, `Record::Created` (tag 52) anchors a created database's singleton birth batch at position 1, and the adapter exposes uniform `BirthEvidence` (`oneof {created, forked}`) on `Created` and `HeadEvidence`. Readers refuse format 195 stores, version 3 frame headers, root format 13, and `Create`/`Attach` receipts without signed birth evidence. |
| 197 | Pool grant-root snapshot format 3 admits the footprint-only scope ceiling. Other pools obtain the active root through the cell control peer. Readers refuse format 196 stores and format 2 grant-root snapshots. With old nodes stopped, re-encode each pool's grant-root snapshot with envelope format 3, preserving its set version and each root's activation version, before admitting the retained-footprint exchange. |
| 198 | Suspension register and feed envelope format 2 records the parked fence head version in each decided suspension, including the suspension retained by a resume. The Adapter carries this version in Suspend and ReadSuspension receipts and serves LogicalCensus for the recorded head cut. Readers refuse format 197 stores and format 1 suspension envelopes. With old nodes stopped, re-encode suspension records with the original parked fence version from durable head history, including retired receipts. |
| 199 | LogicalCensus HeadChanged carries the replacement cut and the identity of the suspension that holds it. Readers refuse format 198 stores. Cut over Adapter clients and servers together. |
| 200 | Cold roots use format 15. Empty birth roots carry a validated CensusRegister, which published fold metadata also records. Adapter Create and the pool's reserved-create act carry the declaration. Readers refuse format 199 stores and format 14 cold roots. Reset these histories and create them under the new format. |
| 201 | ForkRequest replaces `oneof filter { key_prefix = 9; key_range = 10 }` (reserved) with `repeated ByteRange key_ranges = 12` (sorted, non-overlapping, non-adjacent, at most 64; empty means the whole database). `ForkFilter::split_bytes` encodes `{"ranges":[{"start":[...],"end":...},...]}` for the birth header's salted filter digest and `fork_filter_opening`, and `Record::Forked`'s `WireForkFilter` stores `ranges` on tag 3 (tags 1 and 2 retired). Readers refuse format 200 stores, pre-cutover `WireForkFilter` tags, and single-variant JSON filter openings. Upgrade Adapter clients and servers together. |
| 202 | Catalog top pages use format 14. A filtered fork's catalog binds its initial census to the selected source cut and inherited register. Readers refuse format 201 stores and format 13 top pages. Reset histories under the new format. |
| 203 | Catalog top pages use format 15 and bind the writer's census totals and contribution state to the root cut. Key-home custody payloads use the `RTDBH\x01` envelope marker. Readers refuse format 202 stores, format 14 top pages and unmarked key-home custody payloads. Reset histories under the new format. |
| 204 | The census-register edit is a database-wide log record on tag 53. It binds the previous version and the replacement declaration. Catalog top pages use format 16 and record the time of the active census. Readers refuse format 203 stores and format 15 top pages. |
| 205 | The LogicalCensus exchange takes a batch of expected head versions and returns exact grouped and ungrouped totals. Each census or HeadChanged carries its register version and digest. Readers refuse format 204 stores and servers refuse the retired unary request. Upgrade Adapter clients and servers together. |
| 206 | Catalog top pages use format 17. Census totals stay with fold metadata and a single reference binds the copy-on-write pages holding row continuations. Readers refuse format 205 stores and format 16 top pages. Reset histories under the new format. |
| 207 | Cold roots use format 16. A capped shared fork binds a child catalog with the census at its cap and shared references to the parent's tables. Readers refuse format 206 stores and format 15 cold roots. Reset histories under the new format. |
| 208 | Catalog top pages use format 18 and record the database's census-register history across edits, forks and restores. Adapter `ReadPage` carries `register_version` (field 7) and `register_digest` (field 8) from the `CensusRegister` in force at the selected cut, invariant across streamed chunks. Readers refuse format 207 stores, format 17 top pages and `ReadPage` messages without a positive register version and 32-byte digest. Upgrade Adapter clients and servers together and reset histories under the new format. |
| 209 | Catalog top pages use format 19. The census continuation records each contributing version's system time and event ordinal so reads apply inherited erase masks at the recorded cut. Readers refuse format 208 stores and format 18 top pages. Reset histories under the new format. |
| 210 | Cold roots use format 17. Exact shared fork births bind their selected cut's census and register in a staged child catalog, including where the selected time equals the parent root's time. Readers refuse format 209 stores and format 16 cold roots. Reset histories under the new format. |
| 211 | Adapter `ResumeRequest` requires `expected_head` (field 3) and pool `Act::Resume` carries it. `SuspensionIdentity` moves to top-level in `rtdb.adapter.v1` and is shared by `LogicalCensusEntry.HeadChanged` and `Refusal.HeadMoved` (`head_version` field 2, `held` field 3). Resume compares `expected_head` under the held suspension before committing the new epoch and refuses `HeadMoved` on mismatch while exact replays return the original receipt. Readers refuse format 210 stores and `Act::Resume` without `expected_head`. Upgrade Adapter clients and servers together. |
| 212 | Adapter `EraseRequest` adds `expected_head` (field 8), optional when awake and mandatory while a suspension holds, hashed into the erase selector digest and checked under the held suspension before any wake or mask with `HeadMoved` on mismatch. Settled erase replies persist under `data/<domain>/erase-ledger/settled/<db>/<key-digest>` and are recalled under exact retry comparison before any head check. Readers refuse format 211 stores. Upgrade Adapter clients and servers together. |
| 213 | `Record::Restored` (field 8) and `Record::CensusRegister` (field 4) carry per-shard digests of paged census snapshots persisted before append, so replay never reads row units to rebuild the fold. Readers refuse format 212 stores and `Restored` or `CensusRegister` records without persisted census snapshots. Reset histories under the new format. |
| 214 | Census `index_bytes` includes exact logical secondary-index bytes for declared native ordered and ranked secondary indexes alongside the ordered Store key index, and `Effect::CensusIndex` (tag 12) updates surviving rows when an index is declared or dropped. Readers refuse format 213 stores. Reset histories under the new format. |
| 215 | Catalog top pages use format 20. `Record::LineageMask` (tag 54, masking global erase effect) records applied ancestor erasure and custody revocation ledger positions in `FoldMeta` (`applied_lineage_erases`, `applied_lineage_revocations`), and census row contributions record optional `custody_group` so inherited erasures and custody revocations advance a parked or suspended fork child's head register through one mask-advance path while keeping the suspension identity. Readers refuse format 214 stores, format 19 top pages and fold metadata without `applied_lineage_erases` or `applied_lineage_revocations`. Reset histories under the new format. |
| 216 | Paged census snapshots use format 2 so persisted restore and register-edit census snapshots bind each contribution's custody group alongside catalog pages, and masked census aggregation excludes revoked custody groups across shards without double-subtracting erased rows. Readers refuse format 215 stores and format 1 census snapshots. Reset histories under the new format. |
| 217 | Catalog top pages use format 21 and paged census snapshots use format 3 for census moments and declared BoundedAdd counters. Restore and lineage-mask records install persisted census snapshots that carry the running aggregate. Adapter census declarations and replies carry counters alongside groups. Readers refuse format 216 stores, format 20 top pages, format 2 census snapshots, and lineage-mask records without census snapshots. Reset histories under the new format and upgrade Adapter clients and servers together. |
| 218 | `ResolvedTransact` carries `commit_ts`, the batch's recorded keeper-witnessed timestamp, for both ordinary and cross-shard transactions, and the census fold weights every batch's moment changes by `commit_ts` rather than bitemporal `system_time`. Readers refuse format 217 stores and transaction records without `commit_ts`. Reset histories under the new format. |
| 219 | Cell-scoped `census-fence/<cell>/<db>` CAS register persists the monotone keeper-witnessed read fence advanced by `LogicalCensus` before confirming head stability; ordinary, sharded and cross-shard grants and pre-append checks enforce `commit_ts >= fence` across in-flight appends, wakes, resumes and pool moves. Readers refuse format 218 stores. Reset histories under the new format. |
| 220 | Cold roots use format 18. `ForkRoot` records `birth_time`, the keeper-witnessed fork birth timestamp independent of the inherited data cut, and unfiltered, capped shared, filtered and declared-loss fork births initialize census moments to `S * birth_time`. Readers refuse format 219 stores and format 17 cold roots. Reset histories under the new format. |
| 221 | Adapter `CensusTotals` carries 16-byte big-endian first-moment fields (`live_keys_moment` 5, `logical_key_bytes_moment` 6, `logical_value_bytes_moment` 7, `index_bytes_moment` 8), `LogicalCensus.Counter` carries 16-byte big-endian `moment` (3), and `LogicalCensus` carries `as_of_micros` (8). Readers refuse format 220 stores and census replies with missing or non-16-byte moments. Upgrade Adapter clients and servers together. |
| 222 | Row deadlines and named deadlines move to microseconds on the Store clock across `rtdb.adapter.v1` (`*_micros` fields with old `*_millis` field numbers and names reserved), `SubmitFrame` v4, row-deadline index format 2 (`(fired_at_micros, event_id)` order), head-feed notices (`rtdb/due/v4`, `rtdb/row-due/v2`), named-deadline register format 4, due register format 4, and `RowDueClaims`. Readers refuse format 221 stores and earlier millisecond deadline encodings. Upgrade Adapter clients and servers together. |
| 223 | `Record::Restored` moves to wire tag 55 and carries `previous_marker` (field 9) linking each restore to its predecessor restore marker so the chain walks back to birth. Catalog top pages use format 22 (`Restore.previous_marker`), restore receipts use format 3, and scoped head registers use `rtdb/head-scope/v10\0` carrying the third evidence slot for `LastRestoreEvidence` and active undone restore intervals. Adapter `HeadEvidence` carries `last_restore` (field 12) and `Refusal` adds `Undone` (field 62, `EFFECT_NOT_APPLIED`) refused by read, as-of read, exact read, `sealed_changes`, `seals_after`, and fork `parent_cut` for positions strictly inside `(cap, marker)`. Readers refuse format 222 stores, format 21 top pages, tag 41 `Restored` records, format 2 restore receipts, and `rtdb/head-scope/v9\0` registers. Upgrade Adapter clients and servers together and reset histories under the new format. |
| 224 | Row-deadline slots are folded in `rtdb$row_deadlines` so in-place restores rewind armed, moved, cancelled, and fired-above-cap slots with their rows (rtdb-8c: a slot fired above the restore cap returns armed with a new event id derived from the restore marker and clears any stale `FiredPending` entry and cell due timer), and `PendingRowDuesReply` / `PendingRowDuesPage` carry `ChangesRestored` (`restored = 4`, `last_restore = 7`). Readers refuse format 223 stores. Upgrade Adapter clients and servers together. |
| 225 | The persisted-name inventory tracks basis tokens as `Cut` in `rtdb-value::coord`. The token retains its identifier bytes and big-endian logical version. Readers refuse format 224 stores. |
| 226 | `FrameHeader` v5 adds `restore_digest` (`HEADER_RESTORE = 2`, present only on `Record::Restored` frames), committing `SHA-256("rtdb/restore-open/v1\0" || salt_r || canonical(marker, cap, previous_marker, restore_time))` with derived sub-salt `salt_r = SHA-256("rtdb/restore-open-salt/v1\0" || record_salt)` and `restore_time` from the shared restore-cap function; `ForkFilterOpening` cuts over to derived sub-salt `salt_f = SHA-256("rtdb/fork-filter-salt/v1\0" || record_salt)` and `SHA-256("rtdb/fork-filter/v2\0" || salt_f || filter)` so neither opening exposes the record salt; `placed_reclaim` uses format 3 (`ReplicaFrame.is_restore`) and excludes `Restored` control records from segment puncture; scoped head registers use `rtdb/head-scope/v11\0` / `rtdb/head-restore/v7\0`, restore receipts use `RTDB-RESTORED\x04`, per-restore keyless openings persist under `adapter-seals/<db>/restore-openings/<marker>`, `LastRestoreEvidence` carries `frame` (field 4) and `opening` (field 5), and `rtdb.adapter.v1.restore_chain` pages openings back to typed `birth` or authenticated `floor`. Readers refuse format 225 stores, v4 frame headers, v1 fork-filter digests, `RTDB-RESTORED\x03` receipts, format 2 `placed_reclaim` records, and `rtdb/head-scope/v10\0` / `rtdb/head-restore/v6\0` registers. Upgrade Adapter clients and servers together and reset histories under the new format. |
| 227 | Spatial indexes and SQL spatial functions use RTDB's single tagged-WKB `SpatialValue` encoding (tags 0, 1 and 2 with accuracy inside the value); `RankedIndexKind::Spatial` drops `geometry_encoding`, `rtdb.v1.SpatialIndexOptions` is deleted, and `rtdb-geometry` is adopted as an RTDB Foundation crate with `rtdb.geometry` extension naming. Readers refuse format 226 stores. |
| 228 | Head annexes move to `rtdb/head-annex/v4\0` carrying the owner-sectioned opaque control-plane `Standing` section (`rtdb/standing/v1\0`) alongside `RestorableFloor` and row-deadline roots (`RowDeadlineRoots`, `RowDeadlineAppend`), and scoped-head CAS updates are bounded. Readers refuse format 227 stores and `rtdb/head-annex/v3\0` annexes. |
| 229 | `rtdb.adapter.v1.proto` splits into `rtdb.data.v1.proto` and `rtdb.cell.v1.proto` published through `rtdb-adapter-api` with passive Flight framing codec; `SubmitRequest` drops client-assigned `requested_micros` and `anchor` in favour of witnessed history time (`SubmitJudge`) and optional `HistoryWindow within`; `Refusal` adds `OutsideWindow = 63`; `ReadRange` adds `ReadProjection`; `SubmitFrame` moves to v5 (`TimeRefusalV1::OutsideEarly` / `OutsideLate`) and fingerprints use `rtdb.data.v1/submit\0`. Readers refuse format 228 stores and v4 Submit frames. Upgrade Adapter clients and servers together. |
| 230 | Protected-read and peer envelopes use the keys crate's `RTDBT\x03` AES-SIV token format. The header authenticates the database, generation and namespaced purpose. Readers refuse format 229 stores and `RTDBT\x01` tokens. Wrapped token-key metadata keeps `RTDBT\x02`. |
| 231 | Frame header v6 seals a genesis birth or a continuing header. Genesis carries its birth, coordinates and hiding digest without an entry time. Only a continuing control frame may carry a restore commitment. Readers refuse format 230 stores and v5 frame headers. Upgrade Adapter clients and servers together. |
| 232 | Frame header v7 carries system time only for a timed entry, with historical pending and terminal evidence encoded as distinct choices. Beacons and untimed control entries omit the time bytes. Readers refuse format 231 stores and v6 frame headers. Upgrade Adapter clients and servers together. |
| 233 | Source binding, restart, unbind and ingest decisions store the source retry key and fingerprint without encoding source commands as transaction operations. Readers refuse format 232 stores. |
| 234 | Database-level named deadlines (`Verb::EditDeadline`, `deadline/` and `deadline-receipt/` registers, `DueKind::{Deadline,DeadlineEdit,DeadlineReceiptExpiry}`, `ChangeKind::Due`, `PoolWatchLifecycle::Detail::Due`) are removed while row deadlines remain. Readers refuse format 233 stores and `ChangeKind` value 12. |
| 235 | External secret storage moves from `source-credentials/` to `secrets/<domain>/<name>` sealed as `rtdb-seal::Record` envelopes under `SecretVaultKey`. Readers refuse format 234 stores. |
| 236 | `RootPublish.reader_lease_floor` records the unpinned history floor instead of folding `oldest_pin()`, and replay checks it against the unpinned history floor while continuing to fold live history pins into the catalog read floor so expired pins release root objects without a log write while live pins still hold the floor. Readers refuse format 235 stores. |
| 237 | Legacy `source-watch/` registers (`SourceWatchIndex`, `SourceWait`, `SourceStream`), `DueKind::Source`, `cell::source_watch`, and `seam::{SourceWatch,ParkedSource}` are removed in favour of `rtdb-cell::due_runner` and `ControlFamily::SourceWatch` projections. Readers refuse format 236 stores. |
| 238 | Frame header v8 carries the canonical history Birth protobuf in Genesis. Create and Attach expose the signed database birth and reserve the former history id fields. Readers refuse format 237 stores, v7 frame headers and acknowledgements carrying those headers. Upgrade Adapter clients and servers together. |
| 239 | The retired Commissioned record and fresh-restore predicate are removed. Restore uses signed genesis evidence. Readers refuse format 238 and the retired record tag 14. |
| 240 | Created genesis writes an empty history entry and takes its database and writer epoch from the signed header. Readers refuse format 239, remainder bytes in a created genesis entry, and the retired Created body tag 52. |
| 241 | Cold roots (format 19), name reservations (format 6) and typed lifecycle receipts (format 2) omit the retired application history label. `Act::CreateReserved` carries its census declaration directly. Readers refuse format 240, cold root format 18, named envelope format 5 and typed receipt format 1. |
| 242 | Backend catalog ledgers (`LocalCatalogLedger`, remote `CatalogLedger`, `.tmp/catalog-ledger`, `CatalogAuthority`, and `terminal_name`) are removed; every backend uses reachability collection with a derived floor. Readers refuse format 241. |
| 243 | Delete legacy `cell::registers::member` (`member/<pool>/<ring>/<node>`, `alias/<pool>/*`, `membership/<pool>/snapshot`, `put_over`); all pool membership reads/writes use `ControlFamily::Member` and `ControlFamily::MembershipSnapshot` with conditional tag CAS (`MembershipAgent`). Readers refuse format 242. |
| 244 | Erasure metadata patches store only `MetadataPatch { file }` without a `dropped` artefact list (X8''''); followers do not subtract artefacts through metadata patches and audits read pre-erase derived objects from catalogs. Readers refuse format 243. |
| 245 | Remaining ordered-Store engine records and metadata (`Record::StorePurgeFloor`, `Record::StorePurgeReclaim`, `FoldMetaWire.{store_history_floor,last_store_reading,store_writer_fences}`, `Outcome::{StoreDenied,StoreWriterClosed}`, `Receipt.store_reading`, `STORE_RECORD_VERSION`) are removed with the Store v1 engine and `vendor/bijection*` exit. Readers refuse format 244 stores. |
| 246 | Resolved replica transactions reserve field 1002 after the search delta cutover. Search readers derive live postings lazily from the captured rows. Readers refuse format 245 stores and resolved replica records carrying the retired field. |
| 247 | `Anomaly` carries closed hierarchical `typed_kind: Kind` and typed `diagnostics: Diagnostics { retry_after, limit, effect }` in its binary encoding, deleting `AnomalyKind::from_wire_code` and `retry_after_micros` free-context keys. Readers refuse format 246. |
| 248 | Byte-storage `ObjectKey` and `Error` unify in `rtdb-blob`, deleting `rtdb-store::{error, key}` and the ten retired local-log error variants (`rtdb.storage/corrupt-log`, `rtdb.storage/deposed`, etc.). Readers refuse format 247 stores. |
| 249 | Erase-job progress moves out of `erase-ledger/` into its own sealed `KeyFamily::EraseProgress` (`data/<domain>/erase-progress/<issuer>/<position:016x>/<sha256-digest>`) with closed CBOR `EraseProgress` values verified against their key digest, and `erase_ledger::unlogged_punctures` opens every base and asking-database sibling through a strict typed key codec. Readers refuse format 248 stores. |
| 250 | Beacons encode an empty history entry and advance the version and witnessed lower bound. Readers refuse format 249 and the retired beacon body tag 36. |
| 251 | Removes `ScalarType::Transit` (`Type::Simple(12)`) and `Value::Transit` from persisted column metadata and encodes `RetainedAnomaly` as JSON instead of Transit MessagePack. Readers refuse format 250 stores and `Type::Simple(12)`. |
| 252 | Pool name registers (`name/<pool>/v2/*`) and cell census read fences (`census-fence/<cell>/*`) cut over to `ControlFamily::Name` and `ControlFamily::CensusFence` under `rtdb/<scope-kind>/<scope>/<class>/rtdb-cell/<family>/...`; legacy `cell::registers::{log,name}` and `store::directory::registers::census_fence` are deleted. Readers refuse format 251 stores. |
| 253 | Custody write operations (`Op::{CreateCustodyGroup,RevokeCustodyGroup,PlaceCustodyRow,ReserveCustodyPlacement,ReserveReviewedCustodyPlacement,CustodyRelease,AdmitCustodyResponse,LandCustodyBranch}`), `Row.{custody_group,protected_columns,custody_payload}`, `DuePurpose::{Revoke,Closure}`, `DueKey::{Revoke,Closure}`, and `ObligationReason::{Revoke,Closure}` are removed (X13 custody exit); `Op::DeletePlaced` moves to tag 13 and `Transact.custody_request_digest` renames to `request_digest`. Readers refuse format 252 stores. |
| 254 | `s3.proto` (`xtdb.aws.proto.S3ObjectStoreConfig`) is deleted in favour of Rust-owned `rtdb.s3/config` JSON configuration, and Azure desktop/PowerShell/process/CLI credential flows leave RTDB for `rtdb-cloud-identity`. Readers refuse format 253 stores. |
| 255 | Fork genesis writes a `ForkCatalog` section and, when its signed fork point has a digest, a `ForkFilterOpening` section. The opening carries the derived filter salt and canonical filter bytes. Readers refuse format 254 and the retired Forked body tag 42. |
| 256 | Cell route registers (`route/<cell>/v2/*`) cut over to `ControlFamily::Route` carrying placement only (`RouteRecord { pool, generation, claimant }`), `Tier` and `SetTier` are deleted in favor of per-pool `HistoryPolicy`, and `Provisioned` (named envelope format 7) and `ForkRetry` drop their `tier` field; legacy `cell::registers::route` and `store::directory::registers::route` are deleted. Readers refuse format 255 stores and named envelope format 6. |
| 257 | External source fold metadata, erase-ledger source cursors, and placed-reclaim source cuts cut over from `rtdb-format::source` to `rtdb-source-state` (`SourceRegister`, `SourceBinding`, `Cursor`, `Frontier`, `PendingRelease`, `HaltedReason`, `UpstreamId`); `rtdb-format::source`, `rtdb-tx::external_source`, `rtdb-kafka`, `rtdb-kafka-connect`, and `rtdb-pg-source` are deleted. Readers refuse format 256 stores. |
| 258 | Copy-on-write directory pages use `PhysicalObjectName` allocations exclusively (`RTDBCOW2`, 6-column branch pages); `PageAddress::Digest`, `DigestPageStore`, `PageWrites`, `RootRef::legacy`, `cow_page::page_key`, the per-build page salt, and the digest-root `RTDBCOW1` encoding are deleted. Readers refuse format 257 stores and `RTDBCOW1` roots. |
| 259 | Row-prefix pool watch (`RowFeedSelection`, `RowDatabaseCursor`, `RowSnapshotResume`, `RowChange`, `RowKeySpace`, `Capabilities.max_row_selections`, `LimitKind.ROW_SELECTIONS`, `LimitKind.ROW_PREFIX_BYTES`, and row-prefix fields on `FeedPositionRequest`, `PoolWatchRequest`, `PoolWatchPosition`, `PoolWatchPage`) deleted per Pass C; all retired tags reserved. Readers refuse format 258 stores. |
| 260 | Provider leaves (`rtdb-store-fs`, `rtdb-s3`, `rtdb-gcs`, `rtdb-azure`) cut over to single native clients over `rtdb-blob` (`BlobStore`, `BlobRetirement`, `ProviderProfile`, probing `open`), deleting `TerminalS3Scope`, legacy S3 register/version modules, legacy Azure copy/retirement modules, legacy XML/JSON provider schemas, and `object_store` leaf dependencies. Readers refuse format 259 stores. |
| 261 | Logged publication cuts over to create-only `UploadIntent` records under `intents/` (`TagOrigin::{Writer, Job}`, `Submission::{Direct, Staged}`) with passive `settle_intent`; deployment key `Cipher` and `EncryptingStore` are deleted in favour of `rtdb-seal::Record` for reclamation ledgers; `RemoteStore`, `PublicationLog`, `publications/`, and the external `object_store` crate are removed workspace-wide. Readers refuse format 260 stores. |
| 262 | Arrow extension names cut over to `rtdb_value::extension::ExtensionType` (`arrow.uuid`, `rtdb.keyword`, `rtdb.uri`, `rtdb.oid`, `rtdb.regclass`, `rtdb.regproc`, `rtdb.set`, `rtdb.tstz-range`, `rtdb.interval`), refusing legacy `xt/*` and bare `uuid`/`uri`/`set` extension names on input. Readers refuse format 261 stores. |
| 263 | `ArtefactRecord` carries typed `build_id`, `owner_view`, `format_generation`, and `read_pattern` fields (Pass K X8''', X8''''), erasure audit checks derived records by `OwnerView` equality, and `SearchAudit` / `SearchRunAudit` / erasure's `rtdb-search` edge are deleted. Readers refuse format 262 stores. |
| 264 | Placed-reclaim `DisposalCut` carries explicit `coverage: Coverage` (`Known` or `Unknown`, placed-reclaim register format 5) so declared-loss disposal authorizes before predicate resolution, retirement and tombstone, recording `Coverage::Unknown` when uncertified and removing no objects. Readers refuse format 263 stores and placed-reclaim format 4 images. |
| 265 | Arrow IPC files and streams cut over to the single canonical RTDB IPC encoder (`rtdb_format::ipc::canonical`) with exact field null counts, validity bitmaps only when nulls occur, standard Arrow V5 8-byte EOS markers, and native Arrow dense unions without `-1` undefined union cells; `java_layout`, `java_stream`, `plain_layout`, and `undefined` are deleted. Readers refuse format 264 stores. |
| 266 | `SchemaPage` (catalog `PAGE_FORMAT` 23) persists generic `IndexDeclaration` records for each table's side indexes (Pass K §2, §3 Q1). Readers refuse format 265 stores and catalog page format 22. |
| 267 | Transaction receipts (`Receipt`, binary `record_receipt` tuple, and `StoredReceipt` in `rtdb$receipts`) carry their retry-ledger retention horizon `not_after: Option<Timestamp>`; `rtdb_tx::ledger` enforces `(PrincipalKey, RetryKey)`, unreceipted `KeyExpired` and `KeyWindowTooLong` refusals (never clamped), durable `KeyConflict { receipt }` diagnostics, and read-path `read_receipt_status`. Readers refuse format 266 stores. |
| 268 | Pool grant trust roots cut over to `rtdb_trust::capability::RootSet` (`GRANT_ROOTS_FORMAT = 4`) with dedicated `PoolSignerSlot`, `RootRule::Threshold`, `RootCeiling { coverage, rights }`, and COSE_Sign1 canonical CBOR capability chains (`Delegation` / `Leaf` / `Chain`), deleting `DUE_ROOT_ID`, `RootDefinition`, `RootEdit`, `Scope`, `Confirmation`, and JSON chain signing. Readers refuse format 267 stores and grant-roots register format 3. |
| 269 | Key management moves to `rtdb-keys` with Pass L X13 three-way `GenerationState::{Live, Destroyed, Absent}`, dense generation minting (`rtdb.crypt/generation-gap`), whole-series retirement (`RetirementGrant::condemned_series`, `DatabaseKeys::destroy_series`), typed `Record` sealing for database log/reclaim keys, and `KeyRetirement::faulty` (`FaultyKeyService`); legacy per-generation destroy (`Destroyed`, `KeyRetirement::destroy`, `CustodyVault::destroy`) is removed. Readers refuse format 268 stores. |
| 270 | Retired legacy retry tables and modules (`xt.idempotency_receipts`, `xt.bounded_retry_receipts`, `xt.rtdb_replay_keys`, `idempotency_window`, `bounded_retry`, `replay_submission`, `guard_attribution`, `resolve/resolver/idempotency*`) and the dead Classic `Resolve`/`TxResolver` port (`tx/{resolve,tx_resolver,writer,control_order,resolved_tx,source_failure}`); `rtdb$receipts` via `rtdb_tx::ledger` and `DatabaseHandle::receipt_status` is the sole retry-receipt ledger. Readers refuse format 269 stores. |
| 271 | Collection state unifies under the plaintext `collection/` family in `rtdb-unit-store::collection` (`CollectionKey` typed codec refusing unknown/malformed keys; `RootRegister { epoch, live, pending }` writer-epoch fenced with `pins` and `archive_floor` removed; typed `RetiredObject` in `Retirement` and create-only `FinalRetirement`; multi-claimant create-only `Claim` with `Claimed<ObjectKey>` ticket; create-only `Tombstone`), deleting `root_registry.rs`, `retirements.rs`, `unrooted.rs`, `upload_tags.rs`, `disposal.rs`, `custody_due.rs`, `DISPOSED_AT`, `loss-released/`, `released-pins/`, `roots/`, `unrooted/`, `disposed/`, and `tags/`. Readers refuse format 270 stores. |
| 272 | Declared-loss verification moves into `rtdb-log::seat::Seat::seal_hot`, scoped heads bump to `rtdb/head-scope/v12\0` dropping the loss-evidence slot, and `RestoreCutProof::DeclaredLoss` carries no payload (`RestoreLoss` is empty); `DeclaredLossBasis`, `publish_loss_basis`, `checked_loss_basis`, `record_declared_loss`, `keep_declared_loss`, `declared_loss_floor`, `read_loss_predecessor`, `LossStorage::may_serve`, and `MultiDatabase::lost_parent` are deleted. Readers refuse format 271 stores and `v11` scoped heads. |
| 273 | Retired `reclaim/src/ledger/**` (`ReclamationLedger`), `unit-store/src/{ledger,retirement}.rs`, `format/src/{reset_retirement_step,trie_retirement_step,transaction_metadata}.rs`, `fold-persisted::TrieCollection`, `trie_catalog::edges`, and `TrieState::Garbage`'s `garbage_as_of` timestamp (Pass D §4, §6, I02-31, I13-17). Readers refuse format 272 stores. |
| 274 | Deleted funding, the decision clock, appointment writes, and the managed-workload write path (Pass A items 7, 85, 86; E:243): removed `format::{decision_clock, funded_control}`, `FundedReceipt` from `TransactionRecord`, `workload`/`workload_digest` from `StoredReceipt`, `decision_clock` from `Receipt`, and `WorkloadClaim`/`OriginalFamilyClaim`/`ReceiverClockObservation` token payloads. Readers refuse format 273 stores. |
| 275 | Deleted `CustodyVault`, `CustodyKeys`, `Context::CustodyValue`, and plaintext `CustodyTag` (X13 custody exit); erase-predicate sealing cuts over to `ErasePredicateKeys`/`PredicateVault` with header `RTDBP\x01` and AAD `rtdb/erase-predicate/v1\0`. Readers refuse format 274 stores. |
| 276 | RTDB's `head_feed` register families and `PublicationId` header slot are deleted in favour of `rtdb-cell::pool_feed` over Logkeeper's keeper advance stream; scoped heads bump to `rtdb/head-scope/v13\0` and private restores to `rtdb/head-restore/v8\0` with a 16-byte unique write header. Readers refuse format 275 stores and `v12`/`v7` scoped heads. |
| 277 | Replaced `ScanAccess::{RankedText, Ordered}` (`ScanTopK`, `OrderedTopK`, `EntityScope`) with `AccessClaim` on `ScanAccess::{Full, Points}`, deleted legacy top-k scan routes (`query/src/ranking.rs`, `query-scan/src/{ranking,ordered,scores}.rs`), and moved `rank_cutoff` to `rtdb-query-operators::sort::rank_cutoff` (Pass K §3.6, §3.7). Readers refuse format 276 stores. |
| 278 | Retired the intra-database SHARD-v1 production shard runtime (`writer/src/multi/shard/**`, `cell/src/database_handle/sharded_read.rs`, `session/src/connection/placed_route.rs`, `ShardBase`/`open_across`/`shard_reads`, `MultiOptions::shards`, `with_shards`/`start_shards`/`split_shard`/`follower_shard_heads`, and `rtdb.shard/*` error codes); sharding composes N independent databases above `WriterHandle` and read capture (Pass E item 8). Readers refuse format 277 stores. |
| 279 | Retired `placed_reclaim` (`reclaim/src/collection/placed.rs`, `store/src/directory/registers/placed_reclaim.rs`, `keys::envelope::Context::PlacedReclaim`), `bytes_held_unknown`, `CollectionEvidence`, and `RemovalDecision::Unknown` (Pass D §3.3, §6, N8, N9); collection decides removal directly over fresh reachability evidence and segment puncture skips `Record::Restored` frames directly. Readers refuse format 278 stores. |
| 280 | Removed `Branch`, `MAIN_BRANCH`, `MAX_BRANCH_BYTES`, `Layer`, `ClaimScope`, and `valid_branch_name` from `rtdb-keys::claims`; `ClaimEvidence` carries `{ basis, footprint, binding: ClaimBinding }` directly (Pass M §3.5). Readers refuse format 279 stores and retired `ClaimScope` claim payloads. |
| 281 | Cut over full-text search to per-owner Format 17 packed `CowTree` (`search/src/file.rs`) with corpus-independent `(max_tf, min_len)` summaries and corpus-free `SearchReceipt` (`root`, `spec_digest`), deleted Formats 13–16, `SearchManifest`, `SearchRun`, `SourceReceipt`, `SearchRunChange`, `TermDirectoryRoot`, `RetiredTermDirectory`, `RetiredSearchRun`, `TableBlock` fields 1000/1001/1003/1006, `SearchFileFormat`, and `Repairs`/`Suspect` (Pass K §2, §3.6). Readers refuse format 280 stores. |

Format 171 readers refuse format 170 stores, version 16 adapter records and version 1 Submit frames.
Upgrade adapter clients and nodes together before admitting format 171 traffic.

For the source-watch cutover, stop the old nodes and retain the saved upstream offsets, including offsets already acknowledged to PostgreSQL.
Rewrite each `source-watch/<pool>/observed/<source>` value as a format 2 checkpoint with its original `observed` offset, `generation` and `revision` zero, and `demand` set to `Vacant`.
Retire the old stream and wait keys, then restore waits for still-parked databases from their folded cursors and head epochs before admitting traffic.

For the format 136 cutover, stop the old writers before rewriting birth records or enabling the create-only node policy.
Rewrite `named/` records with envelope format 4, preserving feed keys and declared-loss links.
For each previously attached fork, write its deployed name and exact grants under its original reservation pool, then restore its birth name to its database id and its reservation access to `Hidden`.
Retain the existing route and pool-name rows.

The unit envelope's own format (`rtdb_unit_store::unit::FORMAT`, 3) is pinned beside it by `the_unit_envelope_format_is_registered_with_the_writer_format`, so a change to the envelope raises the writer format too.

### 11.5 Pending edges and unrooted publications (SPEC r4 Q12, Q13)

A fork records the root it reads on its edge by a second compare-and-swap, and collection walks every root an edge records, so the edge pins it until the fork settles.
A pending edge is safe without a walk of its own: its fork reads a registered root of the parent, or flushes and registers a new one, and the pass walks both.
Before it appends a `Publish`, a writer records the publication's objects with the record's position in `unrooted/<db>`.
Collection keeps them until a walked root of the database reaches that position, so a database left cold after a fenced writer epoch's last `Publish` keeps them however long it stays cold.
The grace still applies on top, and so does its window between the last catch-up and a deletion; worker uploads not yet published have only the grace, until objects carry upload tags (SPEC r4 §6.3).

### 11.6 Edges hold their roots (SPEC r4 Q13)

A fork edge records the parent's newest root by name when it opens, and collection walks it while the edge is open, so a pending edge needs no argument about the registry.
The 15-minute hold on a fork's cut is gone: a parked parent appends nothing, its edge keeps the root it names, and `close_fork_edge` releases any hold an earlier fork of an awake parent appended as it closes the edge.
The lifecycle's bound on the intent's timer went with it.
An edge whose bind or abort could not reach the parent's writer stays open, with its hold, until a later close.

### 11.7 Upload tags, and no deletion grace (SPEC r4 §6.3, Q12)

`UnitStore::sealing(generation, tag)` takes an `UploadTag`, and every published object and catalog page it writes is tagged first, as `tags/<db>/<epoch>/<key>`.
The writer's store tags with its writer epoch; a worker's with the writer epoch in its job's `JobRoot.epoch`, so worker outputs not yet published are tagged too.
A pass removes the tag of an object a root reaches, and deletes an unreachable object only once every writer epoch its tags name has ended: the database is disposed, or a later writer epoch registered roots.
The candidate ledger and its grace are gone, and an untagged unreachable object goes in the pass that finds it.
`collection_grace` remained for tombstone walks, disposal pacing and notice cadence until readers restarted on a missing file (§11.10).
An object written and superseded between two passes while its writer epoch lives keeps its tag until the writer epoch ends.

### 11.8 Collection walks root objects (SPEC r4 §6.1)

A pass counts each lineage member's newest root object among its current roots beside its registered roots, and an unrooted publication settles against the newer of the two.
A fork child whose newest root object is still its birth `ForkRoot` has the parent's root it names walked, so a child that has not flushed keeps its state after the parent's edge closes and the parent retires that root.
Root objects are tagged for their writer epoch, and once published collection retires them by their own rule (§11.13).
Registries stay for what root objects do not carry: retained roots for as-of reads and restores, and fork pins.

### 11.9 Only a tagged handle writes published objects (SPEC r4 §6.3)

`UnitStore::sealed_upload` refuses a published object or catalog page through a store without a sealing handle (`rtdb/untagged-upload`), and only `UnitStore::sealing(generation, tag)` makes one.
The raw provider store is opened in `server/src/multi.rs` and reaches nothing but `DomainStorage::new`, where it is wrapped at once.
`DomainStorage.store` is an untagged `UnitStore`, so it refuses those families too.
So an untagged object under `~objects/` or `catalog/` comes from outside the domain's writers, and the first pass that finds it unreachable may delete it.

### 11.10 Reads restart instead of a grace (IDEAL §4, T3)

A Flight v1 query opens and pulls its first batch in a loop that starts again on the database's newest root when a file it reads has gone, up to `READ_RESTARTS` (3) times, then refuses `rtdb/read-restarts-exhausted`.
A read that has delivered part of its answer fails on a lost file rather than finishing from another root.
With that in place, `collection_grace` and registry tombstones are gone: a deregistered root is walked no longer, and a disposed database id's registry goes once no fork child needs a pin.
Root leases are gone: no read, job or scratch database leases its root, and a job whose root is collected under it fails on the missing file and is offered again.
`retired_generation_grace` has to cover a read's lifetime, since a lost key does not restart a read; keyring puncture (part 4) replaces the key ledger's sessions.
Disposal pacing is `DomainOptions::disposal_pace`, which the server sets to `collectionInterval`, and the laggard wake cadence is `notice_cadence`.
The `collectionGrace` configuration key is refused.
pgwire reads restart the same way: a portal, whether opened by the simple or the extended protocol, by `EXECUTE`, or for `COPY TO`, opens and pulls its first batch in that loop, and Parse, and a simple query's preparation, prepare again on a lost catalog page.
A file lost after delivery has begun fails the read as `rtdb/root-collected`, which pgwire, like `rtdb/read-restarts-exhausted`, reports as SQLSTATE `40001`.

### 11.11 Abandoned fork edges close by timer (SPEC r4 §5.5, Q13)

A fork, and a declared loss's successor, arms `fork_edge/<child>` beside `fork/<child>`, naming the parent, before the edge opens.
The fork clears it once it closes the edge itself; otherwise it fires at the bind bound and closes the edge, releasing its hold.
By then the child is absent or ended, so nothing reads through the edge, or it is bound and the parent's `Fork` pin keeps its basis, as on the fork's own close.
A parent whose edge holds a root needs its writer to release the hold: the act wakes it when no writer is here, and fires again if the writer is elsewhere.
Closing an edge with no hold needs no writer, so an edge from a cold parent closes from a scratch database.
A declared loss's successor edge, which nothing closed before, now closes this way too.

### 11.12 An expired empty segment reads as fenced (Logkeeper `37d6fa6c`)

Keepers expire a segment nothing was ever appended to, hours after its genesis, leaving the tombstone `{fenced, accepted: base − 1}`.
A waker that won its CAS but paused past that expiry finds the tombstone, or `NotFound`, on its first append, and treats either exactly as `Fenced`: `needs_reseal` holds and it reseals onto a fresh segment at the same base.
No record is at risk, because the segment held none.
The segment's orphan timers stay on the expired segment, not on its successor; that is the control plane's side.

### 11.13 Collection is per database, driven by retirements (IDEAL §5)

Collection no longer marks the domain: `DomainStorage::collect()` is gone, and `Reclamation::collect_db(db)` collects one database on the events that retire its files.

A writer records, before each `RootPublish`, what the root retires relative to the root it supersedes and what it adds, as `collection/retired/<db>/<at:020>-<root digest prefix>` (format 14, §11.4).
`BoundedCatalog::changes_to` computes both from the two images, loading only the tables whose table page changed.
`retired` holds the catalog pages, published objects and unit keys the predecessor reaches and the root does not, and the predecessor's top page; `added` holds the pages, published objects, top page and root object the root brings.
A record is computed from the writer's committed catalog, so it is true whether or not its `RootPublish` lands.

The lineage manifest `lineage/<db>/manifest` records the database's parent, open fork edges and live-child count.
Before a fork publishes its birth root, it records the child's birth and inserts `lineage/<db>/children/<child>` in the parent's paged index.
The parent reserves the count and records the pending index edit together, so a retry can finish an interrupted write without counting it again.
Only operations that need child identities traverse the paged index.
A pass over `db` reads its lineage up to the top ancestor and down through every descendant, ended ones included.
Each member's current roots are its registered and pinned roots, the roots its open fork edges pin, and its newest root object, or for a child not yet rooted the parent's root its `ForkRoot` names.

A pass over `db`:

* untags what each record's root adds, once the registry records that root as published;
* carries out each record in root order: it waits while `db` still has a current root before the record's position, since a root at or past that position reaches nothing the record retires; otherwise it deletes each retired object that no other member's current root reaches, re-reading the members' registries and manifests before each deletion, and deletes the record once nothing it retires is left;
* deletes a unit key only if its generation is already destroyed, and otherwise leaves it to the keyring step without holding the record;
* deletes what `db` uploaded under an ended writer epoch (a tag under an epoch below the registry's, or any tag of a disposed database) that no current root reaches and no `Publish` beyond `db`'s newest root names;
* retires `db`'s superseded root objects.

A deletion of a missing object succeeds, and each collector re-checks the lineage before each deletion, so two collectors of one database each delete only what they found unreachable.
The keyring step, puncturing the keys of the deleted objects and deleting a keyring once its objects are gone, is the hook `DomainStorage::puncture_retired`, a no-op until `eg-w4/keyring` lands.

Root objects are retired by `rtdb_fold_persisted::placed_roots::retired`, ranked by the roots the registry records as published: the registry marks the root a cut registers before its `RootPublish` as pending.
It keeps the newest published root's object and the one before it, every object above the newest published, any named by a registered root, pin, open edge or reverse birth-root reference, any published after the restore floor, and the newest published at or below it.
A root object is tagged for its writer epoch before it is written, so one whose `RootPublish` never landed leaves once that writer epoch has ended, like any other unpublished upload.
The restore floor is the newest root's read floor lowered to its published reader lease floor and its oldest live scoped hold and pin.
A fork or restore anywhere in the restorable range finds a root at or below its cut.

Disposal writes one more record, at position `u64::MAX`, retiring everything the ended database's roots reached and every object its log names beyond them, before its roots are deregistered.
Its passes carry out its records once no fork child needs one of its pins, then sweep its own prefixes, keeping what a member of its lineage still reaches.
Its lineage manifest stays while the live-child count is positive.
Disposal deletes the swept database's entries in its parent's child and loss indexes before decrementing the parent's count.
Each live ancestor is then collected, since what the ended database reached may have held its records.

| Event | Collects |
| --- | --- |
| a root cut that retired something arms `collect` (rounded up to a minute), and a park that cut a root arms it at once | the database, without waking it (`Requests::collect`) |
| a writer's epoch trim | its own database |
| `ForkReleased` | the parent that released the pin |
| a fork edge closing, by its fork or its `fork_edge` timer | the parent |
| a new writer epoch registering, when an earlier writer epoch left a tag | its own database |
| a disposal and each `dispose` timer (`collect_disposed`) | the disposed database, then each live ancestor |

An idle database with no event costs nothing.
The pass walks each member's current roots one at a time, stopping once one reaches the object in question.
A pass over a database with no relatives reads its records, its tags, its registry and lineage manifest, its unrooted manifest and its root objects; it walks another member's roots only when a record or orphan of its own needs the check.

What remains domain-wide:

* `Reclamation::audit` runs for each database the node writes and reads that database's retirement records, upload tags, and disposal state. It deletes nothing and starts no pass; a count that keeps growing names a database whose events are not firing.
  It also names the strays: every object under `~objects/` and `catalog/` that no upload tag, no retirement record and no `unrooted` entry names and no current root of any database reaches, read again before it is named. Every upload is tagged before it is written, so each stray is logged as an incident. This is the one walk of every database's current roots left, and while it cannot read some database's collection state it names none and logs that database instead.
* `named_generations` and `generation_namers`, which rotation and key reclamation read over every registry.
* `notice_laggards`, `custody_readers`, `lost_successors` and the condemned-copy ledger's writers, which erasure reads over every registry; the keyring lane replaces them.

