//! The writer on the head register: `open_writer`, `park_cold`, the cold restore and the fork root.

use rtdb_fold_persisted::placed_roots::{ColdImage, ColdRoot};
use rtdb_store::ObjectRead;
use std::sync::MutexGuard;

use logkeeper_contract::{
    BatchSeal, BoxFuture, CellId, Checkpoint, CheckpointEvidence, DbRef, Feed, Fresh, Head, HeadReads, HeadVersion, KeyDigest, Next, NodeId,
    PoolId, Predecessor, ReadResult, Record as KeeperRecord, Refusal, RootBasis, Scope, Sealed, SegmentId,
    SegmentRef, UnknownCause, Versioned, WriteError, Writer, root_digest,
};
use logkeeper_testkit::{FaultLog, LogCall, MemoryLog, MemoryLogWorld, TestIdentities};
use rtdb_log::{DatabaseLog, FENCE_CERTIFICATE};
use rtdb_log::log_address::db_ref;

use super::*;
use rtdb_fold_persisted::placed_roots::recovery::Won;
use rtdb_fold_persisted::persisted::history::ForkFrom;
use crate::multi::ColdParked;

const KEY: KeyDigest = [1; 32];

/// The keepers' writer silence `q` of every memory log here.
const Q: Duration = Duration::from_millis(100);

/// The one cell and pool every memory log here stands for.
fn scope() -> Scope {
    Scope { cell: CellId::new("memory").unwrap(), pool: PoolId::new("memory").unwrap() }
}

/// Whether a read refused as a dropped segment does: `Punctured` once its key is gone, `NotFound` once its keepers
/// dropped it.
fn dropped<T>(read: std::result::Result<T, Refusal>) -> bool {
    matches!(read, Err(Refusal::Punctured | Refusal::NotFound))
}

/// Reads an archived cut through the cell's unsealing unit store, matching how nodes read `KeyFamily::AdapterEvidence`.
async fn read_kept_cut(cell: &Cell, at: Lsn) -> rtdb_value::error::Result<Option<([u8; 32], rtdb_log::writer_seal::WriterSeal)>> {
    let units = cell.units();
    crate::read_kept_cut(units.as_ref(), "test", DATABASE, at).await
}

/// Asserts that `archived` and `earlier` seal the same batch in the same segment: both verify under the segment's
/// genesis, share their span, chain digests and plaintext root, and `archived` carries a commit watermark at least as
/// high as `earlier` (re-signing a batch end updates `commit` and its signature).
fn assert_same_batch_seal(
    archived: &rtdb_log::writer_seal::WriterSeal,
    earlier: &rtdb_log::writer_seal::WriterSeal,
) {
    assert_eq!(archived.genesis, earlier.genesis);
    let archived_seal = archived.seal.expect("archived batch seal");
    let earlier_seal = earlier.seal.expect("earlier batch seal");
    assert!(archived_seal.verifies_batch(&archived.genesis.header()));
    assert!(earlier_seal.verifies_batch(&earlier.genesis.header()));
    assert_eq!(
        (archived_seal.last, archived_seal.previous_last, archived_seal.previous, archived_seal.chain, archived_seal.plain_root),
        (earlier_seal.last, earlier_seal.previous_last, earlier_seal.previous, earlier_seal.chain, earlier_seal.plain_root),
    );
    assert!(archived_seal.commit >= earlier_seal.commit);
}

/// One memory log world: its registers, segments and keepers, and the hooks a test reaches them through.
#[derive(Clone)]
struct Mem(Arc<std::sync::Mutex<MemoryLogWorld>>);

impl Mem {
    fn new() -> Self {
        let mem = Self(MemoryLog::world(Q));
        mem.set_time(10);
        mem
    }

    /// An empty world whose keepers sign with this one's identities, as another register under the same cell CA.
    fn sharing(&self) -> Self {
        let mem = Self(MemoryLog::world_sharing(Q, self.world().identities()));
        mem.set_time(10);
        mem
    }

    fn world(&self) -> MutexGuard<'_, MemoryLogWorld> { self.0.lock().unwrap() }

    /// Node `key`'s log of `db`, which fetches the roots its checkpoints name from `cell`'s root objects.
    fn log(&self, cell: &Cell, key: KeyDigest, db: Uuid) -> DatabaseLog {
        DatabaseLog::open(Arc::new(self.handle(cell, key)), self.world().identities(), rtdb_log::CellLimits::TEST_DEFAULT, &scope(), db)
    }

    fn handle(&self, cell: &Cell, key: KeyDigest) -> MemoryLog {
        let scope = scope();
        MemoryLog::handle(&self.0, key, NodeId(u128::from(key[0])), scope.cell, scope.pool, cell.storage.parent_roots())
    }

    fn holds_key(&self, segment: SegmentId) -> bool { self.world().holds_key(segment) }
    fn lose_member(&self, segment: SegmentId) { self.world().lose_member(segment) }
    fn set_time(&self, micros: i64) { self.world().set_time(micros) }
    fn skew(&self, keeper: logkeeper_contract::KeeperId, micros: i64) { self.world().skew(keeper, micros) }
    fn limit_appends(&self, writer: KeyDigest, appends: usize) { self.world().limit_appends(writer, appends) }
    fn accept_on_minority(&self, segment: SegmentId, record: KeeperRecord) { self.world().accept_on_minority(segment, record) }
    fn short_fence(&self, segment: SegmentId, replies: usize) { self.world().short_fence(segment, replies) }
    fn expire(&self, segment: SegmentId) { self.world().expire(segment) }
    fn silence(&self, writer: KeyDigest) { self.world().silence(writer) }
}

/// A database born `Cold { empty }` in `log`, and node `KEY`'s log of it.
async fn born(cell: &Cell, log: &Mem) -> (DatabaseLog, Versioned<Head>) {
    let handle = log.log(cell, KEY, DATABASE);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty).await.unwrap();
    let head = handle.heads.birth(&handle.db, logkeeper_contract::Birth::empty(handle.db.db, empty.root)).await.unwrap();
    (handle, head)
}

/// Seals `log`'s head `Hot` from `version`, returning the head it installed and the capability to write its segment.
async fn seal_hot(log: &DatabaseLog, version: HeadVersion) -> (Versioned<Head>, Box<dyn Writer>) {
    match log.heads.seal(&log.db, version, Next::Hot { checkpoint: None }).await.unwrap() {
        Sealed::Hot { head, writer } => (head, writer),
        Sealed::Settled(head) => panic!("a seal to Hot installs a writer, not {head:?}"),
    }
}

/// The `Won` a wake of `cold` hands its writer, with the capability `writer`.
fn woken(log: &DatabaseLog, writer: Box<dyn Writer>, version: HeadVersion, cold: &Head) -> Won {
    Won { log: log.clone(), writer, version, root: ColdImage::of_cold_head(cold).expect("a wake starts from a Cold head"), tail: Vec::new() }
}

/// Wakes the database from `cold` and returns its seated writer.
async fn wake(cell: &Cell, handle: &DatabaseLog, cold: Versioned<Head>) -> WriterCore {
    let (won, writer) = seal_hot(handle, cold.version).await;
    let mut database = cell.storage.writer_state(handle.database()).await.unwrap();
    database.seat_lifecycle().open_writer(woken(handle, writer, won.version, &cold.value)).await.unwrap();
    database
}

#[tokio::test]
async fn a_failed_move_fence_leaves_the_actor_withdrawn() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let writer = wake(&cell, &handle, cold).await;
    let pipeline = crate::WriterHandle::new(writer);
    log.short_fence(segment(&handle).await.id, 1);

    assert!(pipeline.fence_for_move().await.is_err());
    assert_eq!(pipeline.status().role, Role::Follower);
    assert!(pipeline.transact(put(1, 1, "after failed move")).await.is_err());
}

/// What a writer opened from, kept once its `Won` moved into the database.
struct Opened {
    root: ColdImage,
    tail: Vec<SegmentRef>,
    segment: SegmentRef,
}

impl Opened {
    fn of(won: &Won) -> Self {
        Self { root: won.root.clone(), tail: won.tail.clone(), segment: won.segment().clone() }
    }
}

/// Withdraws `writer` and reseals its segment onto fresh members through its capability.
async fn reseal(cell: &Cell, writer: &mut WriterCore) -> Won {
    let withdrawn = writer.seat_lifecycle().withdraw().await.expect("a seated writer hands back its capability");
    withdrawn.reseal(cell.store.as_ref()).await.unwrap_or_else(|refused| panic!("the reseal is refused: {:?}", refused.anomaly))
}

async fn writer_database(cell: &Cell) -> WriterCore {
    cell.storage.writer_state(DATABASE).await.unwrap()
}

#[tokio::test]
async fn a_writer_appends_nothing_until_the_head_names_its_segment() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let (won, writer) = seal_hot(&handle, cold.version).await;
    let segment = writer.segment().clone();
    let stale = Won {
        log: handle.clone(), writer, version: cold.version,
        root: ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap(), tail: Vec::new(),
    };
    let mut database = writer_database(&cell).await;
    assert_eq!(database.seat_lifecycle().open_writer(stale).await.unwrap_err().code, "rtdb/no-writer",
        "a version the head has moved past is not this writer's CAS");

    // The refused open consumed that capability; the node's next seal over its own segment installs another.
    let (won, writer) = seal_hot(&handle, won.version).await;
    let won = Won::failover(handle.clone(), writer, cell.store.as_ref(), won).await.unwrap();
    assert_eq!(won.tail, vec![segment], "the refused writer's segment is the tail above the birth root");
    let own = won.segment().clone();
    let mut database = writer_database(&cell).await;
    database.seat_lifecycle().open_writer(won).await.unwrap();
    let receipt = database.apply_transaction(&put(1, 1, "awake")).await.unwrap();
    let query = handle.segments.query(&own).await.unwrap();
    assert!(query.commit.0 >= receipt.basis.position(), "the write is in the writer's own segment");
}

/// The segment the database's `Hot` head names.
async fn segment(handle: &DatabaseLog) -> SegmentRef {
    handle.head().await.unwrap().value.segment().expect("the database is awake")
}

/// A history-window record encoded at the next position of `segment`, accepted by one keeper only.
async fn adopt_window(log: &Mem, handle: &DatabaseLog, writer: &WriterCore, micros: u64) {
    let segment = segment(handle).await;
    let at = Lsn(handle.segments.query(&segment).await.unwrap().target.0 + 1);
    use rtdb_tx::log_entry::RecordLog;
    let section = rtdb_format::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros }).unwrap().into_untyped();
    let mut entry = rtdb_log::segment_log::Entry {
        epoch: WriterEpoch(writer.seat_status().head_version().unwrap().0),
        record: Record::Beacon,
        witnessed: Vec::new(),
        fork: None,
        sections: rtdb_history::Entry::new(vec![section]).unwrap(),
        coordinates: Default::default(),
    };
    log.accept_on_minority(segment.id, writer.db_log.encode(at, writer.state().stream, &mut entry).await.unwrap().record);
}

#[tokio::test]
async fn a_parked_database_wakes_from_its_root_with_every_write() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let last = writer.apply_transaction(&put(1, 1, "parked")).await.unwrap();

    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, last_masking }, root, basis: RootBasis::Checkpoint(_) }) = &sealed.value else {
        panic!("a park records the checkpoint it sealed at")
    };
    assert_eq!((*through, *last_masking), (parked.root.through, parked.root.last_masking));
    assert_eq!(parked.chain, *chain, "the park seals on the chain the fence recovered");
    assert!(parked.due.by_key().contains_key(&crate::due::DueKey::Collect), "the root moved past the empty one it opened from");
    assert_eq!(rtdb_fold_persisted::placed_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().map(|root| root.through), Some(parked.root.through));

    let mut woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.head().cut().basis, last.basis);
    woken.apply_transaction(&put(2, 2, "after wake")).await.unwrap();
}

/// Parks a database rolled from S1 onto S2, with `after` written on S2, and checks that the park dropped S1 before its
/// Cold seal and that the woken database reads every write from the root.
async fn park_after_a_roll(after: bool) {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let mut last = first.apply_transaction(&put(1, 1, "on S1")).await.unwrap();
    first.flush_writer().flush().await.unwrap();
    let first_cut = last.basis.position();
    let evidence = first.write_view().adapter_cut_evidence(first_cut).await.unwrap().unwrap();
    let s1 = segment(&handle).await;
    let (mut second, won) = resealed(&cell, &log, &handle, first).await;
    assert_eq!(won.tail, vec![s1.clone()]);
    let next_base = second.db_log.seat().unwrap().segment().genesis.base.0;
    if after {
        last = second.apply_transaction(&put(2, 2, "on S2")).await.unwrap();
    }
    let parked = second.seat_lifecycle().park_cold().await.unwrap();
    let sealed = second.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(!log.holds_key(s1.id), "the park dropped S1's K_S before sealing Cold");
    assert!(dropped(handle.segments.read(&s1, Lsn(1), 1).await));
    let kept = read_kept_cut(&cell, Lsn(first_cut)).await.unwrap();
    assert_eq!(kept, Some(evidence));

    let woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.head().cut().basis, last.basis);
    assert_eq!(super::visible_docs(&woken).await, if after { 2 } else { 1 });

    handle.raise_restorable_floor(handle.observe_head().await.unwrap(),
        rtdb_log::restorable_floor::RestorableFloor { position: next_base, time_micros: None }).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&handle).await.unwrap();
    assert!(read_kept_cut(&cell, Lsn(first_cut)).await.unwrap().is_none());
}

#[tokio::test]
async fn awake_gc_keeps_restore_history_until_the_floor_raise_succeeds() {
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    let world = Mem::new();
    let (_, cold) = born(&cell, &world).await;
    let faults = Arc::new(FaultLog::new(world.handle(&cell, KEY)));
    let log = DatabaseLog::open(Arc::clone(&faults), world.world().identities(), rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &log, cold).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    world.set_time(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "pinned")).await.unwrap();
    writer.forks().pin_time("nightly", first.system_time, super::longest(first.system_time)).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let (mut writer, _) = resealed(&cell, &world, &log, writer).await;
    world.set_time(2_000_000);
    let latest = writer.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();

    let old = Lsn(first.basis.position());
    let kept = || read_kept_cut(&cell, old);
    assert!(kept().await.unwrap().is_some());
    let epoch = writer.authority().unwrap();
    let release = rtdb_format::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPinReleased { name: "nightly".into() }).unwrap().into_untyped();
    writer.writes().append_sections(epoch, rtdb_history::Entry::new(vec![release]).unwrap()).await.unwrap();
    let before = log.head().await.unwrap();
    assert!(matches!(before.value, Head::Hot { .. }));
    faults.inject(LogCall::SetAnnex, WriteError::Definite(Refusal::Busy));
    assert!(writer.flush_read().collect().await.is_err());
    assert_eq!(faults.pending(LogCall::SetAnnex), 0);
    assert_eq!(log.head().await.unwrap(), before);
    assert!(kept().await.unwrap().is_some());

    writer.flush_read().collect().await.unwrap();
    let raised = log.head().await.unwrap();
    assert!(raised.differs_only_by_annex(&before));
    assert_eq!(RestorableFloor::from_head(&raised).unwrap().position, latest.basis.position());
    assert!(kept().await.unwrap().is_none());
}

#[tokio::test]
async fn awake_restore_at_the_floor_survives_a_crash_between_raise_and_gc() {
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    let world = Mem::new();
    let (log, cold) = born(&cell, &world).await;
    let mut writer = wake(&cell, &log, cold).await;
    world.set_time(1_000_000);
    let old = writer.apply_transaction(&put(1, 1, "before the floor")).await.unwrap().basis.position();
    writer.flush_writer().flush().await.unwrap();
    let (mut writer, _) = resealed(&cell, &world, &log, writer).await;
    world.set_time(2_000_000);
    let kept = writer.apply_transaction(&put(2, 2, "floor")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    world.set_time(3_000_000);
    writer.apply_transaction(&put(3, 3, "rewound")).await.unwrap();
    let floor = RestorableFloor { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    let raised = log.raise_restorable_floor(log.observe_head().await.unwrap(), floor).await.unwrap();
    drop(writer);

    assert!(matches!(raised.value, Head::Hot { .. }));
    assert_eq!(log.head().await.unwrap(), raised);
    assert!(read_kept_cut(&cell, Lsn(old)).await.unwrap().is_some());
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&log).await.unwrap();
    assert!(read_kept_cut(&cell, Lsn(old)).await.unwrap().is_none());

    let (hot, capability) = seal_hot(&log, raised.version).await;
    assert_eq!(RestorableFloor::from_head(&hot), Ok(floor));
    let won = Won::failover(log.clone(), capability, cell.store.as_ref(), hot).await.unwrap();
    let mut recovered = writer_database(&cell).await;
    recovered.seat_lifecycle().open_writer(won).await.unwrap();
    let restored = recovered.forks().restore_to(kept.system_time, None).await.unwrap();
    assert_eq!(restored.cap, kept.system_time);
    assert_eq!(super::visible_docs(&recovered).await, 2);
}

#[tokio::test]
async fn restorable_floor_survives_a_crash_before_gc_and_can_be_restored_after_gc() {
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_store::directory::registers::terminal::TerminalCut;
    use rtdb_history::lineage::restore::RestoreScopeChange;

    let cell = Cell::new();
    let world = Mem::new();
    let (log, cold) = born(&cell, &world).await;
    let mut writer = wake(&cell, &log, cold).await;
    world.set_time(1_000_000);
    let old = writer.apply_transaction(&put(1, 1, "retired")).await.unwrap().basis.position();
    writer.flush_writer().flush().await.unwrap();
    let (mut writer, _) = resealed(&cell, &world, &log, writer).await;
    world.set_time(2_000_000);
    let kept = writer.apply_transaction(&put(2, 2, "floor")).await.unwrap();
    world.set_time(3_000_000);
    writer.apply_transaction(&put(3, 3, "rewound")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let floor = RestorableFloor { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    log.raise_restorable_floor(log.observe_head().await.unwrap(), floor).await.unwrap();
    drop(writer);
    let observed = log.head().await.unwrap();
    assert_eq!(RestorableFloor::from_head(&observed), Ok(floor));
    assert!(read_kept_cut(&cell, Lsn(old)).await.unwrap().is_some());

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&log).await.unwrap();
    assert!(read_kept_cut(&cell, Lsn(old)).await.unwrap().is_none());
    assert!(read_kept_cut(&cell, Lsn(floor.position)).await.unwrap().is_some());

    let mut reader = cell.storage.reader_state(DATABASE).await.unwrap();
    let to = TerminalCut { position: floor.position, time_micros: floor.time_micros };
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [9; 32], predecessor_epoch: observed.version.0,
        successor_epoch: observed.version.0 + 1, pool: log.db.pool.to_string(), cell: log.db.cell.to_string(),
        cut_time_micros: None, proof: None, kept_database: None,
    };
    let (restored, receipt) = reader.forks().restore_cold_cut(&log, to, observed.version, scope).await.unwrap();
    assert_eq!(receipt.unwrap().restore.position, floor.position);
    assert_eq!(RestorableFloor::from_head(&restored), Ok(floor));
}

#[tokio::test]
async fn park_archives_only_the_tail_of_a_partly_archived_segment() {
    use crate::multi::cut_evidence::PACK_RECORDS;
    use rtdb_unit_store::seal_archive::{Archive, SegmentRange};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let segment = writer.db_log.seat().unwrap().segment();
    let first = segment.genesis.base.0;
    let last = first + PACK_RECORDS - 1;
    let prefix = SegmentRange { first, last, segment: segment.id.0 };
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", DATABASE);

    let writer_epoch = writer.authority().unwrap();
    for _ in 0..=PACK_RECORDS {
        writer.writes().append_control(writer_epoch, rtdb_format::log_record::Record::Beacon).await.unwrap();
    }
    assert!(archive.contains(prefix).await.unwrap());
    assert!(archive.cut(last + 1).await.unwrap().is_none());

    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let end = parked.root.through.0;
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(archive.contains(SegmentRange { first: last + 1, last: end, segment: segment.id.0 }).await.unwrap());

    let page = archive.seals_after(last - 1, end, 2).await.unwrap();
    let before = page[0].witness.seal.unwrap();
    let after = page[1].witness.seal.unwrap();
    assert_eq!((before.last, after.last), (Lsn(last), Lsn(last + 1)));
    assert!(after.links_onto(&before));
}

#[tokio::test]
async fn a_park_after_a_roll_drops_the_rolled_segment_and_wakes_from_the_root() {
    park_after_a_roll(true).await;
}

#[tokio::test]
async fn a_park_right_after_a_roll_cuts_a_root_to_cover_the_rolled_segment_and_drops_it() {
    park_after_a_roll(false).await;
}

#[tokio::test]
async fn an_exact_cut_below_the_replay_tail_uses_the_retained_predecessor() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let receipt = first.apply_transaction(&put(1, 1, "on the predecessor")).await.unwrap();
    let at = receipt.basis.position();
    let original = first.write_view().adapter_cut_evidence(at).await.unwrap().unwrap();
    let predecessor = segment(&handle).await;
    let (successor, _) = resealed(&cell, &log, &handle, first).await;
    successor.db_log.seat().unwrap().writer.forget(&[predecessor.id]);
    assert!(handle.segments.read(&predecessor, Lsn(at), 1).await.is_ok());

    assert_eq!(successor.write_view().adapter_cut_evidence(at).await.unwrap(), Some(original));
}

#[tokio::test]
async fn a_committed_adapter_cut_can_retry_while_its_seal_is_pending() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(&cell, KEY)));
    let handle = DatabaseLog::open(Arc::clone(&faults), log.world().identities(), rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &handle, cold).await;
    let committed = writer.apply_transaction(&put(1, 1, "committed")).await.unwrap().basis.position();

    faults.inject(LogCall::Read, WriteError::Definite(Refusal::NotFound));
    assert_eq!(writer.write_view().adapter_cut_evidence(committed).await.unwrap(), None);
    assert!(writer.write_view().adapter_cut_evidence(committed).await.unwrap().is_some());
}

/// A crash between the Cold seal and the parker's drop of the segment it sealed: the woken writer finds that segment
/// from its genesis's checkpoint and drops it, at its next flush or park.
#[tokio::test]
async fn a_segment_a_crash_left_undropped_after_the_cold_seal_drops_once_the_database_wakes() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let parked_on = segment(&handle).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(log.holds_key(parked_on.id), "the parker crashed before its drop");

    let mut woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.db_log.seat().unwrap().stand().tail, vec![parked_on.clone()], "the woken writer reaches the sealed segment");
    let resealed = woken.seat_lifecycle().park_cold().await.unwrap();
    assert!(!log.holds_key(parked_on.id), "the next park drops it before sealing");
    woken.seat_lifecycle().seal_parked(resealed).await.unwrap();
}

#[tokio::test]
async fn an_idle_repark_keeps_the_opened_root_and_its_original_cut() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let applied = writer.apply_transaction(&put(1, 1, "preserved")).await.unwrap();

    let first = writer.seat_lifecycle().park_cold().await.unwrap();
    let through = first.root.through;
    let cold = writer.seat_lifecycle().seal_parked(first).await.unwrap();
    let original = rtdb_fold_persisted::placed_roots::object_at(cell.store.as_ref(), DATABASE, through).await.unwrap();

    let mut writer = wake(&cell, &handle, cold).await;
    assert_eq!(writer.head().cut().basis, applied.basis, "the first wake preserves the data cut");
    let next = writer.seat_lifecycle().park_cold().await.unwrap();
    assert!(next.root.through > through);
    let cold = writer.seat_lifecycle().seal_parked(next).await.unwrap();
    let same_root = rtdb_fold_persisted::placed_roots::object_at(cell.store.as_ref(), DATABASE, through).await.unwrap();
    assert_eq!(same_root, original);

    let reopened = wake(&cell, &handle, cold).await;
    assert_eq!(reopened.head().cut().basis, applied.basis, "reparking preserves the same data cut");
}

#[tokio::test]
async fn a_record_a_keeper_accepted_past_the_parked_root_refuses_the_park_as_tail_moving() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    adopt_window(&log, &handle, &writer, 3_600_000_000).await;

    assert_eq!(writer.seat_lifecycle().park_cold().await.unwrap_err().code, "rtdb/park-tail-moving",
        "the fence recovered an end past the root the park cut, which the fenced writer cannot fold");
    assert!(matches!(handle.head().await.unwrap().value, Head::Hot { .. }), "nothing was sealed");
}

#[tokio::test]
async fn a_read_while_a_keeper_holds_a_record_past_the_commit_is_unavailable_not_tail_moving() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    adopt_window(&log, &handle, &writer, 3_600_000_000).await;

    assert_eq!(writer.writes().tx_status(&[1; 16]).await.unwrap_err().code, "rtdb/log-unavailable");
    assert!(matches!(handle.head().await.unwrap().value, Head::Hot { .. }));
}

#[tokio::test]
async fn a_seal_whose_fence_recovers_a_record_past_the_parked_root_refuses_as_tail_moving() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    adopt_window(&log, &handle, &writer, 7_200_000_000).await;

    assert_eq!(writer.seat_lifecycle().seal_parked(parked).await.unwrap_err().code, "rtdb/park-tail-moving");
    assert!(matches!(handle.head().await.unwrap().value, Head::Hot { .. }), "nothing was sealed");
}

#[tokio::test]
async fn a_park_whose_fence_certificate_is_short_of_a_quorum_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    log.short_fence(segment(&handle).await.id, 1);
    assert_eq!(writer.seat_lifecycle().park_cold().await.unwrap_err().code, "rtdb/fence-certificate");
    assert!(matches!(handle.head().await.unwrap().value, Head::Hot { .. }), "nothing was sealed");
}

#[tokio::test]
async fn a_park_sealed_on_a_chain_other_than_the_recovered_one_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    assert_eq!(writer.seat_lifecycle().seal_parked(ColdParked { chain: [9; 32], ..parked }).await.unwrap_err().code, "rtdb/chain-mismatch");
    assert!(matches!(handle.head().await.unwrap().value, Head::Hot { .. }), "nothing was sealed");
}

#[tokio::test]
async fn a_parked_restore_writes_and_archives_the_first_batch_of_its_successor() {
    use rtdb_tx::log_entry::RecordLog;
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_log::writer_seal::WriterSeal;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(2, 2, "undone")).await.unwrap();
    let cap = first.basis.position();
    let original = writer.write_view().adapter_cut_evidence(cap).await.unwrap().unwrap();
    let parked_segment = segment(&handle).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let predecessor = writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let mut restorer = cell.storage.reader_state(DATABASE).await.unwrap();
    let stale = HeadVersion(predecessor.version.0 - 1);
    assert_eq!(restorer.forks().restore_cold(&handle, first.system_time, stale).await.unwrap_err().code, "rtdb/restore-head-moved");
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: predecessor.version.0, successor_epoch: predecessor.version.0 + 1,
        pool: handle.db.pool.as_str().into(), cell: handle.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = rtdb_store::directory::registers::terminal::TerminalCut { position: cap, time_micros: Some(first.system_time.0) };
    let (sealed, recorded) = restorer.forks().restore_cold_cut(&handle, to, predecessor.version, scope.clone()).await.unwrap();
    let recorded = recorded.unwrap();
    let at = Lsn(predecessor.value.recorded().0 + 1);
    assert!(!log.holds_key(parked_segment.id));
    assert_eq!(sealed.value.recorded(), at);
    assert_eq!(recorded.restore.position, cap);
    assert_eq!(recorded.restore.at, at.0);

    let marker = WriterSeal::decode(&recorded.marker.sealed).unwrap();
    let batch = marker.seal.unwrap();
    assert_eq!((marker.genesis.base, batch.last), (at, at));
    assert!(batch.verifies_batch(&marker.genesis.header()));
    let segment = SegmentRef::new(marker.genesis);
    let page = handle.segments.read(&segment, at, 1).await.unwrap();
    let [(position, frame)] = page.records.as_slice() else { panic!("one restore frame") };
    assert_eq!(*position, at);
    assert!(frame.masking);
    assert_eq!(recorded.marker.frame_digest, rtdb_log::segment_log::commitment::frame_evidence(&frame.bytes).unwrap().0);
    let plain = handle.segments.plain_batch(&segment, at).await.unwrap();
    let opened = restorer.db_log.open_frame(at, frame, &segment, &plain).await.unwrap().expect("unpunctured restore frame");
    let restore_opening = restorer.db_log.open_restore_opening(at, frame, &segment, &plain).await.unwrap().expect("authenticated restore opening");
    let sealed_restore = rtdb_log::sealed_frame::SealedRestore::decode(&recorded.sealed_restore).unwrap();
    assert_eq!(sealed_restore.opening, restore_opening);
    let entry = restorer.db_log.decode(at, &opened).unwrap();
    let rtdb_history::lineage::Restored { scope_change: Some(bound), position, .. } = entry.sections
        .section(<rtdb_history::lineage::Restored as rtdb_format::schema::Schema>::NAME)
        .expect("a scoped restore section")
        .decode()
        .unwrap()
    else {
        panic!("a scoped restore record")
    };
    assert_eq!(position.0, cap);
    assert_eq!(entry.sections.decode_section::<rtdb_source_state::SourceSection>().unwrap(), Some(rtdb_source_state::SourceSection::Rewind),
        "a restore entry rewinds the source in the same entry");
    assert_eq!(entry.epoch.0, scope.successor_epoch);
    assert_eq!(bound, recorded.restore.scope_change.clone().unwrap());
    let Some(rtdb_history::lineage::restore::RestoreCutProof::Exact(exact)) = bound.proof else { panic!("the original cut has an Exact seal") };
    assert_eq!(exact.frame_digest, original.0);
    let exact_witness = WriterSeal::decode(&exact.sealed).expect("archived Exact seal");
    assert_same_batch_seal(&exact_witness, &original.1);

    let mut retry = cell.storage.reader_state(DATABASE).await.unwrap();
    assert_eq!(retry.fork_history().recorded_restore([7; 32]).await.unwrap(), Some(recorded.clone()));
    let replayed = retry.forks().restore_cold_cut(&handle, to, predecessor.version, scope).await.unwrap();
    assert_eq!(replayed, (sealed.clone(), Some(recorded)));

    let woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.fork_history().last_restored().map(|restored| restored.cap), Some(first.system_time));
    assert_eq!(super::visible_docs(&woken).await, 1);
}

/// A cut at which no batch assigned a time, here a root whose records are the wake's and the park's, reads no time
/// rather than an unretained one: the time a `seal_terminal` expects there is absent. A batch written since reads its
/// own.
#[tokio::test]
async fn a_root_with_no_batch_at_or_below_its_cut_reads_no_recorded_time() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let through = writer.seat_lifecycle().seal_parked(parked).await.unwrap().value.recorded().0;
    assert!(through > 0, "the wake and the park logged records that are no batches");

    let mut reader = cell.storage.reader_state(DATABASE).await.unwrap();
    reader.forks().load_newest_root().await.unwrap();
    assert_eq!(reader.fork_history().restore_cap_time(through).await.unwrap(), None);
    assert_eq!(reader.fork_history().restore_cap_time(0).await.unwrap(), None);

    let parked = handle.head().await.unwrap();
    let mut writer = wake(&cell, &handle, parked).await;
    writer.apply_transaction(&put(1, 1, "timed")).await.unwrap();
    let written = writer.head().cut();
    assert_eq!(writer.fork_history().restore_cap_time(written.basis.position()).await.unwrap(), Some(written.system_time));
}

/// Where `db` lives in a memory log's cell and pool.
fn parent_ref(db: Uuid) -> DbRef {
    db_ref(&scope(), db)
}

/// Forks `child` from `parent`'s parked head `sealed`, as the cell does: its root object, then its head adopted on the
/// parent root's `RootBasis::Fork`.
async fn fork_parked(cell: &Cell, handle: &DatabaseLog, parent: Uuid, child: Uuid) -> (ColdImage, Versioned<Head>) {
    let (forked, basis) = cell.storage.reader_state(parent).await.unwrap()
        .forks().fork_cold(child, ForkFrom::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), child, &forked).await.unwrap();
    let born = handle.sibling(child).adopt_fork(forked.root.clone(), basis).await.unwrap();
    (forked, born)
}

/// The parent checkpoint and cap a fork child's head names, from its `RootBasis::Fork`.
fn fork_parent(head: &Head) -> (Checkpoint, Lsn) {
    let Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Fork { parent, cap }, .. }) = head else { panic!("a fork child's head is on a `RootBasis::Fork`") };
    ((**parent).clone(), *cap)
}

#[tokio::test]
async fn a_fork_of_a_parked_database_is_adopted_on_a_fork_root_basis_naming_the_parents_root_and_reads_the_parent() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();

    let (forked, born) = fork_parked(&cell, &handle, DATABASE, CHILD).await;
    assert_eq!(forked.through, parked.root.through, "the child's log continues from the parent's root");
    assert!(rtdb_unit_store::crypt::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().contains_key(&rtdb_unit_store::crypt::lineage::edge_key(CHILD)),
        "the edge is in the parent's manifest");
    assert_eq!(forked.birth_window().unwrap(), Some(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW));

    let parked_cold = ColdImage::of_cold_head(&sealed.value).unwrap();
    let (parent, cap) = fork_parent(&born.value);
    assert_eq!(parent.db, parent_ref(DATABASE));
    assert_eq!((parent.root, parent.through, parent.chain), (root_digest(&parked_cold.root), parked.root.through, parked.chain),
        "the basis names the checkpoint of the parent's parked root");
    assert_eq!(cap, parent.through);
    let ColdRoot::Fork(fork) = forked.decode().unwrap() else { panic!("a fork child is born on its ForkRoot") };
    let ColdRoot::Root(parked_root) = parked_cold.decode().unwrap() else { panic!("a parked root") };
    assert_eq!(fork.root, parked_root.root_publish.root, "the ForkRoot names the publication the parent's root holds");
    assert_eq!(born.version, HeadVersion(1));
    let child = handle.sibling(CHILD);
    assert_eq!(rtdb_log::checked_head(&child, &born.value), Ok(()));

    let (won, writer) = seal_hot(&child, born.version).await;
    let mut woken = cell.storage.writer_state(CHILD).await.unwrap();
    woken.seat_lifecycle().open_writer(Won { log: child, writer, version: won.version, root: forked, tail: Vec::new() }).await.unwrap();
    assert_eq!(super::visible_docs(&woken).await, 1);
    assert_eq!(woken.state().forked.map(|(_, pin)| pin.at), Some(parked.root.through.0),
        "the child's first record, right after the parent's root, pins it");
}

#[tokio::test]
async fn a_restore_below_the_fork_childs_inherited_cut_is_retired() {
    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let (_, born) = fork_parked(&cell, &parent, DATABASE, CHILD).await;
    let child = parent.sibling(CHILD);
    let position = born.value.recorded().0;
    assert!(born.annex.is_empty() && position > 0);
    let scope = rtdb_history::lineage::restore::RestoreScopeChange {
        database: CHILD.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: born.version.0, successor_epoch: born.version.0 + 1,
        pool: child.db.pool.as_str().into(), cell: child.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let mut restorer = cell.storage.reader_state(CHILD).await.unwrap();
    let below = rtdb_store::directory::registers::terminal::TerminalCut { position: position - 1, time_micros: None };
    let refused = restorer.forks().restore_cold_cut(&child, below, born.version, scope.clone()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::error::CUT_RETIRED);
    let floor = rtdb_store::directory::registers::terminal::TerminalCut { position, time_micros: None };
    assert_eq!(restorer.forks().restore_cold_cut(&child, floor, born.version, scope).await.unwrap(), (born.clone(), None));
    assert_eq!(child.head().await.unwrap(), born);
}

#[tokio::test]
async fn archived_birth_evidence_is_collected_strictly_below_the_committed_floor_or_on_disposal() {
    use rtdb_unit_store::{crypt::lineage, seal_archive::Archive};
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    writer.apply_transaction(&put(1, 1, "parent")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let (fork, born) = fork_parked(&cell, &parent, DATABASE, CHILD).await;
    let child = parent.sibling(CHILD);
    let mut writer = wake(&cell, &child, born).await;
    let at = Lsn(fork.through.0 + 1);
    let (_, original) = writer.write_view().adapter_cut_evidence(at.0).await.unwrap().unwrap();
    let segment = writer.db_log.seat().unwrap().segment();
    let frame = child.frame_batch(&segment, at).await.unwrap().frames.pop().unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let through = parked.root.through.0;
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let available = child.segments.read(&segment, at, 1).await.unwrap().records.pop().unwrap().1;
    let batch = child.segments.plain_batch(&segment, at).await.unwrap();
    assert!(writer.db_log.open_frame(at, &available, &segment, &batch).await.unwrap().is_some());
    writer.write_view().puncture_parked_records(&child, &segment, cold.value.checkpoint().unwrap()).await.unwrap();
    assert!(writer.db_log.open_frame(at, &available, &segment, &batch).await.unwrap().is_none());
    assert_eq!(child.frame_batch(&segment, at).await.unwrap().frames, vec![frame.clone()]);

    let store = cell.store.as_ref();
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", CHILD);
    let reclaim = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE));
    let floor = RestorableFloor { position: through, time_micros: None };
    let cold = child.raise_restorable_floor(child.observe_head().await.unwrap(), floor).await.unwrap();
    reclaim.collect_db(&child).await.unwrap();
    assert_eq!(archive.birth().await.unwrap(), Some((frame.clone(), original.clone())));

    let mut writer = wake(&cell, &child, cold).await;
    writer.apply_transaction(&put(2, 1, "child")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let later = parked.root.through.0;
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(later > through);
    let floor = RestorableFloor { position: later, time_micros: None };
    child.raise_restorable_floor(child.observe_head().await.unwrap(), floor).await.unwrap();
    assert_eq!(archive.birth().await.unwrap(), Some((frame, original)));
    reclaim.collect_db(&child).await.unwrap();
    assert_eq!(archive.birth().await.unwrap(), None);
    assert!(archive.cut(later).await.unwrap().is_some());

    lineage::record_child(store, CHILD, Uuid::from_u128(71), lineage::Birth::Fork { at: later, as_of: None }).await.unwrap();
    let current = child.head().await.unwrap();
    let end = Next::End(logkeeper_contract::Ending::Terminal { expected_end: Lsn(later), memo: bytes::Bytes::new() });
    let ended = child.heads.seal(&child.db, current.version, end).await.unwrap().into_head();
    let ended = rtdb_store::directory::log_ended::LogEnded::checked(
        CHILD, rtdb_store::directory::log_ended::EndWitness::Drop(&ended.value),
    ).unwrap();
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(ended).await.unwrap();
    assert!(archive.cut(later).await.unwrap().is_none());
}

#[tokio::test]
async fn a_created_database_seals_and_archives_its_singleton_birth_with_epoch_and_scope() {
    use rtdb_log::sealed_frame::SealedBirth;
    use rtdb_unit_store::seal_archive::Archive;

    let cell = Cell::new();
    let log = Mem::new();
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty).await.unwrap();
    let handle = log.log(&cell, KEY, DATABASE);
    let head = handle.heads.birth(&handle.db, logkeeper_contract::Birth::empty(handle.db.db, empty.root)).await.unwrap();
    let mut writer = wake(&cell, &handle, head).await;
    let segment = writer.db_log.seat().unwrap().segment();
    let batch = handle.frame_batch(&segment, Lsn(1)).await.unwrap();
    let birth = SealedBirth::from_batch(batch).unwrap();
    assert_eq!(birth.created(), Some((DATABASE.into(), WriterEpoch(2))));
    assert_eq!(birth.witness.genesis.predecessor, logkeeper_contract::Predecessor::Empty);
    let page = handle.segments.read(&segment, Lsn(1), 1).await.unwrap();
    let batch = handle.segments.plain_batch(&segment, Lsn(1)).await.unwrap();
    let opened = writer.db_log.open_frame(Lsn(1), &page.records[0].1, &segment, &batch).await.unwrap().unwrap();
    let body = rtdb_log::segment_log::unframe(&opened).unwrap();
    assert!(body.record.is_empty());

    writer.apply_transaction(&put(1, 1, "after birth")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", DATABASE);
    let (frame, witness) = archive.birth().await.unwrap().expect("archived created birth");
    let archived = SealedBirth { witness, frame };
    archived.verify().unwrap();
    assert_eq!(archived.frame, birth.frame);
    assert_same_batch_seal(&archived.witness, &birth.witness);
}

#[tokio::test]
async fn a_fork_child_whose_basis_names_another_parent_root_than_its_fork_root_is_refused_at_adoption() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();

    let (forked, basis) = cell.storage.reader_state(DATABASE).await.unwrap()
        .forks().fork_cold(CHILD, ForkFrom::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked).await.unwrap();
    let RootBasis::Fork { parent, cap } = basis.clone() else { panic!("a fork is born on a `RootBasis::Fork`") };
    let other = RootBasis::Fork { parent: Box::new(Checkpoint { root: [9; 32], ..*parent }), cap };
    assert_eq!(handle.sibling(CHILD).adopt_fork(forked.root.clone(), other).await.unwrap_err(), WriteError::Definite(Refusal::RootUnavailable),
        "the log fetches the parent root a `RootBasis::Fork` names from the store, and no root object has a forged digest");
    assert_eq!(handle.sibling(CHILD).head().await.unwrap_err(), Refusal::NotFound, "nothing was adopted");
    handle.sibling(CHILD).adopt_fork(forked.root.clone(), basis).await.expect("the basis naming the parent's root is adopted");
}

/// Wakes database `id` from its `Cold` head in `handle`'s log and returns its seated writer.
async fn wake_db(cell: &Cell, handle: &DatabaseLog, id: Uuid) -> WriterCore {
    let log = handle.sibling(id);
    let cold = log.head().await.unwrap();
    wake(cell, &log, cold).await
}

fn depth_of(database: &WriterCore) -> u32 { database.state().transactions.head().meta.fork_depth() }

#[tokio::test]
async fn an_unmaterialized_chain_can_fork_past_eight_and_keeps_its_depth_across_park() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "the chain's first row")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();

    let mut parent = DATABASE;
    for depth in 1..=10 {
        let child = Uuid::from_u128(0x1000 + u128::from(depth));
        let (forked, born) = fork_parked(&cell, &handle, parent, child).await;
        assert_eq!(forked.depth().unwrap(), depth);
        assert_eq!(fork_parent(&born.value).0.db, parent_ref(parent), "each child's basis names its own parent");
        let mut woken = wake_db(&cell, &handle, child).await;
        assert_eq!(depth_of(&woken), depth, "the fold opened from the ForkRoot carries its depth");
        let parked = woken.seat_lifecycle().park_cold().await.unwrap();
        assert_eq!(parked.root.depth, depth, "the child's own root copies the depth forward");
        woken.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();
        assert_eq!(rtdb_fold_persisted::placed_roots::newest_root(cell.store.as_ref(), child).await.unwrap().map(|root| root.depth), Some(depth));
        parent = child;
    }
}

/// Fails the writer the head names over to node `next` by a `Hot` → `Hot` seal, once the keepers find it silent, and
/// opens `next`'s writer from the genesis walk.
async fn fail_over(cell: &Cell, log: &Mem, next: KeyDigest) -> (WriterCore, Opened) {
    let handle = log.log(cell, next, DATABASE);
    let current = handle.head().await.unwrap();
    let Head::Hot { writer: failed, .. } = current.value else { panic!("a failover replaces a Hot head") };
    log.silence(failed);
    let (won, writer) = seal_hot(&handle, current.version).await;
    let won = Won::failover(handle, writer, cell.store.as_ref(), won).await.unwrap();
    let opened = Opened::of(&won);
    let mut database = writer_database(cell).await;
    database.seat_lifecycle().open_writer(won).await.unwrap();
    (database, opened)
}

#[tokio::test]
async fn a_failover_finds_its_tail_by_walking_genesis_predecessors_down_to_the_newest_root() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "unflushed")).await.unwrap();
    let one = segment(&handle).await;

    let (mut second, won) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!((won.root.decode().unwrap(), won.tail.clone()), (ColdRoot::Empty { window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, lost: None, census: rtdb_format::census::CensusRegister::ungrouped() }, vec![one]),
        "with no root of its own cut, the walk reaches the birth root the first wake wrote");
    assert_eq!(super::visible_docs(&second).await, 1);
    second.apply_transaction(&put(2, 2, "flushed")).await.unwrap();
    second.flush_writer().flush().await.unwrap();
    second.apply_transaction(&put(3, 3, "above the root")).await.unwrap();

    let (third, won) = fail_over(&cell, &log, [3; 32]).await;
    assert_eq!(won.tail, vec![won_segment_before(&handle, &won.segment).await], "the walk stops at the segment the root object lies in");
    assert!(matches!(won.root.decode().unwrap(), ColdRoot::Root(_)));
    assert_eq!(super::visible_docs(&third).await, 3);
}

/// The segment `segment`'s genesis continues.
async fn won_segment_before(log: &DatabaseLog, segment: &SegmentRef) -> SegmentRef {
    log.segments.predecessor(segment).await.unwrap().expect("the segment continues another")
}

#[tokio::test]
async fn a_write_acknowledged_after_the_last_flush_survives_a_planned_move() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    first.flush_writer().flush().await.unwrap();
    let acknowledged = first.apply_transaction(&put(2, 2, "after the flush")).await.unwrap();

    // The writer hands its database to another node: it fences its segment, and the next writer seals at once.
    let next = log.log(&cell, [2; 32], DATABASE);
    let version = handle.head().await.unwrap().version;
    let committed = handle.segments.query(&segment(&handle).await).await.unwrap().commit;
    assert_eq!(first.seat_lifecycle().fence_for_move().await.unwrap(), committed);
    assert!(first.apply_transaction(&put(3, 3, "after the move")).await.is_err(), "the old writer has withdrawn");
    let (moved, writer) = seal_hot(&next, version).await;
    let won = Won::failover(next, writer, cell.store.as_ref(), moved).await.unwrap();
    assert_eq!(won.tail.len(), 1, "the old writer's last segment is the tail above its root");
    let mut second = writer_database(&cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();

    assert_eq!(second.head().cut().basis, acknowledged.basis);
    assert_eq!(super::visible_docs(&second).await, 2);
}

#[tokio::test]
async fn a_loss_successor_carries_its_marker_and_a_loss_link_that_outlives_its_birth_root() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the loss")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();
    assert_eq!(cell.storage.newest_root(DATABASE).await.unwrap().map(|image| image.root),
        ColdImage::of_cold_head(&sealed.value).map(|image| image.root));
    let mut awake = wake(&cell, &handle, sealed).await;
    awake.apply_transaction(&put(2, 2, "flushed before the loss")).await.unwrap();
    awake.flush_writer().flush().await.unwrap();
    let newest = cell.storage.newest_root(DATABASE).await.unwrap().unwrap();
    assert!(newest.through > parked.root.through, "a flush root above the parked one");
    let RootBasis::Checkpoint(durable) = rtdb_fold_persisted::placed_roots::object_at(cell.store.as_ref(), DATABASE, newest.through).await.unwrap().basis
    else { panic!("a flush root object carries its checkpoint") };

    let successor = Uuid::from_u128(0x3001);
    let (cold, basis) = cell.storage.reader_state(DATABASE).await.unwrap().forks().fork_lost(&durable, successor, Timestamp(1_000)).await.unwrap();
    let born = handle.sibling(successor).adopt_fork(cold.root.clone(), basis).await.unwrap();
    let (parent, _) = fork_parent(&born.value);
    assert_eq!(parent, *durable, "the successor's basis names the lost database's newest checkpoint");
    assert_eq!(born.value.recorded(), newest.through, "the successor continues the lost history from that root");
    let woken = wake_db(&cell, &handle, successor).await;
    assert_eq!(woken.head().meta.succeeds_loss(), Some(DATABASE.into_bytes()));
    assert_eq!(cell.storage.loss_links([DATABASE]).await.unwrap(), [(DATABASE, successor)].into(),
        "the successor's manifest records its DeclaredLoss birth, and the lost database's lists it as a child");
    assert_eq!(super::visible_docs(&woken).await, 2, "the successor inherits the newest durable root, not the parked one");

    cell.store.delete(&rtdb_fold_persisted::placed_roots::root_key(successor, Lsn(0)).unwrap()).await.unwrap();
    assert_eq!(cell.storage.loss_links([DATABASE]).await.unwrap(), [(DATABASE, successor)].into(),
        "the loss link outlives the successor's birth root, which retires like any other");
}

#[tokio::test]
async fn a_loss_successor_keeps_its_inherited_floor_after_prefix_disposal_and_refuses_when_missing() {
    use rtdb_unit_store::seal_archive::Archive;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the loss")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let newest = cell.storage.newest_root(DATABASE).await.unwrap().unwrap();
    let RootBasis::Checkpoint(durable) = rtdb_fold_persisted::placed_roots::object_at(cell.store.as_ref(), DATABASE, newest.through).await.unwrap().basis
    else { panic!("a flush root object carries its checkpoint") };

    let successor = Uuid::from_u128(0x3004);
    let (cold, basis) = cell.storage.reader_state(DATABASE).await.unwrap().forks().fork_lost(&durable, successor, Timestamp(1_000)).await.unwrap();
    let successor_log = handle.sibling(successor);
    successor_log.adopt_fork(cold.root.clone(), basis).await.unwrap();
    let mut first = wake_db(&cell, &handle, successor).await;
    first.apply_transaction(&put(2, 2, "on genesis segment")).await.unwrap();
    let s1 = segment(&successor_log).await;

    log.lose_member(s1.id);
    let won = reseal(&cell, &mut first).await;
    let mut second = cell.storage.writer_state(successor).await.unwrap();
    second.seat_lifecycle().open_writer(won).await.unwrap();
    second.apply_transaction(&put(3, 3, "after reseal")).await.unwrap();
    second.flush_writer().flush().await.unwrap();

    assert!(!log.holds_key(s1.id), "the genesis segment prefix was disposed");
    assert!(dropped(successor_log.segments.read(&s1, s1.genesis.base, 1).await));
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", successor);
    assert!(archive.birth().await.unwrap().is_some(), "the loss birth was archived before prefix disposal");

    let observed = successor_log.observe_head().await.unwrap();
    let (floor, proof) = second.fork_history().restore_floor(&successor_log, &observed).await.unwrap();
    assert_eq!(floor.position, newest.through.0);
    assert_eq!(proof, Some(rtdb_history::lineage::restore::RestoreCutProof::DeclaredLoss));

    let manifest = rtdb_blob::key::ObjectKey::new(format!("{}/manifest", rtdb_unit_store::receipt_seals::prefix("test", successor))).unwrap();
    cell.store.delete(&manifest).await.unwrap();
    assert!(archive.birth().await.unwrap().is_none());
    let refused = second.fork_history().restore_floor(&successor_log, &observed).await.unwrap_err();
    assert_eq!(refused.code, crate::BIRTH_EVIDENCE_MISSING);
}

#[tokio::test]
async fn prefix_disposal_refuses_a_forked_genesis_segment_without_a_durable_birth_copy() {
    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    writer.apply_transaction(&put(1, 1, "parent")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let (_, born) = fork_parked(&cell, &parent, DATABASE, CHILD).await;
    let child = parent.sibling(CHILD);
    let mut writer = wake(&cell, &child, born).await;
    let genesis = segment(&child).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let manifest = rtdb_blob::key::ObjectKey::new(format!("{}/manifest", rtdb_unit_store::receipt_seals::prefix("test", CHILD))).unwrap();
    cell.store.delete(&manifest).await.unwrap();
    let refused = writer.write_view()
        .puncture_parked_records(&child, &genesis, cold.value.checkpoint().unwrap())
        .await
        .unwrap_err();
    assert_eq!(refused.code, crate::BIRTH_EVIDENCE_MISSING);
}

#[tokio::test]
async fn unflushed_bytes_count_what_no_flushed_root_holds() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    assert_eq!(writer.write_view().unflushed_bytes(), 0);
    writer.apply_transaction(&put(1, 1, "unflushed")).await.unwrap();
    let written = writer.write_view().unflushed_bytes();
    assert!(written > 0);
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.write_view().unflushed_bytes() < written, "a flush absorbs what it wrote");
}

#[tokio::test]
async fn a_writer_whose_member_is_lost_reseals_onto_fresh_members_with_every_write() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let acknowledged = first.apply_transaction(&put(1, 1, "before the reseal")).await.unwrap();
    assert!(!first.seat_status().needs_reseal());
    log.lose_member(segment(&handle).await.id);
    assert!(first.seat_status().needs_reseal());

    let won = reseal(&cell, &mut first).await;
    assert_eq!(won.tail.len(), 1, "the degraded segment is the tail above the empty root");
    let mut second = writer_database(&cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(second.head().cut().basis, acknowledged.basis);
    second.apply_transaction(&put(2, 2, "after the reseal")).await.unwrap();
}

#[tokio::test]
async fn a_writer_whose_member_is_lost_rolls_in_place_and_keeps_its_seat_and_every_write() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the roll")).await.unwrap();
    let degraded = segment(&handle).await;
    let seat = Arc::clone(&writer.db_log.seat().unwrap().writer);
    log.lose_member(degraded.id);
    assert!(writer.seat_status().needs_reseal());

    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::multi::Roll::InPlace(_)), "a lost member rolls in place");
    let units = cell.units();
    let archive = rtdb_unit_store::seal_archive::Archive::new(units.as_ref(), "test", DATABASE);
    let (_, witness) = archive.cut(degraded.genesis.base.0).await.unwrap().unwrap();
    assert_eq!(witness.genesis, degraded.genesis);
    assert!(Arc::ptr_eq(&seat, &writer.db_log.seat().unwrap().writer), "the same seat writes on");
    assert_ne!(segment(&handle).await.id, degraded.id, "onto a fresh segment");
    assert_eq!(writer.db_log.seat().unwrap().stand().tail.last(), Some(&degraded), "the degraded segment joins the tail");
    assert!(!writer.seat_status().needs_reseal());
    writer.apply_transaction(&put(2, 2, "after the roll")).await.unwrap();
    assert_eq!(super::visible_docs(&writer).await, 2);
}

#[tokio::test]
async fn a_fenced_writer_never_rolls_in_place() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the fence")).await.unwrap();
    let fenced = segment(&handle).await;
    handle.maintenance.fence(&fenced).await.expect("a fence of the writer's segment");
    assert!(writer.seat_status().needs_reseal());

    assert_eq!(writer.seat_lifecycle().roll().await.unwrap(), crate::multi::Roll::Fenced, "it seals onward by teardown");
    assert_eq!(segment(&handle).await.id, fenced.id, "the head is unchanged");
}

#[tokio::test]
async fn a_flush_over_a_resealed_segment_drops_it_under_its_root_fetched_from_the_store_and_forgets_it() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "before the reseal")).await.unwrap();
    let degraded = segment(&handle).await;
    log.lose_member(degraded.id);
    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(second.db_log.seat().unwrap().stand().tail, vec![degraded.clone()]);

    second.apply_transaction(&put(2, 2, "after the reseal")).await.unwrap();
    second.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert!(!log.holds_key(degraded.id), "the flush root's checkpoint, its root read from the store, let K_S go");
    assert!(dropped(handle.segments.read(&degraded, Lsn(1), 1).await));
    assert!(second.db_log.seat().unwrap().stand().tail.is_empty(), "a dropped segment leaves the writer's tail");
    assert_eq!(super::visible_docs(&second).await, 2);
}

#[tokio::test]
async fn a_writer_reopened_on_a_new_segment_parks_before_its_first_write_there() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "before the reseal")).await.unwrap();
    log.lose_member(segment(&handle).await.id);
    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();

    second.flush_writer().park().await.unwrap();
    assert_eq!(super::visible_docs(&second).await, 1);
}

#[tokio::test]
async fn a_fork_as_of_a_time_records_the_parked_root_on_its_edge_and_its_settlement_closes_the_edge() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let cut = writer.head().cut().system_time;
    writer.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let mut parent = cell.storage.reader_state(DATABASE).await.unwrap();
    let point = parent.forks().cold_fork_point(COPY, ForkFrom::AsOf(cut)).await.unwrap().point;
    assert_eq!(point.cap, Some(cut));
    assert_eq!(Lsn(point.at), sealed.value.recorded(), "the fork inherits the parked root");
    let edges = rtdb_unit_store::crypt::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap();
    assert_eq!(edges[&rtdb_unit_store::crypt::lineage::edge_key(COPY)].roots, [(point.at, point.root)], "the edge records the root its fork read");
    assert_eq!(parent.forks().cold_fork_point(COPY, ForkFrom::AsOf(cut)).await.unwrap().point.root, point.root, "a repeat keeps the edge");

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).close_fork_edge(&cell.logs.observer(DATABASE), COPY).await.unwrap();
    assert!(rtdb_unit_store::crypt::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_awake_parents_fork_at_a_cut_in_its_unflushed_tail_flushes_without_parking_and_reads_the_parent_at_the_cut() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    let cut = writer.head().cut().system_time;
    writer.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
    let awake = handle.head().await.unwrap();

    let basis = writer.forks().fork_root(CHILD, ForkFrom::AsOf(cut)).await.unwrap();
    assert_eq!(basis.point.cap, Some(cut));
    assert_eq!(basis.parent.through, Lsn(basis.point.at), "the basis names the checkpoint of the root the child inherits");
    assert!(handle.head().await.unwrap().differs_only_by_annex(&awake), "the parent kept its segment: nothing parked it");
    writer.apply_transaction(&put(3, 3, "after the fork")).await.unwrap();

    let forked = writer.forks().shared_birth(CHILD, &basis, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None).await.unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked).await.unwrap();
    let born = handle.sibling(CHILD).adopt_fork(forked.root.clone(), basis.basis()).await.unwrap();
    assert_eq!(born.value.recorded(), basis.parent.through, "the child's log continues after the root its basis names");
    let mut child = wake_db(&cell, &handle, CHILD).await;
    assert_eq!(super::visible_docs(&child).await, 1, "the child reads the parent as of the cut");
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok() && child.writes().tx_status(&[2; 16]).await.is_err());
    child.apply_transaction(&put(4, 4, "the child's own")).await.unwrap();
    assert_eq!(super::visible_docs(&child).await, 2);
}

#[tokio::test]
async fn a_fork_at_a_past_cut_of_a_parked_parent_inherits_exactly_the_rows_at_or_below_the_cut() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let cut = writer.head().cut().system_time;
    writer.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(3, 3, "at the park")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    for (child, from) in [(CHILD, ForkFrom::AsOf(cut)), (super::SIBLING, ForkFrom::Position(first.basis.position()))] {
        let (forked, basis) = cell.storage.reader_state(DATABASE).await.unwrap()
            .forks().fork_cold(child, from, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), child, &forked).await.unwrap();
        handle.sibling(child).adopt_fork(forked.root.clone(), basis).await.unwrap();
        let mut woken = wake_db(&cell, &handle, child).await;
        assert_eq!(super::visible_docs(&woken).await, 1, "{from:?} reads the parked root as of the cut");
        assert!(woken.writes().tx_status(&[1; 16]).await.is_ok() && woken.writes().tx_status(&[2; 16]).await.is_err());
    }
}

#[tokio::test]
async fn a_capped_shared_fork_opens_its_recorded_census_with_row_reads_disabled() {
    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    let expected = writer.head().meta.census_aggregate().clone();
    writer.apply_transaction(&put(2, 1, "after the cut")).await.unwrap();
    writer.apply_transaction(&put(3, 2, "outside the cut")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let mut cold_parent = cell.storage.reader_state(DATABASE).await.unwrap();
    let (image, basis) = cold_parent.forks().fork_cold(
        CHILD, ForkFrom::AsOf(first.system_time), rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
    ).await.unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &image).await.unwrap();
    let child = parent.sibling(CHILD);
    let observed = child.adopt_fork(image.root, basis).await.unwrap();
    let lineage = cell.store.as_ref();
    rtdb_unit_store::crypt::lineage::close_edge(lineage, DATABASE, CHILD).await.unwrap();
    assert!(rtdb_unit_store::crypt::lineage::birth_root_reference(lineage, DATABASE, CHILD).await.unwrap().is_some());
    let row_reads = cell.row_reads();

    let reader = cell.storage.recorded_reader_state_at_head(child, observed).await.unwrap();
    assert_eq!(reader.recorded_census(None).await.unwrap(), expected);
    assert_eq!(cell.row_reads(), row_reads, "the read opened no row unit");
}

#[tokio::test]
async fn an_exact_shared_fork_opens_with_its_historical_register_and_no_row_reads() {
    use rtdb_format::census::{CensusGroup, CensusRegister};

    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "before the register edit")).await.unwrap();
    let expected = writer.head().meta.census_aggregate().clone();
    let replacement = CensusRegister::new(2, vec![CensusGroup { name: "all".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(Vec::new()) }]).unwrap();
    writer.edit_census_register(replacement).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let mut cold_parent = cell.storage.reader_state(DATABASE).await.unwrap();
    let (image, basis) = cold_parent.forks().fork_cold(
        CHILD, ForkFrom::Exact { position: first.basis.position(), time: first.system_time }, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
    ).await.unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &image).await.unwrap();
    let child = parent.sibling(CHILD);
    let observed = child.adopt_fork(image.root, basis).await.unwrap();
    let row_reads = cell.row_reads();

    let reader = cell.storage.recorded_reader_state_at_head(child, observed).await.unwrap();
    assert_eq!(reader.recorded_census(None).await.unwrap(), expected);
    assert_eq!(cell.row_reads(), row_reads, "the read opened no row unit");
}

#[tokio::test]
async fn a_restore_persists_its_census_for_cold_and_sealing_reads_without_row_reads() {
    use rtdb_store::ObjectStore as _;

    // Cold restore: reading the exposed parked head reads no rows.
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    let expected = writer.head().meta.census_aggregate().clone();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(2, 2, "undone")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let predecessor = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let mut restorer = cell.storage.reader_state(DATABASE).await.unwrap();
    let (cold_restored, _) = restorer.forks().restore_cold(&handle, first.system_time, predecessor.version).await.unwrap();
    let row_reads = cell.row_reads();
    let reader = cell.storage.recorded_reader_state_at_head(handle, cold_restored).await.unwrap();
    assert_eq!(reader.recorded_census(None).await.unwrap(), expected);
    assert_eq!(cell.row_reads(), row_reads, "the read opened no row unit");

    // Sealing read: replaying an uncheckpointed Restored frame reads no rows.
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    let expected = writer.head().meta.census_aggregate().clone();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(2, 2, "undone")).await.unwrap();
    let restored = writer.forks().restore_to(first.system_time, None).await.unwrap();
    let roots_prefix = rtdb_fold_persisted::placed_roots::roots_prefix_key(DATABASE).unwrap();
    for object in cell.store.list(Some(&roots_prefix)).await.unwrap() {
        if let Some(through) = object.key.as_str().rsplit('/').next().and_then(|s| s.parse::<u64>().ok())
            && through > restored.at
        {
            cell.store.delete(&object.key).await.unwrap();
        }
    }
    let hot = handle.head().await.unwrap();
    let (sealing, _writer) = seal_hot(&handle, hot.version).await;
    assert!(sealing.value.recorded().0 > restored.at);
    let row_reads = cell.row_reads();
    let reader = cell.storage.recorded_reader_state_at_head(handle, sealing).await.unwrap();
    assert_eq!(reader.recorded_census(None).await.unwrap(), expected);
    assert_eq!(cell.row_reads(), row_reads, "the read opened no row unit");
}

#[tokio::test]
async fn a_register_edit_persists_its_census_for_cold_and_sealing_reads_without_row_reads() {
    use rtdb_format::census::{CensusGroup, CensusRegister};
    use rtdb_store::ObjectStore as _;

    let replacement = CensusRegister::new(2, vec![CensusGroup { name: "all".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(Vec::new()) }]).unwrap();

    // Cold read after a register edit and park reads no rows.
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    writer.edit_census_register(replacement.clone()).await.unwrap();
    let expected = writer.head().meta.census_aggregate().clone();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold_edited = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let row_reads = cell.row_reads();
    let reader = cell.storage.recorded_reader_state_at_head(handle, cold_edited).await.unwrap();
    assert_eq!(reader.head().meta.census_register(), &replacement);
    assert_eq!(reader.recorded_census(None).await.unwrap(), expected);
    assert_eq!(cell.row_reads(), row_reads, "the read opened no row unit");

    // Sealing read: replaying an uncheckpointed CensusRegister frame reads no rows.
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let before = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let before_through = before.value.recorded().0;
    let mut writer = wake(&cell, &handle, before).await;
    writer.edit_census_register(replacement.clone()).await.unwrap();
    let expected = writer.head().meta.census_aggregate().clone();
    let roots_prefix = rtdb_fold_persisted::placed_roots::roots_prefix_key(DATABASE).unwrap();
    for object in cell.store.list(Some(&roots_prefix)).await.unwrap() {
        if let Some(through) = object.key.as_str().rsplit('/').next().and_then(|s| s.parse::<u64>().ok())
            && through > before_through
        {
            cell.store.delete(&object.key).await.unwrap();
        }
    }
    let hot = handle.head().await.unwrap();
    let (sealing, _writer) = seal_hot(&handle, hot.version).await;
    assert!(sealing.value.recorded().0 > before_through);
    let row_reads = cell.row_reads();
    let reader = cell.storage.recorded_reader_state_at_head(handle, sealing).await.unwrap();
    assert_eq!(reader.head().meta.census_register(), &replacement);
    assert_eq!(reader.recorded_census(None).await.unwrap(), expected);
    assert_eq!(cell.row_reads(), row_reads, "the read opened no row unit");
}

#[tokio::test]
async fn a_fork_below_the_parents_history_floor_is_refused_history_window() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    writer.apply_transaction(&put(1, 1, "below the floor")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let cut = writer.head().cut().system_time;
    log.set_time(1_000_000);
    writer.apply_transaction(&put(2, 2, "above it")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.fork_history().restorable_range().await.unwrap().from > cut, "the narrowed window put the floor above the cut");
    let refused = writer.forks().fork_root(CHILD, ForkFrom::AsOf(cut)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/history-window");
}

#[tokio::test]
async fn an_exact_restore_cut_below_the_history_floor_is_retired() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    let first = writer.apply_transaction(&put(1, 1, "retired")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    log.set_time(1_000_000);
    writer.apply_transaction(&put(2, 2, "current")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let park = writer.seat_lifecycle().park_cold().await.unwrap();
    let parked = writer.seat_lifecycle().seal_parked(park).await.unwrap();
    let scope = rtdb_history::lineage::restore::RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: parked.version.0, successor_epoch: parked.version.0 + 1,
        pool: handle.db.pool.as_str().into(), cell: handle.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let target = rtdb_store::directory::registers::terminal::TerminalCut {
        position: first.basis.position(), time_micros: Some(first.system_time.0),
    };
    let mut restorer = cell.storage.reader_state(DATABASE).await.unwrap();
    let refused = restorer.forks().restore_cold_cut(&handle, target, parked.version, scope).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::error::CUT_RETIRED);
    assert_eq!(handle.head().await.unwrap(), parked);
}

/// Parks a database holding one flushed row and one more, and returns its sealed head.
async fn parked_with_two_rows(cell: &Cell, handle: &DatabaseLog, cold: Versioned<Head>) -> Versioned<Head> {
    let mut writer = wake(cell, handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the pass")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(2, 2, "added while the pass runs")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap()
}

/// Forks `CHILD` from `DATABASE`'s sealed head while a collection pass of `DATABASE` runs, collects everything once
/// the grace has passed, and wakes the child.
async fn fork_racing_a_pass(cell: &Cell, handle: &DatabaseLog) -> WriterCore {
    let mut parent = cell.storage.reader_state(DATABASE).await.unwrap();
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE));
    let mut forks = parent.forks();
    let (forked, pass) = futures::join!(
        forks.fork_cold(CHILD, ForkFrom::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW),
        reclamation.collect_db(handle),
    );
    let (forked, basis) = forked.unwrap();
    pass.unwrap();
    cell.at(10 + 60_000_005);
    super::collect_all(cell).await;

    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked).await.unwrap();
    handle.sibling(CHILD).adopt_fork(forked.root.clone(), basis).await.unwrap();
    wake_db(cell, handle, CHILD).await
}

#[tokio::test]
async fn a_collection_pass_racing_a_fork_keeps_every_file_the_childs_root_names() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;

    let child = fork_racing_a_pass(&cell, &handle).await;
    assert_eq!(super::visible_docs(&child).await, 2, "the files flushed before the pass and at the park are both there");
}

#[tokio::test]
async fn a_collection_pass_racing_a_fork_with_its_edge_but_no_root_yet_deletes_nothing_that_root_names() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, last_masking, .. }, root, basis }) = sealed.value.clone() else { panic!("parked") };
    let ColdRoot::Root(parked) = ColdImage::of_head(root, basis, through, last_masking).decode().unwrap() else { panic!("a parked root") };
    let newest = Some((parked.root_publish.through.0, parked.root_publish.root));
    rtdb_unit_store::crypt::lineage::open_edge(cell.store.as_ref(), DATABASE, CHILD, 0, newest).await.unwrap();
    let pending = &rtdb_unit_store::crypt::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap()[&rtdb_unit_store::crypt::lineage::edge_key(CHILD)];
    assert!(pending.roots.is_empty(), "the edge is pending");
    assert_eq!(pending.newest, newest, "and pins the parent's newest root by name");

    let child = fork_racing_a_pass(&cell, &handle).await;
    assert_eq!(super::visible_docs(&child).await, 2);
}

#[tokio::test]
async fn a_fork_childs_birth_root_keeps_the_parents_root_through_a_collection_before_its_first_flush() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();
    fork_parked(&cell, &handle, DATABASE, CHILD).await;
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();

    // The parent moves on and nothing of its own names the root the child was born on.
    let mut writer = wake(&cell, &handle, sealed).await;
    writer.apply_transaction(&put(2, 2, "after the fork")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    rtdb_unit_store::collection::CollectionRecords::new(cell.store.as_ref()).delete_root_register(DATABASE).await.unwrap();
    for db in [DATABASE, CHILD] {
        Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&handle.sibling(db)).await.unwrap();
    }

    let child = wake_db(&cell, &handle, CHILD).await;
    assert_eq!(super::visible_docs(&child).await, 1);
}

#[tokio::test]
async fn a_failover_from_a_flush_root_skips_the_publications_the_root_already_folds() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    first.flush_writer().flush().await.unwrap();
    first.apply_transaction(&put(2, 2, "above the root")).await.unwrap();

    // The root object names the flush's `FlushCut`; its `Publish` and `RootPublish` follow it in the tail.
    let (mut second, won) = fail_over(&cell, &log, [2; 32]).await;
    assert!(matches!(won.root.decode().unwrap(), ColdRoot::Root(_)));
    assert_eq!(super::visible_docs(&second).await, 2);
    second.apply_transaction(&put(3, 3, "the successor's")).await.unwrap();
    second.flush_writer().flush().await.unwrap();

    let (third, _) = fail_over(&cell, &log, [3; 32]).await;
    assert_eq!(super::visible_docs(&third).await, 3, "the successor's own publication is applied, not skipped");
}

async fn witnessed_lower(database: &WriterCore) -> rtdb_value::timestamp::Timestamp {
    rtdb_value::timestamp::Timestamp(database.seat.witnessed.latest().unwrap().lo)
}

#[tokio::test]
async fn a_keeper_whose_clock_runs_ahead_never_brings_an_after_t_action_forward() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let fast = segment(&handle).await.members()[0].keeper;
    log.set_time(1_000_000);
    log.skew(fast, 3_600_000_000);
    writer.apply_transaction(&put(1, 1, "witnessed")).await.unwrap();

    // An action due an hour on is not yet due: the quorum's slowest clock bounds now from below.
    assert_eq!(witnessed_lower(&writer).await, rtdb_value::timestamp::Timestamp(1_000_000));
    assert!(witnessed_lower(&writer).await < rtdb_value::timestamp::Timestamp(1_000_000 + 3_600_000_000));
}

#[tokio::test]
async fn witness_straddling_not_before_returns_window_pending_without_receipt_and_commits_once_lo_reaches_bound() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let fast = segment(&handle).await.members()[0].keeper;
    writer.options.wall = rtdb_effects::manual::FixedWall::at_micros(900_000_000);
    log.set_time(1_000);
    log.skew(fast, 500);

    let mut request = put(1, 1, "straddling");
    request.window.not_before = Some(Timestamp(1_200));
    let head_before = writer.db_log.head().await.unwrap();

    // Witness interval [1_000, 1_500] straddles not_before = 1_200: lo < N must refuse window-pending
    // with retry_after = N - lo, leaving log head and receipt ledger untouched.
    let pending = writer.apply_transaction(&request).await.unwrap_err();
    assert_eq!(pending.code, "rtdb/window-pending");
    assert_eq!(pending.category(), AnomalyCategory::Busy);
    assert_eq!(pending.retry_after(), Some(std::time::Duration::from_micros(200)));
    assert_eq!(writer.db_log.head().await.unwrap(), head_before);
    assert_eq!(
        writer.writes().tx_status(&request.key).await.unwrap_err().code,
        "rtdb/unknown-transaction"
    );

    // Once lo reaches 1_200 (interval [1_200, 1_700]), the same key commits with t >= hi >= lo >= N.
    log.set_time(1_200);
    let applied = writer.apply_transaction(&request).await.unwrap();
    assert!(matches!(&applied.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then));
    assert!(applied.system_time >= Timestamp(1_700));
    assert!(applied.system_time >= Timestamp(1_200));

    // Durable ledger lookup runs before the window check: a retry of the durable key replays,
    // and a different body under the same key conflicts.
    let replayed = writer.apply_transaction(&request).await.unwrap();
    assert_eq!(replayed, Receipt { replayed: true, ..applied });
    let mut conflicting = put(1, 2, "different-body");
    conflicting.window.not_before = Some(Timestamp(1_200));
    assert_eq!(writer.apply_transaction(&conflicting).await.unwrap_err().code, "rtdb/idempotency-key");
}

#[tokio::test]
async fn the_witnessed_interval_a_writer_folded_survives_replay_into_its_successor() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(1_000);
    first.apply_transaction(&put(1, 1, "witnessed at 1000")).await.unwrap();
    log.set_time(2_000);
    first.apply_transaction(&put(2, 2, "folds 1000")).await.unwrap();

    // The keepers' clocks fall back; the successor's appends cannot take back what the log already folded.
    log.set_time(500);
    let (second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(second.state().witnessed.as_ref().map(|witness| witness.lo), Some(1_000));
    assert_eq!(witnessed_lower(&second).await, rtdb_value::timestamp::Timestamp(1_000));
}

fn before(key: u8, id: i64, deadline: i64) -> Transact {
    let mut timed = put(key, id, "before the deadline");
    timed.window.before = Some(rtdb_value::timestamp::Timestamp(deadline));
    timed
}

#[tokio::test]
async fn a_before_t_write_whose_own_witness_is_late_is_refused_and_replay_agrees() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(2_000);
    let _ = first.apply_transaction(&before(1, 1, 1_500)).await;
    assert_eq!(super::visible_docs(&first).await, 0);

    let (second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(super::visible_docs(&second).await, 0, "replay voids it on the same folded witness");
}

#[tokio::test]
async fn an_applied_before_t_write_is_backed_by_its_folded_witness_through_replay() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(1_000);
    first.apply_transaction(&before(1, 1, 1_500)).await.unwrap();
    assert_eq!(super::visible_docs(&first).await, 1);
    assert!(first.state().witnessed.as_ref().is_some_and(|witness| witness.hi < 1_500), "the terminal folded the original's witness");

    log.set_time(5_000);
    let (second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(super::visible_docs(&second).await, 1);
}

#[tokio::test]
async fn a_before_t_write_whose_writer_dies_before_its_terminal_is_absent_then_void_after_failover() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(1_000);
    // The original commits; the keepers stop answering before its terminal, whose header would fold the witness.
    log.limit_appends(KEY, 1);
    assert!(first.apply_transaction(&before(1, 1, 1_500)).await.is_err());
    assert_eq!(super::visible_docs(&first).await, 0, "between the write and its witness the effect is pending, so absent");

    let (second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(super::visible_docs(&second).await, 0, "with no folded witness the write is void");
}

#[tokio::test]
async fn a_write_after_a_failed_apply_refuses_for_want_of_a_writer() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_fault = Some(Anomaly::fault("test/apply", "The entry does not apply"));
    assert_eq!(first.apply_transaction(&put(1, 1, "acknowledged, not applied")).await.unwrap_err().code, "test/apply");
    assert_eq!(first.apply_transaction(&put(2, 2, "after")).await.unwrap_err().code, "rtdb/no-writer");
}

#[tokio::test]
async fn a_fork_with_a_birth_window_out_of_bounds_is_refused_before_its_edge_opens() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "parent")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();

    let mut parent = cell.storage.reader_state(DATABASE).await.unwrap();
    for window in [Duration::ZERO, rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW + Duration::from_micros(1)] {
        let refused = parent.forks().fork_cold(OTHER, ForkFrom::Head, window).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.multi/history-window");
    }
    assert!(!rtdb_unit_store::crypt::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().contains_key(&rtdb_unit_store::crypt::lineage::edge_key(OTHER)),
        "nothing was written for the refused child");
}

#[tokio::test]
async fn a_root_written_whose_publish_never_commits_does_not_advance_the_trim() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    for key in 1..=2 {
        writer.apply_transaction(&put(key, i64::from(key), "published")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    }
    let newest = writer.state().root_publishes.clone().unwrap().1;
    let root_published = rtdb_fold_persisted::placed_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().expect("a root").through;

    writer.apply_transaction(&put(3, 3, "unpublished")).await.unwrap();
    log.limit_appends(KEY, 2);
    writer.flush_writer().flush().await.expect_err("the crash: the cut's FlushCut and Publish records commit, its RootPublish does not");
    let orphan = rtdb_fold_persisted::placed_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().expect("a root").through;
    assert!(orphan > root_published, "the root object was written ahead of its RootPublish");

    let page = handle.segments.read(&segment(&handle).await, newest.at, 1).await
        .expect("the newest committed RootPublish is still in the log: no trim went past it");
    assert_eq!(page.records.first().map(|(at, _)| *at), Some(newest.at));
}

/// The checkpoint a `Cold` or `End` head's basis carries, to forge.
fn basis_checkpoint(head: &mut Head) -> Option<&mut Checkpoint> {
    match head {
        Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Checkpoint(checkpoint), .. }) | Head::End { basis: RootBasis::Checkpoint(checkpoint), .. } => Some(checkpoint),
        _ => None,
    }
}

/// A `Cold` or `End` whose sealed checkpoint's certificate keeps one reply: a minority, which only a declared loss may
/// record.
fn forged_minority(mut head: Head) -> Head {
    if let Some(Checkpoint { evidence: CheckpointEvidence::Sealed { fence_certificate, .. }, .. }) = basis_checkpoint(&mut head) {
        fence_certificate.replies.truncate(1);
    }
    head
}

/// A `Cold` or `End` stripped of the basis its seal recorded: an `Empty` one, which admits only position zero.
fn stripped(mut head: Head) -> Head {
    if let Head::Cold(logkeeper_contract::ColdImage { basis, .. }) | Head::End { basis, .. } = &mut head {
        *basis = RootBasis::Empty;
    }
    head
}

/// A `Cold` or `End` whose basis names another position than the one it records.
fn mismatched(mut head: Head) -> Head {
    if let Some(checkpoint) = basis_checkpoint(&mut head) {
        checkpoint.through = Lsn(checkpoint.through.0 + 1);
    }
    head
}

/// A register whose head and settled fresh reads come back through `forge`, as a writer of the register could leave
/// them: its compare-and-set never inspects the value it installs.
struct Forged {
    inner: Arc<dyn HeadReads>,
    forge: fn(Head) -> Head,
    heads: Arc<std::sync::atomic::AtomicUsize>,
}

impl Forged {
    /// `log` with its reads coming back through `forge`.
    fn over(log: &DatabaseLog, forge: fn(Head) -> Head) -> DatabaseLog {
        DatabaseLog { head_reads: Arc::new(Forged { inner: Arc::clone(&log.head_reads), forge, heads: Arc::default() }), ..log.clone() }
    }
}

impl HeadReads for Forged {
    fn head<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> {
        Box::pin(async move {
            self.heads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(self.inner.head(db).await?.map(|mut read| {
                read.value = (self.forge)(read.value);
                read
            }))
        })
    }
    fn fresh<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Fresh>> {
        Box::pin(async move {
            Ok(match self.inner.fresh(db).await? {
                Fresh::Settled(mut read) => {
                    read.value = (self.forge)(read.value);
                    Fresh::Settled(read)
                }
                hot => hot,
            })
        })
    }
    fn feed<'a>(&'a self, db: &'a DbRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Feed>> {
        self.inner.feed(db, from, max)
    }
}

pub(super) fn count_scope_heads(writer: &mut WriterCore) -> Arc<std::sync::atomic::AtomicUsize> {
    let mut seat = writer.db_log.seat().unwrap().clone();
    let heads = Arc::default();
    seat.log.head_reads = Arc::new(Forged { inner: Arc::clone(&seat.log.head_reads), forge: std::convert::identity, heads: Arc::clone(&heads) });
    writer.db_log = writer.db_log.seated(seat);
    heads
}

/// A database parked on a quorum's certificate, and the head that records it.
async fn parked_on_a_quorum(cell: &Cell, log: &Mem) -> (DatabaseLog, Versioned<Head>) {
    let (handle, cold) = born(cell, log).await;
    let mut writer = wake(cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "parked")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(matches!(&sealed.value, Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Checkpoint(checkpoint), .. })
        if matches!(checkpoint.evidence, CheckpointEvidence::Sealed { .. })), "a park records the quorum that sealed it");
    (handle, sealed)
}

#[tokio::test]
async fn a_parked_head_passes_the_check_until_its_certificate_is_short_of_a_quorum() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    assert_eq!(rtdb_log::checked_head(&handle, &sealed.value), Ok(()));
    assert_eq!(rtdb_log::checked_head(&handle, &forged_minority(sealed.value)).unwrap_err().code, FENCE_CERTIFICATE,
        "a one-reply certificate on a Cold that declares no loss");
}

#[tokio::test]
async fn a_head_stripped_of_its_basis_or_on_a_mismatched_one_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    assert_eq!(rtdb_log::checked_head(&handle, &stripped(sealed.value.clone())).unwrap_err().code, FENCE_CERTIFICATE);
    assert_eq!(rtdb_log::checked_head(&handle, &mismatched(sealed.value)).unwrap_err().code, FENCE_CERTIFICATE);
    let forged = rtdb_log::FreshProbe::new(Forged::over(&handle, stripped));
    assert_eq!(forged.cut().await.unwrap_err().code, FENCE_CERTIFICATE, "a fresh read settled on a stripped head");
}

#[tokio::test]
async fn a_head_signed_by_identities_the_cell_ca_did_not_issue_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    // A verifier trusting none of the keys the cell's CA issued: a second world's would derive the same ones.
    let other = DatabaseLog::open(Arc::new(log.handle(&cell, KEY)), Arc::new(TestIdentities::new()), rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    assert_eq!(rtdb_log::checked_head(&other, &sealed.value).unwrap_err().code, FENCE_CERTIFICATE);
    assert_eq!(rtdb_log::checked_head(&handle, &sealed.value), Ok(()));
}

#[tokio::test]
async fn a_cold_restore_of_a_head_on_a_minority_certificate_is_refused_before_its_seal() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    let forged = Forged::over(&handle, forged_minority);
    let mut restorer = cell.storage.reader_state(DATABASE).await.unwrap();
    let refused = restorer.forks().restore_cold(&forged, Timestamp(0), sealed.version).await.unwrap_err();
    assert_eq!(refused.code, FENCE_CERTIFICATE);
    assert_eq!(handle.head().await.unwrap(), sealed, "nothing was sealed");
}

#[tokio::test]
async fn a_fresh_read_settled_on_a_minority_certificate_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, _) = parked_on_a_quorum(&cell, &log).await;
    assert!(matches!(rtdb_log::FreshProbe::new(handle.clone()).cut().await.unwrap(), rtdb_log::FreshCut::Cold { .. }));
    let forged = rtdb_log::FreshProbe::new(Forged::over(&handle, forged_minority));
    assert_eq!(forged.cut().await.unwrap_err().code, FENCE_CERTIFICATE);
}

#[tokio::test]
async fn a_flushed_databases_durable_point_is_its_newest_checkpoint_and_the_root_it_names() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");

    let (point, root) = rtdb_fold_persisted::placed_roots::durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a birth root was written");
    let logkeeper_contract::DurablePoint::Checkpoint(checkpoint) = point else { panic!("a flushed database's point is a checkpoint") };
    assert_eq!(checkpoint.root, root_digest(&root), "the root bytes are the ones its checkpoint names");
    assert_eq!(Some(*checkpoint), rtdb_fold_persisted::placed_roots::newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap());
}

#[tokio::test]
async fn a_never_flushed_fork_childs_loss_successor_adopts_its_fork_root_basis_and_is_born_of_the_loss() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let forked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let cold = writer.forks().shared_birth(CHILD, &forked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None).await.unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &cold).await.unwrap();
    let child = handle.sibling(CHILD).adopt_fork(cold.root.clone(), forked.basis()).await.unwrap();
    let Head::Cold(logkeeper_contract::ColdImage { basis: child_root_basis, .. }) = child.value.clone() else { panic!("a fork child is born parked") };

    let (point, _) = rtdb_fold_persisted::placed_roots::durable_point(cell.store.as_ref(), CHILD).await.unwrap().expect("a birth root was written");
    let logkeeper_contract::DurablePoint::Fork { parent, cap } = point else { panic!("an unflushed fork child's point is its birth") };
    assert_eq!(RootBasis::Fork { parent, cap }, child_root_basis);

    let successor = Uuid::from_u128(0x3002);
    let (cold, basis) = rtdb_fold_persisted::placed_roots::put_unflushed_loss_successor(cell.store.as_ref(), CHILD, successor, Timestamp(2_000)).await.unwrap();
    assert_eq!(basis, child_root_basis, "the successor adopts the lost child's own `RootBasis::Fork`");
    let ColdRoot::Fork(fork) = cold.decode().unwrap() else { panic!("a fork child's successor is born on a fork root") };
    assert_eq!((fork.parent, fork.cut), (DATABASE, rtdb_fold_persisted::placed_roots::ForkCut::DeclaredLoss { lost: CHILD }),
        "it reads the fork parent's root, and serves once the lost child's End names it");
    handle.sibling(successor).adopt_fork(cold.root.clone(), basis).await.unwrap();
    assert_eq!(cell.storage.loss_links([CHILD]).await.unwrap(), [(CHILD, successor)].into(), "the successor is born of the loss");
    assert!(rtdb_unit_store::crypt::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().contains_key(&rtdb_unit_store::crypt::lineage::edge_key(successor)),
        "the edge to the parent the basis names is in its manifest");
}

#[tokio::test]
async fn a_fork_child_whose_parent_root_object_cannot_be_read_is_refused_at_open() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let forked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let cold = writer.forks().shared_birth(CHILD, &forked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None).await.unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &cold).await.unwrap();
    let born = handle.sibling(CHILD).adopt_fork(cold.root.clone(), forked.basis()).await.unwrap();
    let (parent, _) = fork_parent(&born.value);
    let child = handle.sibling(CHILD);
    let (won, writer) = seal_hot(&child, born.version).await;
    cell.store.delete(&rtdb_fold_persisted::placed_roots::root_key(DATABASE, parent.through).unwrap()).await.unwrap();

    let mut woken = cell.storage.writer_state(CHILD).await.unwrap();
    let refused = woken.seat_lifecycle().open_writer(Won { log: child, writer, version: won.version, root: cold, tail: Vec::new() })
        .await.unwrap_err();
    assert_eq!(refused.category(), rtdb_value::error::AnomalyCategory::NotFound, "{refused:?}");
}

#[tokio::test]
async fn a_never_flushed_empty_databases_loss_successor_is_created_empty_and_born_of_the_loss() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, _) = born(&cell, &log).await;

    let (point, root) = rtdb_fold_persisted::placed_roots::durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a birth root was written");
    assert_eq!(point, logkeeper_contract::DurablePoint::Empty);
    assert_eq!(ColdRoot::decode(&root).unwrap(), ColdRoot::Empty { window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, lost: None, census: rtdb_format::census::CensusRegister::ungrouped() });

    let successor = Uuid::from_u128(0x3003);
    let (cold, basis) = rtdb_fold_persisted::placed_roots::put_unflushed_loss_successor(cell.store.as_ref(), DATABASE, successor, Timestamp(3_000)).await.unwrap();
    assert_eq!(basis, RootBasis::Empty);
    assert_eq!(cold.decode().unwrap(), ColdRoot::Empty { window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, lost: Some(DATABASE), census: rtdb_format::census::CensusRegister::ungrouped() },
        "the successor's root names the loss it succeeds, so it serves only once the lost End names it");
    let successor_log = handle.sibling(successor);
    successor_log.heads.birth(&successor_log.db, logkeeper_contract::Birth::empty(successor_log.db.db, cold.root.clone())).await.unwrap();
    assert_eq!(cell.storage.loss_links([DATABASE]).await.unwrap(), [(DATABASE, successor)].into(), "the successor is born of the loss");
    assert_eq!(rtdb_unit_store::crypt::lineage_secrets::lineage_of(cell.store.as_ref(), successor).await.unwrap(), DATABASE, "it joins the lost database's family");
}

/// Reseals `writer` onto fresh members, as a roll or a lost member does, and opens the next writer on the `Won`.
async fn resealed(cell: &Cell, log: &Mem, handle: &DatabaseLog, mut writer: WriterCore) -> (WriterCore, Opened) {
    log.lose_member(segment(handle).await.id);
    let won = reseal(cell, &mut writer).await;
    let opened = Opened::of(&won);
    let mut next = writer_database(cell).await;
    next.seat_lifecycle().open_writer(won).await.unwrap();
    (next, opened)
}

/// A database whose first writer wrote on S1, resealed onto S2, whose writer cut a root that covers E(S1) but whose drop
/// of S1 the log refused. Returns the log handle, S1 and S2's writer.
async fn s1_undropped_under_a_covering_root(cell: &Cell, log: &Mem) -> (DatabaseLog, SegmentRef, WriterCore) {
    let (handle, cold) = born(cell, log).await;
    let mut first = wake(cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "on S1")).await.unwrap();
    let s1 = segment(&handle).await;
    log.lose_member(s1.id);
    let mut won = reseal(cell, &mut first).await;
    assert_eq!(won.tail, vec![s1.clone()]);
    let faults = Arc::new(FaultLog::new(log.handle(cell, KEY)));
    faults.inject(LogCall::DropSegment, WriteError::unknown(UnknownCause::Keepers));
    won.log.maintenance = faults;
    let mut second = writer_database(cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    second.apply_transaction(&put(2, 2, "on S2")).await.unwrap();
    assert!(second.flush_writer().flush().await.is_err(), "the log refused the drop of S1");
    let newest = rtdb_fold_persisted::placed_roots::newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    assert!(newest.through >= segment(&handle).await.genesis.predecessor_end(), "S2's root covers E(S1)");
    assert!(log.holds_key(s1.id), "S1 was not dropped");
    (handle, s1, second)
}

/// The walk from S3 stops at S2, above the root that covers E(S1); S1, which no writer dropped, still joins the tail,
/// and S3's writer drops it. Before, the walk left it out, and S1's K_S outlived every later checkpoint.
#[tokio::test]
async fn a_segment_below_the_newest_root_that_no_writer_dropped_stays_in_the_tail_and_drops_at_the_next_flush() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, s1, second) = s1_undropped_under_a_covering_root(&cell, &log).await;
    let s2 = segment(&handle).await;
    let (mut third, won) = resealed(&cell, &log, &handle, second).await;
    assert_eq!(won.tail, vec![s1.clone(), s2], "S1, below the newest root but not dropped, is still the writer's to drop");
    third.apply_transaction(&put(3, 3, "on S3")).await.unwrap();
    third.flush_writer().flush().await.unwrap();
    assert!(!log.holds_key(s1.id), "S1's K_S is deleted");
    assert!(dropped(handle.segments.read(&s1, Lsn(1), 1).await));
}

#[tokio::test]
async fn a_cut_another_writer_froze_publishes_from_its_seal_and_its_checkpoint_drops_and_forks() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "on S0")).await.unwrap();
    let s0 = segment(&handle).await;
    let (mut second, _) = resealed(&cell, &log, &handle, first).await;
    second.apply_transaction(&put(2, 2, "under the cut")).await.unwrap();
    let at_cut = second.head().cut().system_time;
    let writer_epoch = second.authority().unwrap();
    second.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let tip = second.state().cut.as_ref().unwrap().through();
    second.apply_transaction(&put(3, 3, "past the cut")).await.unwrap();
    drop(second);

    let (mut third, won) = fail_over(&cell, &log, [2; 32]).await;
    assert!(won.tail.contains(&s0), "the failover's tail holds the segment the cut's tip covers");
    let writer_epoch = third.authority().unwrap();
    let upload = third.flush_writer().begin_cut(writer_epoch, flush::Trigger::Policy).await.unwrap().expect("the successor resumes the pending cut");
    third.flush_writer().finish_cut(writer_epoch, upload.upload().await.unwrap()).await.unwrap().expect("and publishes it from its predecessor's seal");
    let newest = rtdb_fold_persisted::placed_roots::newest_object(cell.store.as_ref(), DATABASE).await.unwrap().expect("a root");
    assert_eq!(newest.through, Lsn(tip), "the root covers the tip its FlushCut follows");
    assert!(matches!(newest.basis.checkpoint(), Some(Checkpoint { evidence: CheckpointEvidence::Committed { .. }, .. })),
        "the checkpoint is built from the seal, not sealed by the successor");
    assert_eq!(super::visible_docs(&third).await, 3);
    assert!(!log.holds_key(s0.id), "the drop of the segment below the tip verified against the checkpoint");

    let basis = third.forks().fork_root(CHILD, ForkFrom::AsOf(at_cut)).await.unwrap();
    assert_eq!(basis.parent.through, Lsn(tip), "the child inherits the root the seal checkpoints");
    let forked = third.forks().shared_birth(CHILD, &basis, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None).await.unwrap();
    rtdb_fold_persisted::placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked).await.unwrap();
    handle.sibling(CHILD).adopt_fork(forked.root.clone(), basis.basis()).await.expect("the fork's root basis verifies");
    let child = wake_db(&cell, &handle, CHILD).await;
    assert_eq!(super::visible_docs(&child).await, 2, "the child reads the parent as of the cut");
}

#[tokio::test]
async fn records_after_a_cuts_tip_replay_once_onto_its_root_after_failover() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "under the cut")).await.unwrap();
    let writer_epoch = first.authority().unwrap();
    first.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    first.apply_transaction(&put(2, 2, "past the cut")).await.unwrap();
    first.apply_transaction(&super::ttl(3, 1_000_000)).await.unwrap();
    drop(first);

    let (mut third, _) = fail_over(&cell, &log, [2; 32]).await;
    third.flush_writer().flush().await.unwrap().expect("the successor publishes the cut");
    let mut reopened = fail_over(&cell, &log, [3; 32]).await.0;
    for writer in [&mut third, &mut reopened] {
        assert_eq!(super::visible_docs(writer).await, 2);
        let head = writer.head();
        assert_eq!(head.meta.definition_at(&super::table(), head.cut().system_time).and_then(|definition| definition.ttl_micros),
            Some(1_000_000));
    }
    assert_eq!(reopened.head().image().unwrap().fold_digest().unwrap(), third.head().image().unwrap().fold_digest().unwrap(),
        "a writer opened from the cut's root folds what the one that published it did");
}

#[tokio::test]
async fn a_cut_whose_root_never_publishes_leaves_its_upload_to_collection() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "under the cut")).await.unwrap();
    let writer_epoch = first.authority().unwrap();
    let upload = first.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let abandoned = upload.upload().await.unwrap();
    let files = abandoned.publications.iter()
        .map(|record| flush::published_keys(record).unwrap())
        .collect::<Vec<_>>().concat();
    assert!(!files.is_empty());
    drop(first);

    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    second.flush_writer().flush().await.unwrap().expect("the successor uploads the cut again and publishes it");
    super::collect_all(&cell).await;
    for file in &files {
        assert!(cell.store.read_object(file, ObjectRead::Whole).await.is_err(), "no root names {file}, so collection deletes it");
    }
    assert_eq!(super::visible_docs(&second).await, 1);
}

#[tokio::test]
async fn a_writer_holding_an_acknowledged_erase_reseals_and_reopens_with_the_row_still_absent() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    first.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    first.apply_transaction(&super::erase(3, 1)).await.unwrap();
    log.lose_member(segment(&handle).await.id);
    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(super::visible_docs(&second).await, 1);
    second.apply_transaction(&put(4, 4, "after the reseal")).await.unwrap();
    assert_eq!(super::visible_docs(&second).await, 2);
}

#[tokio::test]
async fn an_erase_acknowledged_while_a_cut_uploads_is_absorbed_by_its_publication_and_the_writer_reseals_over_it() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    first.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    let writer_epoch = first.authority().unwrap();
    let upload = first.flush_writer().begin_cut(writer_epoch, crate::multi::flush::Trigger::Park).await.unwrap().expect("live rows are due");
    first.apply_transaction(&super::erase(3, 1)).await.unwrap();
    let uploaded = upload.upload().await.unwrap();
    first.flush_writer().finish_cut(writer_epoch, uploaded).await.unwrap().expect("the cut publishes");
    assert_eq!(super::visible_docs(&first).await, 1);

    log.lose_member(segment(&handle).await.id);
    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(super::visible_docs(&second).await, 1, "the erased row stays absent across the reopen");
    second.apply_transaction(&put(4, 4, "after the reseal")).await.unwrap();
    assert_eq!(super::visible_docs(&second).await, 2);
}

/// A segment past its lifetime refuses every write `Expired`, which appended nothing: the refusal is definite rather than
/// an unknown outcome, the tombstone refuses the retry too, and the writer keeps the capability to reseal, after which
/// the retry lands once.
#[tokio::test]
async fn an_expired_segment_refuses_every_write_without_withdrawing_its_writer_until_it_reseals() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut database = wake(&cell, &handle, cold).await;
    let parked = database.seat_lifecycle().park_cold().await.unwrap();
    let cold = database.seat_lifecycle().seal_parked(parked).await.unwrap();
    let mut database = wake(&cell, &handle, cold).await;
    log.expire(segment(&handle).await.id);

    for attempt in ["expired", "retried"] {
        let refused = database.apply_transaction(&put(1, 1, attempt)).await.err().map(|error| (error.category(), error.code));
        assert_eq!(refused, Some((rtdb_value::error::AnomalyCategory::Unavailable, rtdb_log::segment_log::SEGMENT_EXPIRED.into())), "{attempt}");
    }
    assert!(database.seat_status().needs_reseal());

    let won = reseal(&cell, &mut database).await;
    let mut resealed = writer_database(&cell).await;
    resealed.seat_lifecycle().open_writer(won).await.unwrap();
    resealed.apply_transaction(&put(1, 1, "after the reseal")).await.unwrap();
    assert_eq!(visible_docs(&resealed).await, 1);
}

#[tokio::test]
async fn a_fenced_empty_post_birth_segment_still_withdraws_its_writer_while_keeping_its_cold_root_prefix() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut database = wake(&cell, &handle, cold).await;
    let parked = database.seat_lifecycle().park_cold().await.unwrap();
    let cold = database.seat_lifecycle().seal_parked(parked).await.unwrap();
    let mut database = wake(&cell, &handle, cold).await;
    handle.maintenance.fence(&segment(&handle).await).await.unwrap();

    let refused = database.apply_transaction(&put(1, 1, "fenced")).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/writer-fenced");
    assert!(database.write_state.writer.is_none());
    assert!(database.seat.epoch.is_none());
    assert!(database.seat.health.ready().is_some(), "a cold-root prefix survives a fenced replay");
    assert_eq!(database.apply_transaction(&put(1, 1, "after")).await.unwrap_err().code, "rtdb/no-writer");
    assert!(database.seat_status().needs_reseal());
}

#[tokio::test]
async fn a_definite_equivocation_pages_withdraws_the_writer_and_is_never_retried() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(&cell, KEY)));
    let faulty = DatabaseLog::open(Arc::clone(&faults), log.world().identities(), rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &faulty, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let held = writer.write_view().tip_seal().await.unwrap().and_then(|tip| tip.seal).expect("a committed batch");
    let sent = BatchSeal { previous_last: Lsn(held.previous_last.0 + 1), ..held };
    let before = cell.storage.incidents().writer_equivocated();

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) }));
    let refused = writer.apply_transaction(&put(2, 2, "equivocated")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::WRITER_EQUIVOCATED);
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("held: Some") && message.contains("sent")),
        "the incident names both seals: {refused:?}");
    assert!(cell.storage.incidents().writer_equivocated() > before, "the incident is counted");
    assert!(writer.write_state.writer.is_none(), "the writer is withdrawn rather than recovered in place");
    assert!(!writer.db_log.seat().unwrap().writer.holds().await);
    let mut held_bytes = Vec::new();
    held.put(&mut held_bytes);
    let mut sent_bytes = Vec::new();
    sent.put(&mut sent_bytes);
    let report = writer.seat_lifecycle().take_equivocation().expect("equivocation report captured for Standing");
    assert_eq!(report.genesis, writer.db_log.seat().unwrap().segment().genesis.bytes());
    assert_eq!(report.held, Some(held_bytes));
    assert_eq!(report.sent, sent_bytes);
    assert!(writer.seat_lifecycle().take_equivocation().is_none());
    assert_eq!(writer.apply_transaction(&put(2, 2, "equivocated")).await.unwrap_err().code, rtdb_value::error::WRITER_QUARANTINED);
    assert_eq!(writer.apply_transaction(&put(1, 1, "before")).await.unwrap_err().code, rtdb_value::error::WRITER_QUARANTINED);
}

#[tokio::test]
async fn an_equivocation_through_writer_handle_refuses_cached_retries_and_reports_evidence() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(&cell, KEY)));
    let faulty = DatabaseLog::open(Arc::clone(&faults), log.world().identities(), rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &faulty, cold).await;
    let genesis = writer.db_log.seat().unwrap().segment().genesis.bytes();
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let held = writer.write_view().tip_seal().await.unwrap().and_then(|tip| tip.seal).expect("a committed batch");
    let sent = BatchSeal { previous_last: Lsn(held.previous_last.0 + 1), ..held };
    let handle = crate::WriterHandle::new(writer);

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) }));
    let refused = handle.transact(put(2, 2, "equivocated")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::WRITER_EQUIVOCATED);
    let report = handle.take_equivocation().await.unwrap().expect("equivocation report returned on WriterHandle");
    assert_eq!(report.genesis, genesis);
    assert!(report.held.is_some());
    assert!(handle.take_equivocation().await.unwrap().is_none());
    assert_eq!(handle.transact(put(2, 2, "equivocated")).await.unwrap_err().code, rtdb_value::error::WRITER_QUARANTINED);
    assert_eq!(handle.transact(put(1, 1, "before")).await.unwrap_err().code, rtdb_value::error::WRITER_QUARANTINED);
}

#[tokio::test]
async fn home_appends_the_shard_streams_to_its_seated_log_in_arrival_order() {
    use crate::multi::shard::{Ask, FrameBatch, GrantAsk, Home, HomeLog, SegmentHomeLog, ShardFrame, ShardPort};
    use futures::StreamExt as _;
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_log::frame_header::FrameStream;
    use rtdb_tx::log_entry::RecordLog as _;
    use rtdb_value::{coord::Version, timestamp::Timestamp};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let writer = wake(&cell, &handle, cold).await;
    let crate::multi::Role::Writer(epoch) = writer.role() else { panic!("a woken database writes") };
    let head = writer.state().head;
    let stream = writer.state().stream;
    let home_log = Arc::new(SegmentHomeLog::new(writer.db_log.clone(), epoch, head).unwrap());
    let home = Home::new(Arc::clone(&home_log) as Arc<dyn HomeLog>, stream, epoch, stream.version(head).unwrap(),
        writer.head().meta.as_ref().clone());
    let placed = home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1)
        .await.unwrap();
    assert_eq!(placed.lsn, Lsn(head.0 + 1));

    let ask = |shard, shard_epoch| GrantAsk {
        shard, epoch: shard_epoch, home_epoch: epoch, globals_through: Version(0), applied_through: Version(0),
        asks: vec![Ask { floor: Timestamp(1_000), time: rtdb_tx::system_time::TimeReq::Observed(1_000), global: false }],
    };
    let slow = home.grant(ask(ShardId(1), 1)).await.unwrap().grants[0].version;
    let fast = home.grant(ask(ShardId::HOME, epoch.0)).await.unwrap().grants[0].version;
    let batch = |shard, shard_epoch, version| FrameBatch { terms: Default::default(),
        shard, epoch: shard_epoch, home_epoch: epoch, released: Vec::new(), frames: vec![ShardFrame::record(version, Record::Beacon)],
    };
    let first = home.submit(batch(ShardId::HOME, epoch.0, fast)).await.unwrap().unwrap();
    let last = home.submit(batch(ShardId(1), 1, slow)).await.unwrap().unwrap();
    assert_eq!(writer.db_log.head().await.unwrap(), last.lsn);
    assert_eq!(home_log.next(), Lsn(last.lsn.0 + 1));

    let mut frames = Vec::new();
    let mut records = writer.db_log.records(placed.lsn..=last.lsn);
    while let Some(record) = records.next().await {
        let Ok((at, bytes)) = record else { panic!("home's appended frames are retained") };
        frames.push((at, writer.db_log.decode(at, &bytes).unwrap().coordinates));
    }
    assert_eq!(frames.iter().map(|(at, _)| *at).collect::<Vec<_>>(), vec![placed.lsn, first.lsn, last.lsn]);
    let (at, coordinates) = frames[2];
    assert!(matches!(coordinates.stream, FrameStream::Shard { shard, epoch: 1, home_epoch } if shard.get() == 1 && home_epoch == epoch.0));
    assert_eq!(coordinates.version(at).unwrap(), slow);
    assert!(coordinates.offset < 0, "shard 1's frame landed after home's later version");
    assert_eq!(frames[1].1.stream, FrameStream::Home);

    // Each stream's tail is read from the seated log where its frames lie, in version order.
    use crate::multi::shard::StreamTail as _;
    let one = home_log.tail(ShardId(1), Version(0), fast).await.unwrap();
    assert_eq!(one.iter().map(|frame| (frame.version, frame.lsn)).collect::<Vec<_>>(), vec![(slow, last.lsn)]);
    let own = home_log.tail(ShardId::HOME, placed.through, fast).await.unwrap();
    assert_eq!(own.iter().map(|frame| (frame.version, frame.lsn)).collect::<Vec<_>>(), vec![(fast, first.lsn)],
        "the bounds are on versions, and home's Place lies at or below the lower one");
    assert!(home_log.tail(ShardId(1), slow, fast).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_database_of_one_shard_builds_no_shard_runtime_and_one_of_two_hands_home_its_log() {
    use crate::multi::shard::{SHARD_UNSUPPORTED, TOPOLOGY_INVALID};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    assert_eq!(writer.shard_runtime().err().map(|error| error.code), Some(SHARD_UNSUPPORTED.to_owned()));
    assert!(matches!(writer.role(), crate::multi::Role::Writer(_)), "N = 1 keeps today's writer");

    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    let head = writer.state().head;
    let runtime = writer.shard_runtime().unwrap();
    assert_eq!(writer.role(), crate::multi::Role::Follower, "home is the one appender now");
    assert_eq!(runtime.shards().get(), 2);
    let placed = runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1)
        .await.unwrap();
    assert_eq!(placed.lsn, Lsn(head.0 + 1));
    assert_eq!(writer.db_log.head().await.unwrap(), placed.lsn);
    let head_state = runtime.home_writer.head().clone();
    let durable = || rtdb_tx::transact::TransactState::new(head_state.clone(), Arc::clone(&writer.options.memory));
    let unpublished = Arc::clone(&writer.write_state.unpublished);
    assert!(runtime.writer_parts(ShardId(1), 1, durable(), Arc::clone(&unpublished), placed.through).is_ok());
    for refused in [ShardId::HOME, ShardId(2)] {
        assert_eq!(runtime.writer_parts(refused, 1, durable(), Arc::clone(&unpublished), placed.through).err().map(|error| error.code),
            Some(TOPOLOGY_INVALID.to_owned()));
    }
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// A seated database of N shards hands its log to home, whose shard writers write the places a random placement
    /// gives them concurrently; the seated log from the handover on, read back as the N-shard model's history
    /// (`crate::multi::shard::model::runtime::frame_record`), keeps V1, V9, V3, V4, V2 and the serial fold's answers. At N = 1
    /// no shard runtime is built and the writer stays today's.
    async fn a_seated_database_of_n_shards_keeps_the_laws_over_its_multiplexed_log(topology) {
        use futures::StreamExt as _;
        use rtdb_format::log_record::shard::ShardId;
        use crate::multi::shard::model::{history::{Ack, History}, laws, rng::{Rng, component}, runtime as recorder, workload::Shape};
        use rtdb_tx::log_entry::RecordLog as _;
        use rtdb_value::coord::Version;

        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let mut writer = wake(&cell, &handle, cold).await;
        if topology.is_base_case() {
            assert_eq!(writer.shard_runtime().err().map(|error| error.code), Some(crate::multi::shard::SHARD_UNSUPPORTED.to_owned()));
            assert!(matches!(writer.role(), crate::multi::Role::Writer(_)), "N = 1 keeps today's writer");
            return;
        }
        writer.options.shards = std::num::NonZeroU32::new(topology.shards).unwrap();
        let handover = writer.state().head;
        let mut runtime = writer.shard_runtime().unwrap();
        let home_epoch = runtime.home.home_epoch();
        let declared = runtime.home_writer.transact(&[recorder::declare_orders()]).await.remove(0).unwrap();
        let declared = Version(declared.basis.position());
        for &(span, owner) in topology.placement(home_epoch.0).spans() {
            if owner.shard != ShardId::HOME { runtime.home.place(vec![span.range()], owner.shard, owner.epoch).await.unwrap(); }
        }
        let seed = runtime.home_writer.head().clone();
        let mut shards = std::collections::BTreeMap::new();
        for shard in (1..topology.shards).map(ShardId) {
            let durable = rtdb_tx::transact::TransactState::new(seed.clone(), Arc::clone(&writer.options.memory));
            let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options.limits).unwrap();
            let parts = runtime.writer_parts(shard, 1, durable, unpublished, declared).unwrap();
            shards.insert(shard, crate::multi::shard::ShardWriter::open(parts).await.unwrap());
        }

        let shape = Shape { transactions: 24, localities: 6, rows: 3, max_ops: 1 };
        let writes = recorder::workload(shape, &mut Rng::of(topology.seed, component::WORKLOAD));
        let txns: Vec<_> = writes.iter().map(recorder::Write::txn).collect();
        let mut queues: std::collections::BTreeMap<ShardId, Vec<recorder::Write>> = Default::default();
        let mut history = History { shards: topology.shards, seals: vec![(Lsn(handover.0 + 1), home_epoch.0)], ..History::default() };
        for (step, write) in writes.iter().enumerate() {
            queues.entry(runtime.home.route(write.key().place).shard).or_default().push(*write);
            history.submitted.insert(write.txn, step as u64);
        }
        let answered_at = writes.len() as u64;
        let home_queue = queues.remove(&ShardId::HOME).unwrap_or_default();
        let home_writer = &mut runtime.home_writer;
        let mut jobs = vec![(home_writer, home_queue)];
        jobs.extend(shards.iter_mut().filter_map(|(shard, writer)| queues.remove(shard).map(|queue| (writer, queue))));
        let answered = futures::future::join_all(jobs.into_iter().map(|(writer, queue)| async move {
            let requests: Vec<rtdb_tx::transact::Transact> = queue.iter().map(recorder::Write::request).collect();
            let replies = writer.transact(&requests).await;
            (queue, replies)
        })).await;
        for (queue, replies) in answered {
            for (write, reply) in queue.into_iter().zip(replies) {
                let receipt = reply.unwrap_or_else(|error| panic!("{topology:?}: transaction {} failed: {error}", write.txn.0));
                let results = write.answer(&receipt).unwrap();
                history.acks.push(Ack { txn: write.txn, version: Version(receipt.basis.position()), results, step: answered_at });
            }
        }

        let end = writer.db_log.head().await.unwrap();
        let mut records = writer.db_log.records(Lsn(handover.0 + 1)..=end);
        while let Some(record) = records.next().await {
            let Ok((at, bytes)) = record else { panic!("home's appended frames are retained") };
            let entry = writer.db_log.decode(at, &bytes).unwrap();
            history.log.push(recorder::frame_record(at, entry.coordinates, &entry.record, &entry.sections, &history.seals, &txns, answered_at).unwrap());
        }
        assert_eq!(history.acks.len(), writes.len(), "{topology:?}: every write was answered");
        laws::check(&history).unwrap_or_else(|violation| panic!("{topology:?}: {violation}"));
    }
}

/// A shard's delete of a row of `public.docs`, keyed `key`, anchored at `anchor`.
fn shard_delete(key: &[u8], anchor: rtdb_value::id::Place) -> rtdb_tx::transact::Transact {
    use rtdb_value::id::{EntityId, TableRef};
    rtdb_tx::transact::Transact {
        // An idempotency key holds 16 to 64 bytes: a fixed prefix keeps the tests' short names distinct and valid.
        key: [b"rtdb-shard-test/".as_slice(), key].concat(), require: Vec::new(), window: rtdb_tx::transact::Window::default(), guards: Vec::new(),
        ops: vec![rtdb_tx::transact::Op::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Binary(key.to_vec())], valid: None }],
        otherwise: Vec::new(), requires: Vec::new(), request_digest: None, request_memory: None, anchor,
    }
}

#[tokio::test]
async fn shards_flush_into_their_own_catalogs_and_home_publishes_the_root_of_roots_a_replay_opens() {
    use crate::multi::shard::{CatalogFlush, ShardFlush, ShardWriter};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_tx::replay::Committed;
    use rtdb_value::{id::Place, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    let mut runtime = writer.shard_runtime().unwrap();
    runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(writer.options.database, &writer.catalogs);
    let durable = rtdb_tx::transact::TransactState::new(empty, Arc::clone(&writer.options.memory));
    let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options.limits).unwrap();
    let mut one = ShardWriter::open(runtime.writer_parts(ShardId(1), 1, durable, unpublished, Version(0)).unwrap()).await.unwrap();
    let written = one.transact(&[shard_delete(b"a", Place::At([0x50, 0, 0, 0]))]).await.remove(0).unwrap().basis.position();
    let home_written = runtime.home_writer.transact(&[shard_delete(b"b", Place::Home)]).await.remove(0).unwrap().basis.position();

    let flush = CatalogFlush::new(writer.options.database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options.memory), writer.flush_read().chain_from());
    // The files are masked under the ledgers as the database read them, and held unrooted at that mark.
    let mark = rtdb_fold_core::erasure::LedgerMark(vec![([7; 16], Some(4))]);
    flush.erasures(rtdb_fold_core::erasure::LineageErasures::none(), Some(mark.clone()));
    let root = flush.flush(&mut one, Version(written)).await.unwrap();
    assert_eq!(flush.take_unrooted(), Some(mark), "a flush that wrote files holds the mark it masked them under");
    assert_eq!(flush.take_unrooted(), None);
    assert_eq!((root.shard, root.frontier), (ShardId(1), Version(written)));
    assert_eq!(root.root.name.database_id, rtdb_fold_persisted::catalog::catalog_id(writer.options.database, ShardId(1)),
        "a shard's root is named under its own catalog id");
    assert_eq!(one.head().catalog().places(), Some(&[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }][..]));
    assert!(one.head().live().last_writes().is_empty(), "the shard's rows are in its files");

    let home_root = flush.publish_roots(&mut runtime.home_writer, vec![root.clone()]).await.unwrap();
    assert!(home_root.frontier.0 > home_written);
    let end = writer.db_log.head().await.unwrap();
    assert_eq!(Lsn(home_root.through.0 + 1), end, "the RootPublish follows the Beacon whose position it names");
    assert!(runtime.home_writer.head().live().last_writes().is_empty(), "home's rows are in its files");
    // The chain today's flush would link at the beacon: from the newest root's, over every frame through it.
    let (mut expected, from) = writer.flush_read().chain_from().unwrap();
    let mut records = writer.db_log.records(from..=Lsn(home_root.through.0));
    while let Some(record) = futures::StreamExt::next(&mut records).await {
        let (_, bytes) = record.unwrap();
        expected = rtdb_fold_core::digest::chain_link(expected, rtdb_log::segment_log::commitment::frame_evidence(&bytes).unwrap().0);
    }
    drop(records);

    // A replay from scratch reads home's multiplexed log, finds the root of roots, and opens shard 1 from its root.
    let retention = writer.options.adapter_receipt_retention;
    let Ok(reopened) = Committed::read_head(&writer.db_log, &writer.catalogs, retention, None).await else {
        panic!("home's multiplexed log replays from scratch");
    };
    assert!(reopened.multiplexed());
    let (_, newest) = reopened.root_publishes.as_ref().unwrap();
    assert_eq!(newest.root_publish.chain, expected, "home's RootPublish carries the frame chain at its beacon");
    assert_ne!(expected, [0; 32]);
    assert_eq!(reopened.transactions.head().catalog().shard_roots(), &[root.clone()][..]);
    assert_eq!(reopened.transactions.head().catalog().top_digest().unwrap(), runtime.home_writer.head().catalog().top_digest().unwrap(),
        "home's writer and a replay of its log hold one catalog");
    let Ok(shard) = Committed::open_shard(&writer.db_log, &writer.catalogs, retention, end, reopened.transactions.head(), ShardId(1)).await else {
        panic!("shard 1 opens from its listed root");
    };
    assert_eq!(shard.transactions.head().cut().basis.position(), written);
    assert_eq!(shard.transactions.head().catalog().database_id(), root.root.name.database_id);
}


/// The union of exact reads across shard roots assumes every root's image complete: a shard's flush refuses to publish a
/// root whose catalog leaves a table's last write unflushed, as home's flush does.
#[tokio::test]
async fn a_shard_s_flush_refuses_to_publish_a_root_whose_image_is_incomplete() {
    use crate::multi::shard::{CatalogFlush, ShardFlush, ShardWriter};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_fold_persisted::{catalog::CatalogEvent, head::HeadState};
    use rtdb_value::{id::{Place, TableRef}, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    let mut runtime = writer.shard_runtime().unwrap();
    runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(writer.options.database, &writer.catalogs);
    let durable = rtdb_tx::transact::TransactState::new(empty, Arc::clone(&writer.options.memory));
    let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options.limits).unwrap();
    let mut one = ShardWriter::open(runtime.writer_parts(ShardId(1), 1, durable, unpublished, Version(0)).unwrap()).await.unwrap();
    let written = one.transact(&[shard_delete(b"a", Place::At([0x50, 0, 0, 0]))]).await.remove(0).unwrap().basis.position();
    let flush = CatalogFlush::new(writer.options.database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options.memory), writer.flush_read().chain_from());
    flush.flush(&mut one, Version(written)).await.unwrap();
    // A batch touch of `docs` no file covers leaves the shard's last write past what any flush wrote.
    let head = one.head().clone();
    let at = Version(written + 1);
    let touched = head.catalog().step(at, &CatalogEvent::BatchTouch { tables: vec![TableRef::new("public", "docs")], at }).unwrap();
    assert!(!touched.image_complete(at));
    one.rebase(head.with_catalog(Arc::new(touched))).unwrap();
    let refused = flush.flush(&mut one, at).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/shard-image-incomplete");
    assert!(!one.head().catalog().image_complete(at), "a refused flush leaves the shard's head as it was");
}

/// The root of roots lists home among the roots exact reads across shards take complete: home's flush refuses to publish
/// a root whose catalog leaves a table's last write unflushed, as a shard's flush does, and appends nothing.
#[tokio::test]
async fn home_s_flush_refuses_to_publish_a_root_whose_image_is_incomplete() {
    use crate::multi::shard::CatalogFlush;
    use rtdb_fold_persisted::catalog::CatalogEvent;
    use rtdb_value::{id::{Place, TableRef}, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    let mut runtime = writer.shard_runtime().unwrap();
    let written = runtime.home_writer.transact(&[shard_delete(b"b", Place::Home)]).await.remove(0).unwrap().basis.position();
    let flush = CatalogFlush::new(writer.options.database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options.memory), writer.flush_read().chain_from());
    // A batch touch of `docs` no file covers leaves home's last write past what any flush wrote.
    let head = runtime.home_writer.head().clone();
    let at = Version(written + 1);
    let touched = head.catalog().step(at, &CatalogEvent::BatchTouch { tables: vec![TableRef::new("public", "docs")], at }).unwrap();
    runtime.home_writer.rebase(head.with_catalog(Arc::new(touched))).unwrap();
    let end = writer.db_log.head().await.unwrap();
    let refused = flush.publish_roots(&mut runtime.home_writer, Vec::new()).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/shard-image-incomplete");
    assert_eq!(writer.db_log.head().await.unwrap(), end, "a refused root of roots appends nothing");
}

/// A shard's flush masks a row the lineage chain erased out of the file it writes, while a row no erase names stays,
/// and its root's catalog drops the column sketches of a table an inherited erase names, by a `SketchesDropped` of home's
/// stream in the root's own group, as today's root does: no sketch page the root names was taken from an erased value.
#[tokio::test]
async fn a_shard_s_flush_masks_an_erased_row_out_of_its_file_and_its_root_drops_the_erased_table_s_sketches() {
    use rtdb_tx::log_entry::RecordLog as _;
    use crate::multi::shard::CatalogFlush;
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_format::log_record::Record;
    use rtdb_value::{id::{EntityId, Place, TableRef}, timestamp::Timestamp};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    let mut runtime = writer.shard_runtime().unwrap();
    for key in [b"erased".as_slice(), b"kept"] {
        runtime.home_writer.transact(&[shard_delete(key, Place::Home)]).await.remove(0).unwrap();
    }
    let docs = TableRef::new("public", "docs");
    let (erased_id, kept_id) = (EntityId::Binary(b"erased".to_vec()), EntityId::Binary(b"kept".to_vec()));
    let head = runtime.home_writer.head().clone();
    let rows = rtdb_keys::lineage::RowIids::new(head.snapshot().lineage_keys().table(&docs), head.snapshot().placement(&docs).clone());
    let iid = rows.of(&erased_id, None).unwrap();
    // Another database of the chain erased the row through every version: the erase is inherited, so it names the
    // table's sketches too.
    let mut inherited = LineageErasures::default();
    inherited.erase_through(&docs, iid, EraseMark { time: Timestamp::MAX, ordinal: u64::MAX });
    let mut erased = LineageErasures::default();
    erased.extend_inherited(&inherited);
    let erased = Arc::new(erased);

    let flush = CatalogFlush::new(writer.options.database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options.memory), writer.flush_read().chain_from());
    flush.erasures(Arc::clone(&erased), None);
    let before = writer.db_log.head().await.unwrap();
    flush.publish_roots(&mut runtime.home_writer, Vec::new()).await.unwrap();
    assert!(runtime.home_writer.head().live().last_writes().is_empty(), "home's rows are in its file");

    let memory = Arc::clone(&writer.options.memory);
    // Masking rewrites each erased version as an erase of the row (`LiveState::masking_erased`, as today's cut does): the
    // file holds no version of it but the erase, which a point read returns as it lies.
    let masked = runtime.home_writer.read_point(&docs, &erased_id, None, &memory).await.unwrap();
    assert!(!masked.is_empty() && masked.iter().all(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Erase)),
        "the erased row is masked out of the file: {masked:?}");
    let kept = runtime.home_writer.read_point(&docs, &kept_id, None, &memory).await.unwrap();
    assert!(matches!(kept.first().map(|event| &event.operation), Some(rtdb_format::event::StoredOperation::Delete)),
        "a row no erase names stays: {kept:?}");

    assert!(!flush.drops_sketches(runtime.home_writer.head().catalog()), "the root's catalog dropped the erased table's sketches");
    let end = writer.db_log.head().await.unwrap();
    let mut records = writer.db_log.records(Lsn(before.0 + 1)..=end);
    let mut group = Vec::new();
    while let Some(record) = futures::StreamExt::next(&mut records).await {
        let (at, bytes) = record.unwrap();
        group.push(writer.db_log.decode(at, &bytes).unwrap().sections);
    }
    // Catalog records are sections (Pass B); the beacon the root names is an empty entry.
    let holds = |entry: &rtdb_history::Entry, name: &str| entry.section(name).is_some();
    let dropped = group.iter().position(|entry| holds(entry, <rtdb_fold_persisted::sections::SketchesDropped as rtdb_format::schema::Schema>::NAME))
        .expect("home's root group drops the erased table's sketches");
    assert!(group[dropped + 1].is_empty() && holds(&group[dropped + 2], <rtdb_fold_persisted::sections::RootPublish as rtdb_format::schema::Schema>::NAME),
        "the drop precedes the beacon the root names: {group:?}");
}

/// `put(key, id, text)` anchored at `anchor`, so a database of shards routes it to the shard that owns `anchor`.
fn placed_put(key: u8, id: i64, text: &str, anchor: rtdb_value::id::Place) -> rtdb_tx::transact::Transact {
    rtdb_tx::transact::Transact { anchor, ..put(key, id, text) }
}

/// The range shard 1 takes in the tests below.
fn shard_one_places() -> Vec<rtdb_format::log_record::shard::PlaceRange> {
    vec![rtdb_format::log_record::shard::PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]
}

#[tokio::test]
async fn a_database_of_two_shards_routes_writes_flushes_parks_and_wakes_at_one_shard() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_tx::replay::Committed;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    assert!(writer.sharded().is_none(), "N = 1 runs no shard runtime");
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.start_shards().await.unwrap();
    assert_eq!(writer.role(), crate::multi::Role::Follower, "home appends for every shard");
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    assert!(writer.sharded().unwrap().shards().contains(&ShardId(1)));

    let placed = writer.shard_transact(&placed_put(1, 1, "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    let homed = writer.shard_transact(&placed_put(2, 2, "at home", Place::Home)).await.unwrap();
    assert!(placed.basis.position() > 0 && homed.basis.position() > 0);
    let one = writer.sharded().unwrap().writer(ShardId(1)).unwrap().applied_through();
    assert_eq!(one.0, placed.basis.position(), "the write anchored in shard 1's range ran on shard 1");
    let found = writer.writes().tx_status_at(&placed.key, Place::At([0x50, 0, 0, 0])).await.unwrap();
    assert_eq!(found.basis, placed.basis, "the receipt anchored in shard 1's range is read at shard 1");
    assert!(writer.writes().tx_status(&placed.key).await.is_err(), "home holds no receipt anchored at shard 1's place");
    assert_eq!(writer.writes().tx_status_at(&homed.key, Place::Home).await.unwrap().basis, homed.basis);

    let published = writer.shard_flush().await.unwrap().unwrap();
    assert_eq!(writer.db_log.head().await.unwrap(), published, "home's RootPublish is the log's last record");
    let roots = writer.sharded().unwrap().roots();
    assert_eq!(roots.iter().map(|root| root.shard).collect::<Vec<_>>(), vec![ShardId(1)]);
    assert_eq!(roots[0].frontier, one, "shard 1's root covers its last write");
    let replayed = Committed::read_head(&writer.db_log, &writer.catalogs, writer.options.adapter_receipt_retention, None)
        .await.unwrap_or_else(|_| panic!("home's recorded census prefix replays"));
    writer.install_committed(replayed);
    let totals = writer.recorded_census(None).await.unwrap().ungrouped();
    assert_eq!(totals.live_keys, 2);
    assert_eq!(totals.logical_key_bytes, 18);
    assert_eq!(totals.index_bytes, 0);
    let logical_value_bytes = |text: &str| {
        let document = rtdb_value::ordered::StructFields::from([("text".into(), rtdb_value::value::Value::Utf8(text.into()))]);
        rtdb_value::canonical_size::document_bytes(&document).unwrap()
    };
    assert_eq!(totals.logical_value_bytes, logical_value_bytes("on shard 1") + logical_value_bytes("at home"));

    // A park merges shard 1 into home, hands the log back to today's writer and parks at one shard.
    writer.park_shards().await.unwrap();
    assert!(writer.sharded().is_none());
    assert!(matches!(writer.role(), crate::multi::Role::Writer(_)), "today's writer took the log back");
    assert_eq!(super::visible_docs(&writer).await, 2, "home holds both shards' rows after the merge");
    assert_eq!(writer.head().meta.census_aggregate().ungrouped(), totals);

    writer.options.shards = std::num::NonZeroU32::new(1).unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let woken = wake(&cell, &handle, sealed).await;
    assert!(woken.sharded().is_none(), "the wake is at N = 1");
    assert_eq!(super::visible_docs(&woken).await, 2);
}

/// SHARD-v1 stage 2 on Logkeeper (§8, §9, §4), at N = 2 and N = 4: a database of shards that opted into stage 2
/// splits each shard off home into its own Logkeeper database, a sibling of home's created born empty and seated by a
/// `Hot` seal; the receiver's copied `Adopted` and its writes land there, its root's `through` is a position of that
/// log and the root of roots lists it; a follower merges the streams across the logs; and a merge back disposes of the
/// database with a terminal end. A database that did not opt in moves nothing.
#[tokio::test]
async fn a_database_of_shards_opted_into_stage_2_writes_each_shard_to_its_own_logkeeper_database() {
    use crate::multi::shard::{HomeLog as _, ShardDatabases as _, SHARD_UNSUPPORTED};
    use rtdb_format::log_record::shard::{AdoptedTail, PlaceRange, ShardId, ShardRecord};
    use rtdb_value::{id::Place, coord::Version};

    for shards in [2u32, 4] {
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let mut writer = wake(&cell, &handle, cold).await;
        writer.options.shards = std::num::NonZeroU32::new(shards).unwrap();
        writer.start_shards().await.unwrap();
        assert_eq!(writer.move_shard_to_own(ShardId(1)).await.unwrap_err().code, SHARD_UNSUPPORTED, "stage 2 is opt-in");
        writer.opt_into_stage_2().unwrap();

        let mut moved = Vec::new();
        for shard in 1..shards {
            let first = 0x40 * u8::try_from(shard).unwrap();
            let places = vec![PlaceRange::Prefixes { start: [first, 0, 0, 0], end: first.checked_add(0x40).map(|end| [end, 0, 0, 0]) }];
            let (handoff, database) = writer.split_shard_to_own(ShardId::HOME, ShardId(shard), places).await.unwrap();
            assert_eq!(handoff.receiver, ShardId(shard));
            moved.push((ShardId(shard), database, first));
        }
        let databases = writer.shard_databases().unwrap();
        let mut written = Vec::new();
        for (shard, database, first) in &moved {
            let key = u8::try_from(shard.0).unwrap();
            let receipt = writer.shard_transact(&placed_put(key, i64::from(shard.0), "own", Place::At([first + 0x10, 0, 0, 0]))).await.unwrap();
            let version = receipt.basis.position();
            written.push((*shard, version));
            assert!(matches!(databases.log_of(*database).head().await.unwrap().value, Head::Hot { .. }),
                "shard {} writes a Logkeeper database of its own (N = {shards})", shard.0);
            let frames = databases.reader(*database).await.unwrap().stream_end(*shard, Version(0)).await.unwrap();
            assert!(matches!(frames.first().map(|frame| &frame.record),
                Some(Record::Shard(ShardRecord::Adopted { tail: AdoptedTail::Copied(_), .. }))), "its first frame is its copied Adopted");
            assert!(frames.iter().any(|frame| frame.version.0 == version), "its write is in its own log");
        }

        writer.shard_flush().await.unwrap().unwrap();
        let roots = writer.sharded().unwrap().roots();
        assert_eq!(roots.len(), moved.len(), "the root of roots lists every own-log shard's root");
        for root in &roots {
            let (_, database, _) = moved.iter().find(|(shard, _, _)| *shard == root.shard).unwrap();
            let frames = databases.reader(*database).await.unwrap().stream_end(root.shard, Version(0)).await.unwrap();
            let covered = frames.iter().filter(|frame| frame.version <= root.frontier).last().map(|frame| frame.lsn.0);
            assert_eq!(covered, Some(root.through.0), "the root's `through` is its own log's position of the last frame it covers");
        }

        // A follower reads home's log and each own log, and merges the streams by version.
        let mut follower = cell.storage.reader_state(DATABASE).await.unwrap();
        follower.seat_lifecycle().open_reader(handle.clone(), handle.head().await.unwrap(), cell.store.as_ref(), None, crate::multi::seat::ReadHead::Latest).await.unwrap();
        let owner = Arc::new(());
        follower.assign_follower(&owner).await.unwrap();
        let merged = follower.follower_merge(&owner, Version(0)).await.unwrap();
        for (shard, version) in &written {
            assert_eq!(merged.frames.iter().any(|(at, frame)| at == shard && frame.version.0 == *version), *version <= merged.frontier.0,
                "shard {}'s write is merged once the frontier reaches it", shard.0);
        }

        // Merging a shard back copies its tail into home's log and disposes of its database.
        let (shard, database, _) = moved[0];
        writer.merge_shard(shard).await.unwrap();
        assert!(matches!(databases.log_of(database).head().await.unwrap().value, Head::End { .. }), "the merged shard's database ended");
    }
}

/// SHARD-v1 §8 "Trim, stage 2": a shard moved to its own log and written past 2U at once. Its own gate counts only the
/// frames its own log holds, so it closes at 2U over them; it asks its shard to flush and root in its own log (not a root
/// naming home's log); the root and the trim after it reopen it with a real drop; and every write completes, each refusal
/// retried after the flush round the gate asked.
#[tokio::test]
async fn a_moved_shard_s_own_gate_reopens_after_its_own_flush() {
    use crate::multi::shard::ShardDatabases as _;
    use rtdb_fold_persisted::catalog::OVERLOADED_UNPUBLISHED_BYTES;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{id::Place, coord::Version};

    const TRIM_BUDGET: u64 = 2_000;
    let shard = ShardId(1);
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.options.limits.unpublished_bytes = TRIM_BUDGET;
    writer.start_shards().await.unwrap();
    writer.opt_into_stage_2().unwrap();
    writer.split_shard(ShardId::HOME, shard, shard_one_places()).await.unwrap();
    let database = writer.move_shard_to_own(shard).await.unwrap();
    let gate = writer.sharded().unwrap().own_gate(shard).expect("the moved shard has a gate of its own log");

    let (mut refused, mut closed_seen, mut reopened) = (0u32, false, false);
    for key in 0..120u8 {
        let request = placed_put(key, i64::from(key), "written at once after the move", Place::At([0x50, 0, 0, 0]));
        let mut landed = false;
        for _ in 0..8 {
            match writer.shard_transact(&request).await {
                Ok(_) => {
                    landed = true;
                    break;
                }
                Err(error) => {
                    assert_eq!(error.code, OVERLOADED_UNPUBLISHED_BYTES, "a write is refused only as Busy: {error:?}");
                    refused += 1;
                    let ledger = gate.ledger();
                    assert!(ledger.closed(), "the own gate refuses only while it is closed");
                    assert!(ledger.own_bytes(shard) > TRIM_BUDGET, "closed over frames of its own log, which no root of home's log covers");
                    assert!(writer.sharded().unwrap().must_flush().contains(&shard), "the closed own gate asks its shard to flush");
                    closed_seen = true;
                    writer.shard_enforce_trim().await.unwrap();
                    reopened |= !gate.closed();
                }
            }
        }
        assert!(landed, "write {key} completes once the own flush landed");
    }
    assert!(closed_seen && refused > 0, "past 2U the own gate closed and refused a write");
    assert!(reopened, "the own flush and the trim after it reopened the gate");

    // A real drop: the trim point advanced to a position of the own log, never past what the own log holds.
    let frames = writer.shard_databases().unwrap().reader(database).await.unwrap().stream_end(shard, Version(0)).await.unwrap();
    let own_next = frames.last().map_or(0, |frame| frame.lsn.0 + 1);
    let committed = gate.ledger().committed_trim();
    assert!(committed.0 > 0, "an own trim committed");
    assert!(committed.0 <= own_next, "no vacuous trim: the committed point {} is a position of the own log, which ends at {own_next}", committed.0);
}

/// SHARD-v1 stage 2 on Logkeeper (§3, V5, V9): an append to a shard's own Logkeeper database whose outcome is lost is
/// resolved by the writer's reopen, which takes the database over, fencing the seat the append went through, and reads
/// the stream back: the lost write never landed, the shard is complete again, and the next write lands in its own log.
/// The port's own resolution without a reopen (`OwnLogPort::recover_lost`) is `stage2b`'s.
#[tokio::test]
async fn a_lost_append_to_a_shard_s_own_logkeeper_database_is_resolved_by_a_takeover() {
    use crate::multi::shard::{HomeLog as _, ShardDatabases as _};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{id::Place, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(&cell, KEY)));
    let faulty = DatabaseLog::open(Arc::clone(&faults), log.world().identities(), rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &faulty, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.start_shards().await.unwrap();
    writer.opt_into_stage_2().unwrap();
    let (_, database) = writer.split_shard_to_own(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    let databases = writer.shard_databases().unwrap();

    faults.inject(LogCall::Append, WriteError::unknown(UnknownCause::Keepers));
    assert!(writer.shard_transact(&placed_put(1, 1, "lost", Place::At([0x50, 0, 0, 0]))).await.is_err(), "the append's outcome is lost");
    assert_eq!(faults.pending(LogCall::Append), 0, "the shard's append to its own database took the fault");
    // The writer learns no outcome, so it reopens at once (`ShardPort::reopen`): its port takes the database over, which
    // fences the seat the append went through, reads the stream back and resolves the lost append before it answers.
    let home = Arc::clone(writer.sharded().unwrap().home());
    assert_eq!(home.lost_floor(ShardId(1)), None, "the takeover resolved the lost append");

    let landed = writer.shard_transact(&placed_put(2, 2, "after", Place::At([0x51, 0, 0, 0]))).await.unwrap().basis.position();
    assert_eq!(home.lost_floor(ShardId(1)), None);
    assert!(home.complete_through(ShardId(1), Version(landed)));
    let frames = databases.reader(database).await.unwrap().stream_end(ShardId(1), Version(0)).await.unwrap();
    let written: Vec<u64> = frames.iter()
        .filter(|frame| frame.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_format::schema::Schema>::NAME).is_some())
        .map(|frame| frame.version.0).collect();
    assert_eq!(written, vec![landed], "the lost write never landed, and the next one did");
}

/// SHARD-v1 stage 2 on Logkeeper (§8, §9, V5, V7), at N = 2: a database whose shard 1 writes its own Logkeeper
/// database wakes on a new writer with shard 1 opened from its root plus its own log, its writes and versions intact;
/// the new home writes a lease of its own and shard 1's beacon lands in its log; both shards go on writing above every
/// version the old home granted; and the next root of roots trims shard 1's log below its root, dropping the segment
/// the wake fenced with the frames before it.
#[tokio::test]
async fn a_database_whose_shard_writes_its_own_logkeeper_database_wakes_intact_and_trims_that_log_below_its_root() {
    use crate::multi::shard::{HomeLog as _, ShardDatabases as _};
    use rtdb_format::log_record::shard::{ShardId, ShardRecord};
    use rtdb_value::{id::Place, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.options.shards = std::num::NonZeroU32::new(2).unwrap();
    first.start_shards().await.unwrap();
    first.opt_into_stage_2().unwrap();
    let (_, database) = first.split_shard_to_own(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    let rooted = first.shard_transact(&placed_put(1, 1, "below the root", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    first.shard_flush().await.unwrap();
    let unrooted = first.shard_transact(&placed_put(2, 2, "above the root", Place::At([0x51, 0, 0, 0]))).await.unwrap();
    let homed = first.shard_transact(&placed_put(3, 3, "at home", Place::Home)).await.unwrap().basis.position();
    assert!(rooted.basis.position() < unrooted.basis.position() && unrooted.basis.position() < homed);

    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.options.shards = std::num::NonZeroU32::new(2).unwrap();
    second.seat_lifecycle().open_writer(won).await.unwrap();
    let sharded = second.sharded().expect("a wake at N = 2 runs the shard runtime");
    assert!(sharded.own_port(ShardId(1)).is_some_and(|port| port.database() == database), "shard 1 opens on its own database");
    let one = sharded.writer(ShardId(1)).expect("shard 1 opens from its root plus its own log");
    assert_eq!(one.applied_through().0, unrooted.basis.position(), "the write above shard 1's root replays from its own log");
    assert_eq!(sharded.home().stream_head(ShardId(1)), Some(Version(unrooted.basis.position())), "home learns shard 1's stream head");
    assert!(sharded.home().version_lease().is_some_and(|(through, _)| through.0 > homed), "the new home holds a lease of its own");

    let next = second.shard_transact(&placed_put(4, 4, "after the wake", Place::At([0x52, 0, 0, 0]))).await.unwrap().basis.position();
    assert!(next > homed, "shard 1 resumes above every version the old home granted");
    assert!(second.shard_transact(&placed_put(5, 5, "home after the wake", Place::Home)).await.unwrap().basis.position() > next);
    for (receipt, place) in [(&rooted, [0x50, 0, 0, 0]), (&unrooted, [0x51, 0, 0, 0])] {
        let found = second.writes().tx_status_at(&receipt.key, Place::At(place)).await.unwrap();
        assert_eq!(found.basis, receipt.basis, "shard 1's write at {place:?} is intact at its version");
    }
    let databases = second.shard_databases().unwrap();
    let frames = databases.reader(database).await.unwrap().stream_end(ShardId(1), Version(0)).await.unwrap();
    assert!(frames.iter().any(|frame| matches!(frame.record, Record::Beacon) && frame.version.0 > homed), "the new home's beacon lands in shard 1's log");
    assert!(frames.iter().any(|frame| frame.version.0 == next), "the write after the wake lands in shard 1's own log");

    second.shard_flush().await.unwrap();
    let root = second.sharded().unwrap().roots().into_iter().find(|root| root.shard == ShardId(1)).unwrap();
    assert_eq!(root.frontier.0, next);
    let coverage = rtdb_fold_persisted::placed_roots::newest_checkpoint(cell.store.as_ref(), database).await.unwrap()
        .expect("the trim writes shard 1's root as a root object of its database");
    assert_eq!(coverage.through.0, root.through.0, "the trim's checkpoint is at the root's `through`");
    let frames = databases.reader(database).await.unwrap().stream_end(ShardId(1), Version(0)).await.unwrap();
    assert!(!frames.iter().any(|frame| matches!(frame.record, Record::Shard(ShardRecord::Adopted { .. }))),
        "the segment the wake fenced is dropped with the frames before the wake");
    assert!(frames.iter().any(|frame| frame.version.0 == next), "the frames of the segment the root lies in stay");
}

/// The flush the trim gate asks reads the lineage chain's ledgers only when the gate asks one: under `U` it reads and
/// appends nothing, and a later flush of every shard still publishes.
#[tokio::test]
async fn a_trim_flush_under_u_reads_no_ledger_and_appends_nothing() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.start_shards().await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    writer.shard_transact(&placed_put(1, 1, "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    assert!(!writer.sharded().unwrap().trim_pending(), "one write is far under U");
    let before = writer.db_log.head().await.unwrap();
    writer.shard_enforce_trim().await.unwrap();
    assert_eq!(writer.db_log.head().await.unwrap(), before, "no flush was due, so no root was published");
    let published = writer.shard_flush().await.unwrap().unwrap();
    assert!(published > before);
}

/// The bytes home's log still holds, and the largest frame among them: every frame of every stream at or above the
/// log's floor (`log_floor`, the first position the trimmed log holds), each counted as the trim gate counts it (the
/// larger of its record's and its sections' encodings). The read is of the retained records (`read_retained`), which
/// begins at the floor and answers no `Trimmed`; the floor filter states the bound outright. An approximation by frame
/// sums, until Logkeeper reports a database's `retained_bytes()`.
async fn retained_home_bytes(writer: &crate::multi::WriterCore, shards: u32) -> (u64, u64) {
    use crate::multi::shard::{HomeLog as _, SegmentHomeLog};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::coord::Version;

    let crate::multi::Role::Writer(epoch) = writer.role() else { panic!("a woken database writes") };
    let log = SegmentHomeLog::new(writer.db_log.clone(), epoch, writer.state().head).unwrap();
    let floor = writer.state().log_floor;
    let (mut total, mut largest) = (0, 0);
    for shard in (0..shards).map(ShardId) {
        for frame in log.stream_end(shard, Version(0)).await.unwrap().into_iter().filter(|frame| frame.lsn >= floor) {
            let record = frame.record.encode().map_or(0, |bytes| bytes.len() as u64);
            let sections = frame.sections.encode().map_or(0, |bytes| bytes.len() as u64);
            total += record.max(sections);
            largest = largest.max(record.max(sections));
        }
    }
    (total, largest)
}

/// SHARD-v1 §8 "Trim, stage 1" at N = 2: shard 1 writes once and goes idle, holding the trim point back, while home
/// writes steadily. After each flush round the log above the trim point stays within `2U` (and one frame, since home's
/// own frames are never refused, and counted with the rest of its control frames); the gate flushes the laggard once the log reaches `2U`, and once it has flushed, the
/// bound still holds over more rounds. The bytes home's segments actually retain stay within `2U` and one segment's
/// rollover as well, since a drop takes whole segments.
#[tokio::test]
async fn home_s_shared_log_stays_within_2u_with_a_lagging_shard() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    /// The unpublished-bytes budget `U` the database is configured with.
    const TRIM_BUDGET: u64 = 2_000;
    /// Records one segment of the test log holds before it rolls: drops happen in whole segments of this many records.
    const SEGMENT_ROLLOVER_RECORDS: u64 = 8;
    let cell = Cell::new();
    let log = Mem::new();
    log.world().set_max_segment_records(SEGMENT_ROLLOVER_RECORDS);
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.options.limits.unpublished_bytes = TRIM_BUDGET;
    let u = writer.options.limits.unpublished_bytes;
    writer.start_shards().await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    writer.shard_transact(&placed_put(1, 1, "the laggard's only write", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    let (_, one_frame) = retained_home_bytes(&writer, 2).await;
    let one_frame = one_frame.max(1);
    let rollover = SEGMENT_ROLLOVER_RECORDS * one_frame;
    // Home's control frames are counted and never refused, so the bound is 2U plus a round's control allowance: the
    // round's control frames and one group in flight.
    let control_frames = crate::multi::shard::CONTROL_FRAMES_PER_ROUND + crate::multi::shard::MAX_GROUP_FRAMES;
    let max_batch = writer.sharded().unwrap().trim().ledger().max_batch_bytes();
    // The bound: 2U, a round's control frames and one group, a segment's rollover, and two shard batches of at most
    // `MAX_BATCH_BYTES` = U + FRAME_OVERHEAD_MAX x MAX_FRAMES_PER_BATCH (the one admitted over an empty log or by the
    // laggard, and one counted after it was admitted).
    let control = writer.sharded().unwrap().trim().ledger().control_allowance_bytes(one_frame) + 2 * max_batch;

    for key in 10..70u8 {
        // Home's data batches are checked at the gate like any shard's (a refusal is retried next round); its control
        // frames are never refused. A refusal is not under test here.
        let _ = writer.shard_transact(&placed_put(key, i64::from(key), "at home", Place::Home)).await;
        writer.shard_enforce_trim().await.unwrap();
        let above = writer.sharded().unwrap().trim().ledger().above();
        assert!(above <= 2 * u + control + one_frame, "round {key}: {above} bytes above the trim point");
        assert!(writer.sharded().unwrap().trim().ledger().control_frames() <= control_frames,
            "round {key}: control frames per round stay within the bound");
        let (retained, _) = retained_home_bytes(&writer, 2).await;
        assert!(retained <= 2 * u + control + rollover + one_frame, "round {key}: home's segments retain {retained} bytes");
    }

    writer.shard_flush().await.unwrap();
    let flushed = writer.sharded().unwrap().trim().ledger();
    assert!(flushed.above() <= one_frame, "after the laggard flushed, the next trim leaves almost nothing above the trim point: {}", flushed.above());
    for key in 70..130u8 {
        let _ = writer.shard_transact(&placed_put(key, i64::from(key), "at home", Place::Home)).await;
        writer.shard_enforce_trim().await.unwrap();
        let above = writer.sharded().unwrap().trim().ledger().above();
        assert!(above <= 2 * u + control + one_frame, "round {key}: {above} bytes above the trim point after the laggard flushed");
        let (retained, _) = retained_home_bytes(&writer, 2).await;
        assert!(retained <= 2 * u + control + rollover + one_frame, "round {key}: home's segments retain {retained} bytes after the laggard flushed");
    }
}

/// SHARD-v1 §8 "Trim, stage 1": a round whose publish fails leaves the ledger's trim point where it was, and the next round
/// trims. The store fails the first put of a root object once, in the round the gate asks after a laggard shard held the trim
/// point back; the ledger then still counts every frame the log holds and its trim point has not moved, and an explicit flush
/// round afterwards drops the log and advances it.
#[tokio::test]
async fn a_failed_publish_leaves_the_trim_point_unchanged_and_the_next_round_trims() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    const TRIM_BUDGET: u64 = 2_000;
    let cell = Cell::new();
    let log = Mem::new();
    log.world().set_max_segment_records(8);
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.options.limits.unpublished_bytes = TRIM_BUDGET;
    writer.start_shards().await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    writer.shard_transact(&placed_put(1, 1, "the laggard's only write", Place::At([0x50, 0, 0, 0]))).await.unwrap();

    // Home writes until the gate asks a flush round: shard 1's one frame holds the trim point back.
    let mut key = 10u8;
    while !writer.sharded().unwrap().trim_pending() {
        assert!(key < 250, "the gate never asked a flush round");
        let _ = writer.shard_transact(&placed_put(key, i64::from(key), "at home", Place::Home)).await;
        key += 1;
    }
    let before = writer.sharded().unwrap().trim().ledger();
    assert_eq!(before.committed_trim(), rtdb_value::coord::Lsn(0), "no round has trimmed yet");

    cell.faults.fail_next_put("/roots/");
    let _ = writer.shard_enforce_trim().await;
    assert_eq!(cell.faults.failures(), 1, "the round's publish reached a root object and the store failed it once");
    let failed = writer.sharded().unwrap().trim().ledger();
    assert_eq!(failed.committed_trim(), before.committed_trim(), "a round that failed leaves the ledger's trim point unchanged");
    assert!(failed.above() >= before.above(), "and the ledger still counts every frame the log holds: {} then {}", before.above(), failed.above());

    writer.shard_flush().await.unwrap();
    let trimmed = writer.sharded().unwrap().trim().ledger();
    assert!(trimmed.committed_trim() > failed.committed_trim(), "the next round trims: the ledger's trim point advances");
    assert!(trimmed.above() < failed.above(), "and forgets the frames below it");
}

#[tokio::test]
async fn today_s_writer_resumes_after_a_park_as_stream_zero_at_the_last_frame_s_offset() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_log::frame_header::FrameCoordinates;
    use rtdb_tx::replay::Committed;
    use rtdb_value::{id::Place, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.start_shards().await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    for key in 0..4 {
        writer.shard_transact(&placed_put(key, i64::from(key), "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap();
        writer.shard_transact(&placed_put(10 + key, i64::from(10 + key), "at home", Place::Home)).await.unwrap();
    }
    let retention = writer.options.adapter_receipt_retention;
    let Ok(sharded) = Committed::read_head(&writer.db_log, &writer.catalogs, retention, None).await else {
        panic!("home's multiplexed log replays");
    };
    let top = sharded.streams.heads().map(|(_, held)| held).max().unwrap();

    writer.park_shards().await.unwrap();
    writer.options.shards = std::num::NonZeroU32::new(1).unwrap();
    let Ok(parked) = Committed::read_head(&writer.db_log, &writer.catalogs, retention, None).await else {
        panic!("the parked log replays");
    };
    let (lsn, version) = parked.streams.stream(0).unwrap().last().unwrap();
    assert!(version > top, "the park's own frames hold versions above every stream's (V1)");
    assert_eq!(parked.stream, FrameCoordinates::aligned_at(lsn, version).unwrap(), "the hand-back map is the last frame's offset");

    let receipt = writer.apply_transaction(&put(30, 30, "after the park")).await.unwrap();
    assert_eq!(receipt.basis.position(), version.0 + 1, "today's writer takes the version after the last frame's");
    let Ok(after) = Committed::read_head(&writer.db_log, &writer.catalogs, retention, None).await else {
        panic!("the log replays after the hand-back");
    };
    let (next_lsn, next_version) = after.streams.stream(0).unwrap().last().unwrap();
    assert_eq!(next_version, Version(receipt.basis.position()), "the write is a frame of stream 0, at ordinal 0");
    assert_eq!(
        FrameCoordinates::aligned_at(next_lsn, next_version).unwrap().offset,
        parked.stream.offset,
        "at the offset the last frame named",
    );
    assert!(next_lsn > lsn);
}

#[tokio::test]
async fn a_split_under_load_reroutes_the_moved_places_writes_to_the_receiver() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.start_shards().await.unwrap();
    let moved = Place::At([0x60, 0, 0, 0]);
    for key in 0..8 {
        writer.shard_transact(&placed_put(key, i64::from(key), "before the split", moved)).await.unwrap();
    }
    let before = writer.sharded().unwrap().writer(ShardId::HOME).unwrap().applied_through();
    let handoff = writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    assert!(handoff.place > before, "the Place follows every write home took for the moved places");
    for key in 8..16 {
        writer.shard_transact(&placed_put(key, i64::from(key), "after the split", moved)).await.unwrap();
        writer.shard_transact(&placed_put(100 + key, i64::from(100 + key), "home's own", Place::Home)).await.unwrap();
    }
    let sharded = writer.sharded().unwrap();
    assert_eq!(sharded.home().route(moved).shard, ShardId(1));
    let receiver = sharded.writer(ShardId(1)).unwrap();
    assert!(receiver.adopted(handoff.place), "the receiver adopted the giver's tail through the Place");
    assert!(receiver.applied_through() > handoff.place, "the moved places' writes after the Place ran on the receiver");
    assert!(receiver.head().catalog().places().is_some());
    assert_eq!(sharded.roots().iter().map(|root| root.shard).collect::<Vec<_>>(), vec![ShardId(1)],
        "home's root of roots lists the receiver's first root");
    assert_eq!(writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.err().map(|error| error.code),
        Some(crate::multi::shard::TOPOLOGY_INVALID.to_owned()), "a shard that runs a writer takes no second split");
}

#[tokio::test]
async fn a_writer_opened_from_scratch_on_a_root_of_roots_runs_every_listed_shard_from_its_root() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.options.shards = std::num::NonZeroU32::new(2).unwrap();
    first.start_shards().await.unwrap();
    first.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    let written = first.shard_transact(&placed_put(1, 1, "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap().basis.position();
    first.shard_flush().await.unwrap();
    let listed = first.sharded().unwrap().roots();

    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.options.shards = std::num::NonZeroU32::new(2).unwrap();
    second.seat_lifecycle().open_writer(won).await.unwrap();
    let sharded = second.sharded().expect("a wake at N = 2 runs the shard runtime");
    assert_eq!(sharded.roots(), listed, "the runtime opened from the root of roots home's root lists");
    let one = sharded.writer(ShardId(1)).expect("shard 1 opens from its listed root");
    assert_eq!(one.applied_through().0, written);
    assert_eq!(sharded.home().route(Place::At([0x50, 0, 0, 0])).shard, ShardId(1), "the placement map replays from home's stream");
    let next = second.shard_transact(&placed_put(2, 2, "after the wake", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    assert!(next.basis.position() > written, "shard 1 resumes above its stream's last version");
}

/// A database of two shards, shard 1 split off home, holding one write on shard 1 and a later one at home: the two
/// versions and the split's handoff, with the log handle the writer was woken from.
async fn two_shards_written(cell: &Cell, log: &Mem) -> (DatabaseLog, WriterCore, u64, u64, crate::multi::shard::Handoff) {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let (handle, cold) = born(cell, log).await;
    let mut writer = wake(cell, &handle, cold).await;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.start_shards().await.unwrap();
    let handoff = writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places()).await.unwrap();
    let placed = writer.shard_transact(&placed_put(1, 1, "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap().basis.position();
    let homed = writer.shard_transact(&placed_put(2, 2, "at home", Place::Home)).await.unwrap().basis.position();
    assert!(placed < homed);
    (handle, writer, placed, homed, handoff)
}

#[tokio::test]
async fn a_read_at_two_shards_bounded_to_one_place_reads_that_shard_alone() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, writer, placed, _, handoff) = two_shards_written(&cell, &log).await;
    let reads = writer.shard_reads().expect("a database of two shards serves its shard heads");
    assert_eq!(reads.every_shard(), std::collections::BTreeSet::from([ShardId::HOME, ShardId(1)]));
    assert_eq!((reads.born(ShardId(1)), reads.born(ShardId::HOME)), (handoff.place, Version(0)), "the receiver is born at its Place");

    let read = reads.fresh(&std::collections::BTreeSet::from([ShardId(1)]), None).await.unwrap();
    assert_eq!(read.version, Version(placed), "a read of shard 1 answers at shard 1's head, whatever home wrote later");
    assert_eq!(read.heads.iter().map(|part| part.shard).collect::<Vec<_>>(), vec![ShardId(1)], "home is not read");
    assert_eq!(read.heads[0].head.cut().basis.position(), placed, "the published head holds the shard's write");
}

/// The merged feed's progress is its fresh read's version over `every_shard` (placement), so a stopped owner holds it
/// back: the feed is refused Busy rather than paged past versions that shard may still write, and a follower proves
/// nothing through it.
#[tokio::test]
async fn a_stopped_owner_holds_back_the_feed_s_progress() {
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, writer, _, _, _) = two_shards_written(&cell, &log).await;
    let mut stopped = WriterCore::shard_reads(&writer).unwrap();
    let running = stopped.every_shard();
    stopped.readers.remove(&rtdb_format::log_record::shard::ShardId(1));
    assert_eq!(stopped.every_shard(), running, "the feed's shard set is placement's, not the running writers'");
    assert_eq!(stopped.fresh(&stopped.every_shard(), None).await.unwrap_err().code, crate::multi::shard::SHARD_INCOMPLETE,
        "no feed progress, hence no page, past a stopped owner");
    assert_eq!(stopped.provable_through(&stopped.every_shard()), Version(0));
}

#[tokio::test]
async fn an_unbounded_read_at_two_shards_reads_every_shard_at_one_version() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, writer, placed, homed, _) = two_shards_written(&cell, &log).await;
    let reads = writer.shard_reads().unwrap();
    let read = reads.fresh(&reads.every_shard(), None).await.unwrap();
    assert_eq!(read.version, Version(homed), "v_r is the highest head of the shards read");
    let cuts: Vec<(ShardId, u64)> = read.heads.iter().map(|part| (part.shard, part.head.cut().basis.position())).collect();
    assert_eq!(cuts, vec![(ShardId::HOME, homed), (ShardId(1), placed)],
        "each shard's head holds every frame of its stream at or below v_r, and shard 1 has none above its own write");

    let mut one = WriterCore::shard_reads(&writer).unwrap();
    one.readers.remove(&ShardId(1));
    assert_eq!(one.fresh(&reads.every_shard(), None).await.unwrap_err().code, crate::multi::shard::SHARD_INCOMPLETE,
        "a shard no writer serves here is refused, never skipped");
    assert_eq!(one.every_shard(), reads.every_shard(), "a placed shard no writer runs for still counts: the set comes from placement");
    assert_eq!(one.fresh(&one.every_shard(), None).await.unwrap_err().code, crate::multi::shard::SHARD_INCOMPLETE,
        "an unbounded read or the merged feed over a stopped placed shard is refused Busy, never answered short");
    assert_eq!(one.provable_through(&one.every_shard()), Version(0), "a follower proves nothing through a shard no writer serves");
}
