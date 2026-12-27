//! The writer on the head register: `open_writer`, `park_cold`, the cold restore and the fork root.

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot};
use rtdb_store::ObjectRead;
use std::sync::MutexGuard;

use logkeeper_contract::{
    BatchSeal, BoxFuture, Checkpoint, CheckpointEvidence, DurablePoint, Feed, Fresh, Head, HeadReads, HeadVersion, EvidenceVerifier, KeyDigest, LogRef, Next, NodeId,
    Predecessor, ReadResult, Record as KeeperRecord, Refusal, Sealed, SegmentId,
    SegmentRef, UnknownCause, Versioned, WriteError, Writer, root_digest,
};
use logkeeper_testkit::{FaultLog, LogCall, MemoryLog, MemoryLogWorld, TestIdentities};
use rtdb_domain::placement::{DbRef, Scope};
use rtdb_log::{DatabaseLog, RootBasis, log_address};

use rtdb_value::error::{AnomalyCategory, Kind};

use super::*;
use crate::recovery::Won;
use rtdb_fold_persisted::persisted::history::ForkFrom;
use crate::pipeline::ColdParked;

mod stops;

const KEY: KeyDigest = [1; 32];

/// The keepers' writer silence `q` of every memory log here.
const Q: Duration = Duration::from_millis(100);

/// The one cell and pool every memory log here stands for.
fn scope() -> Scope {
    rtdb_log::memory::named("memory", "memory")
}

/// Whether a read refused as a dropped segment does: `Punctured` once its key is gone, `NotFound` once its keepers
/// dropped it.
fn dropped<T>(read: std::result::Result<T, Refusal>) -> bool {
    matches!(read, Err(Refusal::Punctured | Refusal::NotFound))
}

/// Reads an archived cut through the cell's unsealing unit store, matching how nodes read `KeyFamily::AdapterEvidence`.
async fn read_kept_cut(cell: &Cell, at: Lsn) -> rtdb_value::error::Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
    let units = cell.units();
    rtdb_fold_persisted::history::evidence::archived_frame(units.as_ref(), "test", DATABASE, at, logkeeper_contract::Replication::Standard).await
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
///
/// Each node has one keeper of its served claims, as a process has.
#[derive(Clone)]
struct Mem(Arc<std::sync::Mutex<MemoryLogWorld>>, Arc<std::sync::Mutex<std::collections::BTreeMap<KeyDigest, rtdb_log::served::ClaimKeeper>>>);

impl Mem {
    fn new() -> Self {
        let mem = Self(MemoryLog::world(Q), Arc::default());
        mem.set_time(10);
        mem
    }

    /// An empty world whose keepers sign with this one's identities, as another register under the same cell CA.
    fn sharing(&self) -> Self {
        let mem = Self(MemoryLog::world_sharing(Q, self.world().identities()), Arc::default());
        mem.set_time(10);
        mem
    }

    fn world(&self) -> MutexGuard<'_, MemoryLogWorld> { self.0.lock().unwrap() }

    /// Node `key`'s log of `db`.
    fn log(&self, cell: &Cell, key: KeyDigest, db: Uuid) -> DatabaseLog {
        self.log_with_bounds(cell, key, db, logkeeper_contract::ClockBounds::DEFAULT)
    }

    fn log_with_bounds(
        &self,
        cell: &Cell,
        key: KeyDigest,
        db: Uuid,
        clock_bounds: logkeeper_contract::ClockBounds,
    ) -> DatabaseLog {
        let (keys, verifier) = self.roles();
        let monotonic = rtdb_effects::system::monotonic();
        let claims = self.1.lock().unwrap().entry(key).or_insert_with(|| {
            let log = Arc::new(self.handle(key));
            let served = rtdb_log::served::node_served_log(scope().cell, scope().pool, NodeId(u128::from(key[0])));
            rtdb_log::served::ClaimKeeper::Own(Arc::new(rtdb_log::served::Revocations::over(
                log.clone(), log, served, verifier.clone(), monotonic.clone(), clock_bounds,
            )))
        }).clone();
        rtdb_log::PoolLog::over(
            monotonic,
            Arc::new(self.handle(key)),
            keys.clone(),
            verifier,
            rtdb_log::CellLimits::TEST_DEFAULT.with_clock_bounds(clock_bounds),
            scope(),
        )
        .with_claims(claims)
        .database(db)
    }

    fn handle(&self, key: KeyDigest) -> MemoryLog {
        let scope = scope();
        MemoryLog::handle(&self.0, key, NodeId(u128::from(key[0])), log_address::cluster(&scope.cell), log_address::group_id(&scope.pool))
    }

    fn roles(&self) -> (Arc<logkeeper_testkit::MemorySegmentKeys>, Arc<dyn EvidenceVerifier>) {
        let world = self.world();
        (world.segment_keys(), world.identities())
    }

    fn holds_key(&self, segment: SegmentId) -> bool { self.world().holds_key(segment) }
    fn lose_member(&self, segment: SegmentId) { self.world().lose_member(segment) }
    fn set_time(&self, micros: i64) { self.world().set_time(micros) }
    fn set_clock_bounds(&self, bounds: logkeeper_contract::ClockBounds) { self.world().set_clock_bounds(bounds) }
    fn set_keeper_clock_bounds(&self, keeper: logkeeper_contract::KeeperId, bounds: logkeeper_contract::ClockBounds) {
        self.world().set_keeper_clock_bounds(keeper, bounds)
    }
    fn skew(&self, keeper: logkeeper_contract::KeeperId, micros: i64) { self.world().skew(keeper, micros) }
    fn limit_appends(&self, writer: KeyDigest, appends: usize) { self.world().limit_appends(writer, appends) }
    fn accept_on_minority(&self, segment: SegmentId, record: KeeperRecord) { self.world().accept_on_minority(segment, record) }
    fn short_fence(&self, segment: SegmentId, replies: usize) { self.world().short_fence(segment, replies) }
    fn expire(&self, segment: SegmentId) { self.world().expire(segment) }
    fn silence(&self, writer: KeyDigest) { self.world().silence(writer) }
}

/// A database born on the empty root in `log`, and node `KEY`'s log of it.
async fn born(cell: &Cell, log: &Mem) -> (DatabaseLog, Versioned<Head>) {
    let handle = log.log(cell, KEY, DATABASE);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let head = handle.create(empty.root.clone()).await.unwrap();
    (handle, head)
}

#[tokio::test]
async fn a_reader_of_a_parked_head_opens_the_root_it_names_and_is_refused_once_the_object_is_gone() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, head) = born(&cell, &log).await;
    let selected = image_of(&cell, DATABASE, &head).await;
    let reader = cell.storage.reader_state_at_head(handle.clone(), head.clone(), cell.store.as_ref()).await.unwrap();
    let opening = reader.seat.opening_root.as_ref().unwrap();
    assert_eq!(*opening.root.root(), selected.decode().unwrap());
    assert_eq!(opening.last_masking, selected.last_masking);
    assert_eq!(opening.root.root().encode().unwrap(), selected.root);

    let other = Cell::new();
    let (handle, head) = born(&other, &Mem::new()).await;
    other.lose(rtdb_fold_persisted::durable_roots::birth_object_path(DATABASE).unwrap().key()).await;
    assert!(other.storage.reader_state_at_head(handle, head, other.store.as_ref()).await.is_err());
}

/// The root that `head`, the parked head of `db`, names, read back from its object.
async fn image_of(cell: &Cell, db: Uuid, head: &Versioned<Head>) -> ColdImage {
    cell.storage.parent_roots().image_of_head(&scope().db(db), head).await.unwrap().expect("the head names a root")
}

/// The proof that the root of `checkpoint` is stored in `cell`.
async fn proven(cell: &Cell, checkpoint: &Checkpoint) -> rtdb_log::ProvenRoot {
    rtdb_log::ProvenRoot::of_checkpoint(cell.storage.parent_roots().as_ref(), checkpoint).await.unwrap()
}

/// What a drop seals over a log that ends at `end`.
fn drop_seal(end: Lsn) -> Next {
    Next::End(logkeeper_contract::Ending::Closed { expected_end: end, memo: bytes::Bytes::new() })
}

/// Opens `log`'s head from `version`, returning the head it installed and the capability to write its segment.
async fn seal_hot(log: &DatabaseLog, version: HeadVersion) -> (Versioned<Head>, Box<dyn Writer>) {
    match crate::cell_logs::seal_after_quiet(log, version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap() {
        Sealed::Hot { head, writer } => (head, writer),
        Sealed::Settled(head) => panic!("an opening seal installs a writer, not {head:?}"),
    }
}

/// The `Won` a wake of the parked `cold` hands its writer, with the capability `writer`.
async fn woken(cell: &Cell, log: &DatabaseLog, writer: Box<dyn Writer>, version: HeadVersion, cold: &Versioned<Head>) -> Won {
    let root = cell.storage.parent_roots().image_of_head(&log.db, cold).await.unwrap().expect("a wake starts from a parked head");
    Won { log: log.clone(), writer, version, root, tail: Vec::new() }
}

/// Wakes the database from `cold` and returns its seated writer.
async fn wake(cell: &Cell, handle: &DatabaseLog, cold: Versioned<Head>) -> WriterCore {
    let (won, writer) = seal_hot(handle, cold.version).await;
    let mut database = cell.storage.writer_state(handle.database()).await.unwrap();
    database.seat_lifecycle().open_writer(woken(cell, handle, writer, won.version, &cold).await).await.unwrap();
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

    assert!(matches!(pipeline.fence_for_move(crate::MoveBasis::Settled).await.unwrap(), crate::FencedForMove::Unknown(_)));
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
    let (first, writer) = seal_hot(&handle, cold.version).await;
    let segment = writer.segment().clone();
    let stale = woken(&cell, &handle, writer, first.version, &cold).await;
    // The same node seals onward before that writer opens.
    let (won, writer) = seal_hot(&handle, first.version).await;
    let mut database = writer_database(&cell).await;
    assert_eq!(database.seat_lifecycle().open_writer(stale).await.unwrap_err().code.name, "rtdb/no-writer",
        "the head names another segment of this node, so the first capability's tenure is over");

    let won = Won::failover(handle.clone(), writer, cell.store.as_ref(), won).await.unwrap();
    assert_eq!(won.tail, vec![segment.clone()], "the refused writer's segment is the tail above the birth root");
    let own = won.segment().clone();
    let mut database = writer_database(&cell).await;
    database.seat_lifecycle().open_writer(won).await.unwrap();
    let receipt = database.apply_transaction(&put(1, 1, "awake")).await.unwrap();
    let query = handle.segments().query(&own).await.unwrap();
    assert!(query.commit.0 >= receipt.basis.position(), "the write is in the writer's own segment");

    // Both headers were installed and both start at the same physical
    // position. The second writer's valid checkpoint cannot skip rows for
    // a reader whose observed head still names the first segment.
    assert_eq!(segment.genesis.base, own.genesis.base);
    database.flush_writer().flush().await.unwrap().expect("a root in the second segment");
    let store = cell.store.as_ref();
    let (image, _) = crate::recovery::walk_for_read(&handle, store, &own).await.unwrap();
    assert_eq!(image.basis.own_checkpoint().unwrap().genesis().id(), own.id);
    let stale = crate::recovery::walk_for_read(&handle, store, &segment).await.unwrap_err();
    assert_eq!(stale.code, crate::errors::ROOT_OVERTAKEN);
    let bounded = crate::recovery::walk_through_for_read(&handle, store, &segment, Some(image.through)).await.unwrap_err();
    assert_eq!(bounded.code, rtdb_fold_persisted::errors::ROOT_MISMATCH);
}

/// The segment the database's open head names.
async fn segment(handle: &DatabaseLog) -> SegmentRef {
    handle.head().await.unwrap().value.segment().expect("the database is awake")
}

/// A record that sets `writer`'s history window.
fn window_entry(writer: &WriterCore, micros: u64) -> rtdb_log::segment_log::Entry<Record> {
    let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros }).unwrap();
    rtdb_log::segment_log::Entry {
        epoch: writer.db_log.seat().expect("a seated writer").epoch,
        record: Record::Beacon,
        witnessed: Vec::new(),
        fork: None,
        sections: rtdb_history::Entry::new(vec![section]).unwrap(),
        coordinates: Default::default(),
    }
}

/// A history-window record encoded at the next position of `segment`, accepted by one keeper only.
async fn adopt_window(log: &Mem, handle: &DatabaseLog, writer: &WriterCore, micros: u64) {
    let segment = segment(handle).await;
    let at = Lsn(handle.segments().query(&segment).await.unwrap().target.0 + 1);
    use rtdb_tx::log_entry::RecordLog;
    let mut entry = window_entry(writer, micros);
    log.accept_on_minority(segment.id, writer.db_log.encode(at, writer.state().stream, &mut entry).await.unwrap().record.into_record());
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
    let Head::Sealed { cut, proof: DurablePoint::Checkpoint(_) } = &sealed.value else {
        panic!("a park records the checkpoint it sealed at")
    };
    let image = image_of(&cell, DATABASE, &sealed).await;
    assert_eq!((cut.through, image.last_masking), (parked.root.through, parked.root.last_masking));
    assert_eq!(*cut, image.cut(), "the head names the root that the park stored");
    assert_eq!(parked.end.chain(), cut.chain, "the park seals on the chain the fence recovered");
    assert!(parked.due.by_key().contains_key(&crate::due::DueKey::Collect), "the root moved past the empty one it opened from");
    assert_eq!(rtdb_fold_persisted::durable_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().map(|root| root.through), Some(parked.root.through));

    let mut woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.head().cut().basis, last.basis);
    woken.apply_transaction(&put(2, 2, "after wake")).await.unwrap();
}

#[tokio::test]
async fn cold_park_archives_exact_evidence_before_the_head_is_sealed() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let receipt = writer.apply_transaction(&put(1, 1, "parked")).await.unwrap();
    let position = receipt.basis.position();
    let live = writer.write_view().adapter_cut_evidence(position).await.unwrap().unwrap();
    let at = live.position().unwrap();
    let observed = handle.observe_head().await.unwrap();
    let opened = rtdb_fold_persisted::history::evidence::live_frame(&handle, &observed, at).await.unwrap();
    assert_eq!(opened.as_ref(), Some(&live));
    assert!(read_kept_cut(&cell, at).await.unwrap().is_none());

    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    assert!(matches!(handle.head().await.unwrap().value, Head::Open { .. }));
    let archived = read_kept_cut(&cell, at).await.unwrap().unwrap();
    archived.verify().unwrap();
    assert_eq!(archived.frame, live.frame);
    assert_same_batch_seal(&archived.witness, &live.witness);
    let end = read_kept_cut(&cell, parked.root.through).await.unwrap().unwrap();
    end.verify().unwrap();
    assert_eq!(end.position().unwrap(), parked.root.through);
}

/// The grant of a database suspended at `fence`.
fn suspended_at(fence: u64) -> crate::SeatGrant {
    crate::SeatGrant::from_admission(crate::WriterAdmission::Suspended {
        scope: crate::ScopeRef { database_id: rtdb_store::register::Db(DATABASE), writer_epoch: 1 },
        fence: Some(rtdb_value::coord::SuspensionFence { at: rtdb_value::coord::Lsn(fence), version: rtdb_value::coord::Version(fence), time_micros: None }),
        retired_through: 0,
    })
}

/// Rolls a writer from S1 onto S2, whose writer opens under `grant`, and returns S1 with it.
async fn rolled_under(
    cell: &Cell, log: &Mem, handle: &DatabaseLog, mut first: WriterCore, grant: crate::SeatGrant,
) -> (SegmentRef, WriterCore) {
    let s1 = segment(handle).await;
    log.lose_member(s1.id);
    let won = reseal(cell, &mut first).await;
    assert_eq!(won.tail, vec![s1.clone()]);
    let mut second = writer_database(cell).await;
    second.seat_lifecycle().open_writer_with_grant(won, grant).await.unwrap();
    (s1, second)
}

#[tokio::test]
async fn a_suspended_park_reads_the_segment_it_rolled_past_and_drops_it() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let fence = first.apply_transaction(&put(1, 1, "before the fence")).await.unwrap().basis.position();
    let epoch = first.authority().unwrap();
    first.writes().append_control(epoch, rtdb_format::log_record::ContinuingRecord::Beacon).await.unwrap();
    let (s1, mut second) = rolled_under(&cell, &log, &handle, first, suspended_at(fence)).await;

    let parked = second.seat_lifecycle().park_cold().await.unwrap();
    assert_eq!(parked.non_erase_at, None);
    second.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(!log.holds_key(s1.id), "a segment read as erasure drops before the Cold seal");
}

#[tokio::test]
async fn a_suspended_writer_keeps_a_rolled_segment_that_holds_more_than_erasure() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "past the fence")).await.unwrap();
    let (s1, mut second) = rolled_under(&cell, &log, &handle, first, suspended_at(0)).await;

    let refused = second.seat_lifecycle().park_cold().await.unwrap_err();
    assert_eq!(refused.code.name, crate::errors::PARK_TAIL_RETAINED.name);
    assert!(log.holds_key(s1.id), "the record past the fence stays as evidence");
}

#[tokio::test]
async fn a_kept_segment_of_a_suspended_writer_raises_an_incident_once_an_open_erase_is_near_its_deadline() {
    use rtdb_erasure::incidents::SUSPENDED_SEGMENT_UNREAD_TOTAL;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    cell.erase(&mut first, &super::erase(2, 1)).await.unwrap();
    let (s1, mut second) = rolled_under(&cell, &log, &handle, first, suspended_at(0)).await;
    let erase_by = second.require_prefix().unwrap().transactions.head().meta.earliest_erase_by(u64::MAX).expect("the erase is open");

    second.seat_lifecycle().release_read_segments().await.unwrap();
    assert_eq!(cell.incidents.count(SUSPENDED_SEGMENT_UNREAD_TOTAL), 0, "the deadline is far");
    log.set_time(erase_by.0);
    second.seat_lifecycle().release_read_segments().await.unwrap();
    assert_eq!(cell.incidents.count(SUSPENDED_SEGMENT_UNREAD_TOTAL), 1, "the kept key still opens the erased row");
    assert!(log.holds_key(s1.id));
}

#[tokio::test]
async fn a_suspended_park_names_the_first_record_past_its_fence_that_is_not_erasure() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let fence = writer.apply_transaction(&put(1, 1, "before the fence")).await.unwrap().basis.position();
    let slipped = writer.apply_transaction(&put(2, 2, "slipped through")).await.unwrap().basis.position();
    writer.seat.admission.suspension = suspended_at(fence).to_admission(rtdb_store::register::Db(DATABASE), 1);

    assert_eq!(writer.seat_lifecycle().park_cold().await.unwrap().non_erase_at, Some(slipped));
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
    assert!(dropped(handle.segments().read(&s1, Lsn(1), 1).await));
    let kept = read_kept_cut(&cell, Lsn(first_cut)).await.unwrap();
    assert_eq!(kept, Some(evidence));

    let woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.head().cut().basis, last.basis);
    assert_eq!(super::visible_docs(&woken).await, if after { 2 } else { 1 });

    handle.raise_restorable_floor(handle.observe_head().await.unwrap(),
        rtdb_log::restorable_floor::RestorableFloor { position: next_base, time_micros: None }, logkeeper_contract::Lsn(next_base)).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&handle).await.unwrap();
    assert!(read_kept_cut(&cell, Lsn(first_cut)).await.unwrap().is_none());
}

#[tokio::test]
async fn awake_gc_keeps_restore_history_until_the_floor_raise_succeeds() {
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    let world = Mem::new();
    let (_, cold) = born(&cell, &world).await;
    let faults = Arc::new(FaultLog::new(world.handle(KEY)));
    let (keys, verifier) = world.roles();
    let log = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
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
    let release = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPinReleased { name: "nightly".into() }).unwrap();
    writer.writes().append_sections(epoch, rtdb_history::Entry::new(vec![release]).unwrap()).await.unwrap();
    let before = log.head().await.unwrap();
    assert!(matches!(before.value, Head::Open { .. }));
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
    let raised = log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();
    drop(writer);

    assert!(matches!(raised.value, Head::Open { .. }));
    assert_eq!(log.head().await.unwrap(), raised);
    assert!(read_kept_cut(&cell, Lsn(old)).await.unwrap().is_some());
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    assert!(read_kept_cut(&cell, Lsn(old)).await.unwrap().is_none());

    let (hot, capability) = seal_hot(&log, raised.version).await;
    assert_eq!(RestorableFloor::from_head(&hot), Ok(floor));
    let won = Won::failover(log.clone(), capability, cell.store.as_ref(), hot).await.unwrap();
    let mut recovered = writer_database(&cell).await;
    recovered.seat_lifecycle().open_writer(won).await.unwrap();
    let restored = recovered.forks().restore_to(kept.system_time).await.unwrap();
    assert_eq!(restored.cap, kept.system_time);
    assert_eq!(super::visible_docs(&recovered).await, 2);
}

#[tokio::test]
async fn every_published_root_records_the_restorable_floor_in_force_at_its_publication() {
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    let world = Mem::new();
    let (log, cold) = born(&cell, &world).await;
    let mut writer = wake(&cell, &log, cold).await;
    let kept = writer.apply_transaction(&put(1, 1, "below the floor")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let floor = RestorableFloor { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();
    let in_force = RestorableFloor::from_head(&log.observe_head().await.unwrap().head).unwrap().position;
    assert!(in_force >= floor.position);

    writer.apply_transaction(&put(2, 2, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let flushed = writer.state().root_publishes.clone().unwrap().1.root_publish;
    assert_eq!(flushed.writer_history_floor, in_force);

    let in_force = RestorableFloor::from_head(&log.observe_head().await.unwrap().head).unwrap().position;
    writer.apply_transaction(&put(3, 3, "parked")).await.unwrap();
    writer.seat_lifecycle().park_cold().await.unwrap();
    let parked = writer.state().root_publishes.clone().unwrap().1.root_publish;
    assert!(parked.through > flushed.through);
    let after = RestorableFloor::from_head(&log.observe_head().await.unwrap().head).unwrap().position;
    assert!((in_force..=after).contains(&parked.writer_history_floor), "the parked root records the floor its cut was under");
    assert!(parked.writer_history_floor <= parked.through.0);
}

#[tokio::test]
async fn restorable_floor_survives_a_crash_before_gc_and_can_be_restored_after_gc() {
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_value::coord::TerminalCut;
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
    log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();
    drop(writer);
    let observed = log.head().await.unwrap();
    assert_eq!(RestorableFloor::from_head(&observed), Ok(floor));
    assert!(read_kept_cut(&cell, Lsn(old)).await.unwrap().is_some());

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    assert!(read_kept_cut(&cell, Lsn(old)).await.unwrap().is_none());
    assert!(read_kept_cut(&cell, Lsn(floor.position)).await.unwrap().is_some());

    let mut reader = cell.storage.reader_state(DATABASE).await.unwrap();
    let to = TerminalCut { position: floor.position, time_micros: floor.time_micros };
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [9; 32], predecessor_epoch: observed.version.0,
        successor_epoch: observed.version.0 + 1, pool: log.db.pool.name.to_string(), cell: log.db.cell.to_string(),
        cut_time_micros: None, proof: None, kept_database: None,
    };
    let (restored, receipt) = reader.forks().restore_cold_cut(&log, to, observed.version, scope, None, None).await.unwrap();
    assert_eq!(receipt.unwrap().restore.position, floor.position);
    assert_eq!(RestorableFloor::from_head(&restored), Ok(floor));
}

#[tokio::test]
async fn park_archives_only_the_tail_of_a_partly_archived_segment() {
    use crate::pipeline::cut_evidence::PACK_RECORDS;
    use rtdb_reclaim_ledger::{seal_archive::Archive, seal_archive::SegmentRange};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let segment = writer.db_log.seat().unwrap().segment();
    let first = segment.genesis.base.0;
    let last = first + PACK_RECORDS - 1;
    let prefix = SegmentRange { first: Lsn(first), last: Lsn(last), segment: segment.id.0 };
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", DATABASE, logkeeper_contract::Replication::Standard);

    let writer_epoch = writer.authority().unwrap();
    for _ in 0..=PACK_RECORDS {
        writer.writes().append_control(writer_epoch, rtdb_format::log_record::ContinuingRecord::Beacon).await.unwrap();
    }
    assert!(archive.contains(prefix).await.unwrap());
    assert!(archive.cut(Lsn(last + 1)).await.unwrap().is_none());

    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let end = parked.root.through.0;
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(archive.contains(SegmentRange { first: Lsn(last + 1), last: Lsn(end), segment: segment.id.0 }).await.unwrap());

    let page = archive.seals_after(Lsn(last - 1), Lsn(end), 2).await.unwrap();
    let before = page[0].witness().seal.unwrap();
    let after = page[1].witness().seal.unwrap();
    assert_eq!((before.last, after.last), (Lsn(last), Lsn(last + 1)));
    assert!(after.links_onto(&before));
}

#[tokio::test]
async fn a_park_after_a_roll_drops_the_rolled_segment_and_wakes_from_the_root() {
    park_after_a_roll(true).await;
}

#[tokio::test]
async fn a_park_right_after_a_roll_drops_the_rolled_segment_below_the_claims_boundary_root() {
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
    assert!(handle.segments().read(&predecessor, Lsn(at), 1).await.is_ok());

    assert_eq!(successor.write_view().adapter_cut_evidence(at).await.unwrap(), Some(original));
}

#[tokio::test]
async fn a_stale_active_stand_falls_back_to_the_archive_after_failover_drops_the_predecessor() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let receipt = first.apply_transaction(&put(1, 1, "on the predecessor")).await.unwrap();
    let position = receipt.basis.position();
    let original = first.write_view().adapter_cut_evidence(position).await.unwrap().unwrap();
    let at = original.position().unwrap();
    let predecessor = segment(&handle).await;
    let stale_observed = handle.observe_head().await.unwrap();
    let stand = first.db_log.seat().unwrap().stand();
    assert_eq!(stand.segment_holding(at), Some((&predecessor, None)));
    drop(stand);
    assert!(read_kept_cut(&cell, at).await.unwrap().is_none());

    let (mut successor, opened) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(opened.tail, vec![predecessor.clone()]);
    successor.flush_writer().flush().await.unwrap();
    assert!(!log.holds_key(predecessor.id));
    assert!(dropped(handle.segments().read(&predecessor, at, 1).await));
    assert!(read_kept_cut(&cell, at).await.unwrap().is_some());

    let stand = first.db_log.seat().unwrap().stand();
    assert_eq!(stand.segment_holding(at), Some((&predecessor, None)));
    drop(stand);
    let retained = first.write_view().adapter_cut_evidence(position).await.unwrap().unwrap();
    assert_same_batch_seal(&retained.witness, &original.witness);
    assert_eq!(retained.frame, original.frame);
    let acknowledged = first.write_view().adapter_acknowledged_cut_evidence(position).await.unwrap().unwrap();
    assert_same_batch_seal(&acknowledged.witness, &original.witness);
    assert_eq!(acknowledged.frame, original.frame);

    assert!(handle.observed_frame(&stale_observed, at).await.is_err());

    let middle = segment(&handle).await;
    let (_third, _) = fail_over(&cell, &log, [3; 32]).await;
    assert!(log.holds_key(middle.id));
    let after_two = first.write_view().adapter_cut_evidence(position).await.unwrap().unwrap();
    assert_eq!(after_two, retained);
    assert!(handle.observed_frame(&stale_observed, at).await.is_err());

    let failing = Arc::new(FaultLog::new(log.handle(KEY)));
    let (keys, verifier) = log.roles();
    let reader = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&failing), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    failing.inject(LogCall::Predecessor, WriteError::Definite(Refusal::NotFound));
    let below_the_loss = reader.retained_frame(&predecessor, at, None).await.unwrap_err();
    assert_eq!(below_the_loss.code, rtdb_log::errors::HISTORY_WINDOW, "the loss of a later segment is not the loss of a dropped one");
    failing.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
    assert!(matches!(reader.retained_frame(&predecessor, at, None).await.unwrap(), rtdb_log::HistoryRead::Released(_)));
    failing.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Unreachable));
    assert!(reader.retained_frame(&predecessor, at, None).await.is_err());

    let mut tampered = retained;
    tampered.frame.opening.record_leaf[0] ^= 1;
    assert!(tampered.verify().is_err());
    assert!(tampered.require_home_cut(
        rtdb_value::coord::Cut::new(DATABASE.into_bytes(), position),
        at,
        first.db_log.facts(),
    ).is_err());
}

#[tokio::test]
async fn an_active_segment_punctured_without_a_successor_still_fails_closed() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    let (keys, verifier) = log.roles();
    let handle = DatabaseLog::over(
        rtdb_effects::system::monotonic(),
        Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE,
    );
    let mut writer = wake(&cell, &handle, cold).await;
    let receipt = writer.apply_transaction(&put(1, 1, "active")).await.unwrap();
    let position = receipt.basis.position();
    let original = writer.write_view().adapter_cut_evidence(position).await.unwrap().unwrap();
    let at = original.position().unwrap();
    let active = segment(&handle).await;
    let stand = writer.db_log.seat().unwrap().stand();
    assert_eq!(stand.segment_holding(at), Some((&active, None)));
    drop(stand);

    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Punctured));
    assert!(writer.write_view().adapter_cut_evidence(position).await.is_err());

    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Punctured));
    assert!(writer.write_view().adapter_acknowledged_cut_evidence(position).await.is_err());
}

#[tokio::test]
async fn a_committed_adapter_cut_can_retry_while_its_seal_is_pending() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    let (keys, verifier) = log.roles();
    let handle = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &handle, cold).await;
    let committed = writer.apply_transaction(&put(1, 1, "committed")).await.unwrap().basis.position();

    faults.inject(LogCall::Read, WriteError::Definite(Refusal::NotFound));
    assert_eq!(writer.write_view().adapter_cut_evidence(committed).await.unwrap(), None);
    assert!(writer.write_view().adapter_cut_evidence(committed).await.unwrap().is_some());

    faults.inject(LogCall::Read, WriteError::Definite(Refusal::NotFound));
    assert!(writer.write_view().adapter_acknowledged_cut_evidence(committed).await.unwrap().is_some());
}

#[tokio::test]
async fn a_crash_before_the_parkers_drop_leaves_the_segment_for_wake() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let parked_on = segment(&handle).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(log.holds_key(parked_on.id));

    let mut woken = wake(&cell, &handle, sealed).await;
    assert!(!log.holds_key(parked_on.id));
    assert!(woken.db_log.seat().unwrap().stand().tail.is_empty());
    let resealed = woken.seat_lifecycle().park_cold().await.unwrap();
    woken.seat_lifecycle().seal_parked(resealed).await.unwrap();
}

/// The park stopped after its seal and before the register. The wake stopped after its own seal, before its writer opened.
#[tokio::test]
async fn a_wake_that_stops_after_its_seal_leaves_the_parked_root_to_the_next_writer() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let sealed = park_stopped_before_registration(&cell, &mut writer).await;
    let image = image_of(&cell, DATABASE, &sealed).await;
    drop(seal_hot(&handle, sealed.version).await);
    let (reopened, opened) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(opened.root.through, image.through);
    assert_eq!(super::visible_docs(&reopened).await, 1);
}

#[tokio::test]
async fn cold_woken_empty_segment_publishes_current_root_via_beacon() {
    // Regression test for seed 24 (Bug #2): waking from a parked head opens an empty segment whose
    // predecessor is `Predecessor::Checkpoint` rather than `Predecessor::Segment`. Calling
    // `publish_current_root` before any write lands must order a bare Beacon first so Logkeeper
    // certifies the new root on the active segment instead of failing with `rtdb/unknown-database`.
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before-cold-park")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let mut woken = wake(&cell, &handle, sealed).await;
    let epoch = woken.authority().unwrap();
    let base = woken.db_log.seat().unwrap().segment().genesis.base;
    assert!(woken.state().head < base, "woken segment must be empty before publish_current_root");

    let checkpoint = woken.flush_writer().prepare_cut(epoch, &flush::RootCut::Head).await.unwrap();
    assert_eq!(woken.state().head, base);
    checkpoint.prepare().await.unwrap();
    let published = woken.flush_writer().publish_current_root(epoch).await.unwrap();
    assert_eq!(published.0, base.0 + 1);
    let (_, newest) = woken.state().root_publishes.as_ref().expect("published root present");
    assert_eq!(newest.at, published);
    assert_eq!(newest.root_publish.through.0, base.0);
}

#[tokio::test]
async fn a_checkpoint_whose_root_object_is_gone_has_no_proof_and_is_handed_to_no_segment() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let store = cell.store.as_ref();
    let own = segment(&handle).await.id;
    let rooted = crate::recovery::newest_rooted(store, DATABASE, own).await.unwrap().expect("the published root is stored");
    let checkpoint = rooted.checkpoint().clone();
    let another = Checkpoint { opaque_root_digest: [9; 32], ..checkpoint.clone() };
    assert_eq!(proven(&cell, &checkpoint).await.rooted(another), None, "a proof is of one root");

    cell.lose(&crate::pipeline::test_support::root_object_key_at(store, DATABASE, checkpoint.through).await).await;
    let roots = cell.storage.parent_roots();
    assert_eq!(rtdb_log::ProvenRoot::of_checkpoint(roots.as_ref(), &checkpoint).await, Err(Refusal::NotFound));
    assert_eq!(crate::recovery::proven_unless_replaced(roots.as_ref(), &checkpoint).await, Ok(None));
    assert_eq!(crate::recovery::newest_rooted(store, DATABASE, own).await.unwrap(), None);
}

struct UnreachableRoots;

impl rtdb_log::proven_root::RootReadBack for UnreachableRoots {
    fn read_back<'a>(
        &'a self, _: &'a DbRef, _: &'a logkeeper_contract::SealedCut,
    ) -> BoxFuture<'a, ReadResult<Option<rtdb_log::proven_root::StoredRoot>>> {
        Box::pin(async { Err(Refusal::Unreachable) })
    }
}

#[tokio::test]
async fn a_root_that_could_not_be_read_is_not_taken_for_a_replaced_one() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, sealed) = parked_on_a_quorum(&cell, &log).await;
    let checkpoint = sealed.value.checkpoint().unwrap();
    assert_eq!(crate::recovery::proven_unless_replaced(&UnreachableRoots, checkpoint).await, Err(Refusal::Unreachable));
}

#[tokio::test]
async fn a_frame_whose_masking_bit_disagrees_with_its_record_is_refused() {
    use rtdb_history::frame_header::{ContinuingTime, HeaderInput};
    use rtdb_tx::log_entry::RecordLog;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let writer = wake(&cell, &handle, cold).await;
    let at = Lsn(writer.state().head.0 + 1);
    let mut entry = window_entry(&writer, 1_000_000);
    let frame = writer.db_log.encode(at, writer.state().stream, &mut entry).await.unwrap();
    let (_, coordinates, framed, _) = writer.db_log.decode_record_frame(&frame.accepted).unwrap();
    for masking in [framed.masking, !framed.masking] {
        let header = HeaderInput::Continuing { time: ContinuingTime::Untimed, decision: None };
        let reframed = writer.db_log.frame(at, coordinates, framed.epoch, &framed.record, false, masking, header).await.unwrap();
        let decoded = writer.db_log.decode_charged(at, &reframed.accepted);
        if masking == framed.masking {
            assert_eq!(decoded.unwrap().masking, masking);
        } else {
            assert!(matches!(decoded, Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED));
        }
    }
}

#[tokio::test]
async fn a_committed_parked_checkpoint_reads_only_under_its_exact_quorum_fence() {
    use rtdb_log::{SegmentKeyState, SegmentRetirementProbe};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;
    let checkpoint = sealed.value.checkpoint().unwrap();
    let root = proven(&cell, checkpoint).await;
    let Some(SegmentRetirementProbe::Undropped { segment, key: SegmentKeyState::Live }) =
        handle.probe_parked_retirement(checkpoint, Some(&root)).await.unwrap()
    else {
        panic!("parked segment with live key must report Undropped {{ key: Live }}");
    };
    let seal = handle.segments().plain_batch(&segment, checkpoint.through).await.unwrap().seal();
    let committed = Checkpoint::committed(&segment, checkpoint.through, checkpoint.chain, checkpoint.opaque_root_digest, seal);
    assert_eq!(
        handle.probe_parked_retirement(&committed, Some(&root)).await.unwrap(),
        Some(SegmentRetirementProbe::Undropped { segment: segment.clone(), key: SegmentKeyState::Live }),
    );
    let mut invalid = committed;
    let CheckpointEvidence::Committed { batch_seal, .. } = &mut invalid.evidence else { unreachable!() };
    batch_seal.signature.0[0] ^= 1;
    assert_eq!(handle.probe_parked_retirement(&invalid, Some(&root)).await.unwrap_err(), Refusal::InvalidBasis);
}

/// Delay delivery of the actual Live observation until the primary, or
/// both regions, have retired the same key used by MemoryLog::read_sealed.
struct RacingDelete {
    keys: Arc<logkeeper_testkit::MemorySegmentKeys>,
    log_ref: LogRef,
    id: SegmentId,
    follow: bool,
}

impl logkeeper_contract::SegmentKeys for RacingDelete {
    fn retirement_log<'a>(
        &'a self, _: &'a logkeeper_contract::ScopeId, _: Option<logkeeper_contract::LogId>,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<logkeeper_contract::LogId>, logkeeper_contract::SegmentKeyObservationError>> {
        panic!("unexpected retirement_log in isolated test port")
    }

    fn list_page<'a>(
        &'a self, _: logkeeper_contract::LogId, _: Option<logkeeper_contract::SegmentId>, _: usize, _: std::time::Duration,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_contract::ListedSegmentKeyPage, logkeeper_contract::SegmentKeyError>> {
        panic!("unexpected list_page in isolated test port")
    }

    fn inspect_live<'a>(
        &'a self, _: logkeeper_contract::LogId, _: logkeeper_contract::SegmentId,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<logkeeper_contract::ListedSegmentKey>, logkeeper_contract::SegmentKeyError>> {
        panic!("unexpected inspect_live in isolated test port")
    }

    fn retirement_candidates<'a>(
        &'a self, _: &'a logkeeper_contract::ScopeId, _: logkeeper_contract::LogId, _: Option<logkeeper_contract::SegmentId>, _: usize,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<(Vec<logkeeper_contract::SegmentId>, Option<logkeeper_contract::SegmentId>), logkeeper_contract::SegmentKeyObservationError>> {
        panic!("unexpected retirement_candidates in isolated test port")
    }

    fn follow_retirement<'a>(
        &'a self, _: &'a logkeeper_contract::ScopeId, _: logkeeper_contract::LogId, _: SegmentId,
    ) -> BoxFuture<'a, std::result::Result<bool, logkeeper_contract::SegmentKeyObservationError>> {
        panic!("probe attempted to follow a key")
    }

    fn observe_retirement<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId, log: logkeeper_contract::LogId, id: SegmentId,
    ) -> BoxFuture<'a, std::result::Result<logkeeper_contract::SegmentKeyRetirement, logkeeper_contract::SegmentKeyObservationError>> {
        use logkeeper_contract::{SegmentKeyRetirement, SegmentKeys};
        Box::pin(async move {
            assert_eq!((scope, log, id), (&self.log_ref.owner.scope, self.log_ref.log, self.id));
            let seen = self.keys.observe_retirement(scope, log, id).await?;
            if seen == SegmentKeyRetirement::Present {
                self.keys.mark_unsettled_retirement(&self.log_ref, id);
                if self.follow { self.keys.delete(&logkeeper_testkit::dead_key(&self.log_ref, id)).await.unwrap(); }
            }
            Ok(seen)
        })
    }

    fn create<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: SegmentId, _: HeadVersion, _: &'a logkeeper_contract::Key32)
        -> BoxFuture<'a, std::result::Result<(), logkeeper_contract::SegmentKeyError>> { panic!("probe created a key") }
    fn get<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: SegmentId)
        -> BoxFuture<'a, std::result::Result<logkeeper_contract::SegmentKey, logkeeper_contract::SegmentKeyError>> { panic!("probe renewed a lease") }
    fn delete<'a>(&'a self, _: &'a logkeeper_contract::DeadKey)
        -> BoxFuture<'a, std::result::Result<(), logkeeper_contract::SegmentKeyError>> { panic!("probe deleted a key") }
    fn list<'a>(&'a self, _: logkeeper_contract::LogId)
        -> BoxFuture<'a, std::result::Result<Vec<logkeeper_contract::ListedSegmentKey>, logkeeper_contract::SegmentKeyError>> { panic!("probe listed keys") }
}

#[tokio::test]
async fn sealed_read_racing_a_parked_delete_needs_the_secondary() {
    use rtdb_log::{SegmentKeyState, SegmentRetirementProbe};
    for (follow, injected) in [
        (false, None), (true, None), (true, Some(Refusal::Lapsed)), (true, Some(Refusal::Trimmed { base: Lsn(2) })),
    ] {
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let parked = parked_with_two_rows(&cell, &handle, cold).await;
        let cp = parked.value.checkpoint().unwrap();
        let root = proven(&cell, cp).await;
        let (keys, verifier) = log.roles();
        let id = cp.genesis().id();
        let raced = Arc::new(RacingDelete { keys: keys.clone(), log_ref: cp.log_ref.clone(), id, follow });
        let reads = Arc::new(FaultLog::new(log.handle(KEY)));
        if let Some(reason) = injected {
            reads.inject(LogCall::Read, WriteError::Definite(reason));
        }
        let probe = rtdb_log::PoolLog::over(
            rtdb_effects::system::monotonic(), reads.clone(), raced, verifier, rtdb_log::CellLimits::TEST_DEFAULT, scope(),
        ).database(DATABASE);
        let result = probe.probe_parked_retirement(cp, Some(&root)).await;
        assert_eq!(reads.pending(LogCall::Read), 0);
        if follow {
            assert!(matches!(result, Ok(Some(SegmentRetirementProbe::Tombstoned { opened: Some(s) })) if s.id == id));
        } else {
            assert_eq!(result, Err(Refusal::Unreachable));
            assert_eq!(handle.segment_key_state(&handle.db, id).await, SegmentKeyState::Unsettled);
            assert!(handle.confirm_tombstoned_segment_drop(id).await.unwrap().is_none());
            let inventory = logkeeper_contract::SegmentKeys::retirement_inventory(keys.as_ref(), &cp.log_ref.owner.scope)
                .unwrap().unwrap();
            assert!(inventory.unretired_page(cp.log_ref.log, None, 16).await.unwrap().segments.contains(&id));
            logkeeper_contract::SegmentKeys::delete(keys.as_ref(), &logkeeper_testkit::dead_key(&cp.log_ref, id)).await.unwrap();
            assert!(matches!(probe.probe_parked_retirement(cp, Some(&root)).await,
                Ok(Some(SegmentRetirementProbe::Tombstoned { opened: Some(s) })) if s.id == id));
        }
    }
}

#[tokio::test]
async fn a_parked_probe_propagates_failed_sealed_reads() {
    use rtdb_log::{SegmentKeyState, SegmentRetirementProbe};

    let cell = Cell::new();
    let log = Mem::new();
    let (mut handle, cold) = born(&cell, &log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;
    let checkpoint = sealed.value.checkpoint().unwrap();
    let root = proven(&cell, checkpoint).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    handle.set_fixture_segments(faults.clone());
    for refusal in [Refusal::Fenced, Refusal::Unreachable] {
        faults.inject(LogCall::Read, WriteError::Definite(refusal.clone()));
        assert_eq!(handle.probe_parked_retirement(checkpoint, Some(&root)).await.unwrap_err(), refusal);
    }
    for refusal in [Refusal::Punctured, Refusal::NotFound] {
        faults.inject(LogCall::Read, WriteError::Definite(refusal));
        assert_eq!(handle.probe_parked_retirement(checkpoint, Some(&root)).await, Err(Refusal::Unreachable));
        assert_eq!(faults.pending(LogCall::Read), 0);
    }
    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Busy));
    assert_eq!(handle.probe_parked_retirement(checkpoint, Some(&root)).await, Err(Refusal::Busy));
    // The parked root went once a newer root replaced it. The segment goes under that one, so a wake must not fail here.
    assert!(matches!(handle.probe_parked_retirement(checkpoint, None).await,
        Ok(Some(SegmentRetirementProbe::Undropped { key: SegmentKeyState::Live, .. }))));
    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Trimmed { base: checkpoint.genesis().base }));
    assert_eq!(handle.probe_parked_retirement(checkpoint, Some(&root)).await, Err(Refusal::Corrupted));
    for refusal in [Refusal::Lapsed, Refusal::Trimmed { base: Lsn(checkpoint.genesis().base.0 + 1) }] {
        faults.inject(LogCall::Read, WriteError::Definite(refusal));
        assert!(matches!(handle.probe_parked_retirement(checkpoint, Some(&root)).await,
            Ok(Some(SegmentRetirementProbe::Undropped { key: SegmentKeyState::Live, .. }))));
    }
    // Missing genesis while K_S is still live must NOT report Tombstoned; it stays Unresolved with Live key.
    faults.inject(LogCall::Genesis, WriteError::Definite(Refusal::NotFound));
    assert_eq!(
        handle.probe_parked_retirement(checkpoint, Some(&root)).await.unwrap(),
        Some(SegmentRetirementProbe::Unresolved {
            key: SegmentKeyState::Live,
            keeper: Some(Refusal::NotFound),
        }),
    );
    // Once K_S is positively tombstoned, the probe reports Tombstoned (with best-effort opened
    // genesis when keepers still hold it, and opened: None when keepers purged or lost genesis).
    logkeeper_contract::SegmentKeys::delete(
        log.roles().0.as_ref(), &logkeeper_testkit::dead_key(&checkpoint.genesis().log_ref, checkpoint.genesis().id()),
    ).await.unwrap();
    assert!(matches!(
        handle.probe_parked_retirement(checkpoint, Some(&root)).await.unwrap(),
        Some(SegmentRetirementProbe::Tombstoned { opened: Some(_) }),
    ));
    faults.inject(LogCall::Genesis, WriteError::Definite(Refusal::NotFound));
    assert_eq!(
        handle.probe_parked_retirement(checkpoint, Some(&root)).await.unwrap(),
        Some(SegmentRetirementProbe::Tombstoned { opened: None }),
    );
}

/// A woken writer deferred the drop of the parked segment, the register moved past the park's own seal, and the writer died.
/// Its successor opens and serves, and its own pass drops the segment under its newer root.
#[tokio::test]
async fn a_successor_opens_over_a_deferred_parked_segment_whose_seal_the_register_no_longer_selects() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;
    let parked_id = sealed.value.checkpoint().unwrap().genesis().id();
    let mut flaky = handle.clone();
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    faults.inject(LogCall::Genesis, WriteError::Definite(Refusal::NotFound));
    flaky.set_fixture_segments(faults);
    let mut woken = wake(&cell, &flaky, sealed.clone()).await;
    assert!(log.holds_key(parked_id));
    let docs = super::visible_docs(&woken).await;
    woken.apply_transaction(&put(5, 5, "by the woken writer")).await.unwrap();
    let epoch = woken.authority().unwrap();
    woken.seat.admission.suspension = crate::WriterAdmission::Suspended {
        scope: crate::ScopeRef { database_id: rtdb_store::register::Db(DATABASE), writer_epoch: epoch.epoch.0 },
        fence: Some(rtdb_value::coord::SuspensionFence { at: rtdb_value::coord::Lsn(0), version: rtdb_value::coord::Version(0), time_micros: None }),
        retired_through: 0,
    };
    woken.flush_writer().flush().await.unwrap().expect("a newer root while drops are held");
    assert!(log.holds_key(parked_id));
    let newest = woken.state().newest_root().unwrap().root_publish.clone();
    CollectionRecords::new(cell.store.as_ref())
        .write_root_register(DATABASE, epoch.epoch.0, [(newest.through.0, newest.root)], None).await.unwrap();
    assert!(!register_selects(&cell, &sealed).await);
    drop(woken);

    let (mut successor, _) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(super::visible_docs(&successor).await, docs + 1);
    successor.apply_transaction(&put(6, 6, "by the successor")).await.unwrap();
    successor.flush_writer().flush().await.unwrap();
    assert!(!log.holds_key(parked_id), "the segment goes under the successor's root");
    assert_eq!(super::visible_docs(&successor).await, docs + 2);
}

/// After a crash behind the drop of a segment between them, the head cannot name the newest root's checkpoint again. The
/// writer then cuts one new root, so its log does not stay for good.
#[tokio::test]
async fn a_root_the_head_cannot_name_makes_one_new_root_due() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "under the first root")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("a first root");
    let epoch = writer.authority().unwrap();
    let first = writer.state().newest_root().unwrap().at;
    assert_eq!(writer.flush_writer().publish_catalog(epoch).await.unwrap(), None, "an idle database owes no root");

    writer.unnamed_root = Some(first);
    let second = writer.flush_writer().publish_catalog(epoch).await.unwrap().expect("a new root");
    assert!(second > first);
    assert_eq!(writer.state().newest_root().unwrap().at, second);
    assert_eq!(writer.flush_writer().publish_catalog(epoch).await.unwrap(), None, "one new root suffices");
}

#[tokio::test]
async fn an_undescribed_parked_segment_with_live_key_records_outstanding_work_without_blocking_wake() {
    use rtdb_reclaim_ledger::collection::{CollectionRecords, SegmentRetirementState};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;
    let parked_id = sealed.value.checkpoint().unwrap().genesis().id();
    let mut flaky = handle.clone();
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    faults.inject(LogCall::Genesis, WriteError::Definite(Refusal::NotFound));
    flaky.set_fixture_segments(faults.clone());

    let mut woken = wake(&cell, &flaky, sealed).await;
    assert!(log.holds_key(parked_id));
    let records = CollectionRecords::new(cell.store.as_ref());
    let pending = records.outstanding_segment_drops(DATABASE).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, Uuid::from_u128(parked_id.0));
    assert_eq!(pending[0].1.state, SegmentRetirementState::Pending);
    assert!(!records.segment_retirements(DATABASE).await.unwrap()[0].1.state.prepared());

    // A description alone cannot start preparation. The same contradictory
    // puncture as on wake must retry without registering a drop sender.
    let epoch = woken.authority().unwrap();
    for (reason, expected) in [(Refusal::Busy, Refusal::Busy), (Refusal::Punctured, Refusal::Unreachable)] {
        faults.inject(LogCall::Read, WriteError::Definite(reason));
        let error = woken.flush_writer().drop_covered_segments(epoch).await.unwrap_err();
        assert_eq!(error.code, rtdb_log::log_error(expected).code);
        assert_eq!(faults.pending(LogCall::Read), 0);
        assert!(log.holds_key(parked_id));
        assert!(!records.segment_retirements(DATABASE).await.unwrap()[0].1.state.prepared());
    }

    // While keepers still cannot describe the parked segment and its key is live, parking refuses PARK_TAIL_RETAINED.
    faults.inject(LogCall::Genesis, WriteError::Definite(Refusal::NotFound));
    let error = woken.seat_lifecycle().park_cold().await.unwrap_err();
    assert_eq!(error.code, crate::errors::PARK_TAIL_RETAINED);
    assert!(log.holds_key(parked_id));

    // Once keepers recover, the writer's drop pass reopens the parked segment, runs prepare + drop, and settles it.
    let parked = woken.seat_lifecycle().park_cold().await.unwrap();
    woken.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(!log.holds_key(parked_id));
    assert!(records.outstanding_segment_drops(DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_segment_a_failed_parked_drop_left_drops_before_the_woken_writer_admits_a_write() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let parked_on = segment(&handle).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let mut failing = handle.clone();
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    faults.inject(LogCall::DropSegment, WriteError::unknown(UnknownCause::Keepers));
    failing.set_fixture_maintenance(faults);
    let error = writer.write_view().drop_parked_history(&failing, &parked_on, sealed.value.checkpoint().unwrap()).await.unwrap_err();
    assert_eq!(error.code, rtdb_log::errors::LOG_UNAVAILABLE);
    assert!(log.holds_key(parked_on.id), "the parked segment stays undropped");

    let mut woken = wake(&cell, &handle, sealed).await;
    assert!(!log.holds_key(parked_on.id), "the reopening writer dropped it before admitting any write");
    assert!(woken.db_log.seat().unwrap().stand().tail.is_empty());
    assert_eq!(woken.state().head, woken.db_log.seat().unwrap().segment().genesis.predecessor_end(), "nothing was appended first");
    woken.apply_transaction(&put(2, 2, "after the wake")).await.unwrap();
    assert_eq!(super::visible_docs(&woken).await, 2);
}

/// A drop is decided on one entry and can land after a later writer moved the register on. The entry is gone, and a
/// covered root still reaches every record the drop took.
#[tokio::test]
async fn a_trim_basis_outlives_the_entry_it_was_decided_on() {
    use rtdb_reclaim_ledger::collection::{CollectionRecords, TrimEvidence};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let epoch = writer.authority().unwrap().epoch.0;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let coverage = sealed.value.checkpoint().unwrap().clone();
    let (through, above) = (coverage.through, Lsn(coverage.through.0 + 1));

    let basis = writer.write_view().trim_basis(&handle, TrimEvidence::Parked(coverage.clone()), &[]).await.unwrap();
    assert!(basis.covers(&coverage.log_ref, through) && !basis.covers(&coverage.log_ref, above));
    assert_eq!((basis.limit(above), basis.limit(Lsn(0))), (through, Lsn(0)));

    let records = CollectionRecords::new(cell.store.as_ref());
    records.write_root_register(DATABASE, epoch + 1, [(above.0, [4; 32])], None).await.unwrap();
    let refused = writer.write_view().trim_basis(&handle, TrimEvidence::Parked(coverage.clone()), &[]).await.err()
        .expect("the register replaced the parked entry");
    assert_eq!(refused.code, crate::errors::PARK_TAIL_RETAINED);
    assert!(basis.covers(&coverage.log_ref, through));
    let register = records.read_root_register(DATABASE).await.unwrap().unwrap();
    assert!(register.root_published().any(|(at, _)| at >= through.0), "a covered root answers for what the drop takes");
}

/// Stores the object of `writer`'s parked root and seals the head on it, then stops before the register write that ends a park.
async fn park_stopped_before_registration(cell: &Cell, writer: &mut WriterCore) -> Versioned<Head> {
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let seat = writer.db_log.seat().cloned().unwrap();
    let version = seat.log.head().await.unwrap().version;
    let own = writer.authority().unwrap();
    let (next, _) = parked.root.store(cell.store.as_ref(), &seat.log, own, parked.image, parked.end).await.unwrap();
    seat.log.seal_parked(version, next, parked.recorded).await.unwrap()
}

async fn register_selects(cell: &Cell, sealed: &Versioned<Head>) -> bool {
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .read_root_register(DATABASE).await.unwrap()
        .is_some_and(|register| register.selects_seal(sealed.value.checkpoint().unwrap()))
}

#[tokio::test]
async fn a_parked_segment_outlives_a_seal_the_register_does_not_select() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let parked_on = segment(&handle).await;
    let sealed = park_stopped_before_registration(&cell, &mut writer).await;
    let coverage = sealed.value.checkpoint().unwrap();
    assert!(!register_selects(&cell, &sealed).await);

    let refused = writer.write_view().drop_parked_history(&handle, &parked_on, coverage).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::PARK_TAIL_RETAINED);
    let refused = writer.write_view().trim_basis(&handle, rtdb_reclaim_ledger::collection::TrimEvidence::Parked(coverage.clone()), &[]).await.err().expect("an unregistered checkpoint lets no record go");
    assert_eq!(refused.code, crate::errors::PARK_TAIL_RETAINED);
    assert!(log.holds_key(parked_on.id));
    assert!(rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .segment_retirements(DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_wake_registers_the_parked_seal_before_it_drops_the_parked_segment() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let parked_on = segment(&handle).await;
    let sealed = park_stopped_before_registration(&cell, &mut writer).await;
    assert!(!register_selects(&cell, &sealed).await);

    let (won, capability) = seal_hot(&handle, sealed.version).await;
    let mut won = woken(&cell, &handle, capability, won.version, &sealed).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    faults.inject(LogCall::DropSegment, WriteError::unknown(UnknownCause::Keepers));
    won.log.set_fixture_maintenance(faults);
    let mut reopened = writer_database(&cell).await;
    assert_eq!(reopened.seat_lifecycle().open_writer(won).await.unwrap_err().code, rtdb_log::errors::LOG_UNAVAILABLE);
    assert!(log.holds_key(parked_on.id));
    assert!(register_selects(&cell, &sealed).await, "the replacement is registered while the segment it replaces still opens");
}

#[tokio::test]
async fn a_wake_drops_a_parked_segment_covered_by_its_seal_alone() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let parked_on = segment(&handle).await;
    let sealed = park_stopped_before_registration(&cell, &mut writer).await;

    let woken = wake(&cell, &handle, sealed.clone()).await;
    assert_eq!(woken.state().head, sealed.value.checkpoint().unwrap().through, "no cover row follows the seal");
    assert!(register_selects(&cell, &sealed).await);
    assert!(!log.holds_key(parked_on.id));
    assert_eq!(super::visible_docs(&woken).await, 1);
}

#[tokio::test]
async fn a_repeated_parked_drop_answers_from_its_settled_row_after_the_register_moves_on() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let parked_on = segment(&handle).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let coverage = sealed.value.checkpoint().unwrap();
    let woken = wake(&cell, &handle, sealed.clone()).await;
    assert!(!log.holds_key(parked_on.id));

    let epoch = woken.authority().unwrap().epoch.0;
    CollectionRecords::new(cell.store.as_ref())
        .write_root_register(DATABASE, epoch, [(coverage.through.0 + 1, [7; 32])], None).await.unwrap();
    assert!(!register_selects(&cell, &sealed).await);
    writer.write_view().drop_parked_history(&handle, &parked_on, coverage).await.unwrap();
}

/// The register edit of a park comes after its seal. A register that covers a cut past the head must refuse the park
/// before the fence, or the head would be Cold with every later wake refused.
#[tokio::test]
async fn a_park_below_the_newest_covered_root_is_refused_with_the_head_hot_and_the_writer_serving() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let epoch = writer.authority().unwrap();
    writer.flush_writer().flush_as(epoch, flush::Trigger::Park).await.unwrap();
    let hot = handle.head().await.unwrap();
    CollectionRecords::new(cell.store.as_ref())
        .write_root_register(DATABASE, epoch.epoch.0, [(writer.state().head.0 + 100, [7; 32])], None).await.unwrap();

    let refused = writer.seat_lifecycle().park_cold().await.unwrap_err();
    assert_eq!(refused.code, rtdb_reclaim_ledger::errors::ROOT_REGRESSED);
    let head = handle.head().await.unwrap();
    assert!(matches!(head.value, Head::Open { .. }));
    assert_eq!(head.value.segment().map(|segment| segment.id), hot.value.segment().map(|segment| segment.id));
    writer.apply_transaction(&put(2, 2, "after the refusal")).await.unwrap();
}

#[tokio::test]
async fn a_reopening_writer_whose_drop_of_the_parked_segment_fails_admits_nothing() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the park")).await.unwrap();
    let parked_on = segment(&handle).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let (won, capability) = seal_hot(&handle, sealed.version).await;
    let mut won = woken(&cell, &handle, capability, won.version, &sealed).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    faults.inject(LogCall::DropSegment, WriteError::unknown(UnknownCause::Keepers));
    won.log.set_fixture_maintenance(faults);
    let mut reopened = writer_database(&cell).await;
    assert_eq!(reopened.seat_lifecycle().open_writer(won).await.unwrap_err().code, rtdb_log::errors::LOG_UNAVAILABLE);
    assert!(log.holds_key(parked_on.id));
    assert!(reopened.authority().is_err(), "the writer admits nothing");
}

#[tokio::test]
async fn an_idle_repark_keeps_the_opened_root_object_and_its_original_cut() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let applied = writer.apply_transaction(&put(1, 1, "preserved")).await.unwrap();

    let first = writer.seat_lifecycle().park_cold().await.unwrap();
    let through = first.root.through;
    let cold = writer.seat_lifecycle().seal_parked(first).await.unwrap();
    let original = crate::pipeline::test_support::root_object_key_at(cell.store.as_ref(), DATABASE, through).await;
    let original_bytes = cell.raw(&original).await.unwrap();

    let mut writer = wake(&cell, &handle, cold).await;
    assert_eq!(writer.head().cut().basis, applied.basis, "the first wake preserves the data cut");
    let next = writer.seat_lifecycle().park_cold().await.unwrap();
    assert!(next.root.through > through);
    let cold = writer.seat_lifecycle().seal_parked(next).await.unwrap();
    assert_eq!(cell.raw(&original).await.unwrap(), original_bytes, "the opened root's object and checkpoint stay immutable");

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

    assert_eq!(writer.seat_lifecycle().park_cold().await.unwrap_err().code.name, "rtdb/park-tail-moving",
        "the fence recovered an end past the root the park cut, which the fenced writer cannot fold");
    assert!(matches!(handle.head().await.unwrap().value, Head::Open { .. }), "nothing was sealed");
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

    assert_eq!(writer.writes().tx_status(&rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.unwrap_err().code.name, "rtdb/log-unavailable");
    assert!(matches!(handle.head().await.unwrap().value, Head::Open { .. }));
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

    assert_eq!(writer.seat_lifecycle().seal_parked(parked).await.unwrap_err().code.name, "rtdb/park-tail-moving");
    assert!(matches!(handle.head().await.unwrap().value, Head::Open { .. }), "nothing was sealed");
}

#[tokio::test]
async fn a_park_whose_fence_certificate_is_short_of_a_quorum_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    log.short_fence(segment(&handle).await.id, 1);
    assert_eq!(writer.seat_lifecycle().park_cold().await.unwrap_err().code.name, "rtdb/fence-certificate");
    assert!(matches!(handle.head().await.unwrap().value, Head::Open { .. }), "nothing was sealed");
}

#[tokio::test]
async fn a_park_sealed_on_a_chain_other_than_the_recovered_one_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let end = rtdb_log::ComparedEnd::assumed(parked.end.through(), [9; 32]);
    assert_eq!(writer.seat_lifecycle().seal_parked(ColdParked { end, ..parked }).await.unwrap_err().code.name, "rtdb/chain-mismatch");
    assert!(matches!(handle.head().await.unwrap().value, Head::Open { .. }), "nothing was sealed");
}

#[tokio::test]
async fn stamped_head_restore_appends_one_beacon_and_replays_its_receipt() {
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_value::coord::{TerminalCut, Version};

    let cell = Cell::new();
    let handle = cell.logs.scoped_log(1, DATABASE);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = handle.create(empty.root).await.unwrap();
    let mut writer = wake(&cell, &handle, cold).await;
    let written = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let epoch = handle.observe_head().await.unwrap().writer_epoch.0;
    let at = Lsn(base.value.recorded().0 + 1);
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [8; 32], kept_database: None,
        predecessor_epoch: epoch, successor_epoch: base.version.0 + 1,
        pool: handle.db.pool.name.as_str().into(), cell: handle.db.cell.as_str().into(),
        cut_time_micros: None, proof: None,
    };
    let mut reader = cell.storage.recorded_reader_state_at_head(handle.clone(), base.clone()).await.unwrap();
    let applied = reader.state().stream.version(reader.state().head).unwrap();
    assert!(applied > written.basis.version());
    let to = TerminalCut { position: applied.0, time_micros: Some(written.system_time.0) };
    assert_eq!(
        reader.forks().restore_cold_cut(&handle, to, base.version, scope.clone(), None, None).await.unwrap(),
        (base.clone(), None),
    );
    // Lose the writer after its private wake, before the first append.
    // The unchanged retry must release the empty segment and report the
    // parked head, even though its working head has already changed.
    {
        let registers = handle.scoped_heads().unwrap();
        let (_, _, claim) = registers.begin_restore(&handle.db, base.version, scope.retry_digest, epoch).await.unwrap();
        let private = handle.for_restore(&claim).unwrap();
        let Sealed::Hot { writer, .. } = private.seal(base.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
            else { panic!("expected a private writer"); };
        drop(writer);
    }
    assert_eq!(
        reader.forks().restore_cold_cut(&handle, to, base.version, scope.clone(), None, None).await.unwrap(),
        (base.clone(), None),
    );
    assert_eq!(handle.head().await.unwrap(), base);
    // A fold that refuses the record before it is sent ends the attempt, so the stamped restore below starts afresh.
    {
        use crate::pipeline::restore::{RestoreAttempt, RestoreStep, Unsent};

        let registers = handle.scoped_heads().unwrap();
        let (_, working, claim) = registers.begin_restore(&handle.db, base.version, scope.retry_digest, epoch).await.unwrap();
        let private = handle.for_restore(&claim).unwrap();
        let mut attempt = RestoreAttempt::new(&private, Some(&claim), working);
        attempt.reserve(at).await.unwrap();
        let skipping = rtdb_log::segment_log::Entry {
            epoch: rtdb_value::coord::WriterEpoch(scope.successor_epoch), record: rtdb_format::log_record::ContinuingRecord::Beacon,
            sections: rtdb_history::Entry::default(), witnessed: Vec::new(), fork: None, coordinates: Default::default(),
        };
        let folded = reader.forks().fold_restore_record(Lsn(at.0 + 1), (skipping, 0), ([0; 32], [0; 32])).await;
        let refused = folded.unwrap_err();
        let ended: Unsent<()> = Unsent::of(Err(refused.clone()));
        assert_eq!(attempt.finish(ended).await.err().map(|error| error.code), Some(refused.code));
        assert!(registers.restore_state(&handle.db, scope.retry_digest, epoch).await.unwrap().is_none(), "no restore stays pending");
        assert_eq!(handle.head().await.unwrap(), base);

        // A restore with nothing to do is declined too, from a claim that reserved nothing.
        let (_, working, claim) = registers.begin_restore(&handle.db, base.version, scope.retry_digest, epoch).await.unwrap();
        let private = handle.for_restore(&claim).unwrap();
        let attempt = RestoreAttempt::new(&private, Some(&claim), working);
        assert!(attempt.finish(Unsent::<()>::of(Ok(RestoreStep::Unchanged))).await.unwrap().is_none());
        assert_eq!(handle.head().await.unwrap(), base);
    }
    // A suspension of a parked head writes its annex alone, so it can land between the judgment of the order and its claim.
    let judged = |found| Some(crate::JudgedStanding { found, next: None });
    let another = judged(bytes::Bytes::from_static(b"the standing before another act"));
    let moved = reader.forks().restore_cold_cut(&handle, to, base.version, scope.clone(), None, another).await.unwrap_err();
    assert_eq!(moved.code, crate::errors::RESTORE_HEAD_MOVED);
    let pending = handle.scoped_heads().unwrap().restore_state(&handle.db, scope.retry_digest, epoch).await.unwrap();
    assert!(pending.is_none(), "the refused order leaves the head visible");
    assert_eq!(handle.head().await.unwrap(), base);
    let cover = 11;
    let found = judged(handle.control_annex(&base).await.unwrap());
    let (head, rewind) = reader.forks().restore_cold_cut(&handle, to, base.version, scope.clone(), Some(cover), found).await.unwrap();
    assert!(rewind.is_none());
    assert_eq!(head.value.recorded(), at);
    assert_eq!(handle.observe_head().await.unwrap().writer_epoch.0, epoch);
    let restored = reader.head();
    let index = restored.meta.index();
    assert_eq!(index.edep_at(Version(at.0 - 1)), None);
    assert_eq!(index.edep_at(Version(at.0)), Some(cover));

    let mut restarted = cell.storage.reader_state(DATABASE).await.unwrap();
    assert_eq!(
        restarted.forks().restore_cold_cut(&handle, to, base.version, scope, Some(cover), None).await.unwrap(),
        (head, None),
    );
    assert_eq!(handle.head().await.unwrap().value.recorded(), at);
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
    assert_eq!(restorer.forks().restore_cold(&handle, first.system_time, stale).await.unwrap_err().code.name, "rtdb/restore-head-moved");
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: predecessor.version.0, successor_epoch: predecessor.version.0 + 1,
        pool: handle.db.pool.name.as_str().into(), cell: handle.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = rtdb_value::coord::TerminalCut { position: cap, time_micros: Some(first.system_time.0) };
    let (sealed, recorded) = restorer.forks().restore_cold_cut(&handle, to, predecessor.version, scope.clone(), None, None).await.unwrap();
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
    let page = handle.segments().read(&segment, at, 1).await.unwrap();
    let [(position, frame)] = page.records.as_slice() else { panic!("one restore frame") };
    assert_eq!(*position, at);
    assert!(frame.masking);
    assert_eq!(recorded.marker.frame_digest, rtdb_log::segment_log::commitment::frame_digest(&frame.bytes).unwrap());
    let opened = restorer.db_log.open_frame(&page, at, &segment).await.unwrap().expect("unpunctured restore frame");
    let restore_opening = restorer.db_log.open_restore_opening(&page, at, &segment).await.unwrap().expect("authenticated restore opening");
    let sealed_restore = rtdb_log::sealed_frame::SealedRestore::decode(&recorded.sealed_restore, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    assert_eq!(sealed_restore.opening, restore_opening);
    let entry = restorer.db_log.decode(at, &opened).unwrap();
    let rtdb_history::lineage::Restored { scope_change: Some(bound), position, .. } = entry.sections
        .section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME)
        .expect("a scoped restore section")
        .decode()
        .unwrap()
    else {
        panic!("a scoped restore record")
    };
    assert_eq!(position.0, cap);
    assert_eq!(entry.epoch.0, scope.successor_epoch);
    assert_eq!(bound, recorded.restore.scope_change.clone().unwrap());
    let Some(rtdb_history::lineage::restore::RestoreCutProof::Exact(exact)) = bound.proof else { panic!("the original cut has an Exact seal") };
    assert_eq!(exact.seal.frame_digest, original.digest());
    assert_eq!(rtdb_log::sealed_frame::FrameProof::decode(&exact.frame, rtdb_log::physical::Replication::Standard).unwrap(), original.frame);
    let exact_witness = WriterSeal::decode(&exact.seal.sealed).expect("archived Exact seal");
    assert_same_batch_seal(&exact_witness, &original.witness);

    let mut retry = cell.storage.reader_state(DATABASE).await.unwrap();
    assert_eq!(retry.fork_history().recorded_restore([7; 32]).await.unwrap(), Some(recorded.clone()));
    let replayed = retry.forks().restore_cold_cut(&handle, to, predecessor.version, scope, None, None).await.unwrap();
    assert_eq!(replayed, (sealed.clone(), Some(recorded)));

    let woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.fork_history().last_restored().unwrap().map(|restored| restored.cap), Some(first.system_time));
    assert_eq!(super::visible_docs(&woken).await, 1);
}

/// A restore's record takes no path of the writer's own groups, so the image must stand on that record's packet before a root
/// is cut there. Both restores cut one at once, and a writer woken on the restored head cuts again with nothing appended.
#[tokio::test]
async fn a_root_cut_right_after_a_restore_names_the_restores_own_packet() {
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_log::segment_log::ImageEnd;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(2, 2, "undone")).await.unwrap();
    writer.forks().restore_to(first.system_time).await.unwrap();
    let at = Lsn(writer.head().meta.restores().last().unwrap().at);
    let checkpoint = rtdb_fold_persisted::durable_roots::newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    assert!(checkpoint.through >= at, "the restore's own root covers its record");
    let held = handle.segments().seal_holding(&segment(&handle).await, checkpoint.through).await.unwrap();
    assert_eq!((held.last, held.chain), (checkpoint.through, checkpoint.chain));

    let kept = writer.apply_transaction(&put(3, 3, "kept by the parked restore")).await.unwrap();
    writer.apply_transaction(&put(4, 4, "undone by the parked restore")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let mut restorer = cell.storage.reader_state(DATABASE).await.unwrap();
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: base.version.0, successor_epoch: base.version.0 + 1,
        pool: handle.db.pool.name.as_str().into(), cell: handle.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = rtdb_value::coord::TerminalCut { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    let (restored, recorded) = restorer.forks().restore_cold_cut(&handle, to, base.version, scope, None, None).await.unwrap();
    let at = restored.value.recorded();
    assert_eq!(recorded.unwrap().restore.at, at.0);
    let checkpoint = restored.value.checkpoint().expect("a restored head keeps its certified root").clone();
    let ImageEnd::Packet(end) = restorer.state().consumed() else { panic!("the image stands on the restore's packet") };
    assert_eq!(end.last(), at);
    assert!(end.admits(&checkpoint));
    let mut other = checkpoint.clone();
    other.chain[0] ^= 1;
    assert!(!end.admits(&other), "a root over another chain is not this image");

    let mut woken = wake(&cell, &handle, restored).await;
    assert_eq!(super::visible_docs(&woken).await, 2);
    let again = woken.seat_lifecycle().park_cold().await.unwrap();
    assert!(again.root.through >= at);
    let again = woken.seat_lifecycle().seal_parked(again).await.unwrap();
    assert_eq!(super::visible_docs(&wake(&cell, &handle, again).await).await, 2, "neither undone row returns");
}

/// A restore registers its root after its seal, as a park does. A register that covers a cut past that root must refuse
/// the restore before its record, or every retry would meet the refusal with the head already sealed.
#[tokio::test]
async fn a_restore_below_the_newest_covered_root_is_refused_with_the_parked_head_in_place() {
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "undone")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let parked_segment = base.value.checkpoint().unwrap().genesis().id();
    let past = (base.value.recorded().0 + 100, [7; 32]);
    let own = image_of(&cell, DATABASE, &base).await.parked_publication(DATABASE).unwrap();
    CollectionRecords::new(cell.store.as_ref()).write_root_register(DATABASE, base.version.0, [past], [own]).await.unwrap();

    let mut restorer = cell.storage.reader_state(DATABASE).await.unwrap();
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: base.version.0, successor_epoch: base.version.0 + 1,
        pool: handle.db.pool.name.as_str().into(), cell: handle.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = rtdb_value::coord::TerminalCut { position: first.basis.position(), time_micros: Some(first.system_time.0) };
    let refused = restorer.forks().restore_cold_cut(&handle, to, base.version, scope, None, None).await.unwrap_err();
    assert_eq!(refused.code, rtdb_reclaim_ledger::errors::ROOT_REGRESSED);
    assert_eq!(handle.head().await.unwrap(), base);
    assert!(log.holds_key(parked_segment), "the refusal comes before the parked segment is dropped");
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
    assert_eq!(reader.fork_history().restore_cap_time(rtdb_value::coord::Version(through)).await.unwrap(), None);
    assert_eq!(reader.fork_history().restore_cap_time(rtdb_value::coord::Version(0)).await.unwrap(), None);

    let parked = handle.head().await.unwrap();
    let mut writer = wake(&cell, &handle, parked).await;
    writer.apply_transaction(&put(1, 1, "timed")).await.unwrap();
    let written = writer.head().cut();
    assert_eq!(writer.fork_history().restore_cap_time(written.basis.version()).await.unwrap(), Some(written.system_time));
}

/// Where `db` lives in a memory log's cell and pool.
fn parent_ref(db: Uuid) -> DbRef {
    scope().db(db)
}

/// Forks `child` from `parent`'s parked head `sealed`, as the cell does: its root object, on the parent root's
/// `RootBasis::Fork`, then its head.
async fn fork_parked(cell: &Cell, handle: &DatabaseLog, parent: Uuid, child: Uuid) -> (ColdImage, Versioned<Head>) {
    let forked = cell.storage.reader_state(parent).await.unwrap()
        .forks().fork_cold(child, ForkFrom::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), child, &forked, None).await.unwrap();
    let born = handle.sibling(child).create(forked.root.clone()).await.unwrap();
    (forked, born)
}

/// The parent checkpoint that the root of a fork child is born on.
fn fork_parent(birth: &ColdImage) -> &Checkpoint {
    birth.basis.parent().expect("a fork child is born on a `RootBasis::Fork`")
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
    assert_eq!(forked.through, Lsn(0), "the child's log begins at position 0");
    assert!(rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().contains_key(&rtdb_lineage::lineage::edge_key(CHILD)),
        "the edge is in the parent's manifest");
    assert_eq!(forked.birth_window().unwrap(), Some(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW));

    let parked_cold = image_of(&cell, DATABASE, &sealed).await;
    let parent = fork_parent(&forked);
    assert!(log_address::names(&parent.log_ref, &parent_ref(DATABASE)));
    assert_eq!((parent.opaque_root_digest, parent.through, parent.chain), (root_digest(&parked_cold.root), parked.root.through, parked.end.chain()),
        "the basis names the checkpoint of the parent's parked root");
    assert_eq!(born.value.cut(), Some(&forked.cut()), "the child's head names its own birth root");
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
    assert_eq!(woken.state().forked.map(|(_, pin)| pin.root_lsn.0), Some(parked.root.through.0),
        "the child's first record pins the parent's root");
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
    let (forked, born) = fork_parked(&cell, &parent, DATABASE, CHILD).await;
    let child = parent.sibling(CHILD);
    let position = fork_parent(&forked).through.0;
    assert_eq!(born.value.recorded(), Lsn(0));
    let scope = rtdb_history::lineage::restore::RestoreScopeChange {
        database: CHILD.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: born.version.0, successor_epoch: born.version.0 + 1,
        pool: child.db.pool.name.as_str().into(), cell: child.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let mut restorer = cell.storage.reader_state(CHILD).await.unwrap();
    let below = rtdb_value::coord::TerminalCut { position: position - 1, time_micros: None };
    let refused = restorer.forks().restore_cold_cut(&child, below, born.version, scope.clone(), None, None).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::CUT_RETIRED);
    let floor = rtdb_value::coord::TerminalCut { position, time_micros: None };
    assert_eq!(restorer.forks().restore_cold_cut(&child, floor, born.version, scope, None, None).await.unwrap(), (born.clone(), None));
    assert_eq!(child.head().await.unwrap(), born);
}

#[tokio::test]
async fn collector_resume_cannot_delete_a_key_while_writer_drop_is_refused_as_needed() {
    use rtdb_log::{recovery_history::{RecoveryHistory, SegmentShipper}, segment_log::DropDisposition};
    use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::SegmentRetirementState};

    let cell = Cell::new();
    let world = Mem::new();
    let (log, cold) = born(&cell, &world).await;
    let mut writer = wake(&cell, &log, cold).await;
    writer.apply_transaction(&put(1, 1, "needed history")).await.unwrap();
    let segment = writer.db_log.seat().unwrap().segment();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let coverage = cold.value.checkpoint().unwrap();

    let bucket = Arc::new(keyhome::MemoryKeyBucket::new("recovery"));
    let root = format!("log/{:032x}/segments/{:032x}", log.db.db.as_u128(), segment.id.0);
    let slots = [format!("{root}/manifest"), format!("{root}/chunks/{:016x}", segment.genesis.base.0)];
    let ciphertext = bytes::Bytes::from_static(b"shipped segment");
    for slot in &slots {
        bucket.put_if(slot, ciphertext.clone(), Condition::Absent).await.unwrap();
    }
    let port = logkeeper_testkit::MemoryKeepers::new(6, 3, Q.as_millis() as u64)
        .port(KEY, NodeId(1), log_address::cluster(&log.db.cell), log_address::group_id(&log.db.pool));
    let shipper = SegmentShipper::new(port, RecoveryHistory::new(bucket.clone()));
    let log = log.pool().with_recovery_history(shipper).database(DATABASE);
    let mut writing = log.clone();
    let gate = Arc::new(NeededDrop {
        maintenance: Arc::new(world.handle(KEY)),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    writing.set_fixture_maintenance(gate.clone());

    let records = CollectionRecords::new(cell.store.as_ref());
    let basis = writer.write_view().trim_basis(&log, rtdb_reclaim_ledger::collection::TrimEvidence::Parked(coverage.clone()), &[]).await.unwrap();
    let send = records.drop_journalled_segment(
        &writing, &segment, coverage.through, &basis, &[], || archived(&cell, &log, &segment, coverage.through),
    );
    let collect = async {
        gate.entered.notified().await;
        let pending = records.segment_retirements(DATABASE).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, Uuid::from_u128(segment.id.0));
        assert!(matches!(pending[0].1.state, SegmentRetirementState::First(_)));
        let collected = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
        let after = records.segment_retirements(DATABASE).await.unwrap();
        assert_eq!(after, pending);
        assert!(collected.pending > 0);
        for slot in &slots {
            assert_eq!(bucket.get(slot).await.unwrap().unwrap().0, ciphertext);
        }
        gate.release.notify_one();
    };
    let (outcome, ()) = bijection_effects::join2(send, collect).await;
    assert!(matches!(outcome, Ok(DropDisposition::StillNeeded)));
    assert_eq!(records.segment_retirements(DATABASE).await.unwrap()[0].1.state, SegmentRetirementState::Withdrawn(0));
    assert_eq!(world.roles().0.deletes(), 0);
    assert!(world.holds_key(segment.id));
    assert_eq!(log.segments().read(&segment, segment.genesis.base, 1).await.unwrap().records.len(), 1);
}

/// A keeper that will not release the sealed segments: the writer goes on ending segments by their own bytes, stops there,
/// and client writes are refused until the hold ends. Relief then finishes without another write or a clock tick.
#[tokio::test]
async fn a_held_segment_stops_the_rolls_and_refuses_clients_until_it_is_released() {
    use super::log_pressure::{accepted, payload};
    struct Held { maintenance: Arc<dyn logkeeper_contract::Maintenance>, held: std::sync::atomic::AtomicBool }
    impl logkeeper_contract::Maintenance for Held {
        fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, logkeeper_contract::WriteResult<logkeeper_contract::FenceCertificate>> {
            self.maintenance.fence(segment)
        }
        fn drop_segment_past<'a>(
            &'a self, segment: &'a SegmentRef, coverage: &'a logkeeper_contract::NamedCheckpoint,
            unheld: &'a dyn logkeeper_contract::UnheldSource,
        ) -> BoxFuture<'a, logkeeper_contract::WriteResult<()>> {
            if self.held.load(std::sync::atomic::Ordering::SeqCst) {
                return Box::pin(async move { Err(WriteError::Definite(Refusal::Needed { through: coverage.checkpoint().through })) });
            }
            self.maintenance.drop_segment_past(segment, coverage, unheld)
        }
        fn drop_parked_orphan_key<'a>(
            &'a self, db: &'a logkeeper_contract::LogRef, id: logkeeper_contract::SegmentId,
            evidence: logkeeper_contract::ParkedEvidence<'a>,
        ) -> BoxFuture<'a, logkeeper_contract::WriteResult<()>> {
            self.maintenance.drop_parked_orphan_key(db, id, evidence)
        }
        fn release<'a>(
            &'a self, db: &'a logkeeper_contract::LogRef, segment: logkeeper_contract::SegmentId,
            members: &'a [logkeeper_contract::Member],
        ) -> BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::ReleaseAnswer>> {
            self.maintenance.release(db, segment, members)
        }
    }

    let cell = Cell::with_limits(rtdb_catalog::Limits { unpublished_bytes: 256 << 10, l0_files_per_table: 64 });
    let world = Mem::new();
    let (mut handle, cold) = born(&cell, &world).await;
    handle.set_fixture_limits(rtdb_log::CellLimits::from_quiet_ms(100, 1 << 20, 1 << 20));
    let hold = Arc::new(Held { maintenance: Arc::new(world.handle(KEY)), held: true.into() });
    handle.set_fixture_maintenance(hold.clone());
    let writer = wake(&cell, &handle, cold).await;
    let pipeline = crate::WriterHandle::new(writer);
    let mut segments = BTreeSet::from([segment(&handle).await.id]);
    let mut row = 0;
    let refused = loop {
        row += 1;
        assert!(row < 250, "the client ceiling was never reached");
        let sent = pipeline.transact(put(row, i64::from(row), &payload(u64::from(row), 12 << 10))).await;
        segments.insert(segment(&handle).await.id);
        if let Err(error) = sent { break error; }
    };
    assert_eq!(refused.code, crate::errors::LOG_FLUSH_PRESSURE);
    assert!(segments.len() <= 5, "a segment ends once per quarter of the quota, not once per refusal: {}", segments.len());
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let settled = segment(&handle).await.id;
    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    assert_eq!(segment(&handle).await.id, settled, "no roll repeats while nothing can be released");
    hold.held.store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(std::time::Duration::from_secs(90), accepted(&pipeline, row, 12 << 10)).await
        .expect("the writer retries the drop by itself");
}

struct NeededDrop {
    maintenance: Arc<dyn logkeeper_contract::Maintenance>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl logkeeper_contract::Maintenance for NeededDrop {
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, logkeeper_contract::WriteResult<logkeeper_contract::FenceCertificate>> {
        self.maintenance.fence(segment)
    }

    fn drop_segment_past<'a>(
        &'a self, _: &'a SegmentRef, coverage: &'a logkeeper_contract::NamedCheckpoint,
        _: &'a dyn logkeeper_contract::UnheldSource,
    ) -> BoxFuture<'a, logkeeper_contract::WriteResult<()>> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
            Err(WriteError::Definite(Refusal::Needed { through: coverage.checkpoint().through }))
        })
    }

    fn drop_parked_orphan_key<'a>(
        &'a self, db: &'a logkeeper_contract::LogRef, id: logkeeper_contract::SegmentId,
        evidence: logkeeper_contract::ParkedEvidence<'a>,
    ) -> BoxFuture<'a, logkeeper_contract::WriteResult<()>> {
        self.maintenance.drop_parked_orphan_key(db, id, evidence)
    }

    fn release<'a>(
        &'a self, db: &'a logkeeper_contract::LogRef, segment: logkeeper_contract::SegmentId,
        members: &'a [logkeeper_contract::Member],
    ) -> BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::ReleaseAnswer>> {
        self.maintenance.release(db, segment, members)
    }
}

#[tokio::test]
async fn collection_resumes_a_segment_drop_after_keeper_bytes_are_already_gone() {
    use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::SegmentRetirementState};

    let cell = Cell::new();
    let world = Mem::new();
    let (_, cold) = born(&cell, &world).await;
    let faults = Arc::new(FaultLog::new(world.handle(KEY)));
    let (keys, verifier) = world.roles();
    let log = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &log, cold).await;
    writer.apply_transaction(&put(1, 1, "to be collected")).await.unwrap();
    let segment = writer.db_log.seat().unwrap().segment();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let coverage = cold.value.checkpoint().unwrap();

    faults.inject(LogCall::DropSegment, WriteError::unknown(UnknownCause::Keepers));
    writer.write_view().drop_parked_history(&log, &segment, coverage).await.unwrap_err();
    let records = CollectionRecords::new(cell.store.as_ref());
    let pending = records.segment_retirements(DATABASE).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, Uuid::from_u128(segment.id.0));
    assert!(matches!(pending[0].1.state, SegmentRetirementState::First(_)));
    assert!(world.holds_key(segment.id));

    let reopened = world.log(&cell, KEY, DATABASE);
    let named = reopened.name_checkpoint(coverage, &proven(&cell, coverage).await).await.unwrap();
    reopened.drop_segment_fixture(&segment, &named).await.unwrap();
    reopened.release_fixture(&segment).await.unwrap();
    assert!(!world.holds_key(segment.id));
    assert!(matches!(reopened.segments().genesis(&segment.genesis.log_ref, segment.id, &segment.genesis.members).await, Err(Refusal::NotFound | Refusal::Punctured)));
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&reopened).await.unwrap();
    let settled = records.segment_retirements(DATABASE).await.unwrap();
    assert!(matches!(settled[0].1.state, SegmentRetirementState::Settled(_)));
}

#[tokio::test]
async fn sixteen_failed_secondary_follows_cannot_starve_the_seventeenth_after_restart() {
    use rtdb_reclaim_ledger::collection::{CollectionRecords, LeaseScope};

    use logkeeper_contract::{LogId, ScopeId, SegmentKeyError, SegmentKeyObservationError, SegmentKeys};
    use std::result::Result as KeyResult;

    struct PartialOutage {
        home: Arc<logkeeper_testkit::MemorySegmentKeys>,
        stalled: std::sync::atomic::AtomicBool,
        interrupted: tokio::sync::Notify,
        attempts: std::sync::Mutex<Vec<SegmentId>>,
    }

    impl SegmentKeys for PartialOutage {
        fn observe_retirement<'a>(
            &'a self, scope: &'a ScopeId, db: LogId, id: SegmentId,
        ) -> BoxFuture<'a, KeyResult<logkeeper_contract::SegmentKeyRetirement, SegmentKeyObservationError>> {
            Box::pin(async move {
                if id == SegmentId(19) && !self.stalled.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
                self.home.observe_retirement(scope, db, id).await
            })
        }

        fn follow_retirement<'a>(
            &'a self, scope: &'a ScopeId, db: LogId, id: SegmentId,
        ) -> BoxFuture<'a, KeyResult<bool, SegmentKeyObservationError>> {
            Box::pin(async move {
                let count = {
                    let mut attempts = self.attempts.lock().unwrap();
                    attempts.push(id);
                    attempts.len()
                };
                if count == 1 {
                    self.interrupted.notify_one();
                    std::future::pending::<()>().await;
                }
                if id.0 <= 16 {
                    Ok(false)
                } else if id == SegmentId(17) {
                    tokio::task::yield_now().await;
                    assert!(self.home.follow_retirement(scope, db, id).await?);
                    Err(SegmentKeyObservationError::Denied {
                        operation: logkeeper_contract::ObjectOperation::Get,
                        object: "secondary".into(),
                    })
                } else {
                    self.home.follow_retirement(scope, db, id).await
                }
            })
        }

        fn retirement_log<'a>(&'a self, _: &'a ScopeId, _: Option<LogId>)
            -> BoxFuture<'a, KeyResult<Option<LogId>, SegmentKeyObservationError>> { panic!("rediscovered database") }
        fn retirement_candidates<'a>(&'a self, _: &'a ScopeId, _: LogId, _: Option<SegmentId>, _: usize)
            -> BoxFuture<'a, KeyResult<(Vec<SegmentId>, Option<SegmentId>), SegmentKeyObservationError>> { panic!("rediscovered segment") }
        fn create<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: SegmentId, _: HeadVersion, _: &'a logkeeper_contract::Key32)
            -> BoxFuture<'a, KeyResult<(), SegmentKeyError>> { panic!("created a key") }
        fn get<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: SegmentId)
            -> BoxFuture<'a, KeyResult<logkeeper_contract::SegmentKey, SegmentKeyError>> { panic!("renewed a lease") }
        fn delete<'a>(&'a self, _: &'a logkeeper_contract::DeadKey)
            -> BoxFuture<'a, KeyResult<(), SegmentKeyError>> { panic!("deleted a key") }
        fn list<'a>(&'a self, _: LogId)
            -> BoxFuture<'a, KeyResult<Vec<logkeeper_contract::ListedSegmentKey>, SegmentKeyError>> { panic!("listed keys") }
        fn list_page<'a>(&'a self, _: LogId, _: Option<SegmentId>, _: usize, _: Duration)
            -> BoxFuture<'a, KeyResult<logkeeper_contract::ListedSegmentKeyPage, SegmentKeyError>> { panic!("listed keys") }
        fn inspect_live<'a>(&'a self, _: LogId, _: SegmentId)
            -> BoxFuture<'a, KeyResult<Option<logkeeper_contract::ListedSegmentKey>, SegmentKeyError>> { panic!("opened a key") }
    }

    let cell = Cell::new();
    let world = Mem::new();
    let _ = born(&cell, &world).await;
    let (keys, verifier) = world.roles();
    let port = Arc::new(PartialOutage {
        home: keys.clone(),
        stalled: std::sync::atomic::AtomicBool::new(false),
        interrupted: tokio::sync::Notify::new(),
        attempts: std::sync::Mutex::new(Vec::new()),
    });
    let reopen = || rtdb_log::PoolLog::over(
        rtdb_effects::system::monotonic(), Arc::new(world.handle(KEY)),
        port.clone(), verifier.clone(), rtdb_log::CellLimits::TEST_DEFAULT, scope(),
    ).database(DATABASE);
    let log = reopen();
    let records = CollectionRecords::new(cell.store.as_ref());
    records.recover_segment_leases(&log).await.unwrap();
    for id in (1..=19).map(SegmentId) {
        records.register_segment_lease(DATABASE, id, Lsn(3), Lsn(5)).await.unwrap();
        keys.mark_unsettled_retirement(&log.log_ref(), id);
    }
    for id in [SegmentId(18), SegmentId(19)] {
        assert!(keys.follow_retirement(&log.log_ref().owner.scope, log.log_ref().log, id).await.unwrap());
    }
    tokio::select! {
        _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => panic!("pending follow blocked confirmed sibling"),
        _ = async {
            port.interrupted.notified().await;
            while records.retired_key_leases(DATABASE).await.unwrap().pending_segments.contains(&Uuid::from_u128(18)) {
                tokio::task::yield_now().await;
            }
        } => {},
        result = records.recover_segment_leases(&log) => panic!("unexpected completion {result:?}"),
    }
    assert_eq!(*port.attempts.lock().unwrap(), (1..=16).map(SegmentId).collect::<Vec<_>>());
    let due = records.retired_key_leases(DATABASE).await.unwrap();
    assert!(port.stalled.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(due.pending_segments.len(), 18);
    assert!(due.pending_segments.contains(&Uuid::from_u128(19)));
    assert_eq!(due.pending_segments[0], Uuid::from_u128(17));
    assert_eq!(due.entries.len(), 1);
    assert_eq!(due.entries[0].scope, LeaseScope::Unbounded);
    assert!(!due.pending_segments.contains(&Uuid::from_u128(18)));

    let restarted = CollectionRecords::new(cell.store.as_ref());
    restarted.register_segment_lease(DATABASE, SegmentId(17), Lsn(3), Lsn(5)).await.unwrap();
    let denied = restarted.recover_segment_leases(&reopen()).await.unwrap_err();
    assert_eq!(denied, rtdb_log::log_error(logkeeper_contract::Refusal::StorageDenied {
        operation: logkeeper_contract::ObjectOperation::Get,
        object: "secondary".into(),
    }));
    let interrupted = restarted.retired_key_leases(DATABASE).await.unwrap();
    assert!(keys.is_deleted(SegmentId(17)));
    assert!(interrupted.pending_segments.contains(&Uuid::from_u128(17)));
    assert!(!interrupted.pending_segments.contains(&Uuid::from_u128(18)));
    assert!(!interrupted.pending_segments.contains(&Uuid::from_u128(19)));
    assert_eq!(port.attempts.lock().unwrap().len(), 32);

    restarted.recover_segment_leases(&reopen()).await.unwrap();
    let leases = restarted.retired_key_leases(DATABASE).await.unwrap();
    assert_eq!(leases.pending_segments, std::iter::once(16).chain(1..=15).map(Uuid::from_u128).collect::<Vec<_>>());
    let attempts = port.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 48);
    assert_eq!(attempts.iter().filter(|id| **id == SegmentId(17)).count(), 1);
    assert!(!attempts.contains(&SegmentId(18)));
    assert_eq!(keys.deletes(), 0);
    assert_eq!(leases.entries.len(), 1);
    assert_eq!(leases.entries[0].scope, LeaseScope::Unbounded);
}

#[tokio::test]
async fn residual_lease_reopens_by_identity_after_the_key_leaves_both_listings() {
    use logkeeper_contract::{Key32, SegmentKeyObservationError};
    use rtdb_reclaim_ledger::collection::{CollectionRecords, LeaseScope};

    let cell = Cell::new();
    let world = Mem::new();
    let (log, _) = born(&cell, &world).await;
    let (keys, _) = world.roles();
    let id = SegmentId(77);
    keys.plant(&log.log_ref(), id, HeadVersion(1), &Key32::new([7; 32])).unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    records.register_segment_lease(DATABASE, id, Lsn(3), Lsn(5)).await.unwrap();
    let now = rtdb_log::KeeperTime::new(&log).witness_scope().await.unwrap();
    records.recover_segment_leases(&log).await.unwrap();
    assert!(records.retired_key_leases(DATABASE).await.unwrap().holds_unbounded(now));
    keys.mark_unsettled_retirement(&log.log_ref(), id);
    keys.set_observe_override(log.log_ref().log, id, Some(Err(SegmentKeyObservationError::Unavailable("secondary".into()))));
    let unavailable = records.recover_segment_leases(&log).await.unwrap_err();
    assert_eq!(unavailable.code, rtdb_log::log_error(logkeeper_contract::Refusal::Unreachable).code);
    let pending = records.retired_key_leases(DATABASE).await.unwrap();
    assert!(pending.entries.is_empty());
    assert!(pending.pending_segments.contains(&Uuid::from_u128(id.0)));

    // One sibling completes follow and crashes before publishing a deadline.
    let sibling = SegmentId(78);
    records.register_segment_lease(DATABASE, sibling, Lsn(6), Lsn(8)).await.unwrap();
    keys.mark_unsettled_retirement(&log.log_ref(), sibling);
    assert!(log.reconcile_segment_drop(sibling).await.unwrap().is_some());
    assert!(!keys.is_deleted(id));

    let reopened = world.log(&cell, KEY, DATABASE);
    let recovered = CollectionRecords::new(cell.store.as_ref());
    assert!(recovered.retired_key_leases(DATABASE).await.unwrap().holds_erase(1, 1, now));
    assert_eq!(recovered.recover_segment_leases(&reopened).await.unwrap_err(), unavailable);
    let remaining = recovered.retired_key_leases(DATABASE).await.unwrap();
    assert_eq!(remaining.pending_segments, vec![Uuid::from_u128(id.0)]);
    assert_eq!(remaining.entries.len(), 1);
    keys.set_observe_override(log.log_ref().log, id, None);
    recovered.reconcile_segment_drops(&reopened).await.unwrap();
    let leases = recovered.retired_key_leases(DATABASE).await.unwrap();
    assert!(leases.pending_segments.is_empty());
    assert!(keys.is_deleted(id) && keys.is_deleted(sibling));
    assert_eq!(keys.deletes(), 0);
    let again = world.log(&cell, KEY, DATABASE);
    recovered.recover_segment_leases(&again).await.unwrap();
    assert_eq!(recovered.retired_key_leases(DATABASE).await.unwrap(), leases);
    assert!(leases.entries.iter().any(|entry| entry.scope == LeaseScope::Unbounded));
    assert!(leases.holds_unbounded(now));
    world.set_time(200_000_000_000);
    let later = rtdb_log::KeeperTime::new(&reopened).witness_scope().await.unwrap();
    assert!(!leases.holds_unbounded(later));
    assert!(recovered.segment_retirements(DATABASE).await.unwrap().is_empty());
}

/// The proof that the end of `log` names no successor.
async fn no_child(log: &DatabaseLog) -> rtdb_log::settled_children::SettledChildren {
    rtdb_log::settled_children::SettledChildren::of(log.database(), &log.head().await.unwrap(), &[]).unwrap()
}

/// A restore of a parked birth that was given up leaves a key that no head names. The ended log has no segment of its own,
/// so only the complete key listing finds it, and the disposal waits until it is gone.
#[tokio::test]
async fn an_ended_log_without_a_segment_closes_only_once_the_key_of_a_given_up_restore_is_gone() {
    use logkeeper_contract::{Key32, SealEnvelope};
    use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd};

    let cell = Cell::new();
    let world = Mem::new();
    let (_, cold) = born(&cell, &world).await;
    let reading = world.log(&cell, KEY, DATABASE);
    let end = cold.value.recorded();
    let left = SegmentId(77);
    world.roles().0.plant(&reading.log_ref(), left, HeadVersion(1), &Key32::new([7; 32])).unwrap();
    reading.heads().seal(SealEnvelope::new(&reading.log_ref(), cold.version, drop_seal(end))).await.unwrap();

    let records = CollectionRecords::new(cell.store.as_ref());
    records.write_tombstone(DATABASE, None, DisposalEnd::Dropped { end: end.0 }).await.unwrap();
    let ending = records.tombstones(DATABASE).await.unwrap().pop().unwrap();
    assert!(!records.prepare_disposal_completion(&ending).await.unwrap(), "no segment is no proof that no key is left");

    records.retire_terminal_segments(&reading, &ending, &no_child(&reading).await).await.unwrap();
    assert!(world.roles().0.is_deleted(left));
    assert_eq!(records.log_keys_retired(DATABASE).await.unwrap().unwrap().end, end.0);
    assert!(records.prepare_disposal_completion(&ending).await.unwrap());
}

/// P6-10-ended-log-keys: no keeper describes the last segment of an ended log, so the chain cannot name an older one
/// whose key is still live. The complete key listing finds that key, and only its destruction closes the log.
#[tokio::test]
async fn an_ended_log_closes_only_once_no_key_is_left_behind_an_unread_predecessor() {
    use logkeeper_contract::{Key32, SealEnvelope};
    use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd, SegmentRetirementState};

    let cell = Cell::new();
    let world = Mem::new();
    let (_, cold) = born(&cell, &world).await;
    let reading = world.log(&cell, KEY, DATABASE);
    let mut writer = wake(&cell, &reading, cold).await;
    writer.apply_transaction(&put(1, 1, "on the last segment")).await.unwrap();
    let last = writer.db_log.seat().unwrap().segment();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let end = cold.value.recorded();

    let hidden = SegmentId(77);
    let (keys, verifier) = world.roles();
    keys.plant(&reading.log_ref(), hidden, HeadVersion(1), &Key32::new([7; 32])).unwrap();
    let coverage = cold.value.checkpoint().unwrap();
    let named = reading.name_checkpoint(coverage, &proven(&cell, coverage).await).await.unwrap();
    reading.drop_segment_fixture(&last, &named).await.unwrap();
    reading.release_fixture(&last).await.unwrap();
    assert!(matches!(reading.segments().genesis(&last.genesis.log_ref, last.id, &last.genesis.members).await, Err(Refusal::NotFound | Refusal::Punctured)));
    reading.heads().seal(SealEnvelope::new(&reading.log_ref(), cold.version, drop_seal(end))).await.unwrap();

    let records = CollectionRecords::new(cell.store.as_ref());
    records.write_tombstone(DATABASE, None, DisposalEnd::Dropped { end: end.0 }).await.unwrap();
    let ending = records.tombstones(DATABASE).await.unwrap().pop().unwrap();

    // Without the key listing the named segment settles, and the log stays open: an older key may be live.
    let unlisted = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::new(world.handle(KEY)), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    records.retire_terminal_segments(&unlisted, &ending, &no_child(&unlisted).await).await.unwrap();
    let rows = records.segment_retirements(DATABASE).await.unwrap();
    assert!(matches!(rows.as_slice(), [(id, row)] if *id == Uuid::from_u128(last.id.0)
        && matches!(row.state, SegmentRetirementState::Settled(_)) && !row.extent.begins_log));
    assert_eq!(records.log_keys_retired(DATABASE).await.unwrap(), None);
    assert!(!records.prepare_disposal_completion(&ending).await.unwrap());
    assert!(world.roles().0.has_live(hidden));

    let missing = SegmentId(78);
    records.register_segment_lease(DATABASE, missing, Lsn(3), Lsn(5)).await.unwrap();
    records.register_segment_lease(DATABASE, hidden, Lsn(3), Lsn(5)).await.unwrap();
    assert!(!records.prepare_disposal_completion(&ending).await.unwrap());
    records.retire_terminal_segments(&reading, &ending, &no_child(&reading).await).await.unwrap();
    assert!(world.roles().0.is_deleted(hidden));
    assert_eq!(records.log_keys_retired(DATABASE).await.unwrap(), None);
    assert!(!records.prepare_disposal_completion(&ending).await.unwrap());
    world.roles().0.plant(&reading.log_ref(), missing, HeadVersion(1), &Key32::new([8; 32])).unwrap();
    records.retire_terminal_segments(&reading, &ending, &no_child(&reading).await).await.unwrap();
    assert!(world.roles().0.is_deleted(missing));
    assert!(records.retired_key_leases(DATABASE).await.unwrap().pending_segments.is_empty());
    assert_eq!(records.log_keys_retired(DATABASE).await.unwrap().unwrap().end, end.0);
    assert!(records.prepare_disposal_completion(&ending).await.unwrap());
}

/// C10-1: a live log names the open segment, a sealed one, and a gap no keeper describes as three different holds.
#[tokio::test]
async fn a_live_log_tells_an_open_segment_from_a_sealed_one_and_from_unread_history() {
    use rtdb_log::database_scope::HeldSegment;

    let cell = Cell::new();
    let world = Mem::new();
    let (handle, sealed, second) = s1_undropped_under_a_covering_root(&cell, &world).await;
    let open = second.db_log.seat().unwrap().segment();
    let head = handle.head().await.unwrap().value;

    assert_eq!(handle.held_segment(&head, open.genesis.base).await.unwrap(), HeldSegment::Open);
    assert_eq!(handle.held_segment(&head, sealed.genesis.base).await.unwrap(), HeldSegment::Sealed);

    let faults = Arc::new(FaultLog::new(world.handle(KEY)));
    let (keys, verifier) = world.roles();
    let unread = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Unreachable));
    assert_eq!(unread.held_segment(&head, sealed.genesis.base).await.unwrap(), HeldSegment::Undescribed, "silence is not a drop");
}

#[tokio::test]
async fn a_drop_refused_as_still_needed_withdraws_its_own_pending_record_and_keeps_the_key() {
    use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::SegmentRetirementState};

    let cell = Cell::new();
    let world = Mem::new();
    let (_, cold) = born(&cell, &world).await;
    let faults = Arc::new(FaultLog::new(world.handle(KEY)));
    let (keys, verifier) = world.roles();
    let log = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &log, cold).await;
    writer.apply_transaction(&put(1, 1, "still needed")).await.unwrap();
    let segment = writer.db_log.seat().unwrap().segment();
    let at = segment.genesis.base;
    let pinned = log.observe_head().await.unwrap();
    let live = log.observed_frame(&pinned, at).await.unwrap().into_option_or_loss().unwrap().unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let coverage = cold.value.checkpoint().unwrap();

    faults.inject(LogCall::DropSegment, WriteError::Definite(Refusal::Needed { through: coverage.through }));
    writer.write_view().drop_parked_history(&log, &segment, coverage).await.unwrap_err();
    let records = CollectionRecords::new(cell.store.as_ref());
    let withdrawn = records.segment_retirements(DATABASE).await.unwrap();
    assert_eq!(withdrawn.len(), 1);
    assert_eq!(withdrawn[0].0, Uuid::from_u128(segment.id.0));
    assert_eq!(withdrawn[0].1.state, SegmentRetirementState::Withdrawn(0));
    records.settle_segment_drops(&log, |dropped| assert!(dropped.is_empty())).await.unwrap();
    assert!(world.holds_key(segment.id));
    assert!(log.segments().genesis(&segment.genesis.log_ref, segment.id, &segment.genesis.members).await.is_ok());

    writer.write_view().drop_parked_history(&log, &segment, coverage).await.unwrap();
    assert!(!world.holds_key(segment.id));
    assert!(matches!(log.retained_frame(&segment, at, None).await.unwrap(), rtdb_log::HistoryRead::Released(_)));
    assert!(log.observed_frame(&pinned, at).await.is_err());
    let archived = read_kept_cut(&cell, at).await.unwrap().unwrap();
    assert_same_batch_seal(&archived.witness, &live.witness);
    assert_eq!(archived.frame, live.frame);
    let settled = records.segment_retirements(DATABASE).await.unwrap();
    assert!(matches!(settled[0].1.state, SegmentRetirementState::Settled(_)));
}

#[tokio::test]
async fn a_resumed_drop_retires_the_key_and_leaves_physical_release_to_the_ledger() {
    use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::SegmentRetirementState};

    let cell = Cell::new();
    let world = Mem::new();
    let (_, cold) = born(&cell, &world).await;
    let faults = Arc::new(FaultLog::new(world.handle(KEY)));
    let (keys, verifier) = world.roles();
    let log = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &log, cold).await;
    writer.apply_transaction(&put(1, 1, "resumed")).await.unwrap();
    let segment = writer.db_log.seat().unwrap().segment();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let coverage = cold.value.checkpoint().unwrap();

    faults.inject(LogCall::DropSegment, WriteError::unknown(UnknownCause::Keepers));
    writer.write_view().drop_parked_history(&log, &segment, coverage).await.unwrap_err();
    let records = CollectionRecords::new(cell.store.as_ref());
    assert!(matches!(records.segment_retirements(DATABASE).await.unwrap()[0].1.state, SegmentRetirementState::First(_)));

    records.settle_segment_drops(&log, |dropped| assert!(dropped.is_empty())).await.unwrap();
    assert!(world.holds_key(segment.id), "settling follows a deletion and never starts one");
    assert_eq!(
        logkeeper_contract::Maintenance::release(&world.handle(KEY), &segment.genesis.log_ref, segment.id, segment.members()).await.unwrap(),
        logkeeper_contract::ReleaseAnswer::NotAdmitted,
    );
    writer.write_view().drop_parked_history(&log, &segment, coverage).await.unwrap();
    assert!(!world.holds_key(segment.id));
    assert!(records.owes_keeper_releases(DATABASE).await.unwrap());
    assert!(log.segments().genesis(&segment.genesis.log_ref, segment.id, segment.members()).await.is_ok());
    let settled = records.segment_retirements(DATABASE).await.unwrap();
    assert!(matches!(settled[0].1.state, SegmentRetirementState::Settled(_)));
}

#[tokio::test]
async fn a_covered_resume_refused_as_not_found_keeps_a_live_segment_pending() {
    use rtdb_log::segment_log::DropDisposition;
    use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::SegmentExtent, collection::SegmentRetirementState};

    let cell = Cell::new();
    let world = Mem::new();
    let (_, cold) = born(&cell, &world).await;
    let faults = Arc::new(FaultLog::new(world.handle(KEY)));
    let (keys, verifier) = world.roles();
    let log = rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), faults.clone(), keys.clone(), verifier, rtdb_log::CellLimits::TEST_DEFAULT, scope())
        .database(DATABASE);
    let mut writer = wake(&cell, &log, cold).await;
    writer.apply_transaction(&put(1, 1, "still readable")).await.unwrap();
    let segment = writer.db_log.seat().unwrap().segment();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let coverage = cold.value.checkpoint().unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    let extent = SegmentExtent::fenced(&segment.genesis, coverage.through);
    let id = Uuid::from_u128(segment.id.0);
    records.record_outstanding_segment_drop(DATABASE, id, extent).await.unwrap();
    let basis = writer.write_view().trim_basis(&log, rtdb_reclaim_ledger::collection::TrimEvidence::Parked(coverage.clone()), &[]).await.unwrap();
    let rejected = records.drop_journalled_segment(
        &log, &segment, coverage.through, &basis, &[], || async { Err(rtdb_log::no_writer()) },
    ).await;
    assert!(matches!(rejected, Err(rtdb_log::segment_log::DropCoveredError::Evidence(_))));
    assert_eq!(records.segment_drop(DATABASE, id, extent).await.unwrap(), Some(SegmentRetirementState::Pending));
    faults.inject(LogCall::DropSegment, WriteError::Definite(Refusal::NotFound));
    assert!(matches!(records.drop_journalled_segment(
        &log, &segment, coverage.through, &basis, &[], || archived(&cell, &log, &segment, coverage.through),
    ).await, Ok(DropDisposition::Pending)));
    assert!(matches!(records.segment_drop(DATABASE, id, extent).await.unwrap(), Some(SegmentRetirementState::First(_))));

    faults.inject(LogCall::DropSegment, WriteError::Definite(Refusal::NotFound));
    assert!(matches!(records.drop_journalled_segment(
        &log, &segment, coverage.through, &basis, &[],
        || async { panic!("a pending retry already prepared its evidence") },
    ).await, Ok(DropDisposition::Pending)));
    faults.inject(LogCall::DropSegment, WriteError::Definite(Refusal::NotFound));
    assert_eq!(writer.write_view().drop_parked_history(&log, &segment, coverage).await.unwrap_err().code, crate::errors::PARK_TAIL_RETAINED);
    faults.inject(LogCall::DropSegment, WriteError::Definite(Refusal::Needed { through: coverage.through }));
    assert!(matches!(records.drop_journalled_segment(
        &log, &segment, coverage.through, &basis, &[],
        || async { panic!("a refused resend already prepared its evidence") },
    ).await, Ok(DropDisposition::StillNeeded)));
    assert_eq!(records.segment_drop(DATABASE, id, extent).await.unwrap(), Some(SegmentRetirementState::Shared));
    assert!(world.holds_key(segment.id));
    assert_eq!(log.segments().read(&segment, segment.genesis.base, 1).await.unwrap().records.len(), 1);

    // Same row and refusal, but the original delete reached the primary.
    let keys = world.roles().0;
    keys.mark_unsettled_retirement(&log.log_ref(), segment.id);
    faults.inject(LogCall::DropSegment, WriteError::Definite(Refusal::Needed { through: coverage.through }));
    assert!(matches!(records.drop_journalled_segment(
        &log, &segment, coverage.through, &basis, &[],
        || async { panic!("a shared send already prepared its evidence") },
    ).await, Ok(DropDisposition::Dropped)));
    assert!(matches!(records.segment_drop(DATABASE, id, extent).await.unwrap(), Some(SegmentRetirementState::Settled(_))));
    assert_eq!(keys.deletes(), 0);
}

#[tokio::test]
async fn archived_birth_evidence_is_collected_strictly_below_the_committed_floor_or_on_disposal() {
    use rtdb_lineage::lineage;
    use rtdb_reclaim_ledger::seal_archive::Archive;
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
    let original = writer.write_view().adapter_cut_evidence(at.0).await.unwrap().unwrap().witness;
    let segment = writer.db_log.seat().unwrap().segment();
    let frame = child.frame_batch(&segment, at).await.unwrap().take(at).unwrap().frame;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let through = parked.root.through.0;
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let available = child.segments().read(&segment, at, 1).await.unwrap();
    assert!(writer.db_log.open_frame(&available, at, &segment).await.unwrap().is_some());
    let coverage = cold.value.checkpoint().unwrap();
    let basis = writer.write_view().trim_basis(&child, rtdb_reclaim_ledger::collection::TrimEvidence::Parked(coverage.clone()), &[]).await.unwrap();
    let above = Lsn(coverage.through.0 + 1);
    assert!(writer.write_view().puncture_segment_records(&child, &segment, above, &basis, &[]).await.is_err(), "nothing above the basis goes");
    let rows = rtdb_unit_store::memory::units();
    let journal = rtdb_reclaim_ledger::collection::CollectionRecords::new(&rows);
    let mut other = rtdb_log::database_scope::SegmentKeepers::from(&segment);
    other.segment = SegmentId(segment.id.0 ^ 1);
    let wrong = journal.journal_fixture(other).await.unwrap();
    assert!(matches!(
        child.drop_covered_segment(&segment, coverage.through, &basis, &[], &wrong).await,
        Err(WriteError::Definite(Refusal::InvalidBasis))
    ));
    let receipt = journal.journal_fixture((&segment).into()).await.unwrap();
    assert!(child.drop_covered_segment(&segment, above, &basis, &[], &receipt).await.is_err(), "nor does a segment that ends above it");
    assert!(log.holds_key(segment.id));
    assert!(writer.db_log.open_frame(&available, at, &segment).await.unwrap().is_some());
    writer.write_view().puncture_segment_records(&child, &segment, coverage.through, &basis, &[]).await.unwrap();
    assert!(writer.db_log.open_frame(&available, at, &segment).await.unwrap().is_none());
    assert_eq!(child.frame_batch(&segment, at).await.unwrap().frames(), &[frame.clone()]);

    let store = cell.store.as_ref();
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", CHILD, logkeeper_contract::Replication::Standard);
    let reclaim = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    let floor = RestorableFloor { position: through, time_micros: None };
    let cold = child.raise_restorable_floor(child.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();
    reclaim.collect_db(&child).await.unwrap();
    assert_eq!(archive.birth().await.unwrap(), Some((frame.clone(), original.clone())));

    let mut writer = wake(&cell, &child, cold).await;
    writer.apply_transaction(&put(2, 1, "child")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let later = parked.root.through.0;
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(later > through);
    let floor = RestorableFloor { position: later, time_micros: None };
    child.raise_restorable_floor(child.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();
    assert!(reclaim.collect_db(&child).await.unwrap().revisit.is_some());
    assert_eq!(archive.birth().await.unwrap(), Some((frame, original)), "its commits still answer retries");
    let retention = rtdb_value::retry_identity::RECEIPT_RETENTION.as_micros() as i64;
    cell.at(2 * retention);
    log.set_time(2 * retention);
    assert_eq!(reclaim.collect_db(&child).await.unwrap().revisit, None);
    assert_eq!(archive.birth().await.unwrap(), None);
    assert!(archive.cut(Lsn(later)).await.unwrap().is_some());

    lineage::record_child(store, CHILD, Uuid::from_u128(71), lineage::Birth::Fork { at: later, as_of: None }, None, lineage::BornOn::default()).await.unwrap();
    let current = child.head().await.unwrap();
    let end = Next::End(logkeeper_contract::Ending::Closed { expected_end: Lsn(later), memo: bytes::Bytes::new() });
    let ended = child.heads().seal(logkeeper_contract::SealEnvelope::new(&child.log_ref(), current.version, end)).await.unwrap().into_head();
    let ended = rtdb_log::ended::LogEnded::checked(
        CHILD, rtdb_log::ended::EndWitness::Drop(&ended),
    ).unwrap();
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    assert!(archive.cut(Lsn(later)).await.unwrap().is_none());
}

#[tokio::test]
async fn a_park_admitted_for_another_writer_is_refused_before_its_seal() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    let next = AppendAuthority::fixture(writer.authority().unwrap().epoch.0 + 1);
    let mut parked = writer.seat_lifecycle().park_cold().await.unwrap();
    parked.admission = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .admit_park(DATABASE, next, parked.root.through.0).await.unwrap();
    assert!(writer.seat_lifecycle().seal_parked(parked).await.is_err());
    assert!(matches!(handle.head().await.unwrap().value, Head::Open { .. }), "the refusal precedes the seal");
}

#[tokio::test]
async fn a_created_database_seals_and_archives_its_singleton_birth_with_epoch_and_scope() {
    use rtdb_log::sealed_frame::SealedBirth;
    use rtdb_reclaim_ledger::seal_archive::Archive;

    let cell = Cell::new();
    let log = Mem::new();
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let handle = log.log(&cell, KEY, DATABASE);
    let head = handle.create(empty.root.clone()).await.unwrap();
    let mut writer = wake(&cell, &handle, head).await;
    let segment = writer.db_log.seat().unwrap().segment();
    let batch = handle.frame_batch(&segment, Lsn(1)).await.unwrap();
    let birth = SealedBirth::from_batch(batch).unwrap();
    assert_eq!(birth.created(), Some((DATABASE.into(), WriterEpoch(2))));
    assert_eq!(birth.witness.genesis.predecessor, Predecessor::Empty { opaque_root_digest: root_digest(&empty.root) });
    let page = handle.segments().read(&segment, Lsn(1), 1).await.unwrap();
    let opened = writer.db_log.open_frame(&page, Lsn(1), &segment).await.unwrap().unwrap();
    let body = rtdb_log::segment_log::unframe(&opened).unwrap();
    assert!(body.record.is_empty());

    writer.apply_transaction(&put(1, 1, "after birth")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", DATABASE, logkeeper_contract::Replication::Standard);
    let (frame, witness) = archive.birth().await.unwrap().expect("archived created birth");
    let archived = SealedBirth { witness, frame };
    archived.verify().unwrap();
    assert_eq!(archived.frame, birth.frame);
    assert_same_batch_seal(&archived.witness, &birth.witness);
}

#[tokio::test]
async fn a_fork_root_on_a_basis_that_names_another_parent_root_is_no_birth() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();

    let forked = cell.storage.reader_state(DATABASE).await.unwrap()
        .forks().fork_cold(CHILD, ForkFrom::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    let birth = forked.decode().unwrap();
    let parent = fork_parent(&forked).clone();
    let forged = Checkpoint { opaque_root_digest: [0xee; 32], ..parent.clone() };
    let forged = ColdImage::of(&birth, RootBasis::Fork { parent: Box::new(forged) }).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &forged, None).await.unwrap_err();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked, None).await.unwrap();
    for other in [
        Checkpoint { through: Lsn(parent.through.0 + 1), ..parent.clone() },
        Checkpoint { log_ref: handle.sibling(CHILD).log_ref(), ..parent.clone() },
    ] {
        assert!(ColdImage::of(&birth, RootBasis::Fork { parent: Box::new(other) }).is_err());
    }
    assert_eq!(ColdImage::of(&birth, RootBasis::Fork { parent: Box::new(parent) }).unwrap(), forked);
}

/// Wakes database `id` from its parked head in `handle`'s log and returns its seated writer.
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
        let (forked, _) = fork_parked(&cell, &handle, parent, child).await;
        assert_eq!(forked.depth().unwrap(), depth);
        assert!(log_address::names(&fork_parent(&forked).log_ref, &parent_ref(parent)), "each child's basis names its own parent");
        let mut woken = wake_db(&cell, &handle, child).await;
        assert_eq!(depth_of(&woken), depth, "the fold opened from the ForkRoot carries its depth");
        let parked = woken.seat_lifecycle().park_cold().await.unwrap();
        assert_eq!(parked.root.depth, depth, "the child's own root copies the depth forward");
        woken.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();
        assert_eq!(rtdb_fold_persisted::durable_roots::newest_root(cell.store.as_ref(), child).await.unwrap().map(|root| root.depth), Some(depth));
        parent = child;
    }
}

/// Fails the writer the head names over to node `next` by a second opening seal, once the keepers find it silent, and
/// opens `next`'s writer from the genesis walk.
async fn fail_over(cell: &Cell, log: &Mem, next: KeyDigest) -> (WriterCore, Opened) {
    let handle = log.log(cell, next, DATABASE);
    let current = handle.head().await.unwrap();
    let Head::Open { writer: failed, .. } = current.value else { panic!("a failover replaces an open head") };
    log.silence(failed);
    let (won, writer) = seal_hot(&handle, current.version).await;
    let won = Won::failover(handle, writer, cell.store.as_ref(), won).await.unwrap();
    let opened = Opened::of(&won);
    let mut database = writer_database(cell).await;
    database.seat_lifecycle().open_writer(won).await.unwrap();
    (database, opened)
}

#[tokio::test]
async fn takeover_checks_the_capability_before_opening_another_database_or_annex() {
    for different_database in [false, true] {
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let first = wake(&cell, &handle, cold).await;
        let next = log.log(&cell, [2; 32], DATABASE);
        log.silence(KEY);
        let (mut head, writer) = seal_hot(&next, next.head().await.unwrap().version).await;
        let target = if different_database {
            log.log(&cell, [2; 32], CHILD)
        } else {
            head.annex = bytes::Bytes::from_static(b"other standing");
            next
        };
        let refusal = Won::failover(target, writer, cell.store.as_ref(), head).await.err().unwrap();
        assert_eq!(refusal.code, rtdb_log::no_writer().code);
        drop(first);
    }
}

#[tokio::test]
async fn takeover_replays_both_sides_of_the_root_after_a_lost_reply_and_re_election() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let birth = image_of(&cell, DATABASE, &cold).await.opened().unwrap();
    let mut first = wake(&cell, &handle, cold).await;
    let base = Committed::from_cold(DATABASE, &first.catalogs, first.options.adapter_receipt_retention, &birth).await.unwrap();
    assert!(!base.verify_branch_prefix(&first.db_log).await.unwrap());
    let before = put(1, 1, "in root");
    let after = put(2, 2, "in suffix");
    let rooted = first.apply_transaction(&before).await.unwrap();
    first.flush_writer().flush().await.unwrap().unwrap();
    drop(first.apply_transaction(&after).await.unwrap());
    drop(first);

    let (mut second, opened) = fail_over(&cell, &log, [2; 32]).await;
    let ordered = second.writes().tx_status(&after.key).await.unwrap();
    let frame = second.write_view().adapter_cut_evidence(ordered.basis.position()).await.unwrap().unwrap();
    assert!(rooted.basis.position() <= opened.root.through.0);
    assert!(opened.root.through < frame.position().unwrap());
    assert!(opened.tail.iter().any(|segment| segment.id == frame.witness.genesis.id()));
    for (request, original) in [(&before, &rooted), (&after, &ordered)] {
        let retry = second.apply_transaction(request).await.unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.key, original.key);
        assert_eq!(retry.basis, original.basis);
        assert_eq!(retry.system_time, original.system_time);
        assert_eq!(retry.outcome, original.outcome);
    }
    drop(second);
    let (mut third, _) = fail_over(&cell, &log, KEY).await;
    let retry = third.apply_transaction(&after).await.unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.basis, ordered.basis);
    let reopened = third.write_view().adapter_cut_evidence(retry.basis.position()).await.unwrap().unwrap();
    assert_same_batch_seal(&reopened.witness, &frame.witness);
    assert_eq!(reopened.frame, frame.frame);
    assert_eq!(super::visible_docs(&third).await, 2);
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
    assert_eq!((won.root.decode().unwrap(), won.tail.clone()), (ColdRoot::Empty { window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])), lost: None, lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, census: rtdb_value::census::CensusRegister::ungrouped(), custody_edep: None }, vec![one]),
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
    log.segments().predecessor(segment).await.unwrap().expect("the segment continues another")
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
    let committed = handle.segments().query(&segment(&handle).await).await.unwrap().commit;
    assert_eq!(first.seat_lifecycle().fence_for_move(crate::MoveBasis::Settled).await.unwrap().confirmed().unwrap().end(), committed);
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
        Some(image_of(&cell, DATABASE, &sealed).await.root));
    let mut awake = wake(&cell, &handle, sealed).await;
    awake.apply_transaction(&put(2, 2, "flushed before the loss")).await.unwrap();
    awake.flush_writer().flush().await.unwrap();
    let newest = cell.storage.newest_root(DATABASE).await.unwrap().unwrap();
    assert!(newest.through > parked.root.through, "a flush root above the parked one");
    let RootBasis::Checkpoint(durable) = crate::pipeline::test_support::root_object_at(cell.store.as_ref(), DATABASE, newest.through).await.basis
    else { panic!("a flush root object carries its checkpoint") };

    let successor = Uuid::from_u128(0x3001);
    let cold = cell.storage.reader_state(DATABASE).await.unwrap().forks().fork_lost(&handle, &durable, successor, Timestamp(1_000), None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    let born = handle.sibling(successor).create(cold.root.clone()).await.unwrap();
    assert_eq!(*fork_parent(&cold), *durable, "the successor's basis names the lost database's newest checkpoint");
    assert_eq!((durable.through, born.value.recorded()), (newest.through, Lsn(0)), "the successor's own log is new");
    let woken = wake_db(&cell, &handle, successor).await;
    assert_eq!(woken.head().meta.succeeds_loss(), Some(DATABASE.into_bytes()));
    assert_eq!(cell.storage.loss_links([DATABASE]).await.unwrap(), [(DATABASE, successor)].into(),
        "the successor's manifest records its DeclaredLoss birth, and the lost database's lists it as a child");
    assert_eq!(super::visible_docs(&woken).await, 2, "the successor inherits the newest durable root, not the parked one");

    cell.lose(rtdb_fold_persisted::durable_roots::birth_object_path(successor).unwrap().key()).await;
    assert_eq!(cell.storage.loss_links([DATABASE]).await.unwrap(), [(DATABASE, successor)].into(),
        "the loss link outlives the successor's birth root, which retires like any other");
}

#[tokio::test]
async fn a_loss_successor_keeps_its_inherited_floor_after_prefix_disposal_and_refuses_when_missing() {
    use rtdb_reclaim_ledger::seal_archive::Archive;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the loss")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let newest = cell.storage.newest_root(DATABASE).await.unwrap().unwrap();
    let RootBasis::Checkpoint(durable) = crate::pipeline::test_support::root_object_at(cell.store.as_ref(), DATABASE, newest.through).await.basis
    else { panic!("a flush root object carries its checkpoint") };

    let successor = Uuid::from_u128(0x3004);
    let cold = cell.storage.reader_state(DATABASE).await.unwrap().forks().fork_lost(&handle, &durable, successor, Timestamp(1_000), None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    let successor_log = handle.sibling(successor);
    successor_log.create(cold.root.clone()).await.unwrap();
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
    assert!(dropped(successor_log.segments().read(&s1, s1.genesis.base, 1).await));
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", successor, logkeeper_contract::Replication::Standard);
    assert!(archive.birth().await.unwrap().is_some(), "the loss birth was archived before prefix disposal");

    let observed = successor_log.observe_head().await.unwrap();
    let (floor, proof) = second.fork_history().restore_floor(&successor_log, &observed).await.unwrap();
    assert_eq!(floor.position, newest.through.0);
    assert_eq!(proof, Some(rtdb_history::lineage::restore::RestoreCutProof::DeclaredLoss));

    let manifest = rtdb_blob::key::ObjectKey::new(format!("{}/manifest", rtdb_reclaim_ledger::receipt_seals::prefix("test", successor).unwrap())).unwrap();
    cell.lose(&manifest).await;
    assert!(archive.birth().await.unwrap().is_none());
    let refused = second.fork_history().restore_floor(&successor_log, &observed).await.unwrap_err();
    assert_eq!(refused.code.name, crate::BIRTH_EVIDENCE_MISSING);
}

/// The archive's account of a segment that its park or roll archived.
async fn archived(
    cell: &Cell, log: &DatabaseLog, segment: &SegmentRef, through: Lsn,
) -> rtdb_value::error::Result<rtdb_reclaim_ledger::seal_archive::KeptRecords> {
    use rtdb_reclaim_ledger::seal_archive::{Archive, SegmentRange};

    let units = cell.units();
    let range = SegmentRange { first: segment.genesis.base, last: through, segment: segment.id.0 };
    Archive::new(units.as_ref(), "test", log.database(), log.verifier.now().replication())
        .kept(range).await?.ok_or_else(rtdb_log::no_writer)
}

/// The root of the park answers a recovery. The frames answer everyone else, so they stay while the archive lacks them.
#[tokio::test]
async fn a_parked_segment_stays_while_the_archive_lacks_its_records() {
    let cell = Cell::new();
    let world = Mem::new();
    let (log, cold) = born(&cell, &world).await;
    let mut writer = wake(&cell, &log, cold).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    // The second segment holds no birth, so only the archive's account can refuse.
    let mut writer = wake(&cell, &log, cold).await;
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    let segment = writer.db_log.seat().unwrap().segment();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let coverage = cold.value.checkpoint().unwrap();
    assert!(archived(&cell, &log, &segment, coverage.through).await.is_ok());

    let manifest = rtdb_blob::key::ObjectKey::new(format!("{}/manifest", rtdb_reclaim_ledger::receipt_seals::prefix("test", DATABASE).unwrap())).unwrap();
    cell.lose(&manifest).await;
    let refused = writer.write_view().drop_parked_history(&log, &segment, coverage).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::PARK_TAIL_RETAINED);
    assert!(world.holds_key(segment.id));
    assert_eq!(log.segments().read(&segment, segment.genesis.base, 1).await.unwrap().records.len(), 1);

    // The next writer opens all the same, and the segment stays.
    let _next = wake(&cell, &log, cold).await;
    assert!(world.holds_key(segment.id));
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

    let manifest = rtdb_blob::key::ObjectKey::new(format!("{}/manifest", rtdb_reclaim_ledger::receipt_seals::prefix("test", CHILD).unwrap())).unwrap();
    cell.lose(&manifest).await;
    let coverage = cold.value.checkpoint().unwrap();
    let basis = writer.write_view().trim_basis(&child, rtdb_reclaim_ledger::collection::TrimEvidence::Parked(coverage.clone()), &[]).await.unwrap();
    let refused = writer.write_view()
        .puncture_segment_records(&child, &genesis, coverage.through, &basis, &[])
        .await
        .unwrap_err();
    assert_eq!(refused.code.name, crate::BIRTH_EVIDENCE_MISSING);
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

    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)), "a lost member rolls in place");
    let units = cell.units();
    let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(units.as_ref(), "test", DATABASE, logkeeper_contract::Replication::Standard);
    let witness = archive.cut(degraded.genesis.base).await.unwrap().unwrap().witness;
    assert_eq!(witness.genesis, degraded.genesis);
    assert!(Arc::ptr_eq(&seat, &writer.db_log.seat().unwrap().writer), "the same seat writes on");
    assert_ne!(segment(&handle).await.id, degraded.id, "onto a fresh segment");
    assert!(!log.holds_key(degraded.id) && writer.db_log.seat().unwrap().stand().tail.is_empty(),
        "the degraded segment retires below the roll's boundary root at once");
    assert!(!writer.seat_status().needs_reseal());
    writer.apply_transaction(&put(2, 2, "after the roll")).await.unwrap();
    assert_eq!(super::visible_docs(&writer).await, 2);
}

/// A reader opens on a head that was read before the segment was replaced. Its root lies below the acknowledged commit, so it
/// refuses, and the head read again holds the commit. A roll of the same writer does this as well as a successor.
#[tokio::test]
async fn a_reader_whose_segment_was_replaced_refuses_and_never_ends_at_its_root() {
    for takeover in [false, true] {
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let mut writer = wake(&cell, &handle, cold).await;
        let named = handle.head().await.unwrap();
        let acknowledged = writer.apply_transaction(&put(1, 1, "acknowledged")).await.unwrap().basis;
        let reader = cell.storage.reader_state_at_head(handle.clone(), named.clone(), cell.store.as_ref()).await.unwrap();
        assert_eq!(reader.head().cut().basis, acknowledged, "the segment still stands");

        if takeover {
            fail_over(&cell, &log, [2; 32]).await;
        } else {
            log.lose_member(segment(&handle).await.id);
            assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
        }
        let refused = cell.storage.reader_state_at_head(handle.clone(), named, cell.store.as_ref()).await
            .err().expect("the end of a replaced segment is not known");
        assert_eq!(refused.code, rtdb_log::errors::HEAD_MOVED);
        let current = handle.head().await.unwrap();
        let reader = cell.storage.reader_state_at_head(handle.clone(), current, cell.store.as_ref()).await.unwrap();
        assert!(reader.head().cut().basis.position() >= acknowledged.position());
        assert_eq!(super::visible_docs(&reader).await, 1);
    }
}

#[tokio::test]
async fn a_fenced_writer_never_rolls_in_place() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the fence")).await.unwrap();
    let fenced = segment(&handle).await;
    handle.fence(&fenced).await.expect("a fence of the writer's segment");
    assert!(writer.seat_status().needs_reseal());

    assert_eq!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::Fenced, "it seals onward by teardown");
    assert_eq!(segment(&handle).await.id, fenced.id, "the head is unchanged");
}

/// A roll whose fence check no quorum answered fails and leaves the writer seated, and its next roll goes ahead.
#[tokio::test]
async fn a_roll_whose_fence_check_is_unanswered_keeps_the_writer() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    let (keys, verifier) = log.roles();
    let handle = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before the roll")).await.unwrap();
    let degraded = segment(&handle).await;
    let epoch = writer.authority().unwrap();
    log.lose_member(degraded.id);

    faults.inject(LogCall::Query, WriteError::Definite(Refusal::Unreachable));
    assert!(writer.seat_lifecycle().roll().await.is_err(), "an unanswered check is no fence");
    assert_eq!(faults.pending(LogCall::Query), 0);
    assert_eq!(segment(&handle).await.id, degraded.id);
    assert_eq!(writer.authority().unwrap().epoch, epoch.epoch, "the writer keeps its tenure");
    writer.apply_transaction(&put(2, 2, "between the rolls")).await.unwrap();

    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
    assert_ne!(segment(&handle).await.id, degraded.id);
    assert_eq!(writer.authority().unwrap().epoch, epoch.epoch);
    assert_eq!(super::visible_docs(&writer).await, 2);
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
    assert!(dropped(handle.segments().read(&degraded, Lsn(1), 1).await));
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
async fn awake_fork_and_restore_refuse_a_publication_missing_from_the_root_inventory() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
    let at = writer.forks().fork_point(first.system_time).await.unwrap().at;
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).withdraw_root_register(DATABASE).await.unwrap();

    let retired = rtdb_fold_persisted::errors::BASIS_RETIRED.name;
    assert_eq!(writer.forks().retained_root(Some(at)).await.unwrap_err().code.name, retired);
    assert_eq!(writer.forks().fork_root(CHILD, ForkFrom::AsOf(first.system_time)).await.unwrap_err().code.name, retired);
    assert_eq!(writer.forks().fork_point(first.system_time).await.unwrap_err().code.name, retired);
    assert_eq!(writer.forks().restore_to(first.system_time).await.unwrap_err().code.name, retired);
    assert_eq!(super::visible_docs(&writer).await, 2);
    assert!(rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn parked_fork_restore_and_loss_refuse_a_checkpoint_missing_from_the_root_inventory() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let head = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let durable = head.value.checkpoint().unwrap();
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).withdraw_root_register(DATABASE).await.unwrap();

    let mut reader = cell.storage.reader_state(DATABASE).await.unwrap();
    let retired = rtdb_fold_persisted::errors::BASIS_RETIRED.name;
    assert_eq!(reader.forks().cold_fork_point(CHILD, ForkFrom::Head).await.unwrap_err().code.name, crate::errors::FORK_UNROOTED.name);
    assert_eq!(reader.forks().restore_cold(&handle, first.system_time, head.version).await.unwrap_err().code.name, retired);
    let refused = reader.forks().fork_lost(&handle, durable, CHILD, Timestamp(1_000), None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await;
    assert!(matches!(refused, Err(error) if error.code.name == retired));
    assert_eq!(handle.head().await.unwrap(), head);
    assert!(rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().is_empty());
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
    let basis = parent.forks().cold_fork_point(COPY, ForkFrom::AsOf(cut)).await.unwrap();
    assert_eq!(basis.witnessed_floor, writer.head().meta.witnessed_lo());
    let point = basis.point;
    assert_eq!(point.cap, Some(cut));
    assert_eq!(Lsn(point.at), sealed.value.recorded(), "the fork inherits the parked root");
    let edges = rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap();
    assert_eq!(edges[&rtdb_lineage::lineage::edge_key(COPY)].roots, [(point.at, point.root)], "the edge records the root its fork read");
    assert_eq!(parent.forks().cold_fork_point(COPY, ForkFrom::AsOf(cut)).await.unwrap().point.root, point.root, "a repeat keeps the edge");

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge(&cell.logs.observer(DATABASE), COPY).await.unwrap();
    assert!(!rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().is_empty(), "the copy may still be born");
    let rtdb_lineage::lineage::EdgeOwner::BirthAttempt { attempt, .. } = edges[&rtdb_lineage::lineage::edge_key(COPY)].owner;
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge_attempt(&cell.logs.observer(DATABASE), COPY, attempt, rtdb_value::lapse::WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(i64::MAX))).await.unwrap();
    assert!(rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().is_empty());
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

    let forked = writer.forks().shared_birth(CHILD, &basis, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked, None).await.unwrap();
    let born = handle.sibling(CHILD).create(forked.root.clone()).await.unwrap();
    assert_eq!(born.value.recorded(), Lsn(0), "the child's log begins at position 0");
    let mut child = wake_db(&cell, &handle, CHILD).await;
    assert_eq!(super::visible_docs(&child).await, 1, "the child reads the parent as of the cut");
    assert!(child.writes().tx_status(&rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok() && child.writes().tx_status(&rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_err());
    child.apply_transaction(&put(4, 4, "the child's own")).await.unwrap();
    assert_eq!(super::visible_docs(&child).await, 2);
}

#[tokio::test]
async fn an_unwoken_exact_fork_records_the_time_of_its_restore_floor() {
    use rtdb_fold_persisted::{durable_roots::put_birth_root, meta::DEFAULT_HISTORY_WINDOW};

    let cell = Cell::new();
    let handle = cell.logs.scoped_log(1, DATABASE);
    let empty = ColdImage::empty(DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = handle.create(empty.root).await.unwrap();
    let mut writer = wake(&cell, &handle, cold).await;
    cell.at(100);
    let first = writer.apply_transaction(&put(1, 1, "selected")).await.unwrap();
    cell.at(200);
    let later = writer.apply_transaction(&put(2, 2, "past the cut")).await.unwrap();
    let asked = Timestamp(first.system_time.0 + 1);
    assert!(later.system_time > asked);
    for (child, from) in [(CHILD, ForkFrom::AsOf(asked)), (super::SIBLING, ForkFrom::Position(first.basis.position()))] {
        let basis = writer.forks().fork_root(child, from).await.unwrap();
        let image = writer.forks().shared_birth(child, &basis, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
        put_birth_root(cell.store.as_ref(), child, &image, None).await.unwrap();
        let log = handle.sibling(child);
        log.create(image.root).await.unwrap();
        let observed = log.observe_head().await.unwrap();
        let reader = cell.storage.recorded_reader_state_at_head(log.clone(), observed.head.clone()).await.unwrap();
        let (floor, _) = reader.fork_history().restore_floor(&log, &observed).await.unwrap();
        assert_eq!((floor.position, floor.time_micros), (first.basis.position(), Some(first.system_time.0)));
        assert_eq!(observed.cut.time_micros, floor.time_micros, "{from:?}");
        let mut stale = observed;
        let Head::Sealed { cut, .. } = &mut stale.head.value else { unreachable!() };
        cut.opaque_root_digest = [9; 32];
        assert!(reader.fork_history().restore_floor(&log, &stale).await.is_err());
    }
}

#[tokio::test]
async fn an_as_of_fork_between_writes_signs_the_recorded_time_and_reads_at_the_requested_cap() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let asked = Timestamp(first.system_time.0 + 5);
    log.set_time(asked.0 + 10);
    cell.at(asked.0 + 10);
    let next = writer.apply_transaction(&put(2, 2, "after")).await.unwrap();
    assert!(next.system_time > asked);
    let basis = writer.forks().fork_root(CHILD, ForkFrom::AsOf(asked)).await.unwrap();
    assert_eq!(basis.point.cap, Some(asked));
    assert_eq!(basis.exact(), Some((first.basis.version(), first.system_time)));
    let image = writer.forks().shared_birth(CHILD, &basis, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &image, None).await.unwrap();
    handle.sibling(CHILD).create(image.root).await.unwrap();
    let child = wake_db(&cell, &handle, CHILD).await;
    assert_eq!(super::visible_docs(&child).await, 1);
    assert_eq!(child.head().meta.inherited_cap(first.basis.version()).unwrap().system_time, asked);
    assert_eq!(child.state().forked.unwrap().1.cap, Some(first.system_time));
    let child_log = handle.sibling(CHILD);
    let head = child_log.head().await.unwrap();
    let replayed = cell.storage.reader_state_at_head(child_log, head, cell.store.as_ref()).await.unwrap();
    assert_eq!(super::visible_docs(&replayed).await, 1);
    assert_eq!(replayed.head().meta.inherited_cap(first.basis.version()).unwrap().system_time, asked);
    assert_eq!(replayed.state().forked.unwrap().1.cap, Some(first.system_time));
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
        let forked = cell.storage.reader_state(DATABASE).await.unwrap()
            .forks().fork_cold(child, from, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), child, &forked, None).await.unwrap();
        handle.sibling(child).create(forked.root.clone()).await.unwrap();
        let mut woken = wake_db(&cell, &handle, child).await;
        assert_eq!(super::visible_docs(&woken).await, 1, "{from:?} reads the parked root as of the cut");
        assert!(woken.writes().tx_status(&rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok() && woken.writes().tx_status(&rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_err());
    }
}

#[tokio::test]
async fn fork_birth_open_and_unflushed_loss_require_the_registered_birth() {
    use rtdb_fold_persisted::durable_roots::{put_birth_root, put_unflushed_loss_successor};

    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let picked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let birth = writer.forks().shared_birth(CHILD, &picked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    let child = parent.sibling(CHILD);
    rtdb_lineage::lineage_secrets::write_birth(cell.store.as_ref(), CHILD, DATABASE).await.unwrap();
    let head = child.create(birth.root.clone()).await.unwrap();
    let retired = rtdb_fold_persisted::errors::BASIS_RETIRED.name;
    let refused = cell.storage.recorded_reader_state_at_head(child.clone(), head.clone()).await;
    assert!(matches!(refused, Err(error) if error.code.name == retired));

    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    use rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth;
    let admitted = RegisteredForkBirth::require_image(cell.store.as_ref(), CHILD, &birth).await.unwrap();
    assert_eq!(admitted.image(), &birth);
    let refused = RegisteredForkBirth::require_image(cell.store.as_ref(), CHILD, &ColdImage { basis: RootBasis::Empty, ..birth.clone() }).await.unwrap_err();
    assert_eq!(refused.code.name, retired);
    let refused = RegisteredForkBirth::require_image(cell.store.as_ref(), CHILD, &ColdImage { root: birth.root.slice(..birth.root.len() - 1), ..birth.clone() })
        .await.unwrap_err();
    assert_eq!(refused.code.name, retired);
    let reader = cell.storage.recorded_reader_state_at_head(child, head).await.unwrap();
    assert_eq!(super::visible_docs(&reader).await, 1);
    rtdb_lineage::lineage::withdraw_birth_root(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();
    let witnessed = rtdb_log::KeeperTime::new(&parent.sibling(CHILD)).witness().await.unwrap();
    let refused = put_unflushed_loss_successor(cell.store.as_ref(), CHILD, COPY, witnessed, None).await;
    assert!(matches!(refused, Err(error) if error.code.name == retired));
    assert!(rtdb_fold_persisted::durable_roots::birth_object(cell.store.as_ref(), COPY).await.unwrap().is_none());
}

/// Unrun. An attempt stops between the admission of its birth and the birth object, and the parent publishes another root. The
/// retry is born on the root that the register names, from an awake parent and from a parked one. Another child takes the newest.
#[tokio::test]
async fn a_retry_is_born_on_the_root_of_its_admitted_birth() {
    use rtdb_lineage::lineage::{self, Birth, BornOn, Inherits, NamedRoot};
    let terms = || rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]));
    let window = rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW;
    for parked in [false, true] {
        let cell = Cell::new();
        let log = Mem::new();
        let (parent, cold) = born(&cell, &log).await;
        let mut writer = wake(&cell, &parent, cold).await;
        writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
        let store = cell.store.as_ref();
        let from = ForkFrom::Position(writer.head().cut().basis.position());
        let first = writer.forks().fork_root(CHILD, from).await.unwrap();
        let (version, time) = first.exact().unwrap();
        rtdb_lineage::lineage_secrets::write_birth(store, CHILD, DATABASE).await.unwrap();
        lineage::reference_birth_root(store, DATABASE, CHILD, first.point.at, first.point.root).await.unwrap();
        let root = NamedRoot { owner: DATABASE, at: first.point.at, digest: first.point.root };
        lineage::record_child(store, DATABASE, CHILD, Birth::fork(version.0, Some(time.0), None), None,
            BornOn { source: Inherits::Root(root), borrowed: Some(root) }).await.unwrap();

        writer.apply_transaction(&put(2, 2, "later")).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
        let mut asked = if parked {
            let parked = writer.seat_lifecycle().park_cold().await.unwrap();
            writer.seat_lifecycle().seal_parked(parked).await.unwrap();
            cell.storage.reader_state(DATABASE).await.unwrap()
        } else {
            writer
        };
        let (retry, other) = if parked {
            (asked.forks().cold_fork_point(CHILD, from).await.unwrap(), asked.forks().cold_fork_point(COPY, from).await.unwrap())
        } else {
            (asked.forks().fork_root(CHILD, from).await.unwrap(), asked.forks().fork_root(COPY, from).await.unwrap())
        };
        assert_eq!((retry.point.at, retry.point.root), (first.point.at, first.point.root));
        assert_ne!((other.point.at, other.point.root), (first.point.at, first.point.root), "the parent published another root");
        let image = asked.forks().shared_birth(CHILD, &retry, window, None, terms()).await.unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store, CHILD, &image, None).await.unwrap();
        assert!(rtdb_fold_persisted::durable_roots::born_object(store, CHILD).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn a_paused_fork_cannot_borrow_a_replacement_pin_or_publish_below_a_new_fence() {
    use rtdb_lineage::lineage;
    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let window = rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW;
    let store = cell.store.as_ref();
    let picked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let image = writer.forks().shared_birth(CHILD, &picked, window, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    assert!(writer.forks().shared_birth(COPY, &picked, window, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.is_err());
    lineage::open_birth_edge(store, DATABASE, CHILD, 10, Uuid::from_u128(711), i64::MAX, None).await.unwrap();
    assert!(writer.forks().shared_birth(CHILD, &picked, window, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.is_err());
    let replacement = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    assert!(writer.forks().fork_root(CHILD, ForkFrom::Position(u64::MAX)).await.is_err());
    writer.forks().shared_birth(CHILD, &replacement, window, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    lineage::fence_forks(store, DATABASE, u64::MAX).await.unwrap();
    let retired = Kind::Conflict(rtdb_value::error::ConflictKind::EraseRetired);
    let lost = writer.forks().fork_lost(&parent, &picked.parent, COPY, picked.birth_time, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await;
    assert!(matches!(lost, Err(error) if error.code.kind == retired));
    let refused = rtdb_fold_persisted::durable_roots::put_birth_root(store, CHILD, &image, None).await.unwrap_err();
    assert_eq!(refused.code.kind, Kind::Conflict(rtdb_value::error::ConflictKind::EraseRetired));
    assert!(rtdb_fold_persisted::durable_roots::birth_object(store, CHILD).await.unwrap().is_none());
    assert!(!lineage::has_child(store, DATABASE, CHILD).await.unwrap());
}

#[tokio::test]
async fn a_fork_birth_cannot_register_a_source_root_removed_from_the_inventory() {
    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let picked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let window = rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW;
    let birth = writer.forks().shared_birth(CHILD, &picked, window, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_lineage::lineage::withdraw_edge(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).withdraw_root_register(DATABASE).await.unwrap();

    let retired = rtdb_fold_persisted::errors::BASIS_RETIRED.name;
    let refused = writer.forks().shared_birth(CHILD, &picked, window, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await;
    assert!(matches!(refused, Err(error) if error.code.name == retired));
    let refused = rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap_err();
    assert_eq!(refused.code.name, retired);
    assert!(rtdb_fold_persisted::durable_roots::birth_object(cell.store.as_ref(), CHILD).await.unwrap().is_none());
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
    let origin = cold_parent.forks().cold_fork_point(
        CHILD, ForkFrom::AsOf(first.system_time),
    ).await.unwrap();
    let row_reads_before_birth = cell.row_reads();
    let image = cold_parent.forks().shared_birth(
        CHILD, &origin, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
    ).await.unwrap();
    assert_eq!(cell.row_reads(), row_reads_before_birth, "O(1) zero-copy capped shared_birth opens no row unit");
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &image, None).await.unwrap();
    let child = parent.sibling(CHILD);
    let observed = child.create(image.root).await.unwrap();
    let lineage = cell.store.as_ref();
    assert!(rtdb_lineage::lineage::close_edge(lineage, DATABASE, CHILD).await.unwrap());
    assert!(rtdb_lineage::lineage::birth_root_reference(lineage, DATABASE, CHILD).await.unwrap().is_some());

    let reader = cell.storage.recorded_reader_state_at_head(child, observed).await.unwrap();
    assert_eq!(reader.recorded_census(None).await.unwrap(), expected);
}

#[tokio::test]
async fn an_exact_shared_fork_opens_with_its_historical_register_and_no_row_reads() {
    use rtdb_value::census::{CensusGroup, CensusRegister};

    let cell = Cell::new();
    let log = Mem::new();
    let (parent, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &parent, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "before the register edit")).await.unwrap();
    let expected = writer.head().meta.census_aggregate().clone();
    let replacement = CensusRegister::new(2, vec![CensusGroup { name: "all".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(Vec::new()) }]).unwrap();
    writer.edit_census_register(replacement).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();

    let mut cold_parent = cell.storage.reader_state(DATABASE).await.unwrap();
    let row_reads_before_fork = cell.row_reads();
    let image = cold_parent.forks().fork_cold(
        CHILD, ForkFrom::Exact { position: first.basis.position(), time: first.system_time }, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
    ).await.unwrap();
    assert_eq!(cell.row_reads(), row_reads_before_fork, "O(1) zero-copy exact fork opens no row unit");
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &image, None).await.unwrap();
    let child = parent.sibling(CHILD);
    let observed = child.create(image.root).await.unwrap();

    let reader = cell.storage.recorded_reader_state_at_head(child, observed).await.unwrap();
    assert_eq!(reader.recorded_census(None).await.unwrap(), expected);
}

#[tokio::test]
async fn a_restore_persists_its_census_for_cold_and_sealing_reads_without_row_reads() {
    use rtdb_fold_persisted::census::Aggregate;

    async fn assert_restored_census(reader: &WriterCore, kept: &Aggregate) {
        let actual = reader.recorded_census(None).await.unwrap();
        assert_eq!(actual.register(), kept.register());
        assert_eq!(actual.ungrouped(), kept.ungrouped());
        let head = reader.head();
        assert_eq!(Some(head.meta.census_fold().moment_time()), head.meta.last_restore_commit());
    }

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
    assert_restored_census(&reader, &expected).await;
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
    let restored = writer.forks().restore_to(first.system_time).await.unwrap();
    let roots_prefix = rtdb_fold_persisted::durable_roots::roots_prefix_key(DATABASE).unwrap();
    for object in cell.store.list(Some(&roots_prefix)).await.unwrap() {
        if let Some(through) = object.key.as_str().rsplit('/').next().and_then(|s| s.parse::<u64>().ok())
            && through > restored.at
        {
            cell.lose(&object.key).await;
        }
    }
    let hot = handle.head().await.unwrap();
    let (sealing, _writer) = seal_hot(&handle, hot.version).await;
    assert!(sealing.value.recorded().0 > restored.at);
    let row_reads = cell.row_reads();
    let reader = cell.storage.recorded_reader_state_at_head(handle, sealing).await.unwrap();
    assert_restored_census(&reader, &expected).await;
    assert_eq!(cell.row_reads(), row_reads, "the read opened no row unit");
}

#[tokio::test]
async fn a_register_edit_persists_its_census_for_cold_and_sealing_reads_without_row_reads() {
    use rtdb_value::census::{CensusGroup, CensusRegister};

    let replacement = CensusRegister::new(2, vec![CensusGroup { name: "all".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(Vec::new()) }]).unwrap();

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
    let roots_prefix = rtdb_fold_persisted::durable_roots::roots_prefix_key(DATABASE).unwrap();
    for object in cell.store.list(Some(&roots_prefix)).await.unwrap() {
        if let Some(through) = object.key.as_str().rsplit('/').next().and_then(|s| s.parse::<u64>().ok())
            && through > before_through
        {
            cell.lose(&object.key).await;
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
    assert_eq!(refused.code.name, "rtdb/history-window");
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
        pool: handle.db.pool.name.as_str().into(), cell: handle.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let target = rtdb_value::coord::TerminalCut {
        position: first.basis.position(), time_micros: Some(first.system_time.0),
    };
    let mut restorer = cell.storage.reader_state(DATABASE).await.unwrap();
    let refused = restorer.forks().restore_cold_cut(&handle, target, parked.version, scope, None, None).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::CUT_RETIRED);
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

/// A recovery bucket in memory that keeps what was shipped, by name, and the name of each object that was sent.
#[derive(Clone, Default)]
struct Shipped(
    Arc<std::sync::Mutex<std::collections::BTreeMap<rtdb_blob::key::ObjectKey, bytes::Bytes>>>,
    Arc<std::sync::Mutex<Vec<rtdb_blob::key::ObjectKey>>>,
);

impl Shipped {
    fn take(&self) -> std::collections::BTreeMap<rtdb_blob::key::ObjectKey, bytes::Bytes> { std::mem::take(&mut *self.0.lock().unwrap()) }

    fn take_sent(&self) -> Vec<rtdb_blob::key::ObjectKey> { std::mem::take(&mut *self.1.lock().unwrap()) }
}

#[async_trait::async_trait]
impl rtdb_unit_store::unit_store::RecoveryCopies for Shipped {
    fn bucket_name(&self) -> &str { "recovery" }

    async fn ship(&self, key: &rtdb_blob::key::ObjectKey, sealed: bytes::Bytes) -> rtdb_blob::error::Result<()> {
        self.1.lock().unwrap().push(key.clone());
        if *self.0.lock().unwrap().entry(key.clone()).or_insert_with(|| sealed.clone()) == sealed { return Ok(()); }
        Err(rtdb_blob::error::Error::ConflictingObject(key.to_string()))
    }

    async fn read(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<Option<bytes::Bytes>> { Ok(self.0.lock().unwrap().get(key).cloned()) }

    async fn retire(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<()> {
        self.0.lock().unwrap().remove(key);
        Ok(())
    }
}

#[tokio::test]
async fn a_recovery_point_that_misses_a_damaged_object_ships_the_others_and_names_it_instead_of_its_root() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    parked_with_two_rows(&cell, &handle, cold).await;
    let shipped = Shipped::default();
    let passes = cell.passes.clone().shipping_to(shipped.clone());
    let pass = Reclamation::over(&passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    pass.collect_db(&handle).await.unwrap();
    let whole = shipped.take();
    let root = |key: &rtdb_blob::key::ObjectKey| rtdb_fold_persisted::durable_roots::root_key_identity(DATABASE, key).is_some();
    assert_eq!(whole.keys().filter(|key| root(key)).count(), 1, "the root object says that the point is complete");
    let object = whole.keys().find(|key| key.as_str().starts_with("~objects/")).expect("the root reaches a file").clone();

    // Another node's pass remembers none of what this one sent.
    let elsewhere = cell.passes.clone().shipping_to(shipped.clone());
    let pass = Reclamation::over(&elsewhere, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    let mut damaged = whole[&object].to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    cell.plant(&object, damaged.into()).await;
    let refused = pass.collect_db(&handle).await.unwrap_err();
    assert_eq!(refused.code, rtdb_erasure::errors::RECOVERY_POINT_INCOMPLETE);
    assert_eq!(refused.context["missing"], serde_json::json!(1));
    assert_eq!(refused.context["objects"], serde_json::json!({ object.as_str(): "rtdb.storage/corrupt-unit" }));
    let mut others = whole.clone();
    others.retain(|key, _| key != &object && !root(key));
    assert_eq!(shipped.take_sent().len(), whole.len() + others.len());
    pass.collect_db(&handle).await.unwrap_err();
    assert_eq!(shipped.take_sent(), [], "what this process saw arrive is not sent by each pass");
    assert_eq!(shipped.take(), others);

    cell.plant(&object, whole[&object].clone()).await;
    let third = cell.passes.clone().shipping_to(shipped.clone());
    Reclamation::over(&third, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&handle).await.unwrap();
    assert_eq!(shipped.take(), whole);
}

#[tokio::test]
async fn a_pass_sends_only_what_the_last_complete_recovery_point_does_not_hold() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;
    let shipped = Shipped::default();
    let passes = cell.passes.clone().shipping_to(shipped.clone());
    let pass = Reclamation::over(&passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    pass.collect_db(&handle).await.unwrap();
    let first = shipped.take_sent();
    assert!(first.iter().any(|key| key.as_str().starts_with("~objects/")));
    pass.collect_db(&handle).await.unwrap();
    assert_eq!(shipped.take_sent(), [], "nothing changed");

    let mut writer = wake(&cell, &handle, sealed).await;
    writer.apply_transaction(&put(3, 3, "a new file")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    pass.collect_db(&handle).await.unwrap();
    let second = shipped.take_sent();
    assert!(second.iter().any(|key| rtdb_fold_persisted::durable_roots::root_key_identity(DATABASE, key).is_some()));
    assert!(second.iter().all(|key| !first.contains(key)), "{second:?}");
}

/// Forks `CHILD` from `DATABASE`'s sealed head while a collection pass of `DATABASE` runs, collects everything once
/// the grace has passed, and wakes the child.
async fn fork_racing_a_pass(cell: &Cell, handle: &DatabaseLog) -> WriterCore {
    let mut parent = cell.storage.reader_state(DATABASE).await.unwrap();
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    let mut forks = parent.forks();
    let (forked, pass) = bijection_effects::join2(
        forks.fork_cold(CHILD, ForkFrom::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))),
        reclamation.collect_db(handle),
    ).await;
    let forked = forked.unwrap();
    pass.unwrap();
    cell.at(10 + 60_000_005);
    super::collect_all(cell).await;

    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked, None).await.unwrap();
    handle.sibling(CHILD).create(forked.root.clone()).await.unwrap();
    wake_db(cell, handle, CHILD).await
}

#[tokio::test]
async fn a_collection_pass_racing_a_fork_keeps_every_file_the_childs_root_names() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    parked_with_two_rows(&cell, &handle, cold).await;

    let child = fork_racing_a_pass(&cell, &handle).await;
    assert_eq!(super::visible_docs(&child).await, 2, "the files flushed before the pass and at the park are both there");
}

#[tokio::test]
async fn a_collection_pass_racing_a_fork_with_its_edge_but_no_root_yet_deletes_nothing_that_root_names() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;
    let ColdRoot::Root(parked) = image_of(&cell, DATABASE, &sealed).await.decode().unwrap() else { panic!("a parked root") };
    let newest = Some((parked.root_publish.through.0, parked.root_publish.root));
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, newest).await.unwrap();
    let pending = &rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap()[&rtdb_lineage::lineage::edge_key(CHILD)];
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
    let inherited = writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();
    fork_parked(&cell, &handle, DATABASE, CHILD).await;
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();

    // The parent moves on and nothing of its own names the root the child was born on.
    let mut writer = wake(&cell, &handle, sealed).await;
    writer.apply_transaction(&put(2, 2, "after the fork")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).withdraw_root_register(DATABASE).await.unwrap();
    for db in [DATABASE, CHILD] {
        Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&handle.sibling(db)).await.unwrap();
    }

    use rtdb_fold_persisted::durable_roots::retained::{RegisteredForkBirth, RegisteredRetainedRoot};
    let birth = RegisteredForkBirth::current(cell.store.as_ref(), CHILD).await.unwrap().unwrap();
    let fork = birth.fork();
    assert_eq!(RegisteredRetainedRoot::require(cell.store.as_ref(), DATABASE, Lsn(fork.at), fork.root)
        .await.unwrap_err().code, rtdb_fold_persisted::errors::BASIS_RETIRED);
    let log = handle.sibling(CHILD);
    let observed = log.observe_head().await.unwrap();
    let child = cell.storage.recorded_reader_state_at_head(log.clone(), observed.head.clone()).await.unwrap();
    let (floor, _) = child.fork_history().restore_floor(&log, &observed).await.unwrap();
    assert_eq!(floor.position, child.head().meta.inherited_birth_version().unwrap().0);
    assert_eq!(floor.time_micros, Some(inherited.system_time.0));
    let child = wake_db(&cell, &handle, CHILD).await;
    let observed = log.observe_head().await.unwrap();
    let (signed, proof) = child.fork_history().restore_floor(&log, &observed).await.unwrap();
    assert!(proof.is_some());
    assert_eq!((signed.position, signed.time_micros), (floor.position, floor.time_micros));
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
    rtdb_value::timestamp::Timestamp(database.seat.witnessed.latest_safe_lower().unwrap().as_micros())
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
async fn a_wall_clock_that_falls_back_makes_no_pause_longer() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.options.wall = rtdb_effects::manual::FixedWall::at_micros(900_000_000_000);
    writer.bound_seed.restart();
    writer.bound_reclaim.restart();
    writer.row_expiry.arm(500);
    writer.defer_bound_seed();
    writer.defer_bound_reclaim();
    writer.defer_row_expiry();
    writer.options.wall = rtdb_effects::manual::FixedWall::at_micros(1_000);
    for delay in [writer.bound_seed_delay(), writer.bound_reclaim_delay(), writer.row_expiry_delay()] {
        assert!(delay.unwrap() <= Duration::from_secs(1));
    }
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

    // The keepers read 1_000 and 1_500, so the witness straddles not_before = 1_200: lo < N must refuse window-pending
    // with retry_after = N - lo, leaving log head and receipt ledger untouched.
    let pending = writer.apply_transaction(&request).await.unwrap_err();
    assert_eq!(pending.code.name, "rtdb/window-pending");
    assert_eq!(pending.category(), AnomalyCategory::Busy);
    assert_eq!(pending.retry_after(), Some(std::time::Duration::from_micros(200 + CLOCK_BOUND as u64)));
    assert_eq!(writer.db_log.head().await.unwrap(), head_before);
    assert_eq!(
        writer.writes().tx_status(&request.key).await.unwrap_err().code.name,
        "rtdb/unknown-transaction"
    );

    // Once lo reaches 1_200, the same key commits with t >= hi >= lo >= N.
    log.set_time(1_200 + CLOCK_BOUND);
    let applied = writer.apply_transaction(&request).await.unwrap();
    assert!(matches!(&applied.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then));
    assert!(applied.system_time >= Timestamp(1_700 + CLOCK_BOUND));
    assert!(applied.system_time >= Timestamp(1_200));

    // Durable ledger lookup runs before the window check: a retry of the durable key replays,
    // and a different body under the same key conflicts.
    let replayed = writer.apply_transaction(&request).await.unwrap();
    assert_eq!(replayed, Receipt { replayed: true, ..applied });
    let mut conflicting = put(1, 2, "different-body");
    conflicting.window.not_before = Some(Timestamp(1_200));
    assert_eq!(writer.apply_transaction(&conflicting).await.unwrap_err().code.name, "rtdb/idempotency-key");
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
    assert_eq!(second.state().witnessed.as_ref().map(|witness| witness.safe_lower_us()), Some(1_000));
    assert_eq!(witnessed_lower(&second).await, rtdb_value::timestamp::Timestamp(1_000));
}

fn before(key: u8, id: i64, deadline: i64) -> GuardedWrite {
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
    assert!(first.state().witnessed.as_ref().is_some_and(|witness| witness.safe_lower_us() < 1_500), "the terminal folded the original's witness");

    log.set_time(5_000);
    let (second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(super::visible_docs(&second).await, 1);
}

#[tokio::test]
async fn a_before_t_write_is_applied_and_replays_when_the_keeper_allows_one_append() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(1_000);
    log.limit_appends(KEY, 1);
    let request = before(1, 1, 1_500);
    let committed = first.apply_transaction(&request).await.unwrap();
    assert!(committed.system_time < Timestamp(1_500));
    assert_eq!(super::visible_docs(&first).await, 1);

    log.set_time(5_000);
    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    let replayed = second.apply_transaction(&request).await.unwrap();
    assert_eq!(replayed, rtdb_tx::transact::Receipt { replayed: true, ..committed });
    assert_eq!(super::visible_docs(&second).await, 1);
}

#[tokio::test]
async fn a_write_after_a_failed_apply_refuses_for_want_of_a_writer() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_fault = Some(Anomaly::from_code(rtdb_value::error::Code::new("test/apply", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "The entry does not apply"));
    let interrupted = first.apply_transaction(&put(1, 1, "acknowledged, not applied")).await.unwrap_err();
    assert_eq!(interrupted.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
    assert_eq!(interrupted.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
    assert_eq!(interrupted.context["cause"], "test/apply");
    assert!(first.seat.phase.prefix().is_none());
    first.boundary_root_pending(&interrupted);
    assert_eq!(cell.incidents.count(crate::incidents::BOUNDARY_ROOT_PENDING_TOTAL), 0);
    assert_eq!(first.apply_transaction(&put(2, 2, "after")).await.unwrap_err().code.name, "rtdb/no-writer");
}

#[tokio::test]
async fn a_fork_with_a_birth_window_out_of_bounds_is_refused_before_its_edge_opens() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "parent")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked.clone()).await.unwrap();

    let mut parent = cell.storage.reader_state(DATABASE).await.unwrap();
    for window in [Duration::ZERO, rtdb_history::history_pin::MAX_HISTORY_WINDOW + Duration::from_micros(1)] {
        let refused = parent.forks().fork_cold(OTHER, ForkFrom::Head, window, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb.multi/history-window");
    }
    assert!(!rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().contains_key(&rtdb_lineage::lineage::edge_key(OTHER)),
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
    let root_published = rtdb_fold_persisted::durable_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().expect("a root").through;

    writer.apply_transaction(&put(3, 3, "unpublished")).await.unwrap();
    log.limit_appends(KEY, 2);
    writer.flush_writer().flush().await.expect_err("the crash: the cut's FlushCut and Publish records commit, its RootPublish does not");
    let orphan = rtdb_fold_persisted::durable_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().expect("a root").through;
    assert!(orphan > root_published, "the root object was written ahead of its RootPublish");

    let page = handle.segments().read(&segment(&handle).await, newest.at, 1).await
        .expect("the newest committed RootPublish is still in the log: no trim went past it");
    assert_eq!(page.records.first().map(|(at, _)| *at), Some(newest.at));
}

/// The checkpoint that proves the end of a parked head, to forge.
fn proof_checkpoint(head: &mut Head) -> Option<&mut Checkpoint> {
    match head {
        Head::Sealed { proof: DurablePoint::Checkpoint(checkpoint), .. } => Some(checkpoint),
        _ => None,
    }
}

/// A parked head whose sealed checkpoint's certificate keeps one reply: a minority, which only a declared loss may record.
fn forged_minority(mut head: Head) -> Head {
    if let Some(Checkpoint { evidence: CheckpointEvidence::Sealed { fence_certificate, .. }, .. }) = proof_checkpoint(&mut head) {
        fence_certificate.replies.truncate(1);
    }
    head
}

/// A parked head stripped of the proof its seal recorded: an `Empty` one, which admits only position zero.
fn stripped(mut head: Head) -> Head {
    if let Head::Sealed { proof, .. } = &mut head { *proof = DurablePoint::Empty; }
    head
}

/// A parked head whose proof names another position than the one it records.
fn mismatched(mut head: Head) -> Head {
    if let Some(checkpoint) = proof_checkpoint(&mut head) {
        checkpoint.through = Lsn(checkpoint.through.0 + 1);
    }
    head
}

/// Whether nothing is lost between `point` and a segment that starts at `base`.
fn reaches(point: &ColdImage, base: Lsn) -> bool { base.0 <= point.through.0 + 1 }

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
        let mut forged = log.clone();
        forged.set_fixture_head_reads(Arc::new(Forged { inner: Arc::clone(log.head_reads()), forge, heads: Arc::default() }));
        forged
    }
}

impl HeadReads for Forged {
    fn head<'a>(&'a self, log: &'a LogRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> {
        Box::pin(async move {
            self.heads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(self.inner.head(log).await?.map(|mut read| {
                read.value = (self.forge)(read.value);
                read
            }))
        })
    }
    fn fresh<'a>(&'a self, log: &'a LogRef) -> BoxFuture<'a, ReadResult<Fresh>> {
        Box::pin(async move {
            Ok(match self.inner.fresh(log).await? {
                Fresh::Settled(mut read) => {
                    read.value = (self.forge)(read.value);
                    Fresh::Settled(read)
                }
                hot => hot,
            })
        })
    }
    fn feed<'a>(&'a self, log: &'a LogRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Feed>> {
        self.inner.feed(log, from, max)
    }
}

pub(super) fn count_scope_heads(writer: &mut WriterCore) -> Arc<std::sync::atomic::AtomicUsize> {
    let mut seat = writer.db_log.seat().unwrap().clone();
    let heads = Arc::default();
    seat.log.set_fixture_head_reads(Arc::new(Forged { inner: Arc::clone(seat.log.head_reads()), forge: std::convert::identity, heads: Arc::clone(&heads) }));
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
    assert!(matches!(&sealed.value, Head::Sealed { proof: DurablePoint::Checkpoint(checkpoint), .. }
        if matches!(checkpoint.evidence, CheckpointEvidence::Sealed { .. })), "a park records the quorum that sealed it");
    (handle, sealed)
}

#[tokio::test]
async fn a_parked_head_passes_the_check_until_its_certificate_is_short_of_a_quorum() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    assert_eq!(rtdb_log::checked_head(&handle, &sealed.value), Ok(()));
    assert_eq!(rtdb_log::checked_head(&handle, &forged_minority(sealed.value)).unwrap_err().code, rtdb_log::errors::FENCE_CERTIFICATE,
        "a one-reply certificate on a parked head that declares no loss");
}

#[tokio::test]
async fn a_head_stripped_of_its_proof_or_on_a_mismatched_one_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    assert_eq!(rtdb_log::checked_head(&handle, &stripped(sealed.value.clone())).unwrap_err().code, rtdb_log::errors::FENCE_CERTIFICATE);
    assert_eq!(rtdb_log::checked_head(&handle, &mismatched(sealed.value)).unwrap_err().code, rtdb_log::errors::FENCE_CERTIFICATE);
    let forged = rtdb_log::FreshProbe::new(Forged::over(&handle, stripped));
    assert_eq!(forged.cut().await.unwrap_err().code, rtdb_log::errors::FENCE_CERTIFICATE, "a fresh read settled on a stripped head");
}

#[tokio::test]
async fn a_head_signed_by_identities_the_cell_ca_did_not_issue_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    // A verifier trusting none of the keys the cell's CA issued: a second world's would derive the same ones.
    let other = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::new(log.handle(KEY)), log.roles().0, Arc::new(TestIdentities::new()), rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    assert_eq!(rtdb_log::checked_head(&other, &sealed.value).unwrap_err().code, rtdb_log::errors::FENCE_CERTIFICATE);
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
    assert_eq!(refused.code, rtdb_log::errors::FENCE_CERTIFICATE);
    assert_eq!(handle.head().await.unwrap(), sealed, "nothing was sealed");
}

#[tokio::test]
async fn a_fresh_read_settled_on_a_minority_certificate_is_refused() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, _) = parked_on_a_quorum(&cell, &log).await;
    assert!(matches!(rtdb_log::FreshProbe::new(handle.clone()).cut().await.unwrap(), rtdb_log::FreshCut::Cold { .. }));
    let forged = rtdb_log::FreshProbe::new(Forged::over(&handle, forged_minority));
    assert_eq!(forged.cut().await.unwrap_err().code, rtdb_log::errors::FENCE_CERTIFICATE);
}

#[tokio::test]
async fn a_flushed_databases_durable_point_is_its_newest_checkpoint_and_the_root_it_names() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");

    let point = rtdb_fold_persisted::durable_roots::durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a birth root was written");
    let checkpoint = point.basis.own_checkpoint().expect("a flushed database's point is a checkpoint");
    assert_eq!(checkpoint.opaque_root_digest, root_digest(&point.root), "the root bytes are the ones its checkpoint names");
    assert_eq!(Some(checkpoint.clone()), rtdb_fold_persisted::durable_roots::newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap());
}

/// 13 N-R, C05-1, C05-2: a fork child is born from the parent's checkpoint `T` above an older checkpoint `c`. The
/// durable point a declared loss continues is `T`; when the listing no longer finds `T`'s root object, the point is
/// refused rather than placed at `c`, where the child would keep `(c, T]` that the loss successor lacks.
#[tokio::test]
async fn a_durable_point_never_falls_below_the_root_a_fork_child_was_born_from() {
    use rtdb_fold_persisted::durable_roots::{durable_point, newest_checkpoint};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "below the fork")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let below = newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().expect("a flushed checkpoint");
    writer.apply_transaction(&put(2, 2, "inherited by the child")).await.unwrap();
    let forked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    assert!(forked.parent.through > below.through, "the child is born above the older checkpoint");

    let point = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    let checkpoint = point.basis.own_checkpoint().expect("a flushed database's point is a checkpoint");
    assert_eq!(*checkpoint, forked.parent, "the point reaches the checkpoint the child was born from");

    cell.lose(&crate::pipeline::test_support::root_object_key_at(cell.store.as_ref(), DATABASE, forked.parent.through).await).await;
    assert!(newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().is_none_or(|listed| listed.through < forked.parent.through),
        "the listing alone would place the point below the child's birth");
    let refused = durable_point(cell.store.as_ref(), DATABASE).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::BASIS_UNRETAINED, "{refused:?}");
}

#[tokio::test]
async fn an_unflushed_bitemporal_fork_keeps_its_cut_across_successive_losses() {
    use rtdb_fold_persisted::durable_roots::{put_birth_root, put_unflushed_loss_successor};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "past the cut")).await.unwrap();
    let from = ForkFrom::Bitemporal {
        position: Some(first.basis.position()), system_time: Some(first.system_time), valid_time: Timestamp(75),
    };
    let origin = writer.forks().fork_root(CHILD, from).await.unwrap();
    let birth = writer.forks().shared_birth(CHILD, &origin, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    handle.sibling(CHILD).create(birth.root).await.unwrap();

    let ColdRoot::Fork(mut altered) = rtdb_fold_persisted::durable_roots::birth_object(cell.store.as_ref(), CHILD)
        .await.unwrap().unwrap().decode().unwrap() else { panic!("expected fork") };
    altered.cut = rtdb_fold_persisted::durable_roots::ForkCut::DeclaredLoss { lost: CHILD, inherited: None };
    let missing = ColdImage::of(&ColdRoot::Fork(altered), origin.basis()).unwrap();
    let error = put_birth_root(cell.store.as_ref(), COPY, &missing, None).await.unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::BASIS_RETIRED);

    let (mut lost, mut succeeded) = (CHILD, Vec::new());
    for successor in [Uuid::from_u128(0x3002), Uuid::from_u128(0x3003)] {
        let witnessed = rtdb_log::KeeperTime::new(&handle.sibling(lost)).witness().await.unwrap();
        let cold = put_unflushed_loss_successor(cell.store.as_ref(), lost, successor, witnessed, None).await.unwrap();
        handle.sibling(successor).create(cold.root.clone()).await.unwrap();
        let root = cold.opened().unwrap();
        let reopened = rtdb_tx::replay::Committed::from_cold(
            successor, writer.catalogs(), writer.options.adapter_receipt_retention, &root,
        ).await.unwrap();
        let meta = &reopened.transactions.head().meta;
        assert_eq!(meta.succeeds_loss(), Some(*lost.as_bytes()));
        assert_eq!(meta.inherited_birth_version(), Some(first.basis.version()));
        let cap = meta.inherited_cap(first.basis.version()).unwrap();
        assert_eq!((cap.system_time, cap.valid_time), (first.system_time, Some(Timestamp(75))));
        succeeded.insert(0, lost);
        let inherited: Vec<_> = meta.ancestors().iter().map(|ancestor| (Uuid::from_bytes(ancestor.database_id), ancestor.forked_at)).collect();
        let expected: Vec<_> = succeeded.iter().chain([&DATABASE]).map(|database| (*database, first.basis.position())).collect();
        assert_eq!(inherited, expected, "every lost database shares the original cut");
        lost = successor;
    }
}

#[tokio::test]
async fn a_never_flushed_fork_childs_loss_successor_adopts_its_fork_root_basis_and_is_born_of_the_loss() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let forked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let cold = writer.forks().shared_birth(CHILD, &forked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &cold, None).await.unwrap();
    let child = handle.sibling(CHILD).create(cold.root.clone()).await.unwrap();
    rtdb_lineage::lineage::close_edge(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();
    assert_eq!(child.value.cut(), Some(&cold.cut()), "a fork child is born parked");
    let child_root_basis = cold.basis.clone();

    let point = rtdb_fold_persisted::durable_roots::durable_point(cell.store.as_ref(), CHILD).await.unwrap().expect("a birth root was written");
    assert_eq!(point.basis, child_root_basis, "an unflushed fork child's point is its birth");

    let successor = Uuid::from_u128(0x3002);
    let witnessed = rtdb_log::KeeperTime::new(&handle.sibling(CHILD)).witness().await.unwrap();
    let cold = rtdb_fold_persisted::durable_roots::put_unflushed_loss_successor(cell.store.as_ref(), CHILD, successor, witnessed, None).await.unwrap();
    assert_eq!(cold.basis, child_root_basis, "the successor adopts the lost child's own `RootBasis::Fork`");
    let ColdRoot::Fork(fork) = cold.decode().unwrap() else { panic!("a fork child's successor is born on a fork root") };
    assert_eq!((fork.parent, fork.cut), (DATABASE, rtdb_fold_persisted::durable_roots::ForkCut::DeclaredLoss { lost: CHILD, inherited: None }),
        "it reads the fork parent's root, and serves once the lost child's End names it");
    handle.sibling(successor).create(cold.root.clone()).await.unwrap();
    assert_eq!(cell.storage.loss_links([CHILD]).await.unwrap(), [(CHILD, successor)].into(), "the successor is born of the loss");
    let parent = rtdb_lineage::lineage::lineage(cell.store.as_ref(), successor).await.unwrap().born_of.unwrap();
    assert_eq!(parent.t_birth_hi, Some(witnessed.upper()));
    let store = cell.store.as_ref();
    assert!(rtdb_lineage::lineage::edges(store, DATABASE).await.unwrap().is_empty(),
        "the fork parent never lists the successor as a child, so nothing would close an edge to it");
    assert_eq!(rtdb_lineage::lineage::birth_root_reference(store, DATABASE, successor).await.unwrap(),
        rtdb_lineage::lineage::birth_root_reference(store, DATABASE, CHILD).await.unwrap(), "the successor's own reference keeps the catalog");
    let listed = rtdb_lineage::lineage::family_edges(store, DATABASE, rtdb_lineage::lineage::FamilyEdges::Start, 128).await.unwrap();
    assert_eq!(listed.members, [CHILD], "the fork parent's family still lists whole");
}

/// F5-7 (P6-07, unrun). One attempt recorded the successor's parent and stalled before its birth object. The lost birth is
/// then released, and another attempt finds it gone and fails. The failed attempt sees no birth object, which proves
/// nothing: the recorded successor keeps the reference that both attempts share. Control: a successor that no attempt
/// admitted leaves no reference.
#[tokio::test]
async fn a_failed_birth_attempt_keeps_the_reference_of_a_successor_another_attempt_admitted() {
    use rtdb_fold_persisted::durable_roots::{birth_object, birth_object_path, put_birth_root, put_unflushed_loss_successor};
    use rtdb_lineage::lineage;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let forked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let birth = writer.forks().shared_birth(CHILD, &forked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    handle.sibling(CHILD).create(birth.root.clone()).await.unwrap();

    let store = cell.store.as_ref();
    let [admitted, unadmitted] = [0x3002, 0x3003].map(Uuid::from_u128);
    let witnessed = rtdb_log::KeeperTime::new(&handle.sibling(CHILD)).witness().await.unwrap();
    let successor = put_unflushed_loss_successor(store, CHILD, admitted, witnessed, None).await.unwrap();
    let reference = lineage::birth_root_reference(store, DATABASE, admitted).await.unwrap();
    assert!(reference.is_some());
    cell.lose(birth_object_path(admitted).unwrap().key()).await;
    lineage::withdraw_birth_root(store, DATABASE, CHILD).await.unwrap();

    let retired = rtdb_fold_persisted::errors::BASIS_RETIRED;
    assert_eq!(put_birth_root(store, admitted, &successor, Some(witnessed)).await.unwrap_err().code, retired);
    assert!(birth_object(store, admitted).await.unwrap().is_none());
    assert_eq!(lineage::birth_root_reference(store, DATABASE, admitted).await.unwrap(), reference);
    assert!(!lineage::refuse_birth(store, DATABASE, admitted).await.unwrap(), "the manifest already admitted the birth");
    assert_eq!(lineage::birth_root_reference(store, DATABASE, admitted).await.unwrap(), reference);

    assert_eq!(put_unflushed_loss_successor(store, CHILD, unadmitted, witnessed, None).await.unwrap_err().code, retired);
    assert_eq!(lineage::birth_root_reference(store, DATABASE, unadmitted).await.unwrap(), None);
}

#[tokio::test]
async fn an_unflushed_lost_forks_erase_still_hides_what_its_successor_inherits() {
    use rtdb_fold_persisted::durable_roots::{put_birth_root, put_unflushed_loss_successor};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut parent = wake(&cell, &handle, cold).await;
    parent.apply_transaction(&put(1, 1, "erased in the lost fork")).await.unwrap();
    parent.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    for child in [CHILD, COPY] {
        let forked = parent.forks().fork_root(child, ForkFrom::Head).await.unwrap();
        let birth = parent.forks().shared_birth(child, &forked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
        put_birth_root(cell.store.as_ref(), child, &birth, None).await.unwrap();
        handle.sibling(child).create(birth.root).await.unwrap();
    }

    let mut lost = wake_db(&cell, &handle, CHILD).await;
    cell.erase(&mut lost, &super::erase(3, 1)).await.unwrap();
    assert_eq!(super::visible_docs(&lost).await, 1);
    drop(lost);

    let successor = Uuid::from_u128(0x3002);
    let witnessed = rtdb_log::KeeperTime::new(&handle.sibling(CHILD)).witness().await.unwrap();
    let cold = put_unflushed_loss_successor(cell.store.as_ref(), CHILD, successor, witnessed, None).await.unwrap();
    handle.sibling(successor).create(cold.root).await.unwrap();
    let mut born = wake_db(&cell, &handle, successor).await;
    born.erasure_work().refresh_ledgers_now().await.unwrap();
    assert!(born.erasure_reader.reading().unwrap().mark().newest(*CHILD.as_bytes()).is_some(), "the lost fork's ledger is in its chain");
    assert_eq!(born.family_ancestors().unwrap(), [CHILD, DATABASE], "a fence the lost fork issued gates it");
    assert_eq!(super::visible_docs(&born).await, 1, "the acknowledged erase outlives the loss");
    born.apply_transaction(&put(4, 1, "written again")).await.unwrap();
    assert_eq!(super::visible_docs(&born).await, 2, "a later version of the row is the successor's own");

    let mut sibling = wake_db(&cell, &handle, COPY).await;
    sibling.erasure_work().refresh_ledgers_now().await.unwrap();
    assert_eq!(super::visible_docs(&sibling).await, 2, "a fork's erase reaches no sibling");
}

#[tokio::test]
async fn a_fork_child_whose_parent_root_object_cannot_be_read_is_refused_at_open() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let forked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let cold = writer.forks().shared_birth(CHILD, &forked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &cold, None).await.unwrap();
    let born = handle.sibling(CHILD).create(cold.root.clone()).await.unwrap();
    let parent = fork_parent(&cold);
    let child = handle.sibling(CHILD);
    let (won, writer) = seal_hot(&child, born.version).await;
    let first = writer.segment().clone();
    cell.lose(&crate::pipeline::test_support::root_object_key_at(cell.store.as_ref(), DATABASE, parent.through).await).await;

    let mut woken = cell.storage.writer_state(CHILD).await.unwrap();
    let refused = woken.seat_lifecycle().open_writer(Won { log: child.clone(), writer, version: won.version, root: cold.clone(), tail: Vec::new() })
        .await.unwrap_err();
    assert_eq!(refused.category(), rtdb_value::error::AnomalyCategory::NotFound, "{refused:?}");

    // The refused writer sealed its segment first, so the next one finds it as its tail.
    let (won, writer) = seal_hot(&child, won.version).await;
    let mut next = cell.storage.writer_state(CHILD).await.unwrap();
    let refused = next.seat_lifecycle().open_writer(Won { log: child, writer, version: won.version, root: cold, tail: vec![first] })
        .await.unwrap_err();
    assert_eq!(refused.category(), rtdb_value::error::AnomalyCategory::NotFound, "a second open checks the same basis: {refused:?}");
}

/// The first opening of a fork child seals a segment and stops before the genesis lands. The next one continues that empty
/// segment and writes the genesis there. Once it landed, an opening reads the parent's root object no more.
#[tokio::test]
async fn a_fork_child_whose_first_opening_wrote_nothing_is_born_on_the_next_segment() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let forked = writer.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let cold = writer.forks().shared_birth(CHILD, &forked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &cold, None).await.unwrap();
    let child = handle.sibling(CHILD);
    let born = child.create(cold.root.clone()).await.unwrap();
    let parent = fork_parent(&cold);
    let (stopped, writer) = seal_hot(&child, born.version).await;
    let first = writer.segment().clone();
    drop(writer);

    let (won, writer) = seal_hot(&child, stopped.version).await;
    let won = Won::failover(child.clone(), writer, cell.store.as_ref(), won).await.unwrap();
    assert_eq!(won.tail, vec![first], "the stopped opening left its segment, with no record on it");
    let mut next = cell.storage.writer_state(CHILD).await.unwrap();
    next.seat_lifecycle().open_writer(won).await.unwrap();
    next.apply_transaction(&put(2, 2, "own")).await.unwrap();
    assert_eq!(super::visible_docs(&next).await, 2);
    drop(next);

    cell.lose(&crate::pipeline::test_support::root_object_key_at(cell.store.as_ref(), DATABASE, parent.through).await).await;
    let served = child.head().await.unwrap();
    let (won, writer) = seal_hot(&child, served.version).await;
    let won = Won::failover(child, writer, cell.store.as_ref(), won).await.unwrap();
    let mut later = cell.storage.writer_state(CHILD).await.unwrap();
    later.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(super::visible_docs(&later).await, 2);
}

#[tokio::test]
async fn a_never_flushed_empty_databases_loss_successor_is_created_empty_and_born_of_the_loss() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, _) = born(&cell, &log).await;

    let point = rtdb_fold_persisted::durable_roots::durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a birth root was written");
    assert_eq!(point.basis, RootBasis::Empty);
    assert_eq!(point.decode().unwrap(), ColdRoot::Empty { window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])), lost: None, lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, census: rtdb_value::census::CensusRegister::ungrouped(), custody_edep: None });

    let successor = Uuid::from_u128(0x3003);
    let witnessed = rtdb_log::KeeperTime::new(&handle).witness().await.unwrap();
    let cold = rtdb_fold_persisted::durable_roots::put_unflushed_loss_successor(cell.store.as_ref(), DATABASE, successor, witnessed, None).await.unwrap();
    assert_eq!(cold.basis, RootBasis::Empty);
    assert_eq!(cold.decode().unwrap(), ColdRoot::Empty { window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])), lost: Some(DATABASE), lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, census: rtdb_value::census::CensusRegister::ungrouped(), custody_edep: None },
        "the successor's root names the loss it succeeds, so it serves only once the lost End names it");
    let successor_log = handle.sibling(successor);
    successor_log.create(cold.root.clone()).await.unwrap();
    assert_eq!(cell.storage.loss_links([DATABASE]).await.unwrap(), [(DATABASE, successor)].into(), "the successor is born of the loss");
    let parent = rtdb_lineage::lineage::lineage(cell.store.as_ref(), successor).await.unwrap().born_of.unwrap();
    assert_eq!(parent.t_birth_hi, Some(witnessed.upper()));
    assert_eq!(rtdb_lineage::lineage_secrets::lineage_of(cell.store.as_ref(), successor).await.unwrap(), DATABASE, "it joins the lost database's family");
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
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    faults.inject(LogCall::DropSegment, WriteError::unknown(UnknownCause::Keepers));
    won.log.set_fixture_maintenance(faults);
    let mut second = writer_database(cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    second.apply_transaction(&put(2, 2, "on S2")).await.unwrap();
    assert!(second.flush_writer().flush().await.is_err(), "the log refused the drop of S1");
    let newest = rtdb_fold_persisted::durable_roots::newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    assert!(newest.through >= segment(&handle).await.genesis.predecessor_end(), "S2's root covers E(S1)");
    assert!(log.holds_key(s1.id), "S1 was not dropped");
    (handle, s1, second)
}

/// The drop of S1 was sent under one root and never answered. The register has moved to a later root by the retry, which
/// goes out under that one.
#[tokio::test]
async fn a_journalled_drop_resumes_under_the_root_registered_since() {
    use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::SegmentRetirementState};

    let cell = Cell::new();
    let log = Mem::new();
    let (_, s1, mut second) = s1_undropped_under_a_covering_root(&cell, &log).await;
    let records = CollectionRecords::new(cell.store.as_ref());
    let sent = records.segment_retirements(DATABASE).await.unwrap();
    assert!(matches!(sent[..], [(id, record)] if id == Uuid::from_u128(s1.id.0) && record.state == SegmentRetirementState::First(0)));
    let first = second.state().newest_root().unwrap().root_publish.through;

    second.apply_transaction(&put(3, 3, "under a later root")).await.unwrap();
    second.flush_writer().flush().await.unwrap().expect("publishes the later root");
    assert!(second.state().newest_root().unwrap().root_publish.through > first);
    assert!(!log.holds_key(s1.id), "the resumed drop is not held by the root it was first sent under");
    let settled = records.segment_retirements(DATABASE).await.unwrap();
    assert!(matches!(settled[0].1.state, SegmentRetirementState::Settled(_)));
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
    assert!(dropped(handle.segments().read(&s1, Lsn(1), 1).await));
}

/// A drop destroys the keys of a segment's records oldest first, and stopped after the first one. The log then begins
/// where no root is kept, below a trust batch.
#[tokio::test]
async fn a_log_whose_drop_stopped_between_two_records_opens_from_its_newest_root() {
    drop_stopped_between_two_records(true).await;
    drop_stopped_between_two_records(false).await;
}

/// `covered` says whether the newest root's coverage reached the log. Where it did not, only a record under that root names
/// the covered root that the register holds.
async fn drop_stopped_between_two_records(covered: bool) {
    use rtdb_domain::principal_revocation::{PrincipalRevocations, TerminalPrincipalRevocation};
    use rtdb_fold_persisted::history::PrincipalRevocationCheckpoint;
    use rtdb_value::schema::Schema;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "before the trust batch")).await.unwrap();
    let authority = first.authority().unwrap();
    let admission = rtdb_history::admission::SchemaAdmitted::from_single(
        PrincipalRevocationCheckpoint::NAME, PrincipalRevocationCheckpoint::ID,
    );
    first.writes().append_sections(authority, rtdb_history::Entry::single(&admission).unwrap()).await.unwrap();
    let cell_name = first.db_log.seat().unwrap().log.scope().cell.to_string();
    let principal = [9; 32];
    let row = TerminalPrincipalRevocation::new(cell_name.clone(), principal, Uuid::from_u128(73)).unwrap();
    let mut observation = PrincipalRevocations::empty(cell_name);
    observation.observe(row.clone()).unwrap();
    first.ingest_principal_revocations(authority, &observation).await.unwrap();
    let at = first.head().meta.principal_revocations().receipt(&principal).unwrap().1;
    first.apply_transaction(&put(2, 2, "after the trust batch")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("a root over the trust batch");
    let rows = if covered { 2 } else {
        first.apply_transaction(&put(3, 3, "under a root that nothing covers")).await.unwrap();
        let registered = first.state().root_history.newest_covered(None).expect("the first root is covered");
        log.limit_appends(KEY, 3);
        first.flush_writer().flush().await.expect_err("the crash: the RootPublish commits, its RootCovered does not");
        let register = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
            .read_root_register(DATABASE).await.unwrap().unwrap();
        assert!(register.holds(registered));
        3
    };

    let s1 = segment(&handle).await;
    let page = handle.segments().read(&s1, s1.genesis.base, 1).await.unwrap();
    first.db_log.puncture_fixture(&page, s1.genesis.base, &s1).await.unwrap();
    drop(first);

    let (second, opened) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(opened.tail, vec![s1]);
    assert_eq!(super::visible_docs(&second).await, rows);
    assert_eq!(second.head().meta.principal_revocations().receipt(&principal), Some((&row, at)));
}

/// The first record is destroyed as a drop does, and the object of the only root above it is damaged. The birth root is the
/// one left, and it does not reach the log.
#[tokio::test]
async fn a_drop_that_stopped_under_a_damaged_root_is_refused_until_its_object_is_put_back() {
    use rtdb_fold_persisted::durable_roots;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "under the root")).await.unwrap();
    first.apply_transaction(&put(2, 2, "under the root")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("a root over both rows");
    let s1 = segment(&handle).await;
    let page = handle.segments().read(&s1, s1.genesis.base, 1).await.unwrap();
    first.db_log.puncture_fixture(&page, s1.genesis.base, &s1).await.unwrap();
    drop(first);
    let mut whole = Vec::new();
    for key in durable_roots::root_keys(cell.store.as_ref(), DATABASE).await.unwrap() {
        if durable_roots::root_key_identity(DATABASE, &key).is_none() { continue; }
        whole.push((key.clone(), cell.store.read_object(&key, rtdb_store::ObjectRead::Fresh).await.unwrap()));
        cell.plant(&key, bytes::Bytes::from_static(b"damaged")).await;
    }
    assert!(!whole.is_empty());

    let next = log.log(&cell, [2; 32], DATABASE);
    log.silence(KEY);
    let (won, writer) = seal_hot(&next, next.head().await.unwrap().version).await;
    let won = Won::failover(next.clone(), writer, cell.store.as_ref(), won).await.expect("the walk reaches the birth root");
    let refused = writer_database(&cell).await.seat_lifecycle().open_writer(won).await.expect_err("no root reaches the log");
    assert_eq!(refused.code, crate::errors::ROOT_DAMAGED);
    assert_eq!(cell.incidents.count(crate::incidents::ROOT_OBJECT_DAMAGED_TOTAL), 1);

    let head = next.head().await.unwrap();
    let reader = cell.storage.reader_state_at_head(next, head, cell.store.as_ref()).await.unwrap();
    assert_eq!(super::visible_docs(&reader).await, 2, "a reader starts at the root that the log names, not at the birth root");

    for (key, bytes) in whole { cell.plant(&key, bytes).await; }
    let (third, _) = fail_over(&cell, &log, [3; 32]).await;
    assert_eq!(super::visible_docs(&third).await, 2);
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
    assert_eq!(super::base_checkpoint(&reopened.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), super::base_checkpoint(&third.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(),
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
        .map(|(record, _)| flush::published_keys(record).unwrap())
        .collect::<Vec<_>>().concat();
    assert!(!files.is_empty());
    drop(first);

    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    second.flush_writer().flush().await.unwrap().expect("the successor uploads the cut again and publishes it");
    super::collect_all(&cell).await;
    for file in &files {
        assert!(!cell.stored(file).await, "no root names {file}, so collection deletes it");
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
    cell.erase(&mut first, &super::erase(3, 1)).await.unwrap();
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
    let upload = first.flush_writer().begin_cut(writer_epoch, crate::pipeline::flush::Trigger::Park).await.unwrap().expect("live rows are due");
    cell.erase(&mut first, &super::erase(3, 1)).await.unwrap();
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
        assert_eq!(refused, Some((rtdb_value::error::AnomalyCategory::Unavailable, rtdb_log::errors::SEGMENT_EXPIRED)), "{attempt}");
    }
    assert!(database.seat_status().needs_reseal());

    let won = reseal(&cell, &mut database).await;
    let mut resealed = writer_database(&cell).await;
    resealed.seat_lifecycle().open_writer(won).await.unwrap();
    resealed.apply_transaction(&put(1, 1, "after the reseal")).await.unwrap();
    assert_eq!(visible_docs(&resealed).await, 1);
}

#[tokio::test]
async fn a_fenced_empty_segment_cannot_establish_a_current_receipt_answer() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut database = wake(&cell, &handle, cold).await;
    let parked = database.seat_lifecycle().park_cold().await.unwrap();
    let cold = database.seat_lifecycle().seal_parked(parked).await.unwrap();
    let mut database = wake(&cell, &handle, cold).await;
    let before = database.head().cut();
    handle.fence(&segment(&handle).await).await.unwrap();

    let refused = database.refresh_receipts().await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::WRITER_FENCED);
    assert!(refused.prior_use_unknown());
    assert!(database.seat.phase.writer().is_none());
    assert_eq!(database.head().cut(), before);
}

#[tokio::test]
async fn a_fenced_refresh_probes_only_at_the_exact_predecessor() {
    use crate::pipeline::refresh::{AfterFailure, Refresh};
    use rtdb_tx::replay::SegmentStart;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut database = wake(&cell, &handle, cold).await;
    database.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let won = reseal(&cell, &mut database).await;
    let segment = won.segment();
    let at = segment.genesis.predecessor_end().0;
    assert!(at > 0);
    let write = Refresh::Write.start(true, false).unwrap();
    let active = Some((SegmentStart::of(&segment.genesis), segment.id));
    let failed = |head| write.failed("fenced", true, Some(head), active);
    assert!(matches!(failed(at), AfterFailure::Probe(id) if id == segment.id));
    for head in [0, at - 1, segment.genesis.base.0, u64::MAX] {
        assert!(matches!(failed(head), AfterFailure::Withdraw(Ok(()))));
    }
    let idle = Refresh::Write.start(false, false).unwrap();
    assert!(matches!(idle.failed("fenced", true, Some(at), active), AfterFailure::Withdraw(Ok(()))));
    assert!(matches!(write.failed("fenced", true, Some(at), None::<(SegmentStart, SegmentId)>),
        AfterFailure::Withdraw(Ok(()))));
    assert!(matches!(write.failed("fenced", true, None, active), AfterFailure::Stop("fenced")));
    assert!(matches!(write.failed("other", false, Some(at), active), AfterFailure::Stop("other")));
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
    let before = database.head().cut();
    handle.fence(&segment(&handle).await).await.unwrap();

    let refused = database.apply_transaction(&put(1, 1, "fenced")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::WRITER_FENCED, "{refused:?}");
    assert!(!refused.prior_use_unknown());
    assert_eq!(database.head().cut(), before);
    assert!(database.seat.phase.writer().is_none());
    assert!(database.seat.phase.epoch().is_none());
    assert!(database.seat.phase.ready().is_some(), "a cold-root prefix survives a fenced replay");
    assert_eq!(database.apply_transaction(&put(1, 1, "after")).await.unwrap_err().code.name, "rtdb/no-writer");
    assert!(database.seat_status().needs_reseal());
}

#[tokio::test]
async fn a_definite_equivocation_pages_withdraws_the_writer_and_is_never_retried() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    let (keys, verifier) = log.roles();
    let faulty = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &faulty, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let held = writer.write_view().tip_seal().await.unwrap().and_then(|tip| tip.seal).expect("a committed batch");
    let sent = BatchSeal { previous_last: Lsn(held.previous_last.0 + 1), ..held };
    let before = cell.incidents.count(crate::incidents::WRITER_EQUIVOCATED_TOTAL);

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) }));
    let refused = writer.apply_transaction(&put(2, 2, "equivocated")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::WRITER_EQUIVOCATED);
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("held: Some") && message.contains("sent")),
        "the incident names both seals: {refused:?}");
    assert!(cell.incidents.count(crate::incidents::WRITER_EQUIVOCATED_TOTAL) > before, "the incident is counted");
    assert!(writer.seat.phase.writer().is_none(), "the writer is withdrawn rather than recovered in place");
    assert!(!writer.db_log.seat().unwrap().writer.holds().await);
    let mut held_bytes = Vec::new();
    held.put(&mut held_bytes);
    let mut sent_bytes = Vec::new();
    sent.put(&mut sent_bytes);
    let report = writer.seat.equivocation.take().expect("equivocation report captured for Standing");
    assert_eq!(report.genesis, writer.db_log.seat().unwrap().segment().genesis.bytes());
    assert_eq!(report.held, Some(held_bytes));
    assert_eq!(report.sent, sent_bytes);
    assert!(writer.seat.equivocation.take().is_none());
    assert_eq!(writer.apply_transaction(&put(2, 2, "equivocated")).await.unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
    assert_eq!(writer.apply_transaction(&put(1, 1, "before")).await.unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
}

#[tokio::test]
async fn an_equivocation_through_writer_handle_refuses_cached_retries_and_reports_evidence() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_, cold) = born(&cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    let (keys, verifier) = log.roles();
    let faulty = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let mut writer = wake(&cell, &faulty, cold).await;
    let genesis = writer.db_log.seat().unwrap().segment().genesis.bytes();
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let held = writer.write_view().tip_seal().await.unwrap().and_then(|tip| tip.seal).expect("a committed batch");
    let sent = BatchSeal { previous_last: Lsn(held.previous_last.0 + 1), ..held };
    let handle = crate::WriterHandle::new(writer);

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) }));
    let refused = handle.transact(put(2, 2, "equivocated")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::WRITER_EQUIVOCATED);
    let mut polls = 0;
    let report = 'taken: loop {
        // The caller goes away after `polls` polls, also with the answer of the writer on its way to it.
        let mut asking = Box::pin(handle.take_equivocation());
        for _ in 0..polls {
            if let std::task::Poll::Ready(report) = futures::poll!(&mut asking) {
                break 'taken report.unwrap().expect("no caller that went away took the report");
            }
            tokio::task::yield_now().await;
        }
        polls += 1;
    };
    assert!(polls > 1, "no caller went away while it waited");
    assert_eq!(report.genesis, genesis);
    assert!(report.held.is_some());
    assert!(handle.take_equivocation().await.unwrap().is_none());
    assert_eq!(handle.transact(put(2, 2, "equivocated")).await.unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
    assert_eq!(handle.transact(put(1, 1, "before")).await.unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
}

/// Holds each record until the test releases it with an outcome.
struct HeldRecorder {
    asked: tokio::sync::mpsc::UnboundedSender<crate::EquivocationReport>,
    outcome: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<Result<()>>>,
}

#[async_trait::async_trait]
impl crate::EquivocationRecorder for HeldRecorder {
    async fn record(&self, _: rtdb_store::register::Db, report: &crate::EquivocationReport) -> Result<()> {
        self.asked.send(report.clone()).unwrap();
        self.outcome.lock().await.recv().await.expect("the test answers every record")
    }
}

/// The refused write is answered only once the recorder has answered. A crash before that answer leaves a client that was
/// told nothing. The report then says whether the incident is durable, so the cell neither loses it nor records it twice.
#[tokio::test]
async fn an_equivocation_is_recorded_before_the_refused_write_is_answered() {
    for recorded in [true, false] {
        let cell = Cell::new();
        let log = Mem::new();
        let (_, cold) = born(&cell, &log).await;
        let faults = Arc::new(FaultLog::new(log.handle(KEY)));
        let (keys, verifier) = log.roles();
        let faulty = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
        let mut writer = wake(&cell, &faulty, cold).await;
        writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
        let held = writer.write_view().tip_seal().await.unwrap().and_then(|tip| tip.seal).expect("a committed batch");
        let sent = BatchSeal { previous_last: Lsn(held.previous_last.0 + 1), ..held };
        let (asked, mut asks) = tokio::sync::mpsc::unbounded_channel();
        let (answer, outcome) = tokio::sync::mpsc::unbounded_channel();
        writer.options.equivocations = Some(Arc::new(HeldRecorder { asked, outcome: tokio::sync::Mutex::new(outcome) }));
        let handle = crate::WriterHandle::new(writer);

        faults.inject(LogCall::Append, WriteError::Definite(Refusal::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) }));
        let mut write = Box::pin(handle.transact(put(2, 2, "equivocated")));
        let asked = tokio::select! {
            _ = &mut write => panic!("the write was answered before its incident was recorded"),
            asked = asks.recv() => asked.expect("the writer asks its recorder"),
        };
        assert!(!asked.recorded);
        assert!(futures::poll!(&mut write).is_pending(), "the write waits for the record");
        answer.send(if recorded { Ok(()) } else { Err(rtdb_log::log_error(Refusal::Unreachable)) }).unwrap();
        assert_eq!(write.await.unwrap_err().code, rtdb_log::errors::WRITER_EQUIVOCATED);

        let report = handle.take_equivocation().await.unwrap().expect("the acting cell still takes the report");
        assert_eq!(report, crate::EquivocationReport { recorded, ..asked });
        assert!(asks.try_recv().is_err(), "one incident is recorded once");
    }
}

/// No append was answered as an equivocation. The writer first reads the fork when it fences its own segment, to recover an
/// append of unknown outcome or to roll past a refused one. Both record the incident once, before the next write is answered.
#[tokio::test]
async fn a_fork_read_by_the_writers_own_recovery_or_roll_is_recorded_before_it_answers() {
    for failed in [WriteError::unknown(UnknownCause::Keepers), WriteError::Definite(Refusal::Busy)] {
        let cell = Cell::new();
        let (inner, registers) = cell.logs.scoped_handle(1);
        let faults = Arc::new(FaultLog::new(inner.as_ref().clone()));
        let log = cell.logs.database_log(Arc::clone(&faults), DATABASE).pool().with_scoped_heads(registers).database(DATABASE);
        let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
        let cold = log.create(empty.root).await.unwrap();
        let mut writer = wake(&cell, &log, cold).await;
        writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
        let held = writer.write_view().tip_seal().await.unwrap().and_then(|tip| tip.seal).expect("a committed batch");
        let sent = BatchSeal { previous_last: Lsn(held.previous_last.0 + 1), ..held };
        let genesis = writer.db_log.seat().unwrap().segment().genesis.bytes();
        let (asked, mut asks) = tokio::sync::mpsc::unbounded_channel();
        let (answer, outcome) = tokio::sync::mpsc::unbounded_channel();
        writer.options.equivocations = Some(Arc::new(HeldRecorder { asked, outcome: tokio::sync::Mutex::new(outcome) }));
        answer.send(Ok(())).unwrap();

        faults.inject(LogCall::Append, failed);
        writer.apply_transaction(&put(2, 2, "failed")).await.unwrap_err();
        assert!(asks.try_recv().is_err(), "a failed append alone is no equivocation");
        faults.inject(LogCall::Reseal, WriteError::unknown(UnknownCause::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) }));
        let refused = writer.apply_transaction(&put(3, 3, "after")).await.unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::WRITER_EQUIVOCATED);
        assert_eq!(faults.pending(LogCall::Reseal), 0);

        let mut sent_bytes = Vec::new();
        sent.put(&mut sent_bytes);
        let asked = asks.try_recv().expect("the incident is recorded before the answer");
        assert_eq!((&asked.genesis, &asked.sent), (&genesis, &sent_bytes));
        assert!(asks.try_recv().is_err(), "one incident is recorded once");
        assert!(writer.seat.equivocation.take().is_some_and(|report| report.recorded));
        assert!(writer.seat.phase.writer().is_none(), "the writer is withdrawn");
    }
}

/// A shard's delete of a row of `public.docs`, keyed `key`, anchored at `anchor`.
fn shard_delete(key: &[u8], anchor: rtdb_value::id::Place) -> rtdb_tx::transact::GuardedWrite {
    use rtdb_value::id::{EntityId, TableRef};
    rtdb_tx::transact::GuardedWrite {
        // An idempotency key holds 16 to 64 bytes: a fixed prefix keeps the tests' short names distinct and valid.
        key: rtdb_value::retry_identity::RetryIdentity::perpetual([b"rtdb-shard-test/".as_slice(), key].concat()).unwrap(), require: Vec::new(), window: rtdb_tx::transact::Window::default(), guards: Vec::new(),
        then: vec![rtdb_tx::transact::RowEffect::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Binary(key.to_vec())], valid: None }].into(),
        otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None, anchor,
    }
}

/// `put(key, id, text)` anchored at `anchor`, so a database of shards routes it to the shard that owns `anchor`.
fn placed_put(key: u8, id: i64, text: &str, anchor: rtdb_value::id::Place) -> rtdb_tx::transact::GuardedWrite {
    rtdb_tx::transact::GuardedWrite { anchor, ..put(key, id, text) }
}

/// The range shard 1 takes in the tests below.
fn shard_one_places() -> Vec<rtdb_format::log_record::scope::PlaceRange> {
    vec![rtdb_format::log_record::scope::PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]
}

/// A woken writer whose log appends fail on demand.
async fn faulted(cell: &Cell) -> (Arc<FaultLog<MemoryLog>>, WriterCore) {
    let log = Mem::new();
    let (_, cold) = born(cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(KEY)));
    let (keys, verifier) = log.roles();
    let faulty = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let writer = wake(cell, &faulty, cold).await;
    (faults, writer)
}

#[tokio::test]
async fn a_segment_log_keeps_several_batches_in_flight_and_a_definite_failure_fails_those_behind_it_and_rewinds() {
    use rtdb_log::append_capacity::AppendKind;
    use rtdb_log::segment_log::{AppendFailure, Claim};
    let cell = Cell::new();
    let (faults, writer) = faulted(&cell).await;
    let next = Lsn(writer.state().head.0 + 1);
    let record = |at: u64| (Lsn(at), KeeperRecord::new(bytes::Bytes::from_static(b"x"), [0; 32]));
    let send = |at: u64| writer.db_log.send(rtdb_log::segment_log::SealedRows::raw(vec![record(at)]), AppendKind::Other);

    let Ok(Claim::Sent(first)) = send(next.0).await else { panic!("the first batch is claimed") };
    let Ok(Claim::Sent(second)) = send(next.0 + 1).await else { panic!("a second batch is claimed with the first in flight") };
    assert_eq!(first.await.unwrap().head, next);
    assert_eq!(second.await.unwrap().head, Lsn(next.0 + 1), "outcomes return in position order");

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Unreachable));
    let Ok(Claim::Sent(failed)) = send(next.0 + 2).await else { panic!("claimed") };
    let Ok(Claim::Sent(behind)) = send(next.0 + 3).await else { panic!("claimed behind it") };
    assert!(matches!(failed.await, Err(AppendFailure::Definite(_))));
    assert!(matches!(behind.await, Err(AppendFailure::Definite(_))), "a batch behind a definite failure fails definitely");
    let Ok(Claim::Sent(again)) = send(next.0 + 2).await else { panic!("the rewound position is claimed again") };
    assert_eq!(again.await.unwrap().head, Lsn(next.0 + 2));

    faults.inject(LogCall::Append, WriteError::unknown(UnknownCause::Keepers));
    let Ok(Claim::Sent(unknown)) = send(next.0 + 3).await else { panic!("claimed") };
    let Ok(Claim::Sent(behind)) = send(next.0 + 4).await else { panic!("claimed behind it") };
    assert!(matches!(unknown.await, Err(AppendFailure::Unknown(_))));
    assert!(matches!(behind.await, Err(AppendFailure::Unknown(_))), "unknown on one batch is unknown for every batch behind it");
}

/// Every member refused the sent batch, so the write is answered as not applied and retryable. The writer rolls before it
/// appends again, and the retry of the same key lands once.
#[tokio::test]
async fn an_append_every_member_refused_is_answered_as_not_applied_and_the_writer_rolls() {
    let cell = Cell::new();
    let (faults, mut writer) = faulted(&cell).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let before = writer.db_log.seat().unwrap().segment().id;

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Busy));
    let refused = writer.apply_transaction(&put(2, 2, "refused")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::APPEND_REFUSED);
    assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);

    let retried = writer.apply_transaction(&put(2, 2, "refused")).await.unwrap();
    assert!(!retried.replayed, "nothing of the refused send was applied");
    assert_ne!(writer.db_log.seat().unwrap().segment().id, before, "the retry is on a fresh segment");
    assert_eq!(visible_docs(&writer).await, 2);
}

/// The writer let its segment key go while it was idle, and the key home does not answer. The write is refused as not
/// applied, the writer keeps its seat and its segment, and the retry lands there.
#[tokio::test]
async fn a_write_that_finds_the_key_home_out_is_not_applied_and_costs_the_writer_no_recovery() {
    let cell = Cell::new();
    let (faults, mut writer) = faulted(&cell).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let before = writer.db_log.seat().unwrap().segment().id;

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::KeyUnavailable));
    let refused = writer.apply_transaction(&put(2, 2, "refused")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::SEGMENT_KEY_UNAVAILABLE);
    assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
    assert!(!writer.seat.phase.recovering() && writer.seat.phase.serving().is_some());

    let retried = writer.apply_transaction(&put(2, 2, "refused")).await.unwrap();
    assert!(!retried.replayed, "nothing of the refused send was applied");
    assert_eq!(writer.db_log.seat().unwrap().segment().id, before, "the retry needs no roll");
    assert_eq!(visible_docs(&writer).await, 2);
}

#[tokio::test]
async fn a_burst_batch_refused_before_anything_was_sent_is_sent_again_at_its_positions_and_every_write_commits() {
    let cell = Cell::new();
    let (faults, writer) = faulted(&cell).await;
    let head = writer.state().head;
    let handle = crate::WriterHandle::new(writer);

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Unreachable));
    let (first_reply, first) = tokio::sync::oneshot::channel();
    let (second_reply, second) = tokio::sync::oneshot::channel();
    use crate::pipeline::writer::Origin;
    handle.enqueue_pinned_writes([
        (put(1, 1, "first"), Origin::Local(first_reply)),
        (put(2, 2, "second"), Origin::Local(second_reply)),
    ]);
    let first = first.await.unwrap().unwrap();
    let second = second.await.unwrap().unwrap();
    assert_eq!(faults.pending(LogCall::Append), 0, "the refusal was taken");
    assert_eq!([first.basis.position(), second.basis.position()], [head.0 + 1, head.0 + 2],
        "the resend keeps the positions the batch claimed");
}

#[tokio::test]
async fn a_burst_batch_refused_again_after_its_one_resend_fails_its_writes_and_the_writer_writes_on() {
    let cell = Cell::new();
    let (faults, writer) = faulted(&cell).await;
    let head = writer.state().head;
    let handle = crate::WriterHandle::new(writer);

    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Unreachable));
    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Unreachable));
    let refused = handle.transact(put(1, 1, "refused")).await.expect_err("a burst sends a failed batch again once");
    assert_eq!(refused.code, rtdb_log::errors::LOG_UNAVAILABLE, "no member holds it, so its outcome is known");
    assert_eq!(faults.pending(LogCall::Append), 0);
    let after = handle.transact(put(2, 2, "after")).await.unwrap();
    assert_eq!(after.basis.position(), head.0 + 1, "the refused batch took no position");
}

#[tokio::test]
async fn an_unknown_burst_outcome_is_unknown_to_its_write_and_the_writer_recovers_before_writing_on() {
    let cell = Cell::new();
    let (inner, registers) = cell.logs.scoped_handle(1);
    let faults = Arc::new(FaultLog::new(inner.as_ref().clone()));
    let log = cell.logs.database_log(Arc::clone(&faults), DATABASE).pool().with_scoped_heads(registers).database(DATABASE);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = log.create(empty.root).await.unwrap();
    let writer = wake(&cell, &log, cold).await;
    let before = log.observe_head().await.unwrap();
    let handle = crate::WriterHandle::new(writer);

    faults.inject(LogCall::Append, WriteError::unknown(UnknownCause::Keepers));
    let unknown = handle.transact(put(1, 1, "unknown")).await.unwrap_err();
    assert!(unknown.is(&Kind::Interrupted(rtdb_value::error::InterruptedKind::CompletionUnknown)));
    handle.transact(put(2, 2, "after")).await.unwrap();
    let after = log.observe_head().await.unwrap();
    assert_eq!(before.writer_epoch, after.writer_epoch);
    assert_ne!(before.head.value.segment().unwrap().id, after.head.value.segment().unwrap().id);
}

#[tokio::test]
async fn a_degraded_writer_rolls_in_place_during_recovery_and_commits_the_retry() {
    let cell = Cell::new();
    let log = cell.logs.scoped_log(1, DATABASE);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = log.create(empty.root).await.unwrap();
    let writer = wake(&cell, &log, cold).await;
    let seat = writer.db_log.seat().unwrap().clone();
    let before = log.observe_head().await.unwrap();
    let before_segment = before.head.value.segment().unwrap().id;
    let handle = crate::WriterHandle::new(writer);

    cell.at(1_000);
    handle.transact(put(1, 1, "before")).await.unwrap();
    // Two keepers accept at 1_000us (<= 251_000us ceiling) while the third refuses WallAhead at 500_000us,
    // committing the quorum while degrading Logkeeper's WriterCore without setting unknown_seen or fence_seen.
    cell.set_keeper_interval(1_000, 500_000);
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    handle.enqueue_ready_writes([(put(2, 2, "degrades"), crate::pipeline::writer::Origin::Local(reply_tx))]).await;
    reply_rx.await.unwrap().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while !seat.writer.reseal_forced() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert!(seat.writer.reseal_forced(), "one WallAhead member degrades the writer capability");
    assert!(!seat.stand().unknown_seen());
    assert!(!seat.stand().fence_seen());

    cell.at(500_000);
    cell.set_keeper_interval(500_000, 500_000);
    let degraded_request = put(3, 3, "after-degrade");
    let first_err = handle.transact(degraded_request.clone()).await.unwrap_err();
    assert!(matches!(first_err.kind, Kind::Unavailable(_) | Kind::Busy(_)), "the degraded writer sent nothing: {first_err:?}");

    let landed = handle.transact(degraded_request).await.unwrap();
    assert!(!landed.replayed);
    let after = log.observe_head().await.unwrap();
    assert_eq!(before.writer_epoch, after.writer_epoch);
    assert_ne!(before_segment, after.head.value.segment().unwrap().id);
    assert!(!seat.writer.reseal_forced());
}

/// A self-seal is a roll of the same writer, so the production register keeps its epoch while the head version moves on.
/// The fresh seat takes the tenure's epoch from the head that names its segment: a second self-seal of the same tenure
/// opens the same way, and a wake after it begins a later tenure.
#[tokio::test]
async fn a_fenced_self_seal_reopens_under_the_epoch_the_register_keeps() {
    let cell = Cell::new();
    let log = cell.logs.scoped_log(1, DATABASE);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = log.create(empty.root).await.unwrap();
    let mut writer = wake(&cell, &log, cold).await;
    let tenure = log.observe_head().await.unwrap();
    assert_eq!(writer.role(), Role::Writer(tenure.writer_epoch));

    for turn in 1..=2u8 {
        writer.apply_transaction(&put(turn, i64::from(turn), "before the fence")).await.unwrap();
        log.fence(&segment(&log).await).await.expect("a fence of the writer's segment");
        assert_eq!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::Fenced);
        let won = reseal(&cell, &mut writer).await;
        assert!(won.version.0 > tenure.writer_epoch.0, "the self-seal moved the head past the tenure's epoch");
        let mut next = writer_database(&cell).await;
        next.seat_lifecycle().open_writer(won).await.unwrap();
        assert_eq!(next.role(), Role::Writer(tenure.writer_epoch), "a self-seal continues the tenure");
        assert_eq!(log.observe_head().await.unwrap().writer_epoch, tenure.writer_epoch);
        writer = next;
    }
    writer.apply_transaction(&put(3, 3, "after the self-seals")).await.unwrap();
    assert_eq!(super::visible_docs(&writer).await, 3);

    let current = log.head().await.unwrap();
    let (won, capability) = seal_hot(&log, current.version).await;
    let begun = won.version.0;
    let won = Won::failover(log.clone(), capability, cell.store.as_ref(), won).await.unwrap();
    let mut successor = writer_database(&cell).await;
    successor.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(successor.role(), Role::Writer(WriterEpoch(begun)), "a wake's seal begins a tenure at its own version");
}

#[tokio::test]
async fn a_fenced_degraded_writer_withdraws_during_recovery_without_rolling_in_place() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let fenced = segment(&handle).await;
    handle.fence(&fenced).await.unwrap();
    assert!(writer.seat_status().needs_reseal());

    let _ = writer.writes().begin_write_recovery(
        crate::pipeline::writer::AttemptError::SegmentLog(rtdb_log::segment_log::SegmentLogError::Unavailable),
    );
    let err = writer.writes().recover_writer().await.unwrap_err();
    assert_eq!(err.code.name, "rtdb/no-writer");
    assert!(writer.seat.phase.writer().is_none());
    assert_eq!(segment(&handle).await.id, fenced.id);
}

/// The node's shard peer front as a test sees it: what the writer opened and closed, in order.
#[derive(Default)]
struct FrontLog {
    events: std::sync::Mutex<Vec<(&'static str, Uuid)>>,
}

impl FrontLog {
    fn events(&self) -> Vec<(&'static str, Uuid)> { self.events.lock().unwrap().clone() }
}

async fn n1_idle_floor_read(writer: &crate::WriterHandle, handle: &DatabaseLog, after: u64) -> (Version, Timestamp) {
    use rtdb_history::certificate::{ClientState, ReadKind, SealedFrame, Selection, SingleLogTimeWitness, verify_single_log_owner_cut};

    let mark = writer.advance_idle_owner_time(Version(after), Version(u64::MAX)).await.unwrap().unwrap();
    let at = mark.at;
    let position = Lsn(at.0);
    let sealed = handle.frame_batch(&segment(handle).await, position).await.unwrap().take(position).unwrap();
    let frame = SealedFrame {
        genesis: sealed.witness.genesis, seal: sealed.witness.seal.unwrap(),
        opening: sealed.frame.opening, path: sealed.frame.path,
    };
    let selection = Selection { tables: vec![1], windows: vec![rtdb_domain::cell::CellRange::ALL] };
    let kind = ReadKind::OwnerPage { after, owner: 0, witness: Some(SingleLogTimeWitness::Judge) };
    let verified = verify_single_log_owner_cut(&frame, handle.database().into_bytes(), at.0, &selection, &kind,
        &mut ClientState::default(), Some(handle.verifier.as_ref())).unwrap();
    let time = verified.owner_page.unwrap().time.unwrap();
    assert_eq!(frame.opening.header.idle_witness(), Some(time));
    assert!(mark.time >= time);
    assert_eq!(writer.applied_head().await.unwrap().meta.witnessed_lo(), Some(mark.time));
    (at, time)
}

async fn n1_idle_floor_failover(cell: &Cell, log: &DatabaseLog) -> WriterCore {
    let (hot, capability) = seal_hot(log, log.head().await.unwrap().version).await;
    let won = Won::failover(log.clone(), capability, cell.store.as_ref(), hot).await.unwrap();
    let mut writer = writer_database(cell).await;
    writer.seat_lifecycle().open_writer(won).await.unwrap();
    writer
}

#[tokio::test(start_paused = true)]
async fn n1_idle_floor_advances_across_two_reads_and_only_on_demand() {
    let cell = Cell::new();
    let world = Mem::new();
    let (handle, cold) = born(&cell, &world).await;
    let writer = crate::WriterHandle::new(wake(&cell, &handle, cold).await);
    let first = writer.transact(put(1, 1, "initial")).await.unwrap();
    let (before, _) = writer.replayed_head().await.unwrap();
    world.set_time(2_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(writer.replayed_head().await.unwrap().0, before);

    let (at, first_witness) = n1_idle_floor_read(&writer, &handle, first.basis.position()).await;
    let requests = || writer.advance_idle_owner_time(at, Version(u64::MAX));
    let (one, two) = bijection_effects::join2(requests(), requests()).await;
    assert_eq!((one.unwrap(), two.unwrap()), (None, None));

    world.set_time(4_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    let (next, witness) = n1_idle_floor_read(&writer, &handle, at.0).await;
    assert!(next > at && witness > first_witness);
}

#[tokio::test(start_paused = true)]
async fn n1_idle_floor_waits_for_the_keepers_to_pass_the_line_time() {
    let cell = Cell::new();
    let world = Mem::new();
    let (handle, cold) = born(&cell, &world).await;
    let mut writer = wake(&cell, &handle, cold).await;
    world.set_time(2_000_000);
    let initial = writer.apply_transaction(&put(1, 1, "initial")).await.unwrap();
    let commit = writer.apply_transaction(&put(2, 2, "the keeper clock still ties")).await.unwrap();
    let position = Version(commit.basis.position());
    assert_eq!(initial.system_time, Timestamp(2_000_000));
    assert_eq!(commit.system_time, Timestamp(2_000_001));
    let writer = crate::WriterHandle::new(writer);
    assert!(writer.applied_head().await.unwrap().meta.witnessed_lo().unwrap_or(Timestamp::MIN) < commit.system_time);

    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(writer.advance_idle_owner_time(position, Version(u64::MAX)).await.unwrap(), None);
    assert_eq!(writer.replayed_head().await.unwrap().0, position);

    world.set_time(commit.system_time.0 + 1);
    let (_, witness) = n1_idle_floor_read(&writer, &handle, position.0).await;
    assert!(witness > commit.system_time);
}

#[tokio::test(start_paused = true)]
async fn n1_idle_floor_bounds_a_commit_after_home_failover() {
    let cell = Cell::new();
    let world = Mem::new();
    let (handle, cold) = born(&cell, &world).await;
    let writer = crate::WriterHandle::new(wake(&cell, &handle, cold).await);
    let first = writer.transact(put(1, 1, "initial")).await.unwrap();
    world.set_time(3_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_, witness) = n1_idle_floor_read(&writer, &handle, first.basis.position()).await;
    drop(writer);

    world.set_time(2_000_000);
    world.silence(KEY);
    let successor_log = world.log(&cell, [2; 32], DATABASE);
    let mut successor = n1_idle_floor_failover(&cell, &successor_log).await;
    assert!(successor.keeper_time().await.unwrap().upper() < witness);
    let receipt = successor.apply_transaction(&put(2, 2, "successor")).await.unwrap();
    assert!(receipt.system_time > witness);
    assert!(successor.head().meta.census_fold().moment_time() >= witness, "the census carries the time of the mark");
}

#[tokio::test(start_paused = true)]
async fn n1_idle_floor_bounds_a_commit_after_restore_inside_the_window() {
    let cell = Cell::new();
    let world = Mem::new();
    let (handle, cold) = born(&cell, &world).await;
    let writer = crate::WriterHandle::new(wake(&cell, &handle, cold).await);
    let kept = writer.transact(put(1, 1, "kept")).await.unwrap();
    let undone = writer.transact(put(2, 2, "undone")).await.unwrap();
    world.set_time(3_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_, witness) = n1_idle_floor_read(&writer, &handle, undone.basis.position()).await;

    world.set_time(2_000_000);
    let restored = writer.restore_to(kept.system_time).await.unwrap();
    assert_eq!(restored.cap, kept.system_time);
    let receipt = writer.transact(put(3, 3, "after restore")).await.unwrap();
    assert!(receipt.system_time > witness);
    assert!(writer.applied_head().await.unwrap().meta.census_fold().moment_time() >= witness, "a restore gives back no time");
}

#[tokio::test(start_paused = true)]
async fn n1_idle_floor_bounds_the_first_commit_of_a_fork_at_an_older_cut() {
    let cell = Cell::new();
    let world = Mem::new();
    let (handle, cold) = born(&cell, &world).await;
    let writer = crate::WriterHandle::new(wake(&cell, &handle, cold).await);
    let kept = writer.transact(put(1, 1, "kept")).await.unwrap();
    let later = writer.transact(put(2, 2, "after the fork cut")).await.unwrap();
    world.set_time(3_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_, witness) = n1_idle_floor_read(&writer, &handle, later.basis.position()).await;

    world.set_time(2_000_000);
    let birth = writer.fork_image(CHILD, ForkFrom::Position(kept.basis.position()), None, None, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    handle.sibling(CHILD).create(birth.root).await.unwrap();
    let mut child = wake_db(&cell, &handle, CHILD).await;
    assert!(child.keeper_time().await.unwrap().upper() < witness);
    assert!(child.head().meta.witnessed_lo().unwrap() >= witness);
    let receipt = child.apply_transaction(&put(3, 3, "child")).await.unwrap();
    assert!(receipt.system_time > witness);
}

/// Independent end-to-end idle-progress consumer regression (F14-1, C05-1, C05-6, C05-7):
/// 1. Configured `3 s` node policy over `1.5 s`-signed keepers seals, folds, and offline-verifies
///    `ContinuingTime::Idle` at `raw - 3 s`, keeps `advance_receipt_witness` strictly conservative
///    (`RetrySoon` inside `[raw - 3 s, raw + 3 s]`), and advances cleanly after `+1.2 s` without
///    stalling across the `configured - signed` gap.
/// 2. Failover to a fresh node with tighter `500 ms` config while keepers widen to `5 s` replays
///    the prior `3 s`-floor idle Beacons without `Corrupted` and never shrinks below `5 s` signed.
#[tokio::test(start_paused = true)]
async fn n1_idle_floor_and_receipt_witness_progress_under_differing_policies_and_failover() {
    use crate::pipeline::writer::ReceiptWitness;
    use logkeeper_contract::ClockBounds;

    let configured_3s = ClockBounds { max_behind_us: 3_000_000, max_ahead_us: 3_000_000, max_rate_ppm: 500 };
    let configured_500ms = ClockBounds { max_behind_us: 500_000, max_ahead_us: 500_000, max_rate_ppm: 500 };
    let signed_5s = ClockBounds { max_behind_us: 5_000_000, max_ahead_us: 5_000_000, max_rate_ppm: 500 };

    let cell = Cell::new();
    let world = Mem::new();
    world.set_clock_bounds(ClockBounds::DEFAULT);
    world.set_time(10_000_000);
    let handle = world.log_with_bounds(&cell, KEY, DATABASE, configured_3s);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = handle.create(empty.root.clone()).await.unwrap();
    let writer = crate::WriterHandle::new(wake(&cell, &handle, cold).await);

    let first = writer.transact(put(1, 1, "initial")).await.unwrap();
    world.set_time(20_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;

    // Horizon 18 s is strictly inside [20 - 3, 20 + 3] = [17 s, 23 s] under configured 3 s
    // (even though raw - 1.5 s = 18.5 s), so advance_receipt_witness MUST stay conservative.
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(18_000_000)).await.unwrap(),
        ReceiptWitness::RetrySoon,
    );

    let (at, first_witness) = n1_idle_floor_read(&writer, &handle, first.basis.position()).await;
    assert_eq!(first_witness, Timestamp(17_000_000));
    assert_eq!(writer.applied_head().await.unwrap().meta.witnessed_lo(), Some(Timestamp(17_000_000)));

    // Advance by +1.2 s (past IDLE_INTERVAL, inside configured-minus-signed 1.5 s): must not stall.
    world.set_time(21_200_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    let (next_at, next_witness) = n1_idle_floor_read(&writer, &handle, at.0).await;
    assert!(next_at > at);
    assert_eq!(next_witness, Timestamp(18_200_000));
    assert_eq!(writer.applied_head().await.unwrap().meta.witnessed_lo(), Some(Timestamp(18_200_000)));
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(18_000_000)).await.unwrap(),
        ReceiptWitness::NotDue,
    );

    // At raw 22 s, sample.lower() = 19 s reaches horizon 19 s and advances receipt witness.
    world.set_time(22_000_000);
    let ReceiptWitness::Advanced(receipt_at) =
        writer.advance_receipt_witness(Timestamp(19_000_000)).await.unwrap()
    else {
        panic!("expected receipt witness advancement at raw 22 s under 3 s configured floor");
    };
    assert_eq!(writer.applied_head().await.unwrap().meta.witnessed_lo(), Some(Timestamp(19_000_000)));
    drop(writer);

    // Failover onto a fresh node with tighter 500 ms config while keepers widen to 5 s signed.
    world.silence(KEY);
    world.set_clock_bounds(signed_5s);
    let successor_log = world.log_with_bounds(&cell, [2; 32], DATABASE, configured_500ms);
    let successor = n1_idle_floor_failover(&cell, &successor_log).await;
    assert_eq!(successor.head().meta.witnessed_lo(), Some(Timestamp(19_000_000)));

    let successor = crate::WriterHandle::new(successor);
    world.set_time(30_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    let (after_failover, inverse_witness) = n1_idle_floor_read(&successor, &successor_log, receipt_at.0).await;
    assert!(after_failover > receipt_at);
    assert_eq!(inverse_witness, Timestamp(25_000_000), "500 ms config must never shrink below 5 s signed keeper bounds");
    assert_eq!(successor.applied_head().await.unwrap().meta.witnessed_lo(), Some(Timestamp(25_000_000)));
}

#[tokio::test(start_paused = true)]
async fn receipt_witness_closes_c05_9_mixed_fleet_exact_horizon_and_unpublished_root() {
    use crate::pipeline::writer::ReceiptWitness;
    use logkeeper_contract::ClockBounds;

    let tight = ClockBounds::DEFAULT; // behind 500ms, ahead 1.5s, 500ppm
    let wide_10s = ClockBounds::new(500_000, 10_000_000, 500).unwrap();
    let wide_20s = ClockBounds::new(500_000, 20_000_000, 500).unwrap();

    let cell = Cell::new();
    let world = Mem::new();
    world.set_clock_bounds(tight);
    world.set_time(10_000_000);
    let handle = world.log_with_bounds(&cell, KEY, DATABASE, tight);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = handle.create(empty.root.clone()).await.unwrap();
    let writer = crate::WriterHandle::new(wake(&cell, &handle, cold).await);

    writer.transact(put(1, 1, "initial")).await.unwrap();
    let members = segment(&handle).await.genesis.header().members;

    // 1. C05-9 mixed fleet: k0/k1 signed (21.5s, 1.5s), k2 signed (30.0s, 10.0s), policy_floor = 1.5s.
    //    Fleet clock_bounds rises to 10.0s without smearing onto policy_floor (F12-08), so sampled,
    //    sealed, committed, and published lower bounds ALL agree on 20.0s (upper = 22.0s):
    //    - horizon 20.0s + 1us -> RetrySoon;
    //    - horizon 30.0s > upper -> NotDue;
    //    - horizon 15.0s <= 20.0s -> Advanced with durable witnessed_lo == 20.0s;
    //    - repeat at 15.0s or exact 20.0s -> NotDue.
    world.set_time(21_500_000);
    world.set_keeper_clock_bounds(members[2].keeper, wide_10s);
    world.skew(members[2].keeper, 8_500_000);
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(20_000_001)).await.unwrap(),
        ReceiptWitness::RetrySoon,
    );
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(30_000_000)).await.unwrap(),
        ReceiptWitness::NotDue,
    );
    assert!(matches!(
        writer.advance_receipt_witness(Timestamp(15_000_000)).await.unwrap(),
        ReceiptWitness::Advanced(_),
    ));
    assert_eq!(handle.policy_floor(), tight);
    assert_eq!(handle.clock_bounds(), wide_10s);
    assert_eq!(
        writer.applied_head().await.unwrap().meta.witnessed_lo(),
        Some(Timestamp(20_000_000)),
    );
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(15_000_000)).await.unwrap(),
        ReceiptWitness::NotDue,
    );
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(20_000_000)).await.unwrap(),
        ReceiptWitness::NotDue,
    );

    // 2. Exact horizon equality at raw 26.5s (lower = 25.0s, upper = 27.0s under 1.5s policy_floor):
    //    25.0s + 1us -> RetrySoon, exact 25.0s -> Advanced, repeat -> NotDue.
    world.set_time(26_500_000);
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(25_000_001)).await.unwrap(),
        ReceiptWitness::RetrySoon,
    );
    assert!(matches!(
        writer.advance_receipt_witness(Timestamp(25_000_000)).await.unwrap(),
        ReceiptWitness::Advanced(_),
    ));
    assert_eq!(
        writer.applied_head().await.unwrap().meta.witnessed_lo(),
        Some(Timestamp(25_000_000)),
    );
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(25_000_000)).await.unwrap(),
        ReceiptWitness::NotDue,
    );

    // 3. In-memory witnessed_lo >= horizon without a covering published root publishes a root
    //    and returns Advanced; the next call sees the published root and returns NotDue.
    world.set_time(40_000_000);
    writer.transact(put(2, 2, "w1")).await.unwrap();
    writer.transact(put(3, 3, "w2")).await.unwrap();
    assert!(
        writer
            .applied_head()
            .await
            .unwrap()
            .meta
            .witnessed_lo()
            .is_some_and(|lo| lo >= Timestamp(30_000_000))
    );
    assert!(matches!(
        writer.advance_receipt_witness(Timestamp(30_000_000)).await.unwrap(),
        ReceiptWitness::Advanced(_),
    ));
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(30_000_000)).await.unwrap(),
        ReceiptWitness::NotDue,
    );

    // 4. Explicit policy_floor widening to 20s keeps advance_receipt_witness conservative
    //    (preserving strongest required policy) and the writer serving cleanly.
    handle.widen_policy_floor(wide_20s);
    world.set_time(55_000_000);
    assert_eq!(
        writer.advance_receipt_witness(Timestamp(40_000_000)).await.unwrap(),
        ReceiptWitness::RetrySoon,
    );
    writer.transact(put(4, 4, "after")).await.unwrap();
}

/// The flush cut that is `segment`'s first record, from the writer's retained records.
fn first_cut(writer: &WriterCore, segment: &SegmentRef) -> Option<rtdb_fold_persisted::sections::FlushCut> {
    let state = writer.state();
    let at = usize::try_from(segment.genesis.base.0.checked_sub(state.floor.0)?).ok()?;
    state.entry_sections.get(at)?.decode_section::<rtdb_fold_persisted::sections::FlushCut>().unwrap()
}

/// The boundary end `segment`'s genesis continues, as a flush cut names it.
fn boundary_of(segment: &SegmentRef) -> rtdb_value::coord::Lsn {
    rtdb_value::coord::Lsn(segment.genesis.predecessor_end().0)
}

#[tokio::test]
async fn a_takeover_flushes_only_the_sibling_above_the_interrupted_publication() {
    use rtdb_fold_persisted::sections::{FlushCut, RootPublish};
    use rtdb_tx::transaction_api::settlement::Outcome;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let original = put(2, 1, "covered");
    let receipt = first.apply_transaction(&original).await.unwrap();
    let covered = first.state().head;
    drop(first);

    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    let epoch = second.authority().unwrap();
    let upload = second.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    let mut sibling = put(3, 2, "unselected");
    sibling.guards.push(rtdb_tx::transact::Guard::Version {
        table: table(), id: EntityId::Integer(2), valid_at: None, expect: rtdb_tx::transact::Version::Present,
    });
    let fallback = second.apply_transaction(&sibling).await.unwrap();
    assert!(matches!(&fallback.outcome, Outcome::Otherwise { failed } if failed.as_slice() == [0]));
    let uploaded = upload.upload().await.unwrap();
    let count = uploaded.publications.len() as u64;
    assert!(count > 2);
    let cut = second.flush_writer().append_tables(epoch, uploaded).await.unwrap().unwrap();
    assert_eq!(second.state().head.0, covered.0 + 2 + count);
    let stored = second.flush_writer().stage_root(epoch, &cut).await.unwrap().unwrap().0;
    assert_eq!(stored.named().through.0, covered.0);
    assert_eq!(stored.named().frontier, receipt.basis.version());
    let raw = rtdb_history::Entry::single(&RootPublish(stored.named().clone())).unwrap();
    assert_eq!(second.writes().append_section_group(epoch, vec![raw]).await.unwrap_err().code,
        rtdb_fold_persisted::errors::RECORD_NAMES_UNSTORED, "a root record has one way into the log");
    assert_eq!(second.state().head.0, covered.0 + 2 + count);
    let end = second.writes().append_root_record(epoch, stored).await.unwrap().unwrap();
    drop(second);

    let (mut third, opened) = fail_over(&cell, &log, [3; 32]).await;
    assert_eq!(opened.root.through, covered);
    let segment = segment(&handle).await;
    assert_eq!(boundary_of(&segment).0, end.0);
    use rtdb_tx::replay::{BoundaryError, SegmentOpening, SegmentStart};
    let opening = SegmentStart::of(&segment.genesis);
    let at = boundary_of(&segment);
    let earlier = rtdb_value::coord::Lsn(end.0 - 1);
    assert!(opening.opening(earlier).is_none());
    assert!(matches!(opening.opening(at), Some(SegmentOpening::Boundary(stop)) if stop == at));
    let live = third.state().transactions.head().live();
    assert!(matches!(opening.boundary(earlier, at, live.boundary()), Err(BoundaryError::Misplaced)));
    assert!(matches!(opening.boundary(at, earlier, live.boundary()), Err(BoundaryError::Misplaced)));
    assert_eq!(third.state().head, segment.genesis.base);
    assert!(matches!(third.segment_opening(), Ok(SegmentOpening::Written)));
    assert_eq!(first_cut(&third, &segment), Some(FlushCut::Boundary {
        end: boundary_of(&segment), through_tx: Some(fallback.basis.version()),
    }));
    let epoch = third.authority().unwrap();
    let next = third.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    let files = next.upload().await.unwrap();
    assert_eq!(files.frontier, third.state().stream.version(end).unwrap().0);
    assert_eq!(files.publications.len(), 2);
    for (file, _) in &files.publications {
        assert_eq!(file.publication().tail, Some((receipt.basis.version(), fallback.basis.version())));
    }
    let at = third.flush_writer().finish_cut(epoch, files).await.unwrap().unwrap();
    assert_eq!(at.0, end.0 + 4);
    assert_eq!(super::visible_docs(&third).await, 1);
    for (request, prior) in [(original, receipt), (sibling, fallback)] {
        let replay = third.apply_transaction(&request).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.basis, prior.basis);
        assert_eq!(replay.outcome, prior.outcome);
    }
    assert_eq!(third.state().head, at);
}

#[tokio::test]
async fn a_failover_opens_its_segment_with_a_boundary_cut_whose_empty_root_retires_the_predecessor_before_open_returns() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    let s1 = segment(&handle).await;

    let (mut second, won) = fail_over(&cell, &log, [2; 32]).await;
    assert!(matches!(won.root.decode().unwrap(), ColdRoot::Root(_)));
    let g = segment(&handle).await;
    assert_eq!(first_cut(&second, &g), Some(rtdb_fold_persisted::sections::FlushCut::Boundary { end: boundary_of(&g), through_tx: None }),
        "the claim's first record at G.base is its boundary cut, which freezes nothing");
    assert!(second.state().cut.is_none(), "the empty boundary root published before open returned");
    let newest = rtdb_fold_persisted::durable_roots::newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    assert_eq!(newest.through, g.genesis.predecessor_end(), "the boundary root covers the boundary");
    assert!(matches!(newest.basis.own_checkpoint(), Some(Checkpoint { evidence: CheckpointEvidence::Sealed { .. }, .. })),
        "the boundary root rests on the sealed segment's fence, never on its writer's seal");
    assert!(!log.holds_key(s1.id), "S1's K_S is retired once the boundary root registers");

    second.apply_transaction(&put(2, 2, "after the claim")).await.unwrap();
    second.flush_writer().flush().await.unwrap().expect("live rows are due");
    let writer_epoch = second.authority().unwrap();
    second.flush_writer().publish_catalog(writer_epoch).await.unwrap();
    assert_eq!(segment(&handle).await, g, "no flush, cover or root publication after a claim rolls the seat");
    assert_eq!(super::visible_docs(&second).await, 2);
}

/// A table defined and written once, never flushed. Its writer dies, and the boundary root is all that is left of it: the
/// row, its receipt, its batch time and the typed definition are in the root's own files.
#[tokio::test]
async fn a_boundary_root_holds_a_table_no_flush_ever_wrote() {
    use rtdb_typed::{model::{ColumnDef, ColumnType, TableDef, TableName}, submit::{Mutation, Submit}};
    use rtdb_value::coord::{DatabaseId, LogId};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let defined = TableName::new("app", "never_flushed").unwrap();
    first.apply_transaction(&GuardedWrite::adapter([4; 32], Submit {
        database_id: LogId::of(DatabaseId::from(DATABASE)).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(),
        fence_lineage: None, blinding: None, guards: vec![], alternative: None, within: None,
        ops: vec![Mutation::Define(TableDef {
            table: defined.clone(),
            columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: false, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        })],
    })).await.unwrap();
    let written = first.apply_transaction(&put(2, 1, "once")).await.unwrap();
    assert!(first.state().transactions.head().catalog().flushed(&super::table()).is_none(), "no flush wrote the table");
    let version = handle.observe_head().await.unwrap().head.version;
    drop(first);
    let (_, dead) = seal_hot(&handle, version).await;
    drop(dead);

    let observed = handle.observe_head().await.unwrap();
    let recovered = cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
    assert_eq!(recovered.through, segment(&handle).await.genesis.predecessor_end());
    let reader = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.into_head()).await.unwrap();
    let head = reader.state().transactions.head();
    assert!(head.live().batch_times().is_empty(), "the reader opened from the recovered root alone");
    assert_eq!(super::visible_docs(&reader).await, 1);
    assert_eq!(rtdb_fold_persisted::persisted::surviving_data_time(head, &reader.buffers, written.basis.version()).await.unwrap(),
        Some(written.system_time));
    let registry = rtdb_fold_persisted::persisted::whole_rows_at_cut(
        head, &reader.buffers, &reader.catalogs.memory, &rtdb_tx::typed::cells::definitions(), head.cut().basis.position(), head.cut().system_time,
    ).await.unwrap().rows;
    assert!(rtdb_tx::typed::derive::registry_live_definitions(&registry).unwrap().contains_key(&defined));
    drop(reader);

    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    let retry = second.apply_transaction(&put(2, 1, "once")).await.unwrap();
    assert!(retry.replayed, "the receipt answers the retry");
    assert_eq!(retry.basis.position(), written.basis.position());
}

/// The sealed segment ends in two Beacons, as an idle writer leaves it. The recovered root covers them, and a later writer
/// goes on above it.
#[tokio::test]
async fn a_boundary_root_covers_the_records_after_the_last_decision() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let written = first.apply_transaction(&put(1, 1, "before the Beacons")).await.unwrap();
    let epoch = first.authority().unwrap();
    for _ in 0..2 {
        first.writes().append_control(epoch, rtdb_format::log_record::ContinuingRecord::Beacon).await.unwrap();
    }
    let version = handle.observe_head().await.unwrap().head.version;
    drop(first);
    let (_, dead) = seal_hot(&handle, version).await;
    drop(dead);

    let observed = handle.observe_head().await.unwrap();
    let recovered = cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
    assert_eq!(recovered.through, segment(&handle).await.genesis.predecessor_end());
    assert!(recovered.through.0 >= written.basis.position() + 2, "the root stands above the last decision");
    let root = rtdb_fold_persisted::durable_roots::newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    let ColdRoot::Root(root) = root.decode().unwrap() else { panic!("a root of its own") };
    assert_eq!((root.root_publish.frontier.0, root.root_publish.t_through), (recovered.through.0, written.system_time));

    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(super::visible_docs(&second).await, 1);
    assert!(second.apply_transaction(&put(1, 1, "before the Beacons")).await.unwrap().replayed);
}

/// Writerless recovery (Logkeeper SPEC §4 WB1–WB4). S1 holds a flushed row and an unflushed one; S2 is installed at S1's
/// fenced end and its writer dies before it appends a record or publishes a root. The boundary root at S1's end comes
/// from sealed evidence alone, holds both rows, and is the durable point a declared loss of S2 continues and a
/// successor is born from.
#[tokio::test]
async fn a_boundary_root_is_recovered_from_the_sealed_predecessor_with_no_writer_of_the_hot_segment() {
    use rtdb_fold_persisted::durable_roots::{durable_point, newest_checkpoint};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let parked = cell.storage.writerless_boundary(handle.clone(), &handle.observe_head().await.unwrap()).await.unwrap_err();
    assert_eq!(parked.code, crate::errors::LOSS_BOUNDARY_AMBIGUOUS, "a head that is not awake has no boundary to recover");
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    first.apply_transaction(&put(2, 2, "unflushed on S1")).await.unwrap();
    let version = handle.observe_head().await.unwrap().head.version;
    drop(first);
    let (_, dead) = seal_hot(&handle, version).await;
    drop(dead);

    let observed = handle.observe_head().await.unwrap();
    let hot = segment(&handle).await;
    let end = hot.genesis.predecessor_end();
    let below = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    assert!(!reaches(&below, hot.genesis.base), "no writer published a root at the sealed end");

    let mut reader = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.head.clone()).await.unwrap();
    // A competing object at the earlier cut carries the same signed chain and
    // a different marker. Its listing cannot change this reader's replay.
    use rtdb_fold_persisted::durable_roots::{newest_object, root_object};
    let opened = newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    let ColdRoot::Root(mut rival) = opened.decode().unwrap() else { panic!("expected the flushed root") };
    assert!(opened.last_masking < opened.through && opened.through < end);
    rival.last_masking = opened.through;
    let rival = ColdRoot::Root(rival);
    let RootBasis::Checkpoint(mut witness) = opened.basis else { panic!("expected the writer checkpoint") };
    witness.opaque_root_digest = root_digest(&rival.encode().unwrap());
    witness.verify_evidence(handle.verifier.as_ref()).unwrap();
    let rival = ColdImage::of(&rival, RootBasis::Checkpoint(witness)).unwrap();
    let bytes = rival.stored_bytes(DATABASE).unwrap();
    root_object(DATABASE, opened.through, observed.writer_epoch.0, rival.catalog().unwrap(), &bytes).unwrap()
        .write(cell.store.as_ref(), bytes).await.unwrap();
    assert_eq!(newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap().last_masking, opened.through);

    let recovered = reader.writerless_boundary(&handle, &observed).await.unwrap();
    assert_eq!(recovered.through, end);
    assert_ne!(newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap().last_masking, opened.through,
        "the masking position comes from the replay, not from the rival root");
    drop(reader);
    assert!(matches!(recovered.evidence, CheckpointEvidence::Sealed { .. }), "it rests on the sealed segment's fence");
    assert_eq!(newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().as_ref(), Some(&recovered));
    let point = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    assert!(reaches(&point, hot.genesis.base), "a declared loss discards only the hot segment's records");
    // Isolate the cross-check from signature verification. Equal chains
    // cannot substitute a different segment at a nonempty predecessor.
    let mut wrong = newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    let RootBasis::Checkpoint(cp) = &mut wrong.basis else { unreachable!() };
    let CheckpointEvidence::Sealed { genesis, .. } = &mut cp.evidence else { unreachable!() };
    genesis.nonce ^= 1;
    assert_eq!(wrong.chain(), recovered.chain);
    assert!(crate::recovery::check_boundary_image(&handle, &hot.genesis, &wrong).is_err());
    let mut malformed = hot.genesis.clone();
    let Predecessor::Segment { base, .. } = &mut malformed.predecessor else { unreachable!() };
    *base = Lsn(0);
    let valid = newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    assert!(crate::recovery::check_boundary_image(&handle, &malformed, &valid).is_err());
    crate::recovery::check_boundary_image(&handle, &hot.genesis, &valid).unwrap();
    let mut unsigned = hot.genesis.clone();
    let Predecessor::Segment { seal: Some(packet), .. } = &mut unsigned.predecessor else { unreachable!() };
    packet.signature.0[0] ^= 1;
    assert!(unsigned.well_formed_with_replication(handle.verifier.now().replication()));
    assert!(crate::recovery::check_boundary_image(&handle, &unsigned, &valid).is_err());
    let mut changed = hot.genesis.clone();
    let Predecessor::Segment { members, .. } = &mut changed.predecessor else { unreachable!() };
    members[0].zone = logkeeper_contract::Zone::new("another-zone").unwrap();
    assert!(crate::recovery::check_boundary_image(&handle, &changed, &valid).is_err());
    let after = handle.observe_head().await.unwrap();
    assert_eq!(after.head, observed.head, "recovery moves no head and appends to no segment");

    let reader = cell.storage.recorded_reader_state_at_head(handle.clone(), after.head).await.unwrap();
    assert_eq!(super::visible_docs(&reader).await, 2, "the recovered root folds to every sealed record");
    let mut lost = cell.storage.reader_state(DATABASE).await.unwrap();
    lost.forks().fork_lost(&handle, &recovered, CHILD, Timestamp(10), None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await
        .expect("the recovered root is registered, so a loss successor inherits it");

    // C02-5: a recovery that judged the point before this one published runs to its end. The first published root stays.
    let retry = cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
    assert_eq!(retry, recovered, "a retry returns the verified winner even when the opening root covers the tail");
    let again = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    assert_eq!(again, point, "the successor's birth and a later End name one root");

    // Another writerless rollover seals an empty segment at the same position.
    // Its genesis chain is distinct from the published root's segment chain.
    let (_, empty) = seal_hot(&handle, observed.head.version).await;
    drop(empty);
    let next = handle.observe_head().await.unwrap();
    let rolled = segment(&handle).await;
    let Predecessor::Segment { base, chain, .. } = &rolled.genesis.predecessor else { panic!("expected an empty roll") };
    assert_eq!(*base, hot.genesis.base);
    assert_eq!(rolled.genesis.predecessor_end(), end);
    assert_ne!(*chain, recovered.chain);
    let still = cell.storage.writerless_boundary(handle, &next).await.unwrap();
    assert_eq!(still, recovered);
}

/// 13 F13-13, C02-2: a writer dies between a root's object and its `RootPublish`. The certified object is listed above
/// the published root and pending in the register; the durable point is the published root, and no successor is born
/// from the pending one.
#[tokio::test]
async fn a_root_whose_publication_never_landed_is_no_durable_point_and_no_loss_inherits_it() {
    use rtdb_fold_persisted::durable_roots::{durable_point, newest_checkpoint};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "published")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let published = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    let writer_epoch = writer.authority().unwrap();
    writer.flush_writer().stage_root(writer_epoch, &flush::RootCut::Head).await.unwrap();
    drop(writer);

    let staged = newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().expect("the staged root's checkpoint");
    assert!(staged.through > published.through, "the unpublished root is the newest certified object");
    let point = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    assert_eq!(point, published);

    let mut lost = cell.storage.reader_state(DATABASE).await.unwrap();
    let refused = lost.forks().fork_lost(&handle, &staged, CHILD, Timestamp(10), None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::BASIS_RETIRED, "{refused:?}");
    assert!(rtdb_lineage::lineage::edges(cell.store.as_ref(), DATABASE).await.unwrap().is_empty(), "a refused birth opens no edge");
    let durable = point.basis.own_checkpoint().expect("a flushed database's point is a checkpoint").clone();
    lost.forks().fork_lost(&handle, &durable, CHILD, Timestamp(10), None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.expect("the published root is inherited");
}

#[tokio::test]
async fn a_listed_replay_base_needs_its_own_valid_checkpoint_even_with_a_matching_object_name() {
    use rtdb_fold_persisted::durable_roots::{newest_object, root_object};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "published")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("a root");
    let store = cell.store.as_ref();
    let mut image = newest_object(store, DATABASE).await.unwrap().unwrap();
    let current = segment(&handle).await;
    let original = image.basis.own_checkpoint().unwrap().clone();
    let predecessor = Predecessor::Checkpoint(Box::new(original));
    assert_eq!(crate::recovery::names(&predecessor, &image), Some(true));
    let catalog = image.catalog().unwrap();
    let RootBasis::Checkpoint(cp) = &mut image.basis else { panic!("a checkpoint") };
    cp.chain[0] ^= 1;
    assert_eq!(crate::recovery::names(&predecessor, &image), Some(false));
    let bytes = image.object().encode().unwrap();
    root_object(DATABASE, image.through, u64::MAX, catalog, &bytes).unwrap().write(store, bytes).await.unwrap();
    assert_eq!(crate::recovery::walk_for_read(&handle, store, &current).await.unwrap_err().code, crate::errors::PREDECESSOR_UNSIGNED);
}

/// F5-4: an erase overtakes a root between its object and its `RootPublish`, and the writer dies. The failover opens from
/// that object, the newest listed. Its claim's own boundary root is held back, as a crash there would leave it: the
/// opened root stays pending beside the last published one, and no loss or fork takes it. The boundary root that
/// then publishes replaces it, and the erase's job has run for it.
#[tokio::test]
async fn a_failover_never_publishes_the_unpublished_root_it_opened_from() {
    use rtdb_fold_persisted::durable_roots::{durable_point, newest_checkpoint};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "published")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    let published = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    let writer_epoch = first.authority().unwrap();
    first.flush_writer().stage_root(writer_epoch, &flush::RootCut::Head).await.unwrap();
    cell.erase(&mut first, &super::erase(3, 1)).await.unwrap();
    drop(first);
    let staged = newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().expect("the staged root's checkpoint");
    assert!(staged.through > published.through);

    log.silence(KEY);
    let next = log.log(&cell, [2; 32], DATABASE);
    let current = next.head().await.unwrap();
    let (won, writer) = seal_hot(&next, current.version).await;
    let won = Won::failover(next.clone(), writer, cell.store.as_ref(), won).await.unwrap();
    assert_eq!(won.root.through, staged.through, "the walk opens from the overtaken root's object");
    let mut second = writer_database(&cell).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    gate.close();
    second.flush_cut.upload_gate = Some(gate);
    second.seat_lifecycle().open_writer(won).await.expect("the claim serves though its boundary root did not publish");

    let (opened, walked) = registered_at(&cell, staged.through).await;
    assert_eq!((opened.len(), walked), (0, 1), "the opened root is pending: collection keeps its files, and nothing inherits it");
    let point = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    assert_eq!(point, published, "the last published root stays the durable point");
    let refused = second.forks().retained_root(Some(staged.through.0)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::BASIS_RETIRED, "no fork starts from the opened root: {refused:?}");

    second.flush_cut.upload_gate = None;
    second.flush_writer().flush().await.unwrap();
    let point = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    assert!(point.through > staged.through, "the claim's own root replaces the withheld one");
    assert!(second.flush_cut.unrooted.is_none(), "the chain's erase jobs ran or are armed for the root that replaced it");
    assert_eq!(super::visible_docs(&second).await, 0, "the erased row stays absent");
}

/// A writer stages a root, never publishes it, and its next register edit releases the root. Collection may then
/// delete the root's files one by one while its object is still listed. The failover replays from the published root.
#[tokio::test]
async fn a_failover_skips_a_released_root_whose_object_is_still_listed() {
    use rtdb_fold_persisted::durable_roots::{durable_point, newest_checkpoint};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "published")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    let published = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    first.apply_transaction(&put(2, 2, "above the published root")).await.unwrap();
    let writer_epoch = first.authority().unwrap();
    first.flush_writer().stage_root(writer_epoch, &flush::RootCut::Head).await.unwrap();
    first.flush_read().register_roots(writer_epoch, None).await.unwrap();
    drop(first);
    let staged = newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().expect("the staged root's checkpoint");
    assert!(staged.through > published.through, "the released root is the newest listed object");

    let (mut second, opened) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(opened.root.through, published.through, "the walk opens from the root the register publishes");
    assert_eq!(super::visible_docs(&second).await, 2, "the log above the published root returns every acknowledged write");
    second.apply_transaction(&put(3, 3, "after the failover")).await.unwrap();
}

/// The previous writer's delayed register edit releases the staged root after the walk chose it. The open refuses
/// without holding the root again, and the next recovery skips it.
#[tokio::test]
async fn an_open_from_a_root_released_since_the_walk_is_refused_and_the_next_recovery_skips_it() {
    use rtdb_fold_persisted::durable_roots::durable_point;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "published")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    let published = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    first.apply_transaction(&put(2, 2, "above the published root")).await.unwrap();
    let writer_epoch = first.authority().unwrap();
    first.flush_writer().stage_root(writer_epoch, &flush::RootCut::Head).await.unwrap();

    log.silence(KEY);
    let next = log.log(&cell, [2; 32], DATABASE);
    let (won, writer) = seal_hot(&next, next.head().await.unwrap().version).await;
    let won = Won::failover(next, writer, cell.store.as_ref(), won).await.unwrap();
    assert!(won.root.through > published.through, "the register still held the staged root");
    first.flush_read().register_roots(writer_epoch, None).await.unwrap();
    drop(first);
    let refused = writer_database(&cell).await.seat_lifecycle().open_writer(won).await.unwrap_err();
    assert_eq!(refused.code, rtdb_reclaim_ledger::errors::ROOT_RELEASED);

    let (third, opened) = fail_over(&cell, &log, [3; 32]).await;
    assert_eq!(opened.root.through, published.through);
    assert_eq!(super::visible_docs(&third).await, 2);
}

/// The control for F5-4: a failover that opens from a published root publishes it at once, and owes it no erase job.
#[tokio::test]
async fn a_failover_keeps_publishing_the_published_root_it_opened_from() {
    use rtdb_fold_persisted::durable_roots::durable_point;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "published")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    let published = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
    drop(first);
    let (second, won) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(won.root.through, published.through);
    assert!(second.withheld_root().is_none());
}

/// The writer's reclaim port with every erase job refused; each other call goes to `inner`.
struct RefusedJobs(Arc<dyn crate::reclaim::WriterReclaim>);

#[async_trait::async_trait]
impl crate::reclaim::WriterReclaim for RefusedJobs {
    async fn admit_pending(&self, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()> {
        self.0.admit_pending(db, through, digest).await
    }

    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> { self.0.erase_retirement_windows() }

    async fn collect(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<()> { self.0.collect(log, head).await }

    async fn run_erasures(&self, _: &rtdb_log::KeeperTime, _: Uuid) -> Result<()> {
        Err(Anomaly::from_code(crate::errors::PARKING, "the erase jobs are unavailable"))
    }

    async fn owe_root(&self, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>) -> Result<()> {
        self.0.owe_root(issuer, database, root, masked).await
    }

    async fn page_kept_suspension(
        &self, time: &rtdb_log::KeeperTime, database: Uuid, end: u64, erase_by: rtdb_value::timestamp::Timestamp,
    ) {
        self.0.page_kept_suspension(time, database, end, erase_by).await;
    }

    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind> { self.0.erasure_behind(database) }

    async fn dispose_ended(
        &self, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded,
    ) -> Result<crate::reclaim::DisposalProgress> {
        self.0.dispose_ended(pool, ended).await
    }
}

/// N12-3: a root's `RootPublish` lands while the erase job it owes can neither run nor be armed. The register keeps it
/// pending, so the debt outlives the writer: a park refuses, and either this writer's next root or a successor's
/// replaces it. The control arms the job instead, and the root is published at once.
#[tokio::test]
async fn a_root_whose_erase_jobs_neither_ran_nor_were_armed_is_not_registered_as_published() {
    use rtdb_fold_persisted::durable_roots::durable_point;

    for (armable, crash) in [(true, false), (false, false), (false, true)] {
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let mut writer = wake(&cell, &handle, cold).await;
        writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        cell.erase(&mut writer, &super::erase(3, 1)).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
        let before = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");

        let jobs = Arc::clone(&writer.options.reclaim);
        writer.options.reclaim = Arc::new(RefusedJobs(Arc::clone(&jobs)));
        writer.options.due_reporter = if armable { Some(Arc::new(super::DueItems::default())) } else { None };
        writer.flush_cut.unrooted = Some(rtdb_fold_core::erasure::LedgerMark::empty());
        writer.apply_transaction(&put(4, 2, "kept")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("the root publishes whatever its jobs do");
        let root = writer.state().newest_root().unwrap().root_publish.through;
        let point = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
        if armable {
            assert_eq!(point.through.0, root.0, "the due item carries the job, so the root is published");
            continue;
        }
        assert_eq!(point, before, "a root whose jobs are owed is no durable point");
        assert_eq!(writer.seat_lifecycle().park_cold().await.unwrap_err().code, crate::errors::PARKING);

        if crash {
            drop(writer);
            let (second, _) = fail_over(&cell, &log, [2; 32]).await;
            assert!(second.flush_cut.unrooted.is_none(), "the successor ran the jobs its predecessor owed");
        } else {
            writer.options.reclaim = jobs;
            writer.erasure_work().reclaim_keys().await.unwrap();
            assert!(writer.withheld_root().is_none());
        }
        let point = durable_point(cell.store.as_ref(), DATABASE).await.unwrap().expect("a durable point");
        assert!(point.through.0 > root.0, "a covered root replaces it");
    }
}

/// F02-1: a writer publishes a flush's files, an erase's job runs, and the writer dies before any root names the files.
/// The job passed them over, so the successor owes it to its first root: while no job can run that root stays withheld,
/// and once one does no file opens on the erased row. Where a job can be armed the root is published, and the erase owes
/// it until the armed job judged its files. The control dies after its root named the same files: the job reached them,
/// and the successor's root owes nothing.
#[tokio::test]
async fn a_successor_owes_the_erase_jobs_over_files_its_predecessor_published_and_never_rooted() {
    for (rooted, armable) in [(false, false), (false, true), (true, false)] {
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let mut first = wake(&cell, &handle, cold).await;
        first.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
        first.flush_writer().flush().await.unwrap().expect("live rows are due");

        let before = super::unit_names(&cell).await;
        first.apply_transaction(&super::put_subject(2, 1)).await.unwrap();
        if rooted {
            first.flush_writer().flush().await.unwrap().expect("live rows are due");
        } else {
            let epoch = first.authority().unwrap();
            let upload = first.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
            first.flush_writer().append_tables(epoch, upload.upload().await.unwrap()).await.unwrap().expect("the tables publish");
        }
        assert_eq!(first.state().holds_unrooted_publication(), !rooted);
        let holding = written_holding_subject(&cell, &before).await;
        assert!(!holding.is_empty(), "the flush wrote the row");
        cell.erase(&mut first, &erase_subject(3)).await.unwrap();
        let time = first.keeper_time_source().unwrap();
        first.options.reclaim.run_erasures(&time, DATABASE).await.unwrap();
        assert_eq!(still_holding_subject(&cell, &holding).await.is_empty(), rooted, "a job reaches only files a root names");
        let Head::Open { writer: failed, .. } = handle.head().await.unwrap().value else { panic!("an awake head") };
        drop(first);

        log.silence(failed);
        let next = log.log(&cell, [2; 32], DATABASE);
        let current = next.head().await.unwrap();
        let (won, writer) = seal_hot(&next, current.version).await;
        let won = Won::failover(next, writer, cell.store.as_ref(), won).await.unwrap();
        let mut second = writer_database(&cell).await;
        let jobs = Arc::clone(&second.options.reclaim);
        second.options.reclaim = Arc::new(RefusedJobs(Arc::clone(&jobs)));
        second.options.due_reporter = if armable { Some(Arc::new(super::DueItems::default())) } else { None };
        second.seat_lifecycle().open_writer(won).await.unwrap();
        second.flush_writer().flush().await.unwrap();
        assert_eq!(second.withheld_root().is_none(), rooted || armable, "a root over files a job may have missed is not published");
        let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
        let progress = rtdb_erasure::progress::EraseProgressRecords::new(cell.store.as_ref(), "test");
        assert_eq!(progress.evidence(DATABASE, position).await.unwrap().owes_a_root(), !rooted, "the erase is told of the root before anything runs");

        second.options.reclaim = jobs;
        if armable {
            // What the due item runs. An earlier pass covered the erase through the root before this one.
            let time = second.keeper_time_source().unwrap();
            second.options.reclaim.run_erasures(&time, DATABASE).await.unwrap();
            assert!(!progress.evidence(DATABASE, position).await.unwrap().owes_a_root(), "its audit judged the root");
        }
        second.erasure_work().reclaim_keys().await.unwrap();
        assert!(second.withheld_root().is_none());
        let time = second.keeper_time_source().unwrap();
        second.options.reclaim.run_erasures(&time, DATABASE).await.unwrap();
        assert!(!progress.evidence(DATABASE, position).await.unwrap().owes_a_root(), "nor does a root that was never published hold the erase open");
        assert_eq!(still_holding_subject(&cell, &holding).await, Vec::<String>::new());
        assert_eq!(super::visible_docs(&second).await, 2, "the rows no erase hides are kept");
    }
}

/// Unrun. A writer masks a flush under an erase, publishes its files and dies before a root names them. The publication says so, so
/// the successor owes that erase nothing: its first root is published although no job can run.
#[tokio::test]
async fn a_successor_owes_no_job_for_an_erase_that_the_replayed_files_were_masked_under() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&super::put_subject(1, 1)).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    cell.erase(&mut first, &erase_subject(2)).await.unwrap();
    first.apply_transaction(&put(3, 2, "after the erase")).await.unwrap();
    let epoch = first.authority().unwrap();
    let upload = first.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    first.flush_writer().append_tables(epoch, upload.upload().await.unwrap()).await.unwrap().expect("the tables publish");
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    assert_eq!(first.state().unrooted_mark().and_then(|mark| mark.newest(*DATABASE.as_bytes())), Some(position));
    let Head::Open { writer: failed, .. } = handle.head().await.unwrap().value else { panic!("an awake head") };
    drop(first);

    log.silence(failed);
    let next = log.log(&cell, [2; 32], DATABASE);
    let current = next.head().await.unwrap();
    let (won, writer) = seal_hot(&next, current.version).await;
    let won = Won::failover(next, writer, cell.store.as_ref(), won).await.unwrap();
    let mut second = writer_database(&cell).await;
    second.options.reclaim = Arc::new(RefusedJobs(Arc::clone(&second.options.reclaim)));
    second.options.due_reporter = None;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    second.flush_writer().flush().await.unwrap();
    assert!(second.withheld_root().is_none(), "no erase came after the mark of the files, so no job is owed");
    assert!(second.flush_cut.unrooted.is_none());
}

/// Those of `names` that still open on the erased row. A unit an erase job punctured does not open.
async fn still_holding_subject(cell: &Cell, names: &[String]) -> Vec<String> {
    let mut holding = Vec::new();
    for name in names {
        let key = rtdb_blob::key::ObjectKey::new(name.clone()).unwrap();
        if cell.domain.read_object(&key, ObjectRead::Whole).await.is_ok_and(|bytes| super::holds_subject(&bytes)) {
            holding.push(name.clone());
        }
    }
    holding
}

#[tokio::test]
async fn takeover_after_the_boundary_control_lands_before_promotion() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "frozen")).await.unwrap();
    let frozen = first.state().head;
    drop(first);

    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    let epoch = second.authority().unwrap();
    second.apply_transaction(&put(2, 2, "above the boundary")).await.unwrap();
    let pending = second.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    let uploaded = pending.upload().await.unwrap();
    let cut = second.flush_writer().append_tables(epoch, uploaded).await.unwrap().unwrap();
    let stored = second.flush_writer().stage_root(epoch, &cut).await.unwrap().unwrap().0;
    assert_eq!(stored.named().through.0, frozen.0);
    let point = (frozen.0, stored.named().root);
    second.writes().append_root_record(epoch, stored).await.unwrap().unwrap();
    drop(second);

    let records = CollectionRecords::new(&cell.store);
    let before = records.read_root_register(DATABASE).await.unwrap().unwrap();
    assert!(before.pending().contains(&point));
    let end = segment(&handle).await;
    let (mut third, opened) = fail_over(&cell, &log, [3; 32]).await;
    assert_eq!(opened.root.through, frozen);
    let live = segment(&handle).await;
    assert!(matches!(live.genesis.predecessor, Predecessor::Segment { id, .. } if id == end.id));
    let through = live.genesis.predecessor_end();
    assert!(matches!(first_cut(&third, &live),
        Some(rtdb_fold_persisted::sections::FlushCut::Boundary { end, through_tx: Some(_) }) if end.0 == through.0));
    let inherited = records.read_root_register(DATABASE).await.unwrap().unwrap();
    assert!(inherited.epoch > before.epoch);
    assert!(inherited.pending().contains(&point));
    assert_eq!(third.withheld_root(), Some(point));
    assert_eq!(records.stage_boundary(DATABASE, AppendAuthority::fixture(before.epoch), point).await.unwrap_err().code,
        rtdb_reclaim_ledger::errors::WRITER_FENCED);
    third.flush_writer().flush().await.unwrap().unwrap();
    let replacement = third.state().newest_root().unwrap();
    assert_eq!(replacement.root_publish.through.0, through.0);
    assert!(third.state().contains_root_publish(&replacement.root_publish));
    assert_eq!(registered_at(&cell, through).await, (vec![replacement.root_publish.root], 1));
    assert_eq!(super::visible_docs(&third).await, 2);

    let own = third.authority().unwrap();
    let hot = handle.head().await.unwrap();
    let parked = third.seat_lifecycle().park_cold().await.unwrap();
    let sealed = third.seat_lifecycle().seal_parked(parked).await.unwrap();
    let image = image_of(&cell, DATABASE, &sealed).await;
    let ColdRoot::Root(root) = image.decode().unwrap() else { panic!("parked checkpoint") };
    let object = rtdb_fold_persisted::durable_roots::publication::put_cold(&cell.store, DATABASE, own.epoch.0, &image).await.unwrap();
    let stored = flush::StoredCut { image: image.clone(), object };
    let admission = records.admit_park(DATABASE, own, image.through.0).await.unwrap();
    let refused = third.flush_read().register_parked_root(own, &hot, admission, stored).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::PARK_HEAD, "an open head names no parked root, whatever object was written");
    let final_roots = records.read_root_register(DATABASE).await.unwrap().unwrap();
    assert_eq!(final_roots.root_published().collect::<Vec<_>>(), [(image.through.0, root.root_publish.root)]);
    assert!(final_roots.pending().is_empty());
}

#[tokio::test]
async fn takeover_replays_coverage_after_the_reply_and_projection_are_lost() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    let first = writer.state().newest_root().unwrap().root_publish.clone();
    writer.apply_transaction(&put(2, 2, "after")).await.unwrap();
    publish_without_coverage(&mut writer).await;
    let (through, root) = writer.withheld_root().unwrap();
    let publication = writer.state().newest_root().unwrap().at.0;
    let epoch = writer.authority().unwrap();
    let cover = rtdb_fold_persisted::sections::RootCovered { publication, through, root };
    writer.writes().append_section_group(epoch, vec![rtdb_history::Entry::single(&cover).unwrap()]).await.unwrap();
    assert!(writer.withheld_root().is_none());
    assert_eq!(registered_at(&cell, Lsn(through)).await.0, Vec::<[u8; 32]>::new());
    writer.apply_transaction(&put(3, 3, "keep the claim's boundary pending")).await.unwrap();
    drop(writer);
    let (second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert!(second.state().cut.is_some());
    assert_eq!(second.state().replayed().unwrap().covered(), Some(through), "the replay itself holds the covered root");
    assert!(second.state().root_history.covers((through, root)));
    assert!(second.state().root_history.covers((first.through.0, first.root)));
    assert_eq!(registered_at(&cell, Lsn(through)).await.0, [root]);
    assert_eq!(super::visible_docs(&second).await, 3);
}

/// A writer serves only over a replay that ends exactly at the head its own round answered.
#[tokio::test]
async fn a_token_forms_only_at_the_claimed_head_and_the_claimed_epoch() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let birth = image_of(&cell, DATABASE, &cold).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "claimed")).await.unwrap();
    let epoch = writer.authority().unwrap().epoch;
    let claim = super::super::writer::claim_head(&writer.db_log, epoch).await.unwrap().unwrap();
    assert_eq!(claim.head(), writer.state().head.0);
    let own = segment(&handle).await;
    let start = || super::super::writer::opened_from(&handle, &own, &birth).unwrap();
    let served = claim.opens(start()).unwrap().serving(writer.state().replayed().unwrap()).unwrap();
    assert_eq!((served.epoch(), served.head()), (epoch.0, writer.state().head.0));

    let stale = super::super::writer::claim_head(&writer.db_log, epoch).await.unwrap().unwrap();
    writer.apply_transaction(&put(2, 2, "after the claim")).await.unwrap();
    assert!(stale.opens(start()).unwrap().serving(writer.state().replayed().unwrap()).is_none(), "the replay ends past the claimed head");
    let other = WriterEpoch(epoch.0 + 1);
    assert!(super::super::writer::claim_head(&writer.db_log, other).await.unwrap().is_none(), "another writer's round");
}

/// Logkeeper's recovery theorem starts at a sealed segment. A segment that wakes from a parked head continues none, so its
/// writer opens only from the image its genesis names, and only on a basis that verifies.
#[tokio::test]
async fn a_wake_opens_only_from_the_image_its_genesis_names() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let birth = image_of(&cell, DATABASE, &cold).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "parked")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let image = image_of(&cell, DATABASE, &sealed).await;
    let (won, capability) = seal_hot(&handle, sealed.version).await;
    let own = capability.segment().clone();
    assert!(matches!(own.genesis.predecessor, Predecessor::Checkpoint(_)));

    let code = |image: &ColdImage| super::super::writer::opened_from(&handle, &own, image).err().map(|error| error.code);
    assert_eq!(code(&image), None);
    assert_eq!(code(&birth), Some(rtdb_fold_persisted::errors::ROOT_MISMATCH), "the birth image ends below the parked end");
    let mut other = image.clone();
    let RootBasis::Checkpoint(checkpoint) = &mut other.basis else { panic!("a parked root has its checkpoint") };
    checkpoint.chain[0] ^= 1;
    let mut database = writer_database(&cell).await;
    let refused = database.seat_lifecycle().open_writer(Won {
        log: handle.clone(), writer: capability, version: won.version, root: other, tail: Vec::new(),
    }).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::ROOT_MISMATCH);
    assert!(database.authority().is_err(), "a refused opening seats no writer");

    let (second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert_eq!(super::visible_docs(&second).await, 1, "the next takeover finds the parked image by itself");
}

#[tokio::test]
async fn a_direct_head_publication_is_registered_before_the_next_flush() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    let epoch = writer.authority().unwrap();
    let through = writer.state().head;
    let at = writer.flush_writer().publish_current_root(epoch).await.unwrap();
    let newest = writer.state().newest_root().unwrap();
    assert_eq!((newest.at, newest.root_publish.through.0), (at, through.0));
    let expected = newest.root_publish.root;
    assert_eq!(registered_at(&cell, through).await, (vec![expected], 1));
    assert_eq!(writer.forks().retained_root(Some(through.0)).await.unwrap(), (through.0, expected));
}

/// 13 N13-10: a database with nothing to write and a catalog its newest root already names still replaces a withheld
/// root in its next reclaim pass. The control pass, with nothing withheld, cuts nothing.
#[tokio::test]
async fn an_idle_database_replaces_a_withheld_root() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    writer.erasure_work().reclaim_keys().await.unwrap();
    let root = |writer: &WriterCore| {
        let newest = writer.state().newest_root().unwrap();
        (newest.root_publish.through.0, newest.root_publish.root)
    };
    let held = root(&writer);
    writer.erasure_work().reclaim_keys().await.unwrap();
    assert_eq!(root(&writer), held);

    writer.apply_transaction(&put(2, 2, "withheld")).await.unwrap();
    publish_without_coverage(&mut writer).await;
    let held = writer.withheld_root().unwrap();
    writer.erasure_work().reclaim_keys().await.unwrap();
    assert!(root(&writer).0 > held.0);
    assert!(writer.withheld_root().is_none());
}

async fn publish_without_coverage(writer: &mut WriterCore) {
    let epoch = writer.authority().unwrap();
    let pending = writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    let uploaded = pending.upload().await.unwrap();
    let cut = writer.flush_writer().append_tables(epoch, uploaded).await.unwrap().unwrap();
    let stored = writer.flush_writer().stage_root(epoch, &cut).await.unwrap().unwrap().0;
    writer.writes().append_root_record(epoch, stored).await.unwrap().unwrap();
}

#[tokio::test]
async fn consecutive_withheld_roots_skip_every_unpublished_root_in_newest_retained() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let current = |writer: &WriterCore| {
        let newest = writer.state().newest_root().unwrap();
        (newest.root_publish.through.0, newest.root_publish.root)
    };
    writer.apply_transaction(&put(1, 1, "r1")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("r1 flushes");
    let r1 = current(&writer);

    writer.apply_transaction(&put(2, 2, "r2")).await.unwrap();
    publish_without_coverage(&mut writer).await;
    let r2 = current(&writer);
    writer.apply_transaction(&put(3, 3, "r3")).await.unwrap();
    publish_without_coverage(&mut writer).await;
    assert!(!writer.state().root_history.covers(r2));
    assert!(!writer.state().root_history.covers(current(&writer)));

    let r3 = current(&writer);
    assert_eq!(writer.forks().retained_root(Some(r3.0)).await.unwrap(), r1);

    writer.apply_transaction(&put(4, 4, "keep the claim's boundary pending")).await.unwrap();
    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    assert!(second.state().cut.is_some());
    assert!(!second.state().root_history.covers(r2));
    assert!(!second.state().root_history.covers(r3));
    assert_eq!(second.forks().retained_root(Some(r3.0)).await.unwrap(), r1);
    let (through, digest) = second.forks().retained_root(None).await.unwrap();
    assert!(through > r3.0);
    assert!(second.state().root_history.covers((through, digest)));
    assert!(second.state().cut.is_none());
}

/// Erases the row [`super::put_subject`] writes.
fn erase_subject(key: u8) -> GuardedWrite {
    super::request(key, RowEffect::Erase { table: super::table(), ids: vec![EntityId::String(super::SUBJECT.into())], permit_digest: None })
}

/// The units written since `before` that hold the erased row's id or value in the clear.
async fn written_holding_subject(cell: &Cell, before: &BTreeSet<String>) -> Vec<String> {
    super::opened_since(cell, before).await.into_iter()
        .filter(|(_, bytes)| super::holds_subject(bytes)).map(|(name, _)| name).collect()
}

/// S1 holds the subject row unflushed, and S2's writer is seated at S1's fenced end with its boundary root still owed.
async fn awake_above_an_unrooted_boundary(cell: &Cell, log: &Mem) -> (DatabaseLog, WriterCore) {
    let (handle, cold) = born(cell, log).await;
    let mut first = wake(cell, &handle, cold).await;
    first.apply_transaction(&super::put_subject(1, 1)).await.unwrap();
    let (second, _) = fail_over(cell, log, [2; 32]).await;
    (handle, second)
}

/// The published roots of the database's register at `end`, and every root it walks there.
async fn registered_at(cell: &Cell, end: Lsn) -> (Vec<[u8; 32]>, usize) {
    let register = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .read_root_register(DATABASE).await.unwrap().expect("a root register");
    (
        register.root_published().filter(|root| root.0 == end.0).map(|root| root.1).collect(),
        register.protected().filter(|root| root.0 == end.0).count(),
    )
}

/// F13-14. S2's writer acknowledges an erase above S1's end and dies before its boundary root publishes. The state at the
/// sealed end still holds the row, and only the erase ledger says it is gone. The control differs in the erase alone.
#[tokio::test]
async fn a_recovered_boundary_root_holds_no_row_an_erase_past_the_sealed_end_hides() {
    for erased in [true, false] {
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, mut second) = awake_above_an_unrooted_boundary(&cell, &log).await;
        if erased {
            cell.erase(&mut second, &erase_subject(2)).await.unwrap();
        }
        drop(second);

        let before = super::unit_names(&cell).await;
        let observed = handle.observe_head().await.unwrap();
        let recovered = cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
        assert_eq!(recovered.through, segment(&handle).await.genesis.predecessor_end());
        let holding = written_holding_subject(&cell, &before).await;
        assert_eq!(holding.is_empty(), erased, "the recovery wrote the row into {holding:?}");
        let reader = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.into_head()).await.unwrap();
        assert_eq!(super::visible_docs(&reader).await, if erased { 1 } else { 2 }, "the rows no erase hides are kept");
    }
}

/// F13-14, at or below the end: the same erase acknowledged on S1 is in the sealed state and its ledger alike.
#[tokio::test]
async fn a_recovered_boundary_root_holds_no_row_an_erase_below_the_sealed_end_removed() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&super::put_subject(1, 1)).await.unwrap();
    cell.erase(&mut first, &erase_subject(2)).await.unwrap();
    let erased = first.state().transactions.head().catalog().last_erase(&super::table());
    assert!(erased.is_some());
    let version = handle.observe_head().await.unwrap().head.version;
    drop(first);
    let (_, dead) = seal_hot(&handle, version).await;
    drop(dead);

    let before = super::unit_names(&cell).await;
    let observed = handle.observe_head().await.unwrap();
    cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
    assert_eq!(written_holding_subject(&cell, &before).await, Vec::<String>::new());
    let reader = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.into_head()).await.unwrap();
    assert_eq!(reader.state().transactions.head().catalog().last_erase(&super::table()), erased,
        "a cold manifest of the table still waits for this erase");
}

/// The erase lands after the recovery read the ledgers and before it publishes. The first attempt's files hold the row:
/// it stays pending with no object, the published root is projected again, and no file it names holds the row.
#[tokio::test]
async fn an_erase_acknowledged_while_a_boundary_root_is_derived_is_not_published_over() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, mut second) = awake_above_an_unrooted_boundary(&cell, &log).await;
    let observed = handle.observe_head().await.unwrap();
    let end = segment(&handle).await.genesis.predecessor_end();
    let mut reader = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.head.clone()).await.unwrap();
    cell.erase(&mut second, &erase_subject(2)).await.unwrap();
    drop(second);

    reader.writerless_boundary(&handle, &observed).await.unwrap();
    let (published, walked) = registered_at(&cell, end).await;
    assert_eq!((published.len(), walked), (1, 2), "the overtaken attempt stays registered, pending, for the erase job to reach");
    let newest = rtdb_fold_persisted::durable_roots::newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    let ColdRoot::Root(root) = newest.decode().unwrap() else { panic!("a root of the database's own") };
    assert_eq!((newest.through, root.root_publish.root), (end, published[0]), "the overtaken attempt has no root object");

    let recovered = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.into_head()).await.unwrap();
    let tries = recovered.head().catalog().tries(&super::table()).await.unwrap();
    assert!(!tries.files().is_empty());
    for file in tries.files() {
        for name in file.descriptor.object_names() {
            let key = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap();
            let bytes = cell.domain.read_object(&key, ObjectRead::Whole).await.unwrap();
            assert!(!super::holds_subject(&bytes), "the published root names {key:?}, which holds the erased row");
        }
    }
    assert_eq!(super::visible_docs(&recovered).await, 1);
}

/// The database's masking mark, read past every cache.
async fn marked(cell: &Cell) -> Option<u64> {
    let reader = cell.storage.reader_state(DATABASE).await.unwrap();
    reader.options.masking_marks.as_ref().expect("the cell keeps masking marks").read(DATABASE).await.unwrap().erase
}

/// S1 commits the subject row's erase and stops before its masking mark rises, with its ledger entry written or not, and
/// S2's segment is installed at S1's fenced end with no writer.
async fn sealed_over_an_unmarked_erase(cell: &Cell, log: &Mem, entry_written: bool) -> DatabaseLog {
    let (handle, cold) = born(cell, log).await;
    let mut first = wake(cell, &handle, cold).await;
    first.apply_transaction(&super::put_subject(1, 1)).await.unwrap();
    if entry_written {
        first.options.masking_marks.as_ref().expect("the cell keeps masking marks").open(cell.store.as_ref(), DATABASE, u64::MAX, None).await.unwrap();
    }
    cell.marks.failing.store(true, Ordering::SeqCst);
    if !entry_written {
        cell.faults.fail_next_write("/erase-ledger/");
    }
    assert!(cell.erase(&mut first, &erase_subject(2)).await.is_err(), "no receipt answers an erase whose mark did not rise");
    cell.marks.failing.store(false, Ordering::SeqCst);
    let version = handle.observe_head().await.unwrap().head.version;
    drop(first);
    let (_, dead) = seal_hot(&handle, version).await;
    drop(dead);
    assert_eq!(marked(cell).await, None, "the erase is committed and unmarked");
    handle
}

/// F01-1, N13-9. The sealed segment commits an erase whose mark never rose, and no writer will finish it. The recovery
/// publishes the entry and mark from the sealed record first, then a root that holds no erased row. A repeat marks and
/// publishes nothing new.
#[tokio::test]
async fn a_boundary_recovery_finishes_a_committed_erase_whose_mark_never_rose() {
    for entry_written in [true, false] {
        let cell = Cell::new();
        let log = Mem::new();
        let handle = sealed_over_an_unmarked_erase(&cell, &log, entry_written).await;
        let end = segment(&handle).await.genesis.predecessor_end();
        let before = super::unit_names(&cell).await;
        let observed = handle.observe_head().await.unwrap();

        let recovered = cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
        assert_eq!(recovered.through, end);
        let mark = marked(&cell).await.expect("the recovery raised the owed mark");
        let listed = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
        assert_eq!(listed.iter().copied().max(), Some(mark), "the mark names the written entry");
        assert_eq!(written_holding_subject(&cell, &before).await, Vec::<String>::new());
        let reader = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.head.clone()).await.unwrap();
        assert_eq!(super::visible_docs(&reader).await, 1);

        cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
        assert_eq!(marked(&cell).await, Some(mark));
        assert_eq!(registered_at(&cell, end).await.0.len(), 1, "one root is published at the sealed end");
    }
}

/// The database is dropped before any writer finished the erase. The replay of the ended log publishes it, and a repeat
/// changes nothing.
#[tokio::test]
async fn an_ended_log_publishes_the_erase_it_still_owes() {
    for entry_written in [true, false] {
        let cell = Cell::new();
        let log = Mem::new();
        let handle = sealed_over_an_unmarked_erase(&cell, &log, entry_written).await;
        let end = segment(&handle).await.genesis.predecessor_end();
        let version = handle.observe_head().await.unwrap().head.version;
        let next = Next::End(logkeeper_contract::Ending::Closed { expected_end: end, memo: bytes::Bytes::new() });
        let ended = handle.heads().seal(logkeeper_contract::SealEnvelope::new(&handle.log_ref(), version, next)).await.unwrap().into_head();

        cell.storage.finish_ended_erasure(handle.clone(), ended.clone()).await.unwrap();
        let mark = marked(&cell).await.expect("the replay raised the owed mark");
        let listed = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
        assert_eq!(listed.iter().copied().max(), Some(mark));
        cell.storage.finish_ended_erasure(handle, ended).await.unwrap();
        assert_eq!(marked(&cell).await, Some(mark));
    }
}

/// Two recoveries that both opened before either acted settle one erase and publish one root.
#[tokio::test]
async fn two_recoveries_of_one_unmarked_erase_publish_one_mark_and_one_root() {
    let cell = Cell::new();
    let log = Mem::new();
    let handle = sealed_over_an_unmarked_erase(&cell, &log, false).await;
    let end = segment(&handle).await.genesis.predecessor_end();
    let observed = handle.observe_head().await.unwrap();
    let mut one = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.head.clone()).await.unwrap();
    let mut two = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.head.clone()).await.unwrap();
    let winner = one.writerless_boundary(&handle, &observed).await.unwrap();
    let mark = marked(&cell).await;
    let other = two.writerless_boundary(&handle, &observed).await.unwrap();
    assert_eq!(other, winner, "a competing recovery must return the published checkpoint");
    assert_eq!(marked(&cell).await, mark);
    assert_eq!(registered_at(&cell, end).await.0.len(), 1);
}

/// A recovery that stalled while the head moved to another tenure raises no mark and registers no root. A writer
/// seated after it finishes the same erase.
#[tokio::test]
async fn a_recovery_of_a_superseded_tenure_marks_nothing() {
    let cell = Cell::new();
    let log = Mem::new();
    let handle = sealed_over_an_unmarked_erase(&cell, &log, true).await;
    let end = segment(&handle).await.genesis.predecessor_end();
    let observed = handle.observe_head().await.unwrap();
    let mut stalled = cell.storage.recorded_reader_state_at_head(handle.clone(), observed.head.clone()).await.unwrap();
    let (_, replaced) = seal_hot(&handle, observed.head.version).await;
    drop(replaced);

    let refused = stalled.writerless_boundary(&handle, &observed).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::LOSS_BOUNDARY_PENDING);
    assert_eq!(marked(&cell).await, None);
    let register = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).read_root_register(DATABASE).await.unwrap();
    assert!(register.is_none_or(|register| register.protected().all(|root| root.0 != end.0)), "the stalled recovery registered a root");

    let (writer, _) = fail_over(&cell, &log, [2; 32]).await;
    assert!(marked(&cell).await.is_some());
    assert_eq!(super::visible_docs(&writer).await, 1);
}

/// Safety cannot be established: the mark of an erase at or below the sealed end still cannot be written, then a ledger
/// that cannot be read. Neither publishes a root. The first case recovers once the marks answer.
#[tokio::test]
async fn a_boundary_root_is_withheld_while_its_erase_coverage_cannot_be_read() {
    use rtdb_fold_persisted::durable_roots::durable_point;

    let cell = Cell::new();
    let log = Mem::new();
    let handle = sealed_over_an_unmarked_erase(&cell, &log, true).await;
    let observed = handle.observe_head().await.unwrap();
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(cell.storage.writerless_boundary(handle.clone(), &observed).await.is_err());
    cell.marks.failing.store(false, Ordering::SeqCst);
    assert_eq!(marked(&cell).await, None);
    let base = segment(&handle).await.genesis.base;
    assert!(!durable_point(cell.store.as_ref(), DATABASE).await.unwrap().is_some_and(|point| reaches(&point, base)));
    cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
    assert!(durable_point(cell.store.as_ref(), DATABASE).await.unwrap().is_some_and(|point| reaches(&point, base)));

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, mut second) = awake_above_an_unrooted_boundary(&cell, &log).await;
    cell.erase(&mut second, &erase_subject(2)).await.unwrap();
    drop(second);
    let ledger = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}", DATABASE.simple())).unwrap();
    for entry in cell.store.list(Some(&ledger)).await.unwrap() {
        cell.plant(&entry.key, bytes::Bytes::from_static(b"not a ledger entry")).await;
    }
    let observed = handle.observe_head().await.unwrap();
    assert!(cell.storage.writerless_boundary(handle.clone(), &observed).await.is_err());
    let base = segment(&handle).await.genesis.base;
    assert!(!durable_point(cell.store.as_ref(), DATABASE).await.unwrap().is_some_and(|point| reaches(&point, base)));
}

/// The recovery stops at its root object. Its root is pending and its files are already masked, and the retry derives and
/// publishes another.
#[tokio::test]
async fn a_recovery_stopped_at_its_root_object_leaves_a_masked_pending_root_and_runs_again() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, mut second) = awake_above_an_unrooted_boundary(&cell, &log).await;
    cell.erase(&mut second, &erase_subject(2)).await.unwrap();
    drop(second);
    let before = super::unit_names(&cell).await;
    let observed = handle.observe_head().await.unwrap();
    let end = segment(&handle).await.genesis.predecessor_end();
    cell.faults.fail_next_write("/roots/");
    assert!(cell.storage.writerless_boundary(handle.clone(), &observed).await.is_err());
    let (published, walked) = registered_at(&cell, end).await;
    assert_eq!((published.len(), walked), (0, 1));
    assert_eq!(written_holding_subject(&cell, &before).await, Vec::<String>::new());

    cell.storage.writerless_boundary(handle.clone(), &observed).await.unwrap();
    assert_eq!(registered_at(&cell, end).await.0.len(), 1);
    assert_eq!(written_holding_subject(&cell, &before).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_reseal_claim_freezes_its_predecessors_unflushed_rows_and_the_flush_loop_retires_it() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    first.apply_transaction(&put(2, 2, "unflushed on S1")).await.unwrap();
    let s1 = segment(&handle).await;

    let (mut second, _) = resealed(&cell, &log, &handle, first).await;
    let g = segment(&handle).await;
    assert!(matches!(first_cut(&second, &g), Some(rtdb_fold_persisted::sections::FlushCut::Boundary { end, through_tx: Some(_) }) if end == boundary_of(&g)),
        "the boundary cut freezes the predecessor's unflushed row");
    assert!(log.holds_key(s1.id), "S1 retires only once the boundary root's upload publishes");
    second.apply_transaction(&put(3, 3, "admitted while the cut uploads")).await.unwrap();
    second.flush_writer().flush().await.unwrap().expect("the flush loop completes the boundary cut");
    assert!(!log.holds_key(s1.id), "S1's K_S is retired once the boundary root registers");
    assert_eq!(segment(&handle).await, g, "no roll follows the claim");
    assert_eq!(super::visible_docs(&second).await, 3);
}

#[tokio::test]
async fn a_boundary_cut_supersedes_an_inherited_unpublished_cut_and_its_root_covers_every_row() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "on S0")).await.unwrap();
    let s0 = segment(&handle).await;
    let (mut second, _) = resealed(&cell, &log, &handle, first).await;
    second.flush_writer().flush().await.unwrap().expect("the reseal's boundary cut publishes");
    let s1 = segment(&handle).await;
    let at_cut = second.apply_transaction(&put(2, 2, "under the cut")).await.unwrap();
    let writer_epoch = second.authority().unwrap();
    second.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    second.apply_transaction(&put(3, 3, "past the cut")).await.unwrap();
    drop(second);

    let (mut third, won) = fail_over(&cell, &log, [2; 32]).await;
    assert!(won.tail.contains(&s1), "the failover's tail holds the segment the cut lies in");
    let g = segment(&handle).await;
    assert!(matches!(first_cut(&third, &g), Some(rtdb_fold_persisted::sections::FlushCut::Boundary { end, through_tx: Some(_) }) if end == boundary_of(&g)),
        "the claim's boundary cut supersedes the inherited cut and freezes its rows and the rows past it");
    third.flush_writer().flush().await.unwrap().expect("the boundary cut publishes");
    let newest = rtdb_fold_persisted::durable_roots::newest_object(cell.store.as_ref(), DATABASE).await.unwrap().expect("a root");
    assert_eq!(newest.through, g.genesis.predecessor_end(), "the root covers the boundary, not the inherited cut's tip");
    assert!(matches!(newest.basis.own_checkpoint(), Some(Checkpoint { evidence: CheckpointEvidence::Sealed { .. }, .. })),
        "Committed evidence cannot certify the boundary, whose seal's commit may lie below it");
    assert!(!log.holds_key(s0.id) && !log.holds_key(s1.id), "S0 and S1 drop below the boundary root");
    assert_eq!(super::visible_docs(&third).await, 3);

    let basis = third.forks().fork_root(CHILD, ForkFrom::AsOf(at_cut.system_time)).await.unwrap();
    let forked = third.forks().shared_birth(CHILD, &basis, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked, None).await.unwrap();
    handle.sibling(CHILD).create(forked.root.clone()).await.expect("the fork's root basis verifies");
    let child = wake_db(&cell, &handle, CHILD).await;
    assert_eq!(super::visible_docs(&child).await, 2, "the child reads the parent as of the cut");
}

#[tokio::test]
async fn a_roll_after_an_unpublished_checkpoint_preserves_its_page_names_and_retires_the_segment() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let old = segment(&handle).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    writer.apply_transaction(&put(2, 2, "after")).await.unwrap();
    let uploaded = upload.upload().await.unwrap();
    writer.flush_writer().append_tables(epoch, uploaded).await.unwrap().expect("the cut is still pending");
    let cut = writer.state().cut.clone().unwrap();
    let catalog = writer.catalogs().checkpoint(writer.state().transactions.head().catalog(), &cut.meta).unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(DATABASE, writer.catalogs());
    let publication = writer.flush_read().publications().unwrap().publication();
    rtdb_fold_persisted::catalog::roots::write_root(
        &catalog, empty.catalog(), rtdb_value::coord::Lsn(cut.through()), &publication.store,
    ).await.unwrap();
    publication.keys.publish().await.unwrap();
    log.lose_member(old.id);
    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
    let boundary = segment(&handle).await.genesis.predecessor_end();
    assert!(cut.through() < boundary.0);
    writer.flush_writer().flush().await.unwrap();
    assert_eq!(writer.state().root_publishes.as_ref().unwrap().1.root_publish.through.0, boundary.0);
    assert!(!log.holds_key(old.id));
    assert_eq!(super::visible_docs(&writer).await, 2);
}

#[tokio::test]
async fn a_bitemporal_head_fork_pins_the_rolled_end_before_the_new_boundary_record() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.apply_transaction(&put(1, 1, "before the roll")).await.unwrap();
    let old = segment(&handle).await;
    log.lose_member(old.id);
    let from = ForkFrom::Bitemporal { position: None, system_time: None, valid_time: Timestamp(75) };
    let basis = writer.forks().fork_root(CHILD, from).await.unwrap();
    let rolled = segment(&handle).await;
    assert_ne!(rolled.id, old.id);
    let end = writer.state().stream.version(rolled.genesis.predecessor_end()).unwrap();
    assert_eq!(end, first.basis.version());
    assert_eq!(basis.exact(), Some((end, first.system_time)));
    assert_eq!(basis.cut().exact().unwrap().valid_time, Some(Timestamp(75)));
}

#[tokio::test]
async fn a_self_roll_opens_its_fresh_segment_with_the_boundary_cut_and_retires_the_old_one() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    writer.apply_transaction(&put(2, 2, "live at the roll")).await.unwrap();
    let s1 = segment(&handle).await;
    log.lose_member(s1.id);

    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
    let s2 = segment(&handle).await;
    writer.apply_transaction(&put(3, 3, "after the roll")).await.unwrap();
    assert!(matches!(first_cut(&writer, &s2), Some(rtdb_fold_persisted::sections::FlushCut::Boundary { end, through_tx: Some(_) }) if end == boundary_of(&s2)),
        "the roll's first record on the fresh segment is its boundary cut, ahead of the next write");
    assert!(!log.holds_key(s1.id), "the roll uploads its boundary cut at once, and S1 retires below its root");
    assert_eq!(super::visible_docs(&writer).await, 3);
}

#[tokio::test]
async fn an_idle_self_roll_publishes_its_empty_boundary_root_and_retires_the_old_segment_at_once() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let s1 = segment(&handle).await;
    log.lose_member(s1.id);
    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
    assert!(writer.state().cut.is_none(), "the idle roll's boundary root published with no upload");
    assert!(!log.holds_key(s1.id), "S1 retires with no write after the roll");
}

#[test]
fn only_a_roll_due_by_age_alone_waits_for_an_unpublished_cut() {
    assert!(crate::pipeline::seat::roll_waits(true, false), "an age-due roll waits for the cut in flight");
    assert!(!crate::pipeline::seat::roll_waits(true, true), "a forced roll never waits");
    assert!(!crate::pipeline::seat::roll_waits(false, false), "with no cut pending a due roll proceeds");
}

#[tokio::test]
async fn a_forced_roll_over_an_unpublished_own_cut_supersedes_it_with_its_boundary_cut() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "under the cut")).await.unwrap();
    let writer_epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let s1 = segment(&handle).await;
    log.lose_member(s1.id);
    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)), "a lost member forces the roll");
    assert!(writer.flush_writer().finish_cut(writer_epoch, upload.upload().await.unwrap()).await.unwrap().is_none(),
        "the superseded cut's upload publishes nothing");
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.state().cut.is_none(), "the boundary cut published");
    assert!(!log.holds_key(s1.id));
    assert_eq!(super::visible_docs(&writer).await, 1);
}

#[tokio::test]
async fn an_own_cut_that_a_roll_overtook_is_certified_by_the_seal_it_kept_and_by_no_other_segment() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "under the cut")).await.unwrap();
    let epoch = writer.authority().unwrap();
    let _upload = writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let cut = writer.state().cut.clone().unwrap();
    let rtdb_tx::replay::CutTip::Own(seal) = cut.tip else { panic!("a cut inside its writer's segment is its own") };
    let left = segment(&handle).await;
    log.lose_member(left.id);
    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
    let open = segment(&handle).await;
    assert_ne!(open.id, left.id);

    let through = Lsn(cut.through());
    let certify = |segment: &SegmentRef, seal: BatchSeal| flush::overtaken_checkpoint(
        segment, handle.verifier.as_ref(), seal, through, [7; 32],
    );
    let checkpoint = certify(&left, seal).unwrap();
    assert_eq!((checkpoint.through, checkpoint.chain, checkpoint.opaque_root_digest), (through, seal.chain, [7; 32]));
    assert_eq!(checkpoint.genesis().id(), left.id);
    assert!(certify(&open, seal).is_err(), "the seal is of the segment that was left");
    assert!(certify(&left, BatchSeal { chain: [8; 32], ..seal }).is_err(), "the writer signed another chain");
}

/// Negative control: a roll that waits for the cut answers `NotDue`, and the cut keeps the head from before the raise.
#[tokio::test]
async fn a_roll_past_a_cut_takes_its_rows_at_the_head_after_it() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "under the cut")).await.unwrap();
    let writer_epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let before = writer.state().cut.as_ref().unwrap().at;
    writer.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
    assert_eq!(writer.seat_lifecycle().roll_for_space().await.unwrap(), crate::pipeline::Roll::NotDue);
    assert!(matches!(writer.seat_lifecycle().roll_past_cut().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
    assert!(writer.state().cut.as_ref().is_none_or(|cut| cut.at > before), "the boundary cut took its place");
    assert!(writer.flush_writer().finish_cut(writer_epoch, upload.upload().await.unwrap()).await.unwrap().is_none());
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.state().cut.is_none());
    assert_eq!(super::visible_docs(&writer).await, 2);
}

#[tokio::test]
async fn checkpoint_preparation_superseded_by_a_forced_roll_cannot_publish_in_the_same_epoch() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "under the cut")).await.unwrap();
    let epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    let cut = writer.flush_writer().append_tables(epoch, upload.upload().await.unwrap()).await.unwrap().unwrap();
    let checkpoint = writer.flush_writer().prepare_cut(epoch, &cut).await.unwrap();
    let image = checkpoint.prepare().await.unwrap();
    let plan = writer.flush_writer().prepare_retention(epoch, image).await.unwrap().unwrap();
    let prepared = plan.prepare().await.unwrap();
    log.lose_member(segment(&handle).await.id);
    assert!(matches!(writer.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
    assert_eq!(writer.authority().unwrap().epoch, epoch.epoch);
    let head = writer.state().head;
    assert!(writer.flush_writer().commit_cut(epoch, prepared).await.unwrap().is_none());
    assert_eq!(writer.state().head, head);
    assert!(writer.state().cut.is_none());
    assert_eq!(super::visible_docs(&writer).await, 1);
}

#[tokio::test]
async fn a_self_roll_after_an_uncommitted_catalog_only_root_retires_its_segment() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    let s1 = segment(&handle).await;
    let head = first.state().head;
    let writer_epoch = first.authority().unwrap();
    let published = first.state().newest_root().unwrap().root_publish.through;
    first.flush_writer().stage_root(writer_epoch, &flush::RootCut::Head).await.unwrap();
    let newest = rtdb_fold_persisted::durable_roots::newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap();
    assert_eq!(newest.map(|checkpoint| checkpoint.through), Some(head), "the staged root is certified and listed");
    log.lose_member(s1.id);
    assert!(matches!(first.seat_lifecycle().roll().await.unwrap(), crate::pipeline::Roll::InPlace(_)));
    assert_eq!(first.authority().unwrap().epoch, writer_epoch.epoch);
    let rolled = segment(&handle).await;
    assert_eq!(rolled.genesis.predecessor_end(), head);
    let logkeeper_contract::Predecessor::Segment { checkpoint: handover, .. } = &rolled.genesis.predecessor else {
        panic!("a roll continues the sealed segment")
    };
    assert_eq!(handover.as_ref().map(|checkpoint| checkpoint.through.0), Some(published.0),
        "the roll hands over the published root, not the newer one whose RootPublish never landed");
    let images: Vec<_> = rtdb_fold_persisted::durable_roots::root_images(cell.store.as_ref(), DATABASE).await.unwrap()
        .into_iter().map(|(key, image)| (key, image.unwrap())).filter(|(_, image)| image.through == head).collect();
    assert_eq!(images.len(), 2);
    assert_eq!(images[0].1.root, images[1].1.root);
    assert_ne!(images[0].1.basis, images[1].1.basis);
    let checkpoint = rtdb_fold_persisted::durable_roots::newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    assert!(matches!(checkpoint.evidence, logkeeper_contract::CheckpointEvidence::Sealed { .. }));
    let named = rtdb_fold_persisted::durable_roots::RootNamed::Object(checkpoint.opaque_root_digest);
    let selected = rtdb_fold_persisted::durable_roots::object_at(cell.store.as_ref(), DATABASE, head, named).await.unwrap();
    assert_eq!(selected.basis.own_checkpoint(), Some(&checkpoint));
    assert!(first.state().cut.is_none());
    assert!(!log.holds_key(s1.id));
    assert_eq!(super::visible_docs(&first).await, 1);
}

/// C1: a predecessor's head root object written ahead of a `RootPublish` that never landed sits at the boundary a
/// failover's claim cuts; the claim's boundary root takes a name of its own beside it.
#[tokio::test]
async fn a_boundary_root_at_a_predecessors_unpublished_root_object_publishes_under_its_own_name() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    let s1 = segment(&handle).await;
    let head = first.state().head;
    log.limit_appends(KEY, 0);
    let writer_epoch = first.authority().unwrap();
    first.flush_writer().publish_current_root(writer_epoch).await.expect_err("the crash: its RootPublish never commits");
    assert_eq!(rtdb_fold_persisted::durable_roots::object_keys_at(cell.store.as_ref(), DATABASE, head).await.unwrap().len(), 1,
        "the head root's object was written ahead of its RootPublish");
    drop(first);

    let (second, _) = fail_over(&cell, &log, [2; 32]).await;
    let g = segment(&handle).await;
    assert_eq!(g.genesis.predecessor_end(), head, "the fence recovered the unpublished root's position");
    assert_eq!(rtdb_fold_persisted::durable_roots::object_keys_at(cell.store.as_ref(), DATABASE, head).await.unwrap().len(), 2,
        "the boundary root coexists with the predecessor's object at the same position");
    assert!(second.state().cut.is_none(), "the boundary root published");
    assert!(!log.holds_key(s1.id), "S1 retires below it");
}

/// C1: a wake whose segment stays empty leaves the park root object at the boundary the next claim cuts.
#[tokio::test]
async fn a_claim_after_an_empty_wake_segment_publishes_its_boundary_root_beside_the_park_root() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.apply_transaction(&put(1, 1, "parked")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let at = parked.root.through;
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let mut woken = wake(&cell, &handle, cold).await;
    // The wake continues a checkpoint. Only the next claimant continues a sealed segment.
    assert!(matches!(woken.segment_opening(), Ok(rtdb_tx::replay::SegmentOpening::Beacon)));
    let epoch = woken.authority().unwrap();
    let empty = woken.db_log.seat().unwrap().segment();
    let error = woken.flush_writer().cut_boundary(epoch, at).await.unwrap_err();
    assert_eq!(error.code, crate::errors::FLUSH);
    assert_eq!(woken.state().head, at);
    drop(woken);

    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    let g = segment(&handle).await;
    assert_eq!(g.genesis.predecessor_end(), at, "the empty wake segment ends at the park root");
    assert_eq!(empty.genesis.base, g.genesis.base);
    assert_ne!(empty.id, g.id);
    let stand = second.db_log.seat().unwrap().stand();
    assert_eq!(stand.segment_holding(g.genesis.base).unwrap().0.id, g.id);
    assert_eq!(first_cut(&second, &g), Some(rtdb_fold_persisted::sections::FlushCut::Boundary { end: boundary_of(&g), through_tx: None }));
    assert_eq!(rtdb_fold_persisted::durable_roots::object_keys_at(cell.store.as_ref(), DATABASE, at).await.unwrap().len(), 2,
        "the boundary root sits beside the park root object");
    second.apply_transaction(&put(2, 2, "after the claim")).await.unwrap();
    assert_eq!(super::visible_docs(&second).await, 2);
}

/// C13: a failover opens from a previous claimant's boundary root object whose `RootPublish` never landed; collection
/// keeps it and its files until the new claimant's own boundary root publishes.
#[tokio::test]
async fn a_failover_from_an_unpublished_boundary_root_keeps_it_until_its_own_boundary_root_publishes() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "unflushed on S1")).await.unwrap();
    drop(first);
    let (mut second, _) = fail_over(&cell, &log, [2; 32]).await;
    let g = segment(&handle).await;
    let boundary = g.genesis.predecessor_end();
    log.limit_appends([2; 32], 1);
    second.flush_writer().flush().await.expect_err("the crash: the boundary cut's publications commit, its RootPublish does not");
    let objects = rtdb_fold_persisted::durable_roots::object_keys_at(cell.store.as_ref(), DATABASE, boundary).await.unwrap();
    assert_eq!(objects.len(), 1, "the boundary root object was written ahead of its RootPublish");
    drop(second);

    let (third, won) = fail_over(&cell, &log, [3; 32]).await;
    assert_eq!(won.root.through, boundary, "the walk opens from the unpublished boundary root object");
    collect_all(&cell).await;
    assert!(cell.stored(&objects[0]).await, "collection keeps the previous claimant's boundary root object");
    assert_eq!(super::visible_docs(&third).await, 1);
    assert!(third.state().cut.is_none(), "the new claimant's own boundary root published");
}

/// C11: a failure while publishing a claim's empty boundary root leaves the cut pending; the claim still opens a serving
/// writer, and the flush loop publishes the root later.
#[tokio::test]
async fn a_failed_empty_boundary_root_leaves_its_cut_pending_and_the_claim_still_serves() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    let s1 = segment(&handle).await;
    let stale = first.authority().unwrap();
    drop(first);

    let handle = log.log(&cell, [2; 32], DATABASE);
    let current = handle.head().await.unwrap();
    log.silence(KEY);
    let (won, writer) = seal_hot(&handle, current.version).await;
    let won = Won::failover(handle.clone(), writer, cell.store.as_ref(), won).await.unwrap();
    let mut second = writer_database(&cell).await;
    // The upload of the boundary cut fails: a closed gate refuses it.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    gate.close();
    second.flush_cut.upload_gate = Some(gate);
    second.seat_lifecycle().open_writer(won).await.expect("the claim serves though its boundary root did not publish");
    assert!(second.state().cut.is_some(), "the boundary cut landed and its root did not");
    let epoch = second.authority().unwrap();
    let before = second.state().head;
    assert_eq!(second.flush_writer().publish_current_root(epoch).await.unwrap_err().code, crate::errors::CUT_IN_PROGRESS);
    assert_eq!(second.state().head, before);
    assert!(cell.incidents.count(crate::incidents::BOUNDARY_ROOT_PENDING_TOTAL) >= 1, "the pending boundary root pages");
    assert!(log.holds_key(s1.id));
    second.apply_transaction(&put(2, 2, "served meanwhile")).await.unwrap();
    second.flush_cut.upload_gate = None;
    let later = second.state().head;
    let completed = second.state().transactions.head().live().latest_completed_tx().unwrap();
    let boundary = second.state().cut.clone().unwrap();
    assert!(boundary.hi.is_none());
    let rtdb_tx::replay::CutTip::Boundary { end } = boundary.tip else { panic!("expected a boundary cut") };
    assert_eq!(boundary.consumed.packet().map(|image| image.last()), Some(end), "the claim folded the sealed segment from the log");
    let error = second.flush_writer().begin_cut(stale, flush::Trigger::Policy).await.err().unwrap();
    assert_eq!(error.code, rtdb_log::no_writer().code);
    let resumed = second.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    assert_eq!(second.state().head, later);
    assert_eq!(second.state().cut.as_ref().unwrap().tip, boundary.tip);
    let uploaded = resumed.upload().await.unwrap();
    assert_eq!(uploaded.frontier, boundary.through());
    assert!(uploaded.publications.is_empty());
    drop(uploaded);
    second.flush_writer().flush().await.unwrap().expect("the flush loop completes the boundary cut");
    assert!(second.state().cut.is_none());
    let tip = second.state().head;
    assert!(tip > later);
    let error = second.flush_writer().begin_cut(stale, flush::Trigger::Park).await.err().unwrap();
    assert_eq!(error.code, rtdb_log::no_writer().code);
    assert_eq!(second.state().head, tip);
    assert!(second.state().cut.is_none());
    let _fresh = second.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    assert_eq!(second.state().head.0, tip.0 + 1);
    let own = second.state().cut.as_ref().unwrap();
    assert!(matches!(own.tip, rtdb_tx::replay::CutTip::Own(seal) if seal.last == tip && own.consumed.packet().is_some_and(|end| end.sealed_by(&seal))));
    assert_eq!(own.hi, Some(completed));
    assert!(!log.holds_key(s1.id), "S1 retires once the boundary root registers");
    assert_eq!(super::visible_docs(&second).await, 2);
}

#[tokio::test]
async fn a_failed_empty_boundary_root_republishing_the_opened_root_completes_after_concurrent_writes() {
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.apply_transaction(&put(1, 1, "parked")).await.unwrap();
    let parked = first.seat_lifecycle().park_cold().await.unwrap();
    let at = parked.root.through;
    let parked_root_digest = parked.root.root_publish.root;
    let cold = first.seat_lifecycle().seal_parked(parked).await.unwrap();
    let woken = wake(&cell, &handle, cold).await;
    let empty_wake = segment(&handle).await;
    drop(woken);

    let handle = log.log(&cell, [2; 32], DATABASE);
    let current = handle.head().await.unwrap();
    log.silence(KEY);
    let (won, writer) = seal_hot(&handle, current.version).await;
    let won = Won::failover(handle.clone(), writer, cell.store.as_ref(), won).await.unwrap();
    let mut second = writer_database(&cell).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    gate.close();
    second.flush_cut.upload_gate = Some(gate);
    second.seat_lifecycle().open_writer(won).await.expect("the claim serves though its boundary root did not publish");
    let g = segment(&handle).await;
    assert_eq!(g.genesis.predecessor_end(), at);
    assert_eq!(first_cut(&second, &g), Some(rtdb_fold_persisted::sections::FlushCut::Boundary { end: boundary_of(&g), through_tx: None }));
    assert!(second.state().cut.is_some());
    assert_eq!(second.state().newest_root().unwrap().root_publish.through.0, at.0);
    assert_eq!(second.state().newest_root().unwrap().root_publish.root, parked_root_digest);

    second.apply_transaction(&put(2, 2, "served while boundary root pending")).await.unwrap();
    second.flush_cut.upload_gate = None;
    second.flush_writer().flush().await.unwrap().expect("completes the pending boundary cut republishing the opened root");
    assert!(second.state().cut.is_none());
    assert_eq!(second.state().newest_root().unwrap().root_publish.through.0, at.0);
    assert_eq!(second.state().newest_root().unwrap().root_publish.root, parked_root_digest);
    assert!(!log.holds_key(empty_wake.id));
    assert_eq!(super::visible_docs(&second).await, 2);

    drop(second);
    let (third, _) = fail_over(&cell, &log, [3; 32]).await;
    assert_eq!(super::visible_docs(&third).await, 2);
}

#[tokio::test]
async fn live_s1_behind_purged_s2_retires_durably_without_collecting_reachable_held_or_stale_owner_keys() {
    use rtdb_fold_persisted::durable_roots::publication::PublishedCheckpoint;
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;

    // Build S1 -> S2 -> S3 with live keys on all three segments.
    let mut w1 = wake(&cell, &handle, cold).await;
    w1.apply_transaction(&put(1, 1, "on S1")).await.unwrap();
    let s1 = segment(&handle).await;
    let (mut w2, _) = resealed(&cell, &log, &handle, w1).await;
    w2.apply_transaction(&put(2, 2, "on S2")).await.unwrap();
    let s2 = segment(&handle).await;
    let (mut w3, _) = resealed(&cell, &log, &handle, w2).await;
    w3.apply_transaction(&put(3, 3, "on S3")).await.unwrap();
    let s3 = segment(&handle).await;
    assert!(log.holds_key(s1.id) && log.holds_key(s2.id) && log.holds_key(s3.id));

    // Hold drops behind a suspension `drop_limit` fence while publishing root R3 covering S1..=S3.
    let w3_epoch = w3.authority().unwrap();
    w3.seat.admission.suspension = crate::WriterAdmission::Suspended {
        scope: crate::ScopeRef {
            database_id: rtdb_store::register::Db(DATABASE),
            writer_epoch: w3_epoch.epoch.0,
        },
        fence: Some(rtdb_value::coord::SuspensionFence { at: rtdb_value::coord::Lsn(0), version: rtdb_value::coord::Version(0), time_micros: None }),
        retired_through: 0,
    };
    w3.flush_writer().flush().await.unwrap().expect("publishes covering root R3 under suspension hold");
    assert!(log.holds_key(s1.id) && log.holds_key(s2.id), "drop_limit holds S1 and S2 live");

    // RTDB-level prevention: `drop_journalled_segment(&s2, ...)` MUST refuse `StillNeeded` while
    // predecessor `S1` is unjournalled, leaving both `K_{S1}` and `K_{S2}` live.
    let publish = w3.state().newest_root().unwrap().root_publish.clone();
    let published_cp = PublishedCheckpoint::of(cell.store.as_ref(), DATABASE, &publish).await.unwrap().unwrap();
    let register = CollectionRecords::new(cell.store.as_ref()).read_root_register(DATABASE).await.unwrap().unwrap();
    let cut = rtdb_fold_persisted::durable_roots::checkpoint_cut(published_cp.checkpoint());
    assert_ne!(cut.opaque_root_digest, publish.root);
    assert_eq!(published_cp.published_cut(&register), Some(cut));
    let other = rtdb_unit_store::memory::units();
    let records = CollectionRecords::new(&other);
    records.write_root_register(DATABASE, 1, [], Some((publish.through.0, publish.root))).await.unwrap();
    let pending = records.read_root_register(DATABASE).await.unwrap().unwrap();
    assert_eq!(published_cp.published_cut(&pending), None);
    records.write_root_register(DATABASE, 1, [(cut.through.0, cut.opaque_root_digest)], None).await.unwrap();
    let wrong = records.read_root_register(DATABASE).await.unwrap().unwrap();
    assert_eq!(published_cp.published_cut(&wrong), None, "a reference digest cannot stand in for its catalog");
    let s2_end = s3.genesis.predecessor_end();
    let basis = w3.write_view().trim_basis(&handle, published_cp.trim_evidence(), &[]).await.unwrap();
    assert!(matches!(
        CollectionRecords::new(cell.store.as_ref()).drop_journalled_segment(
            &handle,
            &s2,
            s2_end,
            &basis,
            &[],
            || archived(&cell, &handle, &s2, s2_end),
        )
        .await,
        Ok(rtdb_log::segment_log::DropDisposition::StillNeeded)
    ));
    assert!(log.holds_key(s1.id) && log.holds_key(s2.id), "RTDB refuses out-of-order S2 drop while S1 is untiled");

    // Simulate external/out-of-order Logkeeper drop of S2 while S1 was never journalled.
    let named = handle.name_checkpoint(published_cp.checkpoint(), &proven(&cell, published_cp.checkpoint()).await).await.unwrap();
    handle.drop_segment_fixture(&s2, &named).await.unwrap();
    handle.release_fixture(&s2).await.unwrap();
    assert!(log.holds_key(s1.id), "S1 remains live behind purged S2");
    assert!(!log.holds_key(s2.id), "S2 is regionally tombstoned and purged on keepers");
    assert!(log.holds_key(s3.id), "S3 remains live and readable");

    // Negative control 1 (reachable / drop_limit hold): while drop_limit < S2.end, pre-barrier
    // retirement MUST NOT delete K_{S1}.
    w3.flush_writer().drop_covered_segments(w3_epoch).await.unwrap();
    assert!(log.holds_key(s1.id), "drop_limit hold protects K_{{S1}} behind purged S2");

    // Fail over to w4 with a closed boundary-upload gate so we can assert both that `Won::failover`
    // recovery never scans/deletes K_{S1} and that `open_writer` serves immediately while K_{S1}
    // stays live ahead of the stale-writer ownership check.
    let closed_gate = || {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        gate.close();
        gate
    };
    let handle4 = log.log(&cell, [2; 32], DATABASE);
    let head3 = handle4.head().await.unwrap();
    let Head::Open { writer: w3_key, .. } = head3.value else { panic!("expected an open head on S3") };
    log.silence(w3_key);
    let (won4_head, writer4) = seal_hot(&handle4, head3.version).await;
    let won4 = Won::failover(handle4, writer4, cell.store.as_ref(), won4_head).await.unwrap();
    assert!(log.holds_key(s1.id), "Won::failover recovery alone never scans or deletes K_{{S1}}");
    let mut w4 = writer_database(&cell).await;
    w4.flush_cut.upload_gate = Some(closed_gate());
    w4.seat_lifecycle().open_writer(won4).await.unwrap();
    w4.flush_cut.upload_gate = None;
    let w4_epoch = w4.authority().unwrap();
    let s4 = segment(&handle).await;
    assert_eq!(super::visible_docs(&w4).await, 3, "covered-root recovery serves without blocking on purged S2");
    assert!(log.holds_key(s1.id), "K_{{S1}} stays live until an active drop pass runs");

    let reopened = CollectionRecords::new(cell.store.as_ref());
    let residual = Uuid::from_u128(s1.id.0);
    assert!(!reopened.retired_key_leases(DATABASE).await.unwrap().pending_segments.contains(&residual));
    w4.options.due_reporter = None;
    let refused = w4.flush_writer().drop_covered_segments(w4_epoch).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::FLUSH);
    // Observe the writer's durable registration before any repair can run.
    // The failed arm follows the verified walk, but precedes primary deletion.
    let interrupted = reopened.retired_key_leases(DATABASE).await.unwrap();
    assert_eq!(interrupted.pending_segments.as_slice(), &[residual]);
    assert!(log.holds_key(s1.id));
    reopened.recover_segment_leases(&handle).await.unwrap();
    assert_eq!(reopened.retired_key_leases(DATABASE).await.unwrap().pending_segments.as_slice(), &[residual]);
    assert!(log.holds_key(s1.id));

    // Negative control 2 (stale writer ownership): w5 takes over S5 (also deferring its empty
    // boundary drop via the closed gate so K_{S1} stays live); stale writer w4 retrying
    // drop_covered_segments on its purged-barrier stand MUST fail NO_WRITER and leave K_{S1} live.
    let handle5 = log.log(&cell, [3; 32], DATABASE);
    let head4 = handle5.head().await.unwrap();
    let Head::Open { writer: w4_key, .. } = head4.value else { panic!("expected an open head on S4") };
    log.silence(w4_key);
    let (won5_head, writer5) = seal_hot(&handle5, head4.version).await;
    let won5 = Won::failover(handle5, writer5, cell.store.as_ref(), won5_head).await.unwrap();
    let mut w5 = writer_database(&cell).await;
    w5.flush_cut.upload_gate = Some(closed_gate());
    w5.seat_lifecycle().open_writer(won5).await.unwrap();
    w5.flush_cut.upload_gate = None;
    let s5 = segment(&handle).await;
    assert!(log.holds_key(s1.id), "K_{{S1}} is still live when stale w4 attempts pre-barrier retirement");

    let stale_err = w4.flush_writer().drop_covered_segments(w4_epoch).await.unwrap_err();
    assert_eq!(stale_err.code, rtdb_log::errors::NO_WRITER);
    assert!(log.holds_key(s1.id), "stale writer must never retire K_{{S1}}");

    // Honest unrecoverable-gap handling (F06-09): active successor w5 retires `K_{S1}` behind
    // externally purged S2, records an `Unbounded` `L_KEY` deadline in `RetiredKeyLeases`, settles
    // S2 with `begins_log: false` (never fabricating `begins_log: true`), keeps reachable S3/S4/S5
    // intact, keeps `segment_collection_frontier` honestly at `Lsn(1)`, and refuses `park_cold`
    // with `PARK_TAIL_RETAINED` rather than severing the untiled barrier via ephemeral RAM state.
    let w5_epoch = w5.authority().unwrap();
    w5.options.due_reporter = Some(Arc::new(super::DueItems::default()));
    w5.flush_writer().flush().await.unwrap();
    w5.flush_writer().drop_covered_segments(w5_epoch).await.unwrap();
    assert!(!log.holds_key(s1.id), "K_{{S1}} behind purged S2 is retired durably");
    assert!(!log.holds_key(s2.id));
    assert!(log.holds_key(s3.id), "S3 stays intact behind an untiled unrecoverable barrier");
    assert!(log.holds_key(s4.id));
    assert!(log.holds_key(s5.id));

    let records = CollectionRecords::new(cell.store.as_ref());
    let retirements = records.segment_retirements(DATABASE).await.unwrap();
    assert!(
        retirements.iter().any(|(id, rec)| {
            *id == uuid::Uuid::from_u128(s2.id.0)
                && !rec.extent.begins_log
                && matches!(rec.state, rtdb_reclaim_ledger::collection::SegmentRetirementState::Settled(_))
        }),
        "purged S2 settles with begins_log=false, never fabricated true"
    );
    let key_leases = records.retired_key_leases(DATABASE).await.unwrap();
    assert!(!key_leases.pending_segments.contains(&residual));
    let keeper = rtdb_log::KeeperTime::new(&handle);
    assert!(key_leases.holds_unbounded(keeper.witness().await.unwrap()));
    assert!(
        key_leases.entries.iter().any(|entry| entry.scope == rtdb_reclaim_ledger::collection::LeaseScope::Unbounded),
        "retiring unjournalled K_{{S1}} records an Unbounded L_KEY lease deadline"
    );
    log.set_time(200_000_000_000);
    let after = keeper.witness().await.unwrap();
    assert!(interrupted.holds_unbounded(after));
    assert!(!key_leases.holds_unbounded(after));
    let far_now = rtdb_log::KeeperTime::new(&handle).witness_scope().await.unwrap();
    let frontier = rtdb_reclaim_ledger::collection::segment_collection_frontier(far_now, &retirements);
    assert_eq!(frontier, Lsn(1), "live frontier must hold honestly at Lsn(1) when S1 extent is unrecoverable");

    let park_err = w5.seat_lifecycle().park_cold().await.unwrap_err();
    assert_eq!(park_err.code, crate::errors::PARK_TAIL_RETAINED);

    // Terminal discharge: explicitly ending the log and running two-region `retire_terminal_segments`
    // writes `LogKeysRetired` after a clean two-region sweep, discharging the unrecoverable gap cleanly.
    let head5 = handle.head().await.unwrap();
    let (end, _) = rtdb_log::fenced_end(
        handle.verifier.as_ref(),
        &s5,
        handle.fence(&s5).await.unwrap(),
    )
    .unwrap();
    handle
        .heads()
        .seal(logkeeper_contract::SealEnvelope::new(
            &handle.log_ref(),
            head5.version,
            drop_seal(end),
        ))
        .await
        .unwrap();
    records
        .write_tombstone(DATABASE, None, rtdb_reclaim_ledger::collection::DisposalEnd::Dropped { end: end.0 })
        .await
        .unwrap();
    let ending = records.tombstones(DATABASE).await.unwrap().pop().unwrap();
    records.retire_terminal_segments(&handle, &ending, &no_child(&handle).await).await.unwrap();
    assert_eq!(records.log_keys_retired(DATABASE).await.unwrap().unwrap().end, end.0);
    assert!(records.prepare_disposal_completion(&ending).await.unwrap());
    drop(w3);
}

#[tokio::test]
async fn journalled_s1_behind_purged_s2_settles_live_and_advances_collection_frontier_after_lease_lapse() {
    use rtdb_fold_persisted::durable_roots::publication::PublishedCheckpoint;
    use rtdb_reclaim_ledger::collection::{
        CollectionRecords, SegmentExtent, SegmentRetirementState, segment_collection_frontier,
    };

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;

    let mut w1 = wake(&cell, &handle, cold).await;
    w1.apply_transaction(&put(1, 1, "on S1")).await.unwrap();
    let s1 = segment(&handle).await;
    let (mut w2, _) = resealed(&cell, &log, &handle, w1).await;
    w2.apply_transaction(&put(2, 2, "on S2")).await.unwrap();
    let s2 = segment(&handle).await;
    let (mut w3, _) = resealed(&cell, &log, &handle, w2).await;
    w3.apply_transaction(&put(3, 3, "on S3")).await.unwrap();
    let s3 = segment(&handle).await;

    // Hold live drops via suspension while publishing covering root R3.
    let w3_epoch = w3.authority().unwrap();
    w3.seat.admission.suspension = crate::WriterAdmission::Suspended {
        scope: crate::ScopeRef {
            database_id: rtdb_store::register::Db(DATABASE),
            writer_epoch: w3_epoch.epoch.0,
        },
        fence: Some(rtdb_value::coord::SuspensionFence { at: rtdb_value::coord::Lsn(0), version: rtdb_value::coord::Version(0), time_micros: None }),
        retired_through: 0,
    };
    w3.flush_writer().flush().await.unwrap().expect("publishes covering root R3 under suspension hold");

    // Persist authentic S1 extent (`begins_log: true`) BEFORE S2 disappears externally.
    let records = CollectionRecords::new(cell.store.as_ref());
    let s1_end = s2.genesis.predecessor_end();
    let s1_extent = SegmentExtent::fenced(&s1.genesis, s1_end);
    assert!(s1_extent.begins_log);
    records
        .record_outstanding_segment_drop(DATABASE, uuid::Uuid::from_u128(s1.id.0), s1_extent)
        .await
        .unwrap();

    assert!(records.register_segment_lease(DATABASE, s1.id, s1.genesis.base, s1_end).await.is_err());
    assert!(records.retired_key_leases(DATABASE).await.unwrap().pending_segments.is_empty());

    records.record_outstanding_segment_drop(
        DATABASE, uuid::Uuid::from_u128(s2.id.0), SegmentExtent::fenced(&s2.genesis, s3.genesis.predecessor_end()),
    ).await.unwrap();

    // External out-of-order purge of S2 while K_{S1} is still live.
    let publish = w3.state().newest_root().unwrap().root_publish.clone();
    let published_cp = PublishedCheckpoint::of(cell.store.as_ref(), DATABASE, &publish).await.unwrap().unwrap();
    let named = handle.name_checkpoint(published_cp.checkpoint(), &proven(&cell, published_cp.checkpoint()).await).await.unwrap();
    handle.drop_segment_fixture(&s2, &named).await.unwrap();
    handle.release_fixture(&s2).await.unwrap();
    assert!(log.holds_key(s1.id) && !log.holds_key(s2.id) && log.holds_key(s3.id));

    w3.options.due_reporter = Some(Arc::new(super::DueItems::default()));
    // Release suspension hold and park: pre-barrier retirement retires K_{S1}, settles authentic S1
    // (`begins_log: true`) + S2, tiles the predecessor prefix honestly, drops S3, and parks cleanly.
    w3.seat.admission.suspension = crate::WriterAdmission::Serving { retired_through: 0 };
    let parked = w3.seat_lifecycle().park_cold().await.unwrap();
    let sealed = w3.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(!log.holds_key(s1.id) && !log.holds_key(s2.id) && log.holds_key(s3.id));
    assert!(records.outstanding_segment_drops(DATABASE).await.unwrap().is_empty());

    let retirements = records.segment_retirements(DATABASE).await.unwrap();
    assert!(retirements.iter().any(|(id, rec)| {
        *id == uuid::Uuid::from_u128(s1.id.0)
            && rec.extent.begins_log
            && matches!(rec.state, SegmentRetirementState::Settled(_))
    }));
    // Before L_KEY expires, frontier stays at Lsn(1); after L_KEY lapses, frontier advances past S2!
    let now_before = rtdb_log::KeeperTime::new(&handle).witness_scope().await.unwrap();
    assert_eq!(segment_collection_frontier(now_before, &retirements), Lsn(1));

    log.set_time(200_000_000_000);
    let now_after = rtdb_log::KeeperTime::new(&handle).witness_scope().await.unwrap();
    let s2_end = s3.genesis.predecessor_end();
    assert!(
        segment_collection_frontier(now_after, &retirements).0 > s2_end.0,
        "journalled authentic S1 discharges the live collection frontier once L_KEY lapses"
    );

    let woken = wake(&cell, &handle, sealed).await;
    assert_eq!(super::visible_docs(&woken).await, 3);
}

#[tokio::test]
async fn parked_recovery_preserves_oldest_first_order_behind_older_unretired_predecessor() {
    use rtdb_reclaim_ledger::collection::{CollectionRecords, SegmentExtent, SegmentRetirementState};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut w1 = wake(&cell, &handle, cold).await;
    w1.apply_transaction(&put(1, 1, "on S1")).await.unwrap();
    let s1 = segment(&handle).await;
    let (mut w2, _) = resealed(&cell, &log, &handle, w1).await;
    w2.apply_transaction(&put(2, 2, "on S2")).await.unwrap();
    let s2 = segment(&handle).await;
    let parked = w2.seat_lifecycle().park_cold().await.unwrap();
    let sealed = w2.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert!(!log.holds_key(s1.id) && log.holds_key(s2.id));

    // Seed an unsettled older segment drop strictly below S2's base so wake MUST NOT drop S2
    // ahead of the older unsettled obligation.
    let older_id = uuid::Uuid::from_u128(0xdead_beef);
    let records = CollectionRecords::new(cell.store.as_ref());
    records.record_outstanding_segment_drop(
        DATABASE,
        older_id,
        SegmentExtent { base: 1, end: s2.genesis.base.0 - 1, begins_log: true, predecessor: None },
    ).await.unwrap();

    let woken = wake(&cell, &handle, sealed).await;
    assert!(log.holds_key(s2.id), "waking must not drop parked S2 ahead of an older unsettled drop");
    let pending = records.outstanding_segment_drops(DATABASE).await.unwrap();
    assert!(pending.iter().any(|(id, rec)| *id == older_id && rec.state == SegmentRetirementState::Pending));
    assert!(pending.iter().any(|(id, rec)| *id == uuid::Uuid::from_u128(s2.id.0) && rec.state == SegmentRetirementState::Pending));
    drop(woken);
}

/// A database under scoped heads with one write a restore keeps and one it undoes.
pub(in crate::pipeline) async fn restorable(cell: &Cell) -> (DatabaseLog, WriterCore, Timestamp) {
    restorable_on(cell, cell.logs.scoped_log(1, DATABASE)).await
}

pub(super) async fn restorable_on(cell: &Cell, log: DatabaseLog) -> (DatabaseLog, WriterCore, Timestamp) {
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = log.create(empty.root).await.unwrap();
    let mut writer = wake(cell, &log, cold).await;
    cell.at(100);
    let kept = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    cell.at(200);
    writer.apply_transaction(&put(2, 2, "undone")).await.unwrap();
    cell.at(300);
    (log, writer, kept.system_time)
}

/// The newest restore the head names.
async fn named_restore(log: &DatabaseLog) -> Option<u64> {
    log.observe_head().await.unwrap().last_restore(&log.db).unwrap().map(|restore| restore.marker_version().0)
}

fn folded_restore(writer: &WriterCore) -> Option<u64> {
    writer.head().meta.last_restore_marker().map(|marker| marker.0)
}

#[tokio::test]
async fn a_replacement_publishes_the_restore_its_predecessor_only_recorded() {
    for lost in ["/restore-openings/", "/restore-versions/"] {
        let cell = Cell::new();
        let (log, mut writer, kept) = restorable(&cell).await;
        cell.faults.fail_next_write(lost);
        writer.forks().restore_to(kept).await.unwrap_err();
        assert_eq!(cell.faults.failures(), 1, "{lost}");
        let recorded = folded_restore(&writer).expect("the restore's record is durable");
        assert_eq!(named_restore(&log).await, None, "the head was not reached after {lost}");
        assert!(writer.require_settled_restore(&log.observe_head().await.unwrap()).is_err(), "its record cannot be let go");
        drop(writer);

        let mut successor = n1_idle_floor_failover(&cell, &log).await;
        assert_eq!(folded_restore(&successor), Some(recorded));
        assert_eq!(named_restore(&log).await, Some(recorded), "{lost}");
        assert_eq!(super::visible_docs(&successor).await, 1, "the undone write stays undone");

        // The next restore names this one, so the head must hold it.
        cell.at(400);
        let again = successor.apply_transaction(&put(3, 3, "kept again")).await.unwrap();
        cell.at(500);
        successor.apply_transaction(&put(4, 4, "undone again")).await.unwrap();
        cell.at(600);
        successor.forks().restore_to(again.system_time).await.unwrap();
        assert_eq!(named_restore(&log).await, folded_restore(&successor));
        assert_ne!(named_restore(&log).await, Some(recorded));
        assert_eq!(super::visible_docs(&successor).await, 2);
    }
}

#[tokio::test]
async fn a_writer_finishes_its_own_unpublished_restore_before_its_next_write() {
    let cell = Cell::new();
    let (log, mut writer, kept) = restorable(&cell).await;
    cell.faults.fail_next_write("/restore-openings/");
    writer.forks().restore_to(kept).await.unwrap_err();
    let recorded = folded_restore(&writer).expect("the restore's record is durable");
    assert_eq!(named_restore(&log).await, None);

    let handle = crate::WriterHandle::new(writer);
    cell.at(400);
    let next = handle.transact(put(3, 3, "after")).await.unwrap();
    assert!(next.basis.position() > recorded);
    assert_eq!(named_restore(&log).await, Some(recorded));
}

#[tokio::test]
async fn a_replaced_writer_refuses_to_judge_its_restores_by_a_successors_head() {
    let cell = Cell::new();
    let (log, writer, kept) = restorable(&cell).await;
    let authority = writer.authority().unwrap();
    let mut successor = n1_idle_floor_failover(&cell, &log).await;
    let no_writer = rtdb_log::no_writer().code;
    let moved = log.observe_head().await.unwrap();
    assert_eq!(writer.require_settled_restore(&moved).unwrap_err().code, no_writer);
    assert_eq!(writer.settle_last_restore(authority).await.unwrap_err().code, no_writer);

    // The head now names a restore the replaced writer never folded. That is a lost seat, not a corrupt head.
    successor.forks().restore_to(kept).await.unwrap();
    let restored = log.observe_head().await.unwrap();
    assert!(named_restore(&log).await.is_some());
    assert_eq!(writer.require_settled_restore(&restored).unwrap_err().code, no_writer);
    assert_eq!(writer.settle_last_restore(authority).await.unwrap_err().code, no_writer);
    assert_eq!(log.observe_head().await.unwrap().head, restored.head, "it writes nothing to the head it lost");
}

/// The evidence of one restore record under two seals of its batch, the second signed at a later commit.
fn rival_restore_evidence() -> [rtdb_log::sealed_frame::SealedRestore; 2] {
    use logkeeper_contract::{FeedKey, KeeperId, LOG_FORMAT, Member, SegmentGenesis, Signer, Zone, chain_base, plain_root};
    use rtdb_history::frame_header::{
        ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment,
        RestoredControlFields, RestoredRecordOpening, hiding_digest, record_leaf, restore_open_salt,
    };
    use rtdb_log::{sealed_frame::{SealedFrames, SealedRestore}, writer_seal::WriterSeal};

    let signer = Signer::generate().unwrap();
    let at = Lsn(1);
    let log_ref = log_address::log_ref(&rtdb_log::memory::named("cell", "pool").db(Uuid::from_u128(7)));
    let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
        writer_binding: logkeeper_testkit::unbound_writer(),
        format: LOG_FORMAT, admission: 0, quiet_ms: 0, feed_key: FeedKey::for_log(log_ref.log), log_ref, writer: [1; 32],
        writer_node: NodeId(1), segment_key: signer.public_key(), base: at, predecessor: Predecessor::Empty { opaque_root_digest: logkeeper_contract::NO_ROOT },
        members: (1..=3).map(|id| Member {
            keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap(),
            store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)),
        }).collect(),
        nonce: 1, last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
    });
    let record_salt = [0xaa; 32];
    let opening = RestoredRecordOpening {
        fields: RestoredControlFields {
            marker_position: at, marker_version: Version(1), cap_position: Version(0), cap_time_micros: Some(400),
            previous_marker: None, restore_time_micros: Some(900),
        },
        salt: restore_open_salt(&record_salt),
    };
    let frame = FrameOpening {
        header: FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(), idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::default(), digest: hiding_digest(&record_salt, b"restored-record"),
            commitment: Some(HeaderCommitment::Restore(opening.digest().unwrap())),
        }),
        record_leaf: record_leaf(&record_salt, b"restored-record"),
    };
    let root = plain_root(at, [frame.commitment().unwrap()].into_iter()).unwrap();
    [at, Lsn(2)].map(|commit| {
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), at, Lsn(0), chain_base(genesis.id()), [9; 32], root, commit);
        let sealed = WriterSeal { genesis: genesis.clone(), seal: Some(seal) };
        let frame = SealedFrames::open(sealed.clone(), vec![frame.clone()], logkeeper_contract::Replication::Standard)
            .unwrap().take(at).unwrap().frame;
        SealedRestore { sealed, frame, opening }
    })
}

#[tokio::test]
async fn two_writers_with_different_seals_of_one_restore_publish_the_evidence_kept_first() {
    use rtdb_history::frame_facts::AlignedFacts;
    use rtdb_reclaim_ledger::receipt_seals::{keep_restore_opening, restore_marker};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let writer = wake(&cell, &handle, cold).await;
    let replication = logkeeper_contract::Replication::Standard;
    let [first, rival] = rival_restore_evidence();
    let db = rtdb_log::log_address::database(&first.sealed.genesis.log_ref).unwrap();
    let database = db.db;
    assert_ne!(first.encode(&AlignedFacts).unwrap(), rival.encode(&AlignedFacts).unwrap());

    // The first writer stops after its evidence is kept and before the restore's version resolves to it.
    let publication = writer.flush_read().publications().unwrap().publication();
    cell.faults.fail_next_write("/restore-versions/");
    keep_restore_opening(publication.store.as_ref(), "test", database, first.clone(), &AlignedFacts, replication).await.unwrap_err();
    publication.keys.publish().await.unwrap();
    assert_eq!(cell.faults.failures(), 1);

    let publication = writer.flush_read().publications().unwrap().publication();
    let kept = keep_restore_opening(publication.store.as_ref(), "test", database, rival, &AlignedFacts, replication).await.unwrap();
    publication.keys.publish().await.unwrap();
    assert_eq!(kept, first, "the later writer publishes what the index already holds");
    assert_eq!(restore_marker(cell.store.as_ref(), "test", &db, Version(1), &AlignedFacts).await.unwrap(), Some(first));
}

/// `request` as a Permit whose authority stood at `version` admitted it, under one client tag.
fn admitted(request: GuardedWrite, version: u64) -> GuardedWrite {
    use rtdb_domain::{
        admission::{AuthorityPosition, PermitOrigin, PermitProvenance}, names::CellName, tenant::ActorKey,
    };

    let realm = CellName::try_from("cell".to_owned()).unwrap();
    let actor = ActorKey { cell: realm.clone(), digest: [9; 32] };
    let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
        AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], version).unwrap(), PermitOrigin::Configured { actor, grant: [3; 32] },
    ).unwrap();
    let tag = rtdb_value::admission::ClientAdmissionTag::from_versioned(1, &[7, 0, 7]).unwrap();
    request.with_client_admission_tag(Some(tag)).with_permit_provenance(Some(provenance)).unwrap()
}

/// The whole reply to each request sent again, and to a status inquiry of its key.
async fn retried(writer: &mut WriterCore, requests: &[GuardedWrite]) -> Vec<rtdb_value::error::Result<Receipt>> {
    let mut replies = Vec::new();
    for request in requests {
        replies.push(writer.apply_transaction(request).await);
        replies.push(writer.writes().tx_status(&request.key).await);
    }
    replies
}

/// The client lost every acknowledgement. Its retries are answered by the writer that decided them, then by one that woke
/// after their records were dropped, then by a replacement that opened from the installed checkpoint alone. Each gives the
/// whole reply the first decision gave, for an accepted, an alternative and a refused request, and the same error for a key
/// another body holds and a key never used.
#[tokio::test]
async fn a_keyed_retry_answers_from_the_checkpoint_after_its_record_is_dropped_and_its_writer_replaced() {
    use rtdb_tx::transaction_api::settlement::Outcome;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let mut alternative = put(2, 2, "guarded");
    alternative.guards.push(rtdb_tx::transact::Guard::Version {
        table: table(), id: EntityId::Integer(1), valid_at: None, expect: rtdb_tx::transact::Version::Absent,
    });
    alternative.otherwise = put(2, 2, "fallback").then;
    let mut late = put(3, 3, "past its deadline");
    late.window = Window { not_before: None, before: Some(Timestamp(1)) };
    let requests = [admitted(put(1, 1, "first"), 12), admitted(alternative, 12), admitted(late, 12)];
    let mut expected = Vec::new();
    for request in &requests {
        let first = writer.apply_transaction(request).await.unwrap();
        assert!(!first.replayed);
        let reply = Receipt { replayed: true, ..first };
        expected.extend([Ok(reply.clone()), Ok(reply)]);
    }
    let [Ok(accepted), _, Ok(fallback), _, Ok(refused), _] = expected.as_slice() else { panic!("three decisions") };
    assert!(matches!(accepted.outcome, Outcome::Then) && accepted.admission == requests[0].write_admission);
    assert!(matches!(&fallback.outcome, Outcome::Otherwise { failed } if failed.as_slice() == [0]) && fallback.admission.is_some());
    assert!(matches!(refused.outcome, Outcome::Refused { .. }) && refused.admission.is_none());
    let last = refused.basis.position();

    assert_eq!(retried(&mut writer, &requests).await, expected, "the records are still held");
    let conflict = writer.apply_transaction(&put(1, 1, "another body")).await.unwrap_err();
    assert_eq!(conflict.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
    let never_used = put(9, 9, "never sent").key;
    let unknown = writer.writes().tx_status(&never_used).await.unwrap_err();
    assert_eq!(unknown.code, rtdb_tx::errors::UNKNOWN_TRANSACTION);

    let recorded_on = segment(&handle).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let woken = wake(&cell, &handle, sealed).await;
    assert!(!log.holds_key(recorded_on.id), "the records of every decision are unreadable");
    // A retry admitted since then still discloses the admission its decision committed.
    let resent = [admitted(put(1, 1, "first"), 13), requests[1].clone(), requests[2].clone()];
    let mut serving = Some(woken);
    for replaced in [false, true] {
        if replaced {
            drop(serving.take());
            serving = Some(n1_idle_floor_failover(&cell, &handle).await);
        }
        let writer = serving.as_mut().unwrap();
        assert!(writer.state().log_floor.0 > last);
        let before = writer.state().head;
        assert_eq!(retried(writer, &resent).await, expected, "replaced: {replaced}");
        assert_eq!(writer.apply_transaction(&put(1, 1, "another body")).await.unwrap_err(), conflict, "replaced: {replaced}");
        assert_eq!(writer.writes().tx_status(&never_used).await.unwrap_err(), unknown, "replaced: {replaced}");
        assert_eq!(writer.state().head, before, "no retry was executed or recorded again");
    }

    let mut successor = serving.unwrap();
    let fresh = successor.apply_transaction(&put(4, 4, "fresh")).await.unwrap();
    assert!(!fresh.replayed && fresh.basis.position() > last);
    assert_eq!(super::visible_docs(&successor).await, 3);
}

/// A typed submit and the Exact evidence of its reply.
async fn submitted_exactly(
    writer: &mut WriterCore, request: &rtdb_typed::submit::Submit,
) -> (Receipt, rtdb_value::error::Result<Option<rtdb_log::sealed_frame::SealedFrame>>) {
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let receipt = writer.writes()
        .adapter_submit(epoch, [4; 32], request.clone(), rtdb_value::scope::DecisionScope::unrestricted()).await.unwrap();
    let sealed = writer.write_view().adapter_exact_seal(&receipt, rtdb_history::commit_proof::CommitRequirement::Standard).await.map_err(rtdb_value::error::Anomaly::from);
    (receipt, sealed)
}

/// The typed reply under an Exact seal: its receipt, the frame it opens and the batch that frame is sealed in.
#[tokio::test]
async fn an_exact_retry_returns_the_whole_reply_after_its_segment_is_dropped_and_its_writer_replaced() {
    use rtdb_typed::submit as adapter;

    async fn exact(
        writer: &mut WriterCore, request: &adapter::Submit,
    ) -> (Receipt, rtdb_log::sealed_frame::SealedFrame) {
        let (receipt, sealed) = submitted_exactly(writer, request).await;
        (receipt, sealed.unwrap().expect("the reply carries its frame"))
    }

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let request = adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([5; 16]).unwrap(),
        guards: vec![],
        ops: vec![adapter::Mutation::Define(adapter_definition()), adapter_put(b"subject", b"kept", &[])],
        alternative: None,
        within: None,
    };
    let (first, original) = exact(&mut writer, &request).await;
    assert!(!first.replayed && matches!(first.adapter, Some(adapter::Evidence::Applied { .. })), "{first:?}");
    let expected = Receipt { replayed: true, ..first };
    let require_same = |(receipt, sealed): (Receipt, rtdb_log::sealed_frame::SealedFrame)| {
        assert_eq!(receipt, expected);
        assert_eq!(sealed.frame, original.frame);
        assert_same_batch_seal(&sealed.witness, &original.witness);
    };
    require_same(exact(&mut writer, &request).await);

    let recorded_on = segment(&handle).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let mut woken = wake(&cell, &handle, cold).await;
    assert!(!log.holds_key(recorded_on.id), "the frame is readable only from the archive");
    require_same(exact(&mut woken, &request).await);
    drop(woken);

    let mut successor = n1_idle_floor_failover(&cell, &handle).await;
    require_same(exact(&mut successor, &request).await);
}

/// A raise ends reads of the cuts it passes. A retry of a submit decided there keeps its whole answer until its horizon,
/// wherever its frame lies, and collection drops the frame only after it.
#[tokio::test]
async fn an_exact_retry_below_a_raised_floor_keeps_its_evidence_until_its_horizon() {
    use rtdb_typed::submit as adapter;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let request = |retry: u8, ops| adapter::Submit {
        fence_lineage: None, blinding: None, database_id,
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry; 16]).unwrap(),
        guards: vec![], ops, alternative: None, within: None,
    };
    let below = request(5, vec![adapter::Mutation::Define(adapter_definition()), adapter_put(b"subject", b"first", &[])]);
    let at = request(6, vec![adapter_put(b"subject", b"second", &[])]);
    let (passed, sealed) = submitted_exactly(&mut writer, &below).await;
    let first = sealed.unwrap().expect("the first reply carries its frame");
    let (kept, sealed) = submitted_exactly(&mut writer, &at).await;
    let original = sealed.unwrap().expect("the first reply carries its frame");
    let raised = writer.raise_floor(kept.basis.position()).await.unwrap();
    assert_eq!((raised.raised_to, raised.clamp), (kept.basis.position(), None));

    let recorded_on = segment(&handle).await;
    let (receipt, live) = submitted_exactly(&mut writer, &below).await;
    assert_eq!(receipt, Receipt { replayed: true, ..passed.clone() });
    assert_eq!(live.unwrap().expect("the raise ends no retry").frame, first.frame);

    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let mut serving = Some(wake(&cell, &handle, cold).await);
    assert!(!log.holds_key(recorded_on.id), "neither frame is on the log");
    for replaced in [false, true] {
        if replaced {
            drop(serving.take());
            Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&handle).await.unwrap();
            serving = Some(n1_idle_floor_failover(&cell, &handle).await);
        }
        let writer = serving.as_mut().unwrap();
        for (request, answered, original) in [(&below, &passed, &first), (&at, &kept, &original)] {
            let (receipt, answer) = submitted_exactly(writer, request).await;
            assert_eq!(receipt, Receipt { replayed: true, ..answered.clone() }, "replaced: {replaced}");
            let sealed = answer.unwrap().expect("a retry within its horizon opens its frame");
            assert_eq!(sealed.frame, original.frame);
            assert_same_batch_seal(&sealed.witness, &original.witness);
        }
    }

    drop(serving);
    let later = passed.system_time.0 + 2 * rtdb_value::retry_identity::RECEIPT_RETENTION.as_micros() as i64;
    cell.at(later);
    log.set_time(later);
    let collected = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&handle).await.unwrap();
    assert_eq!(collected.revisit, None, "no retry holds a pack any longer");
    let mut last = n1_idle_floor_failover(&cell, &handle).await;
    let epoch = last.writes().adapter_writer().await.unwrap().epoch;
    let expired = last.writes()
        .adapter_submit(epoch, [4; 32], below, rtdb_value::scope::DecisionScope::unrestricted()).await.unwrap();
    assert!(matches!(expired.adapter, Some(adapter::Evidence::Unrecorded(adapter::Refusal::KeyExpired))), "{:?}", expired.adapter);
}

/// The reply to a deadline reservation is lost and its group is never sent. Whether the head holds the reservation or a late
/// write could still give it one, the writer rolls and serves on, and so does the writer after it.
#[tokio::test]
async fn a_lost_reply_to_a_deadline_reservation_stops_no_writer() {
    use rtdb_log::deadline::{RowDeadlineAppend, RowDeadlineHead, RowDeadlineRoots};

    for landed in [true, false] {
        let cell = Cell::new();
        let (log, _faults, cold) = faulted_scoped_log(&cell).await;
        let mut writer = wake(&cell, &log, cold).await;
        writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
        let reserve = |writer: &WriterCore| RowDeadlineAppend::new(
            Lsn(writer.state().head.0 + 1), [9; 32], RowDeadlineRoots { slots: Some([8; 32]), fired: None },
        ).unwrap();
        let observed = log.head().await.unwrap();
        let append = reserve(&writer);
        if landed { log.reserve_row_deadline_append(observed.clone(), append).await.unwrap(); }

        let _ = writer.writes().begin_write_recovery(crate::pipeline::writer::AttemptError::Reserving(
            rtdb_log::write_error(WriteError::unknown(UnknownCause::Register)),
        ));
        writer.writes().recover_writer().await.unwrap();
        assert!(matches!(log.reserve_row_deadline_append(observed.clone(), append).await,
            Err(WriteError::Definite(Refusal::HeadMoved { .. }))), "a late reservation is refused");
        let head = log.head().await.unwrap();
        assert_ne!(head.value.segment().unwrap().id, observed.value.segment().unwrap().id, "the segment that owed it is sealed");
        assert!(matches!(RowDeadlineHead::from_head(&head), Ok(RowDeadlineHead::Open(roots)) if roots.slots != Some([8; 32])));
        writer.apply_transaction(&put(2, 2, "after")).await.unwrap();

        let append = reserve(&writer);
        log.reserve_row_deadline_append(log.head().await.unwrap(), append).await.unwrap();
        drop(writer);
        let mut next = n1_idle_floor_failover(&cell, &log).await;
        next.apply_transaction(&put(3, 3, "the next writer")).await.unwrap();
        assert_eq!(super::visible_docs(&next).await, 3);
    }
}

/// A scoped log over injected log faults, with the database's birth head.
async fn faulted_scoped_log(cell: &Cell) -> (DatabaseLog, Arc<FaultLog<logkeeper::Log>>, Versioned<Head>) {
    let (inner, registers) = cell.logs.scoped_handle(1);
    let faults = Arc::new(FaultLog::new(inner.as_ref().clone()));
    let log = cell.logs.database_log(Arc::clone(&faults), DATABASE).pool().with_scoped_heads(registers).database(DATABASE);
    let empty = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let cold = log.create(empty.root).await.unwrap();
    (log, faults, cold)
}

#[tokio::test]
async fn a_replacement_publishes_the_birth_its_creator_only_appended() {
    let cell = Cell::new();
    let (log, faults, cold) = faulted_scoped_log(&cell).await;
    let registers = Arc::clone(log.scoped_heads().unwrap());
    let (won, capability) = seal_hot(&log, cold.version).await;
    let mut creator = writer_database(&cell).await;
    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Unreachable));
    creator.seat_lifecycle().open_writer(woken(&cell, &log, capability, won.version, &cold).await).await.unwrap_err();
    assert_eq!(faults.pending(LogCall::Read), 0);
    let created_on = segment(&log).await;
    assert_eq!(log.segments().read(&created_on, Lsn(1), 1).await.unwrap().records.len(), 1, "the birth record is durable");
    assert!(registers.birth(&log.db).await.unwrap().is_none(), "the creator stopped before the head named its birth");
    drop(creator);

    let mut successor = n1_idle_floor_failover(&cell, &log).await;
    let birth = registers.birth(&log.db).await.unwrap().expect("the successor published the birth");
    assert_eq!(birth.witness.genesis, created_on.genesis);
    successor.apply_transaction(&put(1, 1, "after birth")).await.unwrap();
    assert_eq!(super::visible_docs(&successor).await, 1);
}

/// The first creator won its segment and stopped before any append, so the birth is on the segment that succeeds it.
#[tokio::test]
async fn a_birth_on_the_segment_after_an_empty_first_one_is_kept_before_its_records_go() {
    use rtdb_reclaim_ledger::seal_archive::Archive;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let (first, unused) = seal_hot(&handle, cold.version).await;
    let empty = unused.segment().clone();
    drop(unused);
    let (won, capability) = seal_hot(&handle, first.version).await;
    let won = Won::failover(handle.clone(), capability, cell.store.as_ref(), won).await.unwrap();
    let born_on = won.segment().clone();
    assert_eq!(born_on.genesis.base, empty.genesis.base);
    assert!(matches!(born_on.genesis.predecessor, Predecessor::Segment { .. }));
    let mut writer = writer_database(&cell).await;
    writer.seat_lifecycle().open_writer(won).await.unwrap();
    let written = writer.apply_transaction(&put(1, 1, "after birth")).await.unwrap();

    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", DATABASE, logkeeper_contract::Replication::Standard);
    let (frame, witness) = archive.birth().await.unwrap().expect("the pack that starts at the birth is marked");
    assert!(frame.opening.header.is_genesis());
    assert_eq!(witness.genesis, born_on.genesis);

    let mut woken = wake(&cell, &handle, sealed).await;
    assert!(!log.holds_key(born_on.id), "the birth's records are gone");
    let retried = woken.apply_transaction(&put(1, 1, "after birth")).await.unwrap();
    assert!(retried.replayed);
    assert_eq!(retried.basis, written.basis);
}

/// Where the first writer of a restore stopped, before its append.
#[derive(Clone, Copy, Debug)]
enum Stopped {
    /// It never started.
    Nowhere,
    AfterItsClaim,
    AfterItsReservation,
}

/// The next writer with the same retry decides for one that stopped. Here it meets an error of its own before the append,
/// so it declines, and a restore with another retry can then begin and finish.
#[tokio::test]
async fn a_restore_that_stops_before_its_append_leaves_the_parked_head() {
    use rtdb_history::lineage::restore::RestoreScopeChange;

    for stopped in [Stopped::Nowhere, Stopped::AfterItsClaim, Stopped::AfterItsReservation] {
        let cell = Cell::new();
        let (log, mut writer, kept) = restorable(&cell).await;
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        drop(writer);
        let observed = log.observe_head().await.unwrap();
        let epoch = observed.writer_epoch.0;
        let scope = RestoreScopeChange {
            database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
            predecessor_epoch: epoch, successor_epoch: base.version.0 + 1,
            pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
        };
        let registers = log.scoped_heads().unwrap();
        if !matches!(stopped, Stopped::Nowhere) {
            let (_, _, claim) = registers.begin_restore(&log.db, base.version, scope.retry_digest, epoch).await.unwrap();
            if matches!(stopped, Stopped::AfterItsReservation) {
                let private = log.for_restore(&claim).unwrap();
                let Sealed::Hot { writer, .. } = private.seal(base.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
                    else { panic!("expected a private writer"); };
                drop(writer);
                crate::cell_logs::past_quiet().await;
            }
            assert!(registers.restore_state(&log.db, scope.retry_digest, epoch).await.unwrap().is_some(), "{stopped:?}");
        }

        let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
        let to = restorer.fork_history().resolve_restore_time(&log, &observed, kept).await.unwrap();
        cell.faults.fail_next_write("/census-");
        restorer.forks().restore_cold_cut(&log, to, base.version, scope.clone(), None, None).await.unwrap_err();
        assert_eq!(cell.faults.failures(), 1, "{stopped:?}");
        assert!(registers.restore_state(&log.db, scope.retry_digest, epoch).await.unwrap().is_none(), "no mark after {stopped:?}");
        assert_eq!(log.head().await.unwrap(), base, "{stopped:?}");
        drop(restorer);

        let mut other = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
        let scope = RestoreScopeChange { retry_digest: [9; 32], ..scope };
        let (sealed, recorded) = other.forks().restore_cold_cut(&log, to, base.version, scope, None, None).await.unwrap();
        assert!(recorded.is_some(), "{stopped:?}");
        let woken = wake(&cell, &log, sealed).await;
        assert_eq!(super::visible_docs(&woken).await, 1, "{stopped:?}");
    }
}

#[tokio::test]
async fn an_interrupted_parked_restore_resumes_after_its_receipt_or_its_evidence_is_kept() {
    use rtdb_history::lineage::restore::RestoreScopeChange;

    for lost in ["/restores/", "/restore-openings/", "/restore-versions/"] {
        let cell = Cell::new();
        let (log, mut writer, kept) = restorable(&cell).await;
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        drop(writer);
        let observed = log.observe_head().await.unwrap();
        let scope = RestoreScopeChange {
            database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
            predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
            pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
        };
        let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
        let to = restorer.fork_history().resolve_restore_time(&log, &observed, kept).await.unwrap();
        cell.faults.fail_next_write(lost);
        restorer.forks().restore_cold_cut(&log, to, base.version, scope.clone(), None, None).await.unwrap_err();
        assert_eq!(cell.faults.failures(), 1, "{lost}");
        drop(restorer);
        crate::cell_logs::past_quiet().await;

        let mut retry = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
        let (sealed, recorded) = retry.forks().restore_cold_cut(&log, to, base.version, scope.clone(), None, None).await.unwrap();
        let recorded = recorded.expect("the restore is recorded");
        assert_eq!(retry.fork_history().recorded_restore([7; 32]).await.unwrap(), Some(recorded.clone()), "{lost}");
        assert_eq!(named_restore(&log).await, Some(recorded.restore.at), "{lost}");
        let woken = wake(&cell, &log, sealed).await;
        assert_eq!(super::visible_docs(&woken).await, 1, "the undone write stays undone after {lost}");
    }
}

/// The order names no retry key. The head version that it names is what tells a second send from a second restore.
#[tokio::test]
async fn a_parked_restore_that_landed_is_refused_when_the_same_order_is_sent_again() {
    let cell = Cell::new();
    let (log, mut writer, kept) = restorable(&cell).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    let (restored, _) = restorer.forks().restore_cold(&log, kept, base.version).await.unwrap();
    drop(restorer);
    let marker = named_restore(&log).await;
    assert!(marker.is_some());

    let mut woken = wake(&cell, &log, restored).await;
    cell.at(400);
    woken.apply_transaction(&put(3, 3, "after the restore")).await.unwrap();
    let parked = woken.seat_lifecycle().park_cold().await.unwrap();
    let after = woken.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(woken);
    let mut again = cell.storage.recorded_reader_state_at_head(log.clone(), after.clone()).await.unwrap();
    let refused = again.forks().restore_cold(&log, kept, base.version).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::RESTORE_HEAD_MOVED);
    drop(again);

    assert_eq!((log.head().await.unwrap(), named_restore(&log).await), (after.clone(), marker));
    let woken = wake(&cell, &log, after).await;
    assert_eq!(super::visible_docs(&woken).await, 2, "the write after the restore stands");
}

/// The first caller never returns. A later act knows neither its retry nor its target: the head goes back when no record
/// was committed, and the restore is finished from its own record otherwise.
#[tokio::test]
async fn a_later_act_ends_or_finishes_the_restore_another_caller_left() {
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_value::coord::TerminalCut;

    for stopped in [Stopped::Nowhere, Stopped::AfterItsClaim, Stopped::AfterItsReservation] {
        let cell = Cell::new();
        let (log, mut writer, _) = restorable(&cell).await;
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        drop(writer);
        let epoch = log.observe_head().await.unwrap().writer_epoch.0;
        let registers = log.scoped_heads().unwrap();
        if !matches!(stopped, Stopped::Nowhere) {
            let (_, _, claim) = registers.begin_restore(&log.db, base.version, [7; 32], epoch).await.unwrap();
            if matches!(stopped, Stopped::AfterItsReservation) {
                let private = log.for_restore(&claim).unwrap();
                let Sealed::Hot { writer, .. } = private.seal(base.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
                    else { panic!("expected a private writer"); };
                drop(writer);
                crate::cell_logs::past_quiet().await;
            }
            assert!(log.head().await.is_err(), "the mark hides the head: {stopped:?}");
        }
        let mut later = cell.storage.reader_state(DATABASE).await.unwrap();
        assert!(later.forks().settle_standing_restore(&log, None).await.unwrap().is_none(), "{stopped:?}");
        assert_eq!(log.head().await.unwrap(), base, "{stopped:?}");
        let woken = wake(&cell, &log, base).await;
        assert_eq!(super::visible_docs(&woken).await, 2, "nothing was restored: {stopped:?}");
    }

    // The parked root's object is written between the private park and the exposure.
    let parked_root = format!("db/{DATABASE}/roots/");
    for (lost, custody_edep) in [
        ("/restores/", None), ("/restore-openings/", None), ("/restore-versions/", None), ("/restores/", Some(11)),
        (parked_root.as_str(), None), (parked_root.as_str(), Some(11)),
    ] {
        let cell = Cell::new();
        let (log, mut writer, kept) = restorable(&cell).await;
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        drop(writer);
        let observed = log.observe_head().await.unwrap();
        let scope = RestoreScopeChange {
            database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: Some([8; 16]),
            predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
            pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
        };
        let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
        let to = match custody_edep {
            None => restorer.fork_history().resolve_restore_time(&log, &observed, kept).await.unwrap(),
            Some(_) => TerminalCut {
                position: restorer.state().stream.version(restorer.state().head).unwrap().0, time_micros: None,
            },
        };
        cell.faults.fail_next_write(lost);
        let error = restorer.forks().restore_cold_cut(&log, to, base.version, scope.clone(), custody_edep, None).await.unwrap_err();
        assert_eq!(cell.faults.failures(), 1, "{lost}");
        assert!(error.prior_use_unknown(), "the record is committed, so the restore may have been applied: {lost}");
        drop(restorer);
        crate::cell_logs::past_quiet().await;
        let (_, working, claim) = log.scoped_heads().unwrap()
            .restore_state(&log.db, scope.retry_digest, observed.writer_epoch.0).await.unwrap().expect("the mark stands");
        assert_eq!(matches!(working.value, Head::Sealed { .. }), lost == parked_root, "{lost}");
        assert!(working.version > base.version, "{lost}");
        drop(claim);
        if custody_edep.is_none() && lost != "/restores/" {
            let reader = cell.storage.reader_state(DATABASE).await.unwrap();
            assert!(reader.fork_history().recorded_restore([7; 32]).await.unwrap().is_some(), "{lost}");
            let hidden = reader.fork_history().visible_restore(&log, [7; 32]).await.unwrap_err();
            assert!(hidden.prior_use_unknown(), "a stored receipt whose head is hidden answers nothing: {lost}");
        }

        let mut later = cell.storage.reader_state(DATABASE).await.unwrap();
        let finished = later.forks().settle_standing_restore(&log, None).await.unwrap();
        assert_eq!(finished.is_some(), custody_edep.is_none(), "{lost}");
        let sealed = log.head().await.expect("the head is public again");
        assert_eq!(sealed.value.recorded(), Lsn(base.value.recorded().0 + 1), "{lost}");
        assert!(later.forks().settle_standing_restore(&log, None).await.unwrap().is_none(), "nothing is pending any more: {lost}");
        if let Some(finished) = &finished {
            assert_eq!(finished.restore.position, to.position, "{lost}");
            let kept = finished.restore.scope_change.as_ref().unwrap().kept_database;
            assert_eq!(kept, scope.kept_database, "the record names the kept fork: {lost}");
            assert_eq!(named_restore(&log).await, Some(finished.restore.at), "{lost}");
        }
        // The first caller comes back after all, and finds its own restore.
        let mut first = cell.storage.reader_state(DATABASE).await.unwrap();
        let (head, recorded) = first.forks().restore_cold_cut(&log, to, base.version, scope, custody_edep, None).await.unwrap();
        assert_eq!((head, recorded), (sealed.clone(), finished), "{lost}");
        let shown = first.fork_history().visible_restore(&log, [7; 32]).await.unwrap();
        assert_eq!(shown.is_some(), custody_edep.is_none(), "the visible head shows the rewind: {lost}");
        let woken = wake(&cell, &log, sealed).await;
        let docs = if custody_edep.is_none() { 1 } else { 2 };
        assert_eq!(super::visible_docs(&woken).await, docs, "{lost}");
    }
}

/// A rewind whose receipt is stored, and whose private segment then lost every keeper. `lost` is the write that stopped its
/// first writer. It answers the head it was to replace too.
async fn receipted_rewind_without_keepers(cell: &Cell, lost: &str) -> (DatabaseLog, Versioned<Head>, SegmentRef) {
    use rtdb_history::lineage::restore::RestoreScopeChange;

    let (log, mut writer, kept) = restorable(cell).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let observed = log.observe_head().await.unwrap();
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    let to = restorer.fork_history().resolve_restore_time(&log, &observed, kept).await.unwrap();
    cell.faults.fail_next_write(lost);
    restorer.forks().restore_cold_cut(&log, to, base.version, scope, None, None).await.unwrap_err();
    assert_eq!(cell.faults.failures(), 1, "{lost}");
    assert!(restorer.fork_history().recorded_restore([7; 32]).await.unwrap().is_some(), "{lost}");
    let (_, working, _) = log.scoped_heads().unwrap()
        .restore_state(&log.db, [7; 32], observed.writer_epoch.0).await.unwrap().expect("the mark stands");
    let segment = working.value.segment().expect("the private segment is not parked");
    cell.logs.keepers().replace_keepers(cell.logs.keepers().interval().1);
    assert!(log.end_unrecorded_restore(None).await.is_err(), "no quorum of its keepers fences the segment");
    (log, base, segment)
}

/// The receipt decides a rewind, so it is finished when every keeper of its segment is gone, wherever its first writer and a
/// later one stopped. The next writer then destroys the segment's key without asking those keepers.
#[tokio::test]
async fn a_rewind_is_finished_from_its_receipt_when_its_segment_lost_every_keeper() {
    let parked_root = format!("db/{DATABASE}/roots/");
    for lost in ["/restore-openings/", "/restore-versions/"] {
        for again in [None, Some("/census-"), Some("/restore-openings/"), Some("/restore-versions/"), Some(parked_root.as_str())] {
            let cell = Cell::new();
            let (log, base, segment) = receipted_rewind_without_keepers(&cell, lost).await;
            if let Some(again) = again {
                let mut stopped = cell.storage.reader_state(DATABASE).await.unwrap();
                cell.faults.fail_next_write(again);
                stopped.forks().settle_standing_restore(&log, None).await.unwrap_err();
                assert_eq!(cell.faults.failures(), 2, "{lost} {again:?}");
                assert!(log.head().await.is_err(), "the mark stands until the head is shown: {lost} {again:?}");
            }
            let mut later = cell.storage.reader_state(DATABASE).await.unwrap();
            let finished = later.forks().settle_standing_restore(&log, None).await.unwrap().expect("the rewind is finished");
            assert_eq!(named_restore(&log).await, Some(finished.restore.at), "{lost} {again:?}");
            let sealed = log.head().await.unwrap();
            assert_eq!(sealed.value.recorded(), Lsn(base.value.recorded().0 + 1), "{lost} {again:?}");
            assert!(!log.segment_key_state(&log.db, segment.id).await.is_tombstoned(), "a park leaves the key to the next writer");

            let woken = wake(&cell, &log, sealed).await;
            assert_eq!(super::visible_docs(&woken).await, 1, "the undone write stays undone: {lost} {again:?}");
            assert!(log.segment_key_state(&log.db, segment.id).await.is_tombstoned(),
                "no keeper was needed to destroy the key: {lost} {again:?}");
        }
    }
}

/// An operator's statement about every keeper store that does not answer for itself.
pub(super) struct EveryStoreDestroyed;

impl rtdb_log::unread::DestroyedStores for EveryStoreDestroyed {
    fn statement<'a>(&'a self, _: &'a logkeeper_contract::Member)
        -> logkeeper_contract::BoxFuture<'a, rtdb_value::error::Result<Option<String>>>
    {
        Box::pin(async { Ok(Some("shredded".to_owned())) })
    }
    fn answered(&self, _: &logkeeper_contract::Member, _: &str) {}
}

/// Opens a writer over the parked `base`. `stated` says whether the operator recorded the lost keeper stores.
async fn wake_with_statement(cell: &Cell, log: &DatabaseLog, base: Versioned<Head>, stated: bool) -> WriterCore {
    let (won, writer) = seal_hot(log, base.version).await;
    let mut database = cell.storage.writer_state(DATABASE).await.unwrap();
    if stated { database.options.destroyed_stores = Arc::new(EveryStoreDestroyed); }
    database.seat_lifecycle().open_writer(woken(cell, log, writer, won.version, &base).await).await.unwrap();
    database
}

/// Unrun. A parked segment that lost every keeper is described by the archive, and its key goes, so it does not hold up the
/// drops after it. The operator's record of the lost stores is needed: a silent keeper can come back.
#[tokio::test]
async fn a_parked_segment_without_keepers_is_dropped_once_the_loss_of_their_stores_is_recorded() {
    for stated_at_wake in [false, true] {
        let cell = Cell::new();
        let (log, mut writer, _) = restorable(&cell).await;
        let docs = super::visible_docs(&writer).await;
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        drop(writer);
        let lost = base.value.checkpoint().unwrap().genesis().id();
        cell.logs.keepers().replace_keepers(cell.logs.keepers().interval().1);

        let mut woken = wake_with_statement(&cell, &log, base, stated_at_wake).await;
        assert_eq!(super::visible_docs(&woken).await, docs, "the root holds every row");
        assert_eq!(log.segment_key_state(&log.db, lost).await.is_tombstoned(), stated_at_wake);
        woken.apply_transaction(&put(3, 3, "after the loss")).await.unwrap();
        woken.flush_writer().flush().await.unwrap();
        assert_eq!(log.segment_key_state(&log.db, lost).await.is_tombstoned(), stated_at_wake, "an outage alone drops nothing");

        woken.options.destroyed_stores = Arc::new(EveryStoreDestroyed);
        let epoch = woken.authority().unwrap();
        woken.flush_writer().drop_covered_segments(epoch).await.unwrap();
        assert!(log.segment_key_state(&log.db, lost).await.is_tombstoned(), "the writer's own pass drops it");
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
        assert!(records.outstanding_segment_drops(DATABASE).await.unwrap().is_empty());
        assert_eq!(super::visible_docs(&woken).await, docs + 1);
    }
}

/// Unrun. A segment that a failover replaced is described by the archive too, once its keepers' stores are gone. The copy is
/// found under the id of the segment and under no other.
#[tokio::test]
async fn a_replaced_segment_without_keepers_is_described_by_the_archive() {
    use rtdb_reclaim_ledger::segment_description::SegmentDescriptions;

    let cell = Cell::new();
    let (log, writer, _) = restorable(&cell).await;
    let replaced = segment(&log).await;
    drop(writer);
    let mut successor = n1_idle_floor_failover(&cell, &log).await;
    successor.apply_transaction(&put(3, 3, "after the failover")).await.unwrap();
    successor.flush_writer().flush().await.unwrap();
    drop(successor);
    let (base, end) = (replaced.genesis.base, segment(&log).await.genesis.predecessor_end());
    cell.logs.keepers().replace_keepers(cell.logs.keepers().interval().1);

    let units = cell.units();
    let of = |destroyed: &'static dyn rtdb_log::unread::DestroyedStores| SegmentDescriptions { store: units.as_ref(), domain: "test", destroyed };
    let lost = of(&EveryStoreDestroyed);
    let source = lost.source(&log);
    assert_eq!(lost.recorded(&log, replaced.id, base, end, &source).await.unwrap(), Some(replaced.clone()));
    assert_eq!(lost.recorded(&log, logkeeper_contract::SegmentId(replaced.id.0 ^ 1), base, end, &source).await.unwrap(), None);
    let unknown = of(&rtdb_log::unread::NoneDestroyed);
    let silent = unknown.recorded(&log, replaced.id, base, end, &unknown.source(&log)).await;
    assert!(!matches!(silent, Ok(Some(_))), "a silent keeper can still store it: {silent:?}");
    assert!(unknown.unheld(&log, replaced.id, base, end).await.unwrap().is_none());

    // An unreadable destruction record must not look like a missing statement.
    struct Denied;
    impl rtdb_log::unread::DestroyedStores for Denied {
        fn statement<'a>(&'a self, _: &'a logkeeper_contract::Member)
            -> BoxFuture<'a, rtdb_value::error::Result<Option<String>>>
        {
            Box::pin(async { Err(rtdb_log::storage_denied(logkeeper_contract::ObjectOperation::Get, "loss".into())) })
        }
        fn answered(&self, _: &logkeeper_contract::Member, _: &str) {}
    }
    let denied = of(&Denied);
    assert_eq!(denied.recorded(&log, replaced.id, base, end, &denied.source(&log)).await.unwrap_err(),
        Refusal::StorageDenied { operation: logkeeper_contract::ObjectOperation::Get, object: "loss".into() });

    // A fresh pass must read the real pack and surface damaged evidence.
    let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
        units.as_ref(), "test", DATABASE, log.verifier.now().replication(),
    );
    let packs = archive.packs_through(base).await.unwrap();
    let pack = packs.last().unwrap();
    assert_eq!(pack.segment, replaced.id.0);
    let key = archive.retired(pack.last.next().unwrap()).await.unwrap().pop().unwrap();
    cell.plant(&key, bytes::Bytes::from_static(b"damaged")).await;
    let fresh = lost.source(&log);
    assert_eq!(lost.recorded(&log, replaced.id, base, end, &fresh).await.unwrap_err(), Refusal::Corrupted);
}

/// Unrun. A drop of S1 from S3 has to cross S2. An archive copy of S2 alone cannot stand in for its keepers.
#[tokio::test]
async fn dropping_a_covered_segment_walks_past_a_lost_successor_only_after_its_stores_are_accounted_for() {
    drop_below_lost_successor(false).await;
}

#[tokio::test]
async fn an_empty_roll_without_a_pack_survives_a_failed_drop_until_its_own_key_retires() {
    drop_below_lost_successor(true).await;
}

async fn drop_below_lost_successor(empty: bool) {
    use rtdb_fold_persisted::durable_roots::publication::PublishedCheckpoint;
    use rtdb_log::{SegmentKeyState, segment_log::DropDisposition};
    use rtdb_reclaim_ledger::{collection::CollectionRecords, segment_description::SegmentDescriptions};

    // Keep the boundary cut pending so the next failover still names the previous segment.
    async fn failover_without_cut(cell: &Cell, log: &DatabaseLog) -> WriterCore {
        let (hot, capability) = seal_hot(log, log.head().await.unwrap().version).await;
        let won = Won::failover(log.clone(), capability, cell.store.as_ref(), hot).await.unwrap();
        let mut writer = writer_database(cell).await;
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        gate.close();
        writer.flush_cut.upload_gate = Some(gate);
        writer.seat_lifecycle().open_writer(won).await.unwrap();
        writer.flush_cut.upload_gate = None;
        writer
    }

    let cell = Cell::new();
    let (inner, registers) = cell.logs.scoped_handle(1);
    let faults = Arc::new(FaultLog::new(inner.as_ref().clone()));
    let log = cell.logs.pool_log(Arc::clone(&faults)).with_scoped_heads(registers).database(DATABASE);
    let (log, first, _) = restorable_on(&cell, log).await;
    let s1 = segment(&log).await;
    drop(first);
    if empty {
        drop(seal_hot(&log, log.head().await.unwrap().version).await);
    } else {
        let mut second = failover_without_cut(&cell, &log).await;
        second.apply_transaction(&put(3, 3, "on S2")).await.unwrap();
    }
    let s2 = segment(&log).await;
    let mut third = failover_without_cut(&cell, &log).await;
    third.apply_transaction(&put(4, 4, "on S3")).await.unwrap();
    let s3 = segment(&log).await;
    assert!(matches!(&s2.genesis.predecessor, logkeeper_contract::Predecessor::Segment { id, .. } if *id == s1.id));
    assert!(matches!(&s3.genesis.predecessor, logkeeper_contract::Predecessor::Segment { id, .. } if *id == s2.id));
    let (end1, end2) = (s2.genesis.predecessor_end(), s3.genesis.predecessor_end());
    assert_eq!(s2.genesis.base > end2, empty);
    if empty {
        assert!(log.probe_empty_segment(s2.id, s2.genesis.base, end2, &EveryStoreDestroyed).await.unwrap().is_none());
    }

    // Publish a covering checkpoint on S3 without automatically dropping the two predecessors.
    let epoch = third.authority().unwrap();
    third.seat.admission.suspension = suspended_at(0).to_admission(rtdb_store::register::Db(DATABASE), epoch.epoch.0);
    if third.state().cut.is_some() {
        third.flush_writer().flush().await.unwrap();
    }
    third.flush_writer().flush().await.unwrap();
    let publish = third.state().newest_root().unwrap().root_publish.clone();
    let checkpoint = PublishedCheckpoint::of(cell.store.as_ref(), DATABASE, &publish).await.unwrap().unwrap();
    assert_eq!(checkpoint.checkpoint().genesis().id(), s3.id);
    let basis = third.write_view().trim_basis(&log, checkpoint.trim_evidence(), &[]).await.unwrap();
    archived(&cell, &log, &s1, end1).await.unwrap();
    archived(&cell, &log, &s2, end2).await.unwrap();
    drop(third);
    cell.logs.keepers().replace_keepers(cell.logs.keepers().interval().1);

    let units = cell.units();
    let unknown = SegmentDescriptions { store: units.as_ref(), domain: "test", destroyed: &rtdb_log::unread::NoneDestroyed };
    let silent = unknown.source(&log);
    assert!(!matches!(unknown.recorded(&log, s2.id, s2.genesis.base, end2, &silent).await, Ok(Some(_))));
    let records = CollectionRecords::new(cell.store.as_ref());
    let refused = records.drop_journalled_segment(
        &log, &s1, end1, &basis, &silent, || archived(&cell, &log, &s1, end1),
    ).await;
    assert!(matches!(refused, Err(rtdb_log::segment_log::DropCoveredError::Log(_)) | Ok(DropDisposition::StillNeeded)));
    assert_eq!(log.segment_key_state(&log.db, s1.id).await, SegmentKeyState::Live);

    let lost = SegmentDescriptions { destroyed: &EveryStoreDestroyed, ..unknown };
    let source = lost.source(&log);
    let result = records.drop_journalled_segment(
        &log, &s1, end1, &basis, &source, || archived(&cell, &log, &s1, end1),
    ).await;
    assert!(matches!(result, Ok(DropDisposition::Dropped)));
    assert_eq!(lost.recorded(&log, s2.id, s2.genesis.base, end2, &source).await.unwrap(), Some(s2.clone()));
    assert!(log.segment_key_state(&log.db, s1.id).await.is_tombstoned());
    assert_eq!(log.segment_key_state(&log.db, s2.id).await, SegmentKeyState::Live);
    assert_eq!(log.segment_key_state(&log.db, s3.id).await, SegmentKeyState::Live);
    if !empty { return; }

    faults.inject(LogCall::DropSegment, WriteError::unknown(UnknownCause::Keepers));
    let refused = records.drop_journalled_segment(
        &log, &s2, end2, &basis, &source, || archived(&cell, &log, &s2, end2),
    ).await;
    assert!(matches!(refused, Err(rtdb_log::segment_log::DropCoveredError::Log(_))));
    assert_eq!(faults.pending(LogCall::DropSegment), 0);
    assert_eq!(log.segment_key_state(&log.db, s2.id).await, SegmentKeyState::Live);
    let retry = lost.source(&log);
    let reopened = lost.recorded(&log, s2.id, s2.genesis.base, end2, &retry).await.unwrap().unwrap();
    assert_eq!(reopened, s2);
    let result = records.drop_journalled_segment(
        &log, &reopened, end2, &basis, &retry, || archived(&cell, &log, &s2, end2),
    ).await;
    assert!(matches!(result, Ok(DropDisposition::Dropped)));
    assert!(log.segment_key_state(&log.db, s2.id).await.is_tombstoned());
    assert!(log.probe_empty_segment(s2.id, s2.genesis.base, end2, &EveryStoreDestroyed).await.unwrap().is_none());
    assert_eq!(log.segment_key_state(&log.db, s3.id).await, SegmentKeyState::Live);
}

/// Unrun. The pack that describes a segment outlasts the restorable floor and every retry while the drop is owed, and
/// collection reports the segment. Once it is dropped the pack goes.
#[tokio::test]
async fn the_archive_keeps_the_pack_of_an_undropped_segment_and_reports_it() {
    let cell = Cell::new();
    let (log, mut writer, _) = restorable(&cell).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let checkpoint = base.value.checkpoint().unwrap();
    let (first, lost) = (checkpoint.genesis().base, checkpoint.genesis().id());
    cell.logs.keepers().replace_keepers(cell.logs.keepers().interval().1);

    let units = cell.units();
    let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
        units.as_ref(), "test", DATABASE, logkeeper_contract::Replication::Standard,
    );
    let day = rtdb_value::retry_identity::RECEIPT_RETENTION.as_micros() as i64;
    let undropped = || cell.incidents.count(rtdb_erasure::incidents::SEGMENT_UNDROPPED_TOTAL);
    let mut base = base;
    for (pass, dropped) in [(1u8, false), (2, false), (3, true)] {
        let mut woken = wake_with_statement(&cell, &log, base, dropped).await;
        woken.apply_transaction(&put(2 + pass, 3, "after the loss")).await.unwrap();
        woken.flush_writer().flush().await.unwrap();
        let epoch = woken.authority().unwrap();
        woken.flush_writer().drop_covered_segments(epoch).await.unwrap();
        let parked = woken.seat_lifecycle().park_cold().await.unwrap();
        let floor = rtdb_log::restorable_floor::RestorableFloor { position: parked.root.through.0, time_micros: None };
        woken.seat_lifecycle().seal_parked(parked).await.unwrap();
        drop(woken);
        base = log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, Lsn(floor.position)).await.unwrap();
        assert_eq!(log.segment_key_state(&log.db, lost).await.is_tombstoned(), dropped);
        cell.at(3 * i64::from(pass) * day);
        let before = undropped();
        let collected = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
        assert_eq!(archive.cut(first).await.unwrap().is_none(), dropped, "pass {pass}");
        assert_eq!(undropped() > before, !dropped, "pass {pass}");
        assert_eq!(collected.revisit.is_some(), !dropped, "pass {pass}");
    }
}

/// Unrun. One keeper that still has the segment keeps it, whatever the operator recorded.
#[tokio::test]
async fn a_statement_never_drops_a_parked_segment_that_one_keeper_still_holds() {
    let cell = Cell::new();
    let (log, mut writer, _) = restorable(&cell).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let checkpoint = base.value.checkpoint().unwrap();
    let header = checkpoint.genesis();
    let segment = log.segments().genesis(&header.log_ref, header.id(), &header.members).await.unwrap();
    let now = cell.logs.keepers().interval().1;
    let gone = || log.probe_stored_nowhere(segment.id, checkpoint.through, segment.genesis.clone(), &EveryStoreDestroyed);
    for member in &header.members[1..] {
        cell.logs.keepers().replace_keeper(member.keeper, now);
    }
    assert!(gone().await.unwrap().is_none());

    cell.logs.keepers().replace_keeper(header.members[0].keeper, now);
    assert!(log.probe_stored_nowhere(segment.id, checkpoint.through, segment.genesis.clone(), &rtdb_log::unread::NoneDestroyed)
        .await.unwrap().is_none());
    let proof = gone().await.unwrap().unwrap();
    assert_eq!(proof.segment(), &segment);
    assert!(matches!(log.probe_unheld_retirement(&proof).await.unwrap(),
        rtdb_log::SegmentRetirementProbe::Undropped { segment: held, .. } if held == segment));
}

/// Two nodes finish one rewind at once. One head is shown, and the one that comes second changes nothing.
#[tokio::test]
async fn two_finishers_of_one_receipt_show_one_head() {
    let cell = Cell::new();
    let (log, base, _) = receipted_rewind_without_keepers(&cell, "/restore-openings/").await;
    let mut first = cell.storage.reader_state(DATABASE).await.unwrap();
    let mut second = cell.storage.reader_state(DATABASE).await.unwrap();
    let (mut one, mut two) = (first.forks(), second.forks());
    let (one, two) = tokio::join!(one.settle_standing_restore(&log, None), two.settle_standing_restore(&log, None));
    assert!([&one, &two].iter().any(|finished| matches!(finished, Ok(Some(_)))), "{one:?} {two:?}");
    let sealed = log.head().await.unwrap();
    assert_eq!(sealed.version.0, base.version.0 + 2, "the private segment and one park");
    let mut last = cell.storage.reader_state(DATABASE).await.unwrap();
    assert!(last.forks().settle_standing_restore(&log, None).await.unwrap().is_none());
    assert_eq!(log.head().await.unwrap(), sealed);
    assert_eq!(super::visible_docs(&wake(&cell, &log, sealed).await).await, 1);
}

/// Puts `bytes` where the receipt of the rewind stands, which no writer can do.
async fn replace_receipt(cell: &Cell, base: &Versioned<Head>, bytes: bytes::Bytes) {
    let reader = cell.storage.reader_state(DATABASE).await.unwrap();
    let domain = &reader.options.domain;
    let key = cell.store.list(None).await.unwrap().into_iter()
        .find(|entry| entry.key.as_str().contains(&format!("{DATABASE}/restores/"))).expect("the receipt is stored").key;
    cell.lose(&key).await;
    let publication = reader.flush_read()
        .publications_under(crate::pipeline::AppendAuthority::succeeding(base).unwrap()).unwrap().publication();
    rtdb_reclaim_ledger::receipt_seals::record_restore(publication.store.as_ref(), domain, DATABASE, &[7; 32], bytes).await.unwrap();
    publication.keys.publish().await.unwrap();
}

/// A finisher that has not read every erase of the receipt, or that cannot read the receipt, changes nothing.
#[tokio::test]
async fn a_finisher_behind_the_erases_of_the_receipt_or_without_a_readable_one_is_refused() {
    let cell = Cell::new();
    let (log, base, _) = receipted_rewind_without_keepers(&cell, "/restore-openings/").await;
    let reader = cell.storage.reader_state(DATABASE).await.unwrap();
    let mut recorded = reader.fork_history().recorded_restore([7; 32]).await.unwrap().unwrap();
    drop(reader);
    let good = recorded.encode().unwrap();

    recorded.erased = rtdb_fold_core::erasure::LedgerMark(vec![(DATABASE.into_bytes(), Some(u64::MAX))]);
    let damaged_stamp = bytes::Bytes::from_static(b"RTDB-STAMPED-HEAD\x01");
    for refused in [
        recorded.encode().unwrap(), good.slice(..good.len() - 1), bytes::Bytes::from_static(b"RTDB-RESTORED\x05"), damaged_stamp,
    ] {
        let known = !refused.starts_with(b"RTDB-RESTORED\x05");
        replace_receipt(&cell, &base, refused).await;
        let mut later = cell.storage.reader_state(DATABASE).await.unwrap();
        let hidden = log.hidden_base().await.unwrap().expect("the restore hides the head");
        let told = crate::HiddenReceipt::read(&later.store, &later.options.domain, &hidden).await;
        assert_eq!(told.is_ok(), known, "a format that this build does not know proves nothing");
        let error = later.forks().settle_standing_restore(&log, None).await.unwrap_err();
        assert_eq!(error.code, crate::errors::RESTORE_EVIDENCE, "it is an error and not an absent receipt");
        assert!(log.head().await.is_err(), "the mark stands");
    }
    replace_receipt(&cell, &base, good).await;
    let mut later = cell.storage.reader_state(DATABASE).await.unwrap();
    assert!(later.forks().settle_standing_restore(&log, None).await.unwrap().is_some());
}

/// A declared loss stopped between its word that a restore was given up and the release of the mark. The word decides, whether
/// or not the keepers answer again: the committed record is not exposed, the head goes back, and the key is used up.
#[tokio::test]
async fn a_restore_that_was_given_up_is_never_finished_from_its_record() {
    for keepers_lost in [false, true] { given_up_restore_goes_back(keepers_lost).await; }
}

/// A refused restore is given up under its key while the head stays parked. An attempt of the same order that still runs shows
/// nothing, and another key restores. A restore that hides the head is left to whoever settles it.
#[tokio::test]
async fn a_restore_refused_for_good_is_given_up_before_and_under_a_running_attempt() {
    use rtdb_history::lineage::restore::RestoreScopeChange;

    let cell = Cell::new();
    let (log, mut writer, kept) = restorable(&cell).await;
    let mut awake = cell.storage.reader_state(DATABASE).await.unwrap();
    assert!(!awake.forks().give_up_refused_restore(&log, [7; 32]).await.unwrap(), "the head is not parked");
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let observed = log.observe_head().await.unwrap();
    let scope = |retry_digest| RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest, kept_database: None,
        predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let mut running = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    let to = running.fork_history().resolve_restore_time(&log, &observed, kept).await.unwrap();
    for _ in 0..2 {
        let mut judge = cell.storage.reader_state(DATABASE).await.unwrap();
        assert!(judge.forks().give_up_refused_restore(&log, [7; 32]).await.unwrap(), "a repeat stores the same word");
        assert_eq!(judge.fork_history().recorded_restore([7; 32]).await.unwrap_err().code, crate::errors::RESTORE_GIVEN_UP);
    }
    running.forks().restore_cold_cut(&log, to, base.version, scope([7; 32]), None, None).await.unwrap_err();
    crate::cell_logs::past_quiet().await;
    let mut later = cell.storage.reader_state(DATABASE).await.unwrap();
    assert!(later.forks().settle_standing_restore(&log, None).await.unwrap().is_none());
    assert_eq!(log.head().await.unwrap(), base, "the running attempt undid nothing");

    cell.faults.fail_next_write("/restores/");
    let mut pending = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    pending.forks().restore_cold_cut(&log, to, base.version, scope([9; 32]), None, None).await.unwrap_err();
    crate::cell_logs::past_quiet().await;
    assert!(!later.forks().give_up_refused_restore(&log, [9; 32]).await.unwrap(), "its record may be committed");
    let mut finisher = cell.storage.reader_state(DATABASE).await.unwrap();
    assert!(finisher.forks().settle_standing_restore(&log, None).await.unwrap().is_some(), "the other key restores");
    let mut last = cell.storage.reader_state(DATABASE).await.unwrap();
    assert_eq!(last.forks().give_up_refused_restore(&log, [9; 32]).await.unwrap_err().code, crate::errors::RESTORE_EVIDENCE);
}

async fn given_up_restore_goes_back(keepers_lost: bool) {
    use rtdb_history::lineage::restore::RestoreScopeChange;

    let cell = Cell::new();
    let (log, mut writer, kept) = restorable(&cell).await;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let observed = log.observe_head().await.unwrap();
    let scope = |retry_digest| RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest, kept_database: None,
        predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    let to = restorer.fork_history().resolve_restore_time(&log, &observed, kept).await.unwrap();
    cell.faults.fail_next_write("/restores/");
    restorer.forks().restore_cold_cut(&log, to, base.version, scope([7; 32]), None, None).await.unwrap_err();
    assert!(log.head().await.is_err(), "the record is committed and the mark stands");

    let word = crate::pipeline::restore::GivenUpRestore { database: DATABASE.into_bytes(), retry: [7; 32] };
    // A second call for the same restore stores the same word, whatever segment the mark names by then.
    for _ in 0..2 {
        let publication = restorer.flush_read()
            .publications_under(crate::pipeline::AppendAuthority::succeeding(&base).unwrap()).unwrap().publication();
        rtdb_reclaim_ledger::receipt_seals::record_restore(
            publication.store.as_ref(), &restorer.options.domain, DATABASE, &[7; 32], word.encode().unwrap(),
        ).await.unwrap();
        publication.keys.publish().await.unwrap();
    }
    drop(restorer);
    crate::cell_logs::past_quiet().await;

    if keepers_lost { cell.logs.keepers().replace_keepers(cell.logs.keepers().interval().1); }
    let mut later = cell.storage.reader_state(DATABASE).await.unwrap();
    assert!(later.forks().settle_standing_restore(&log, None).await.unwrap().is_none());
    assert_eq!(log.head().await.unwrap(), base);
    let mut retry = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    let refused = retry.forks().restore_cold_cut(&log, to, base.version, scope([7; 32]), None, None).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::RESTORE_GIVEN_UP);
    let mut next = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    let (sealed, recorded) = next.forks().restore_cold_cut(&log, to, base.version, scope([9; 32]), None, None).await.unwrap();
    assert!(recorded.is_some(), "another key restores over the same positions");
    let woken = wake(&cell, &log, sealed).await;
    assert_eq!(super::visible_docs(&woken).await, 1);
}

/// A later restore to an earlier cut drops the first one from the head's list. A repeat of the first one still learns that it
/// happened.
#[tokio::test]
async fn a_restore_receipt_answers_after_a_later_restore_reached_below_its_cut() {
    use rtdb_history::lineage::restore::RestoreScopeChange;

    let cell = Cell::new();
    let (log, mut writer, kept) = restorable(&cell).await;
    let undone = writer.head().cut().system_time;
    writer.apply_transaction(&put(3, 3, "later")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let mut base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    let mut first = None;
    for (retry_digest, time) in [([7; 32], undone), ([9; 32], kept)] {
        let observed = log.observe_head().await.unwrap();
        let scope = RestoreScopeChange {
            database: DATABASE.into_bytes(), retry_digest, kept_database: None,
            predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
            pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
        };
        let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
        let to = restorer.fork_history().resolve_restore_time(&log, &observed, time).await.unwrap();
        let (sealed, recorded) = restorer.forks().restore_cold_cut(&log, to, base.version, scope, None, None).await.unwrap();
        assert!(recorded.is_some());
        assert_eq!(restorer.fork_history().visible_restore(&log, retry_digest).await.unwrap(), recorded);
        first = first.or(recorded);
        base = sealed;
    }
    let reader = cell.storage.reader_state(DATABASE).await.unwrap();
    assert_eq!(reader.fork_history().visible_restore(&log, [7; 32]).await.unwrap(), first);
    assert!(reader.fork_history().visible_restore(&log, [9; 32]).await.unwrap().is_some());
    assert_eq!(reader.fork_history().visible_restore(&log, [1; 32]).await.unwrap(), None);
}

/// A later commit signs a batch again, so a retry of an interrupted archive write or restore reads other valid bytes for
/// the record it already kept.
#[tokio::test]
async fn evidence_of_a_batch_signed_again_resolves_to_the_evidence_kept_first() {
    use rtdb_reclaim_ledger::seal_archive::{Archive, SegmentRange};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let writer = wake(&cell, &handle, cold).await;
    let replication = logkeeper_contract::Replication::Standard;
    let [first, rival] = rival_restore_evidence();
    let database = rtdb_log::log_address::database_id(first.sealed.genesis.log_ref.log);
    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", database, replication);
    let range = SegmentRange { first: Lsn(1), last: Lsn(1), segment: first.sealed.genesis.id().0 };
    let pack = |evidence: &rtdb_log::sealed_frame::SealedRestore| rtdb_log::seal_pack::encode(
        &evidence.sealed.genesis, &[evidence.sealed.seal.unwrap()], &[evidence.frame.opening.clone()], replication,
    ).unwrap();
    assert_ne!(pack(&first), pack(&rival));

    // The first attempt stops after its pack is stored and before the manifest lists it.
    let publication = writer.flush_read().publications().unwrap().publication();
    archive.keep(publication.store.as_ref(), range, pack(&first)).await.unwrap();
    publication.keys.publish().await.unwrap();
    assert!(!archive.contains(range).await.unwrap());

    let publication = writer.flush_read().publications().unwrap().publication();
    let kept = archive.keep(publication.store.as_ref(), range, pack(&rival)).await.unwrap();
    publication.keys.publish().await.unwrap();
    archive.publish(kept).await.unwrap();
    assert_eq!(archive.cut(Lsn(1)).await.unwrap().unwrap().witness, first.sealed);
}
