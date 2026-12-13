//! The writer on the head register: `open_writer`, `park_cold`, the cold restore and the fork root.

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot};
use rtdb_store::ObjectRead;
use rtdb_tx::log_entry::RecordLog as _;
use std::sync::MutexGuard;

use logkeeper_contract::{
    BatchSeal, BoxFuture, CellId, Checkpoint, CheckpointEvidence, DbRef, Feed, Fresh, Head, HeadReads, HeadVersion, IdentityVerifier, KeyDigest, Next, NodeId,
    Predecessor, ReadResult, Record as KeeperRecord, Refusal, RootBasis, Scope, Sealed, SegmentId,
    SegmentRef, UnknownCause, Versioned, WriteError, Writer, root_digest,
};
use logkeeper_testkit::{FaultLog, LogCall, MemoryLog, MemoryLogWorld, TestIdentities};
use rtdb_log::DatabaseLog;
use rtdb_log::log_address::db_ref;

use rtdb_value::error::AnomalyCategory;
use rtdb_value::id::RowIids;

use super::*;
use crate::OwnerPort as _;
use crate::{owner::flush::ShardFlush as _, ShardPort as _};
use rtdb_fold_persisted::durable_roots::recovery::Won;
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_writer::ColdParked;

const KEY: KeyDigest = [1; 32];

/// The keepers' writer silence `q` of every memory log here.
const Q: Duration = Duration::from_millis(100);

/// The one cell and pool every memory log here stands for.
fn scope() -> Scope {
    Scope { cell: CellId::new("memory").unwrap(), pool: logkeeper_testkit::test_pool("memory") }
}

/// Whether a read refused as a dropped segment does: `Punctured` once its key is gone, `NotFound` once its keepers
/// dropped it.
fn dropped<T>(read: std::result::Result<T, Refusal>) -> bool {
    matches!(read, Err(Refusal::Punctured | Refusal::NotFound))
}

/// Reads an archived cut through the cell's unsealing unit store, matching how nodes read `KeyFamily::AdapterEvidence`.
async fn read_kept_cut(cell: &Cell, at: Lsn) -> rtdb_value::error::Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
    let units = cell.units();
    rtdb_writer::read_kept_cut(units.as_ref(), "test", DATABASE, at).await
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
        let (keys, verifier) = self.roles();
        DatabaseLog::over(Arc::new(self.handle(cell, key)), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), db)
    }

    fn handle(&self, cell: &Cell, key: KeyDigest) -> MemoryLog {
        let scope = scope();
        MemoryLog::handle(&self.0, key, NodeId(u128::from(key[0])), scope.cell, scope.pool, cell.storage.parent_roots())
    }

    fn roles(&self) -> (Arc<logkeeper_testkit::MemorySegmentKeys>, Arc<dyn IdentityVerifier>) {
        let world = self.world();
        (world.segment_keys(), world.identities())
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
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), DATABASE, &empty, None).await.unwrap();
    let head = handle.heads.birth(&handle.db, logkeeper_contract::Birth::empty(handle.db.db, empty.root)).await.unwrap();
    (handle, head)
}

/// Seals `log`'s head `Hot` from `version`, returning the head it installed and the capability to write its segment.
async fn seal_hot(log: &DatabaseLog, version: HeadVersion) -> (Versioned<Head>, Box<dyn Writer>) {
    match log.heads.seal(&log.db, version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap() {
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
    let mut database = cell.storage.fixture_writer(handle.database()).await.unwrap();
    database.seat_lifecycle().open_writer(woken(handle, writer, won.version, &cold.value)).await.unwrap();
    database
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
    cell.storage.fixture_writer(DATABASE).await.unwrap()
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
    let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros }).unwrap().into_untyped();
    let mut entry = rtdb_log::segment_log::Entry {
        epoch: WriterEpoch(writer.seat_status().head_version().unwrap().0),
        record: Record::Beacon,
        witnessed: Vec::new(),
        fork: None,
        sections: rtdb_history::Entry::new(vec![section]).unwrap(),
        coordinates: Default::default(),
    };
    log.accept_on_minority(segment.id, writer.segment_log().encode(at, writer.state().stream, &mut entry).await.unwrap().record);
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
    let next_base = second.segment_log().seat().unwrap().segment().genesis.base.0;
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
        rtdb_log::restorable_floor::RestorableFloor { position: next_base, time_micros: None }, logkeeper_contract::Lsn(next_base)).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&handle).await.unwrap();
    assert!(read_kept_cut(&cell, Lsn(first_cut)).await.unwrap().is_none());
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
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), child, &forked, None).await.unwrap();
    let born = handle.sibling(child).adopt_fork(forked.root.clone(), basis).await.unwrap();
    (forked, born)
}

/// The parent checkpoint and cap a fork child's head names, from its `RootBasis::Fork`.
fn fork_parent(head: &Head) -> (Checkpoint, Lsn) {
    let Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Fork { parent, cap }, .. }) = head else { panic!("a fork child's head is on a `RootBasis::Fork`") };
    ((**parent).clone(), *cap)
}

/// Wakes database `id` from its `Cold` head in `handle`'s log and returns its seated writer.
async fn wake_db(cell: &Cell, handle: &DatabaseLog, id: Uuid) -> WriterCore {
    let log = handle.sibling(id);
    let cold = log.head().await.unwrap();
    wake(cell, &log, cold).await
}

fn depth_of(database: &WriterCore) -> u32 { database.state().transactions.head().meta.fork_depth() }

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

/// The segment `segment`'s genesis continues.
async fn won_segment_before(log: &DatabaseLog, segment: &SegmentRef) -> SegmentRef {
    log.segments.predecessor(segment).await.unwrap().expect("the segment continues another")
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

    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &forked, None).await.unwrap();
    handle.sibling(CHILD).adopt_fork(forked.root.clone(), basis).await.unwrap();
    wake_db(cell, handle, CHILD).await
}

async fn witnessed_lower(database: &WriterCore) -> rtdb_value::timestamp::Timestamp {
    database.keeper_time().await.unwrap().lower()
}

fn before(key: u8, id: i64, deadline: i64) -> GuardedWrite {
    let mut timed = put(key, id, "before the deadline");
    timed.window.before = Some(rtdb_value::timestamp::Timestamp(deadline));
    timed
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
        let mut forged = log.clone();
        forged.head_reads = Arc::new(Forged { inner: Arc::clone(&log.head_reads), forge, heads: Arc::default() });
        forged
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
    let mut seat = writer.segment_log().seat().unwrap().clone();
    let heads = Arc::default();
    seat.log.head_reads = Arc::new(Forged { inner: Arc::clone(&seat.log.head_reads), forge: std::convert::identity, heads: Arc::clone(&heads) });
    writer.fixture_replace_seated_log(seat);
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
    let newest = rtdb_fold_persisted::durable_roots::newest_object(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    assert!(newest.through >= segment(&handle).await.genesis.predecessor_end(), "S2's root covers E(S1)");
    assert!(log.holds_key(s1.id), "S1 was not dropped");
    (handle, s1, second)
}

#[tokio::test]
async fn home_appends_only_its_own_stream_to_its_seated_log_and_refuses_another_shard_s_batch() {
    use crate::{Ask, FrameBatch, GrantAsk, Home, HomeLog, SHARD_STALE, SegmentHomeLog, ShardFrame, ShardPort, StreamTail as _};
    use futures::StreamExt as _;
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_history::frame_header::FrameStream;
    use rtdb_tx::log_entry::RecordLog as _;
    use rtdb_value::{coord::Version, timestamp::Timestamp};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let rtdb_writer::Role::Writer(epoch) = writer.role() else { panic!("a woken database writes") };
    writer.bind_stream_agreement(&crate::write::agreement::PlacedAgreement);
    let head = writer.state().head;
    let stream = writer.state().stream;
    let home_log = Arc::new(SegmentHomeLog::new(writer.segment_log().clone(), cell.units(), epoch, head).unwrap());
    let home = Home::new(Arc::clone(&home_log) as Arc<dyn HomeLog>, stream, epoch, stream.version(head).unwrap(),
        writer.head().meta.as_ref().clone());
    let placed = home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1)
        .await.unwrap();
    assert_first_placement_admits_its_schema(writer.segment_log(), head, placed.lsn).await;

    let ask = |shard, shard_epoch| GrantAsk {
        vector_seen: 0,
        shard, epoch: shard_epoch, home_epoch: epoch, globals_through: Version(0), applied_through: Version(0),
        asks: vec![Ask { floor: Timestamp(1_000), time: rtdb_tx::system_time::TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false }],
    };
    let slow = home.grant(ask(ShardId(1), 1)).await.unwrap().grants[0].version;
    let fast = home.grant(ask(ShardId::HOME, epoch.0)).await.unwrap().grants[0].version;
    let batch = |shard, shard_epoch, version| FrameBatch { terms: Default::default(),
        shard, epoch: shard_epoch, home_epoch: epoch, released: Vec::new(), frames: vec![ShardFrame::record(version, Record::Beacon)],
    };
    let first = home.submit(batch(ShardId::HOME, epoch.0, fast)).await.unwrap().unwrap();
    let refused = home.submit(batch(ShardId(1), 1, slow)).await.unwrap_err();
    assert_eq!(refused.code, SHARD_STALE, "a shard other than home appends to its own database, never to home's log");
    assert_eq!(writer.segment_log().head().await.unwrap(), first.lsn, "the refused batch appended nothing");
    assert_eq!(home_log.next(), Lsn(first.lsn.0 + 1));

    let mut frames = Vec::new();
    let mut records = writer.segment_log().records(placed.lsn..=first.lsn);
    while let Some(record) = records.next().await {
        let Ok((at, bytes)) = record else { panic!("home's appended frames are retained") };
        let frame = writer.segment_log().decode(at, &bytes).unwrap();
        frames.push((at, frame.coordinates.stream, frame.record));
    }
    use rtdb_format::log_record::shard::ShardRecord;
    let [place, lease, own] = frames.as_slice() else { panic!("home appends a Place, its Control lease and its own batch") };
    assert_eq!((place.0, place.1), (placed.lsn, FrameStream::Home));
    assert_eq!(lease.1, FrameStream::Control);
    assert!(matches!(lease.2, Record::Shard(ShardRecord::Lease { .. })));
    assert_eq!((own.0, own.1), (first.lsn, FrameStream::Home));

    // Home's stream is read from the seated log where its frames lie, in version order; no other stream is there.
    let own = home_log.tail(ShardId::HOME, placed.through, fast).await.unwrap();
    assert_eq!(own.iter().map(|frame| (frame.version, frame.lsn)).collect::<Vec<_>>(), vec![(fast, first.lsn)],
        "the bounds are on versions, and home's Place lies at or below the lower one");
    assert!(home_log.tail(ShardId(1), Version(0), fast).await.unwrap().is_empty());
}

async fn assert_first_placement_admits_its_schema(log: &rtdb_log::segment_log::SegmentLog, before: Lsn, placed_at: Lsn) {
    use futures::StreamExt as _;
    use rtdb_fold_persisted::history::PlacementSnapshot;
    use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
    use rtdb_history::{admission::SchemaAdmitted, frame_header::FrameStream};
    use rtdb_value::schema::Schema as _;

    let admitted_at = Lsn(before.0 + 1);
    assert_eq!(placed_at, Lsn(admitted_at.0 + 1));
    let mut records = log.records(admitted_at..=placed_at);
    let (at, bytes) = records.next().await.expect("the first placement admits its schema").unwrap();
    assert_eq!(at, admitted_at);
    let admission = log.decode(at, &bytes).unwrap();
    assert_eq!(admission.coordinates.stream, FrameStream::Home);
    assert_eq!(admission.record, Record::Beacon);
    let admission = admission.sections.decode_section::<SchemaAdmitted>().unwrap().expect("a schema admission");
    assert!(admission.schemas().any(|(name, id)| name == PlacementSnapshot::NAME && id == PlacementSnapshot::ID));

    let (at, bytes) = records.next().await.expect("the Place follows its schema admission").unwrap();
    assert_eq!(at, placed_at);
    let placement = log.decode(at, &bytes).unwrap();
    assert_eq!(placement.coordinates.stream, FrameStream::Home);
    assert!(matches!(placement.record, Record::Shard(ShardRecord::Place { shard: ShardId(1), .. })));
}

#[tokio::test]
async fn a_database_of_one_shard_builds_no_shard_runtime_and_one_of_two_hands_home_its_log() {
    use crate::{SHARD_UNSUPPORTED, TOPOLOGY_INVALID};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    assert_eq!(writer.shard_runtime().await.err().map(|error| error.code), Some(SHARD_UNSUPPORTED));
    assert!(matches!(writer.role(), rtdb_writer::Role::Writer(_)), "N = 1 keeps today's writer");

    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let head = writer.state().head;
    let runtime = writer.shard_runtime().await.unwrap();
    assert_eq!(writer.role(), rtdb_writer::Role::Follower, "home is the one appender now");
    assert_eq!(runtime.shards().get(), 2);
    let placed = runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1)
        .await.unwrap();
    assert_first_placement_admits_its_schema(writer.segment_log(), head, placed.lsn).await;
    assert_eq!(writer.segment_log().head().await.unwrap(), placed.lsn);
    let head_state = runtime.home_writer.head().clone();
    let durable = || rtdb_tx::transact::TransactState::new(head_state.clone(), Arc::clone(&writer.options().memory));
    let unpublished = Arc::clone(writer.unpublished_budget());
    assert!(runtime.writer_parts(ShardId(1), 1, durable(), Arc::clone(&unpublished), placed.through).is_ok());
    for refused in [ShardId::HOME, ShardId(2)] {
        assert_eq!(runtime.writer_parts(refused, 1, durable(), Arc::clone(&unpublished), placed.through).err().map(|error| error.code.name),
            Some(TOPOLOGY_INVALID));
    }
}

/// A shard's delete of a row of `public.docs`, keyed `key`, anchored at `anchor`.
fn shard_delete(key: &[u8], anchor: rtdb_value::id::Place) -> rtdb_tx::transact::GuardedWrite {
    use rtdb_value::id::{EntityId, TableRef};
    rtdb_tx::transact::GuardedWrite {
        // An idempotency key holds 16 to 64 bytes: a fixed prefix keeps the tests' short names distinct and valid.
        key: [b"rtdb-shard-test/".as_slice(), key].concat(), require: Vec::new(), window: rtdb_tx::transact::Window::default(), guards: Vec::new(),
        then: vec![rtdb_tx::transact::RowEffect::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Binary(key.to_vec())], valid: None }].into(),
        otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, anchor,
    }
}

/// The port of `shard`, placed already, over its own database made through `databases` (SHARD-v2 §2): `Prepare`, the
/// database born empty, a version lease and `Stream`, as a split writes them.
async fn own_shard_port(
    home: &Arc<crate::Home>, databases: Arc<dyn crate::ShardDatabases>, shard: rtdb_format::log_record::shard::ShardId,
) -> Arc<crate::OwnLogPort> {
    use rtdb_format::log_record::{Record, shard::ShardRecord};
    let database = uuid::Uuid::from_u128(0x8_0000 + u128::from(shard.0));
    home.begin_global(Record::Shard(ShardRecord::Prepare { shard, database, capacity: 16 })).unwrap().commit().await.unwrap();
    let log = databases.create(database).await.unwrap();
    home.ensure_lease().await.unwrap();
    home.change_stream(shard, database).await.unwrap();
    Arc::new(crate::OwnLogPort::new(shard, Arc::clone(home), databases, database, log))
}

#[tokio::test]
async fn shards_flush_into_their_own_catalogs_and_home_publishes_the_root_of_roots_a_replay_opens() {
    use crate::{CatalogFlush, ShardFlush, ShardWriter};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_tx::replay::Committed;
    use rtdb_value::{id::Place, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let databases: Arc<dyn crate::ShardDatabases> = writer.shard_databases().unwrap();
    let mut runtime = writer.shard_runtime().await.unwrap();
    runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(writer.options().database, writer.catalogs());
    let durable = rtdb_tx::transact::TransactState::new(empty, Arc::clone(&writer.options().memory));
    let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options().limits).unwrap();
    let port = own_shard_port(&runtime.home, databases, ShardId(1)).await;
    let parts = runtime.writer_parts(ShardId(1), 1, durable, unpublished, Version(0)).unwrap();
    let mut one = ShardWriter::open(crate::ShardWriterParts { port: port as Arc<dyn crate::ShardPort>, ..parts }).await.unwrap();
    let written = one.transact(&[shard_delete(b"a", Place::At([0x50, 0, 0, 0]))]).await.remove(0).unwrap().basis.position();
    let home_written = runtime.home_writer.transact(&[shard_delete(b"b", Place::Home)]).await.remove(0).unwrap().basis.position();

    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    // The files are masked under the ledgers as the database read them, and held unrooted at that mark.
    let mark = rtdb_fold_core::erasure::LedgerMark(vec![([7; 16], Some(4))]);
    flush.erasures(rtdb_fold_core::erasure::LineageErasures::none(), Some(mark.clone()));
    let root = flush.flush(&mut one, Version(written)).await.unwrap();
    assert_eq!(flush.take_unrooted(), Some(mark), "a flush that wrote files holds the mark it masked them under");
    assert_eq!(flush.take_unrooted(), None);
    assert_eq!((root.shard, root.frontier), (ShardId(1), Version(written)));
    assert_eq!(rtdb_value::coord::SpaceId(root.root.name.space.bytes()), rtdb_fold_persisted::catalog::catalog_id(writer.options().database, ShardId(1)),
        "a shard's root is named under its own catalog id");
    assert_eq!(one.head().catalog().places(), Some(&[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }][..]));
    assert!(one.head().live().last_writes().is_empty(), "the shard's rows are in its files");

    let home_root = flush.publish_roots(&mut runtime.home_writer, vec![root.clone()]).await.unwrap();
    assert!(home_root.frontier.0 > home_written);
    let end = writer.segment_log().head().await.unwrap();
    assert_eq!(Lsn(home_root.through.0 + 1), end, "the RootPublish follows the Beacon whose position it names");
    assert!(runtime.home_writer.head().live().last_writes().is_empty(), "home's rows are in its files");
    // The chain today's flush would link at the beacon: from the newest root's, over every frame through it.
    let (mut expected, from) = writer.flush_read().chain_from().unwrap();
    let mut records = writer.segment_log().records(from..=Lsn(home_root.through.0));
    while let Some(record) = futures::StreamExt::next(&mut records).await {
        let (_, bytes) = record.unwrap();
        expected = rtdb_fold_core::digest::chain_link(expected, rtdb_log::segment_log::commitment::frame_digest(&bytes).unwrap());
    }
    drop(records);

    // A replay from scratch reads home's log, finds the root of roots, and opens shard 1 from its root and its own database.
    let retention = writer.options().adapter_receipt_retention;
    let Ok(reopened) = Committed::read_head(&writer.segment_log(), writer.catalogs(), retention, None).await else {
        panic!("home's log replays from scratch");
    };
    assert!(reopened.sharded());
    let (_, newest) = reopened.root_publishes.as_ref().unwrap();
    let units = cell.units();
    let registered = crate::multi::registered_roots::require_home(units.as_ref(), DATABASE, &home_root).await.unwrap();
    let (catalog_lsn, digest) = registered.identity();
    assert_eq!(catalog_lsn, home_root.through);
    assert_eq!(newest.at, end);
    assert_ne!(catalog_lsn.0, newest.at.0);
    assert_ne!(Version(catalog_lsn.0), home_root.frontier);
    assert_eq!(rtdb_fold_persisted::catalog::root_ref(DATABASE, catalog_lsn, digest), home_root.root);
    assert_eq!(newest.root_publish.chain, expected, "home's RootPublish carries the frame chain at its beacon");
    assert_ne!(expected, [0; 32]);
    assert_eq!(reopened.transactions.head().catalog().shard_roots(), &[root.clone()][..]);
    assert_eq!(reopened.transactions.head().catalog().top_digest().unwrap(), runtime.home_writer.head().catalog().top_digest().unwrap(),
        "home's writer and a replay of its log hold one catalog");
    // Shard 1's state at the cut is its listed root plus its own database's frames above it.
    let through = reopened.stream.version(end).unwrap();
    let (shard, streamed) = writer.shard_head_through(reopened.transactions.head(), end, ShardId(1), through).await.unwrap();
    assert_eq!(shard.cut().basis.position(), written);
    assert_eq!(streamed, Version(written), "the stream's last version at the cut is its last write");
    assert_eq!(shard.catalog().database_id(), rtdb_value::coord::SpaceId(root.root.name.space.bytes()));
}

#[tokio::test]
async fn a_shard_flush_root_records_the_restorable_floor_in_force_on_its_database_once_it_advances() {
    use crate::{CatalogFlush, ShardFlush, ShardWriter};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_tx::replay::Committed;
    use rtdb_value::{id::Place, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let databases: Arc<dyn crate::ShardDatabases> = writer.shard_databases().unwrap();
    let mut runtime = writer.shard_runtime().await.unwrap();
    runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(writer.options().database, writer.catalogs());
    let durable = rtdb_tx::transact::TransactState::new(empty, Arc::clone(&writer.options().memory));
    let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options().limits).unwrap();
    let port = own_shard_port(&runtime.home, databases, ShardId(1)).await;
    let parts = runtime.writer_parts(ShardId(1), 1, durable, unpublished, Version(0)).unwrap();
    let mut one = ShardWriter::open(crate::ShardWriterParts { port: port as Arc<dyn crate::ShardPort>, ..parts }).await.unwrap();
    let written = one.transact(&[shard_delete(b"a", Place::At([0x50, 0, 0, 0]))]).await.remove(0).unwrap().basis.position();
    let home_written = runtime.home_writer.transact(&[shard_delete(b"b", Place::Home)]).await.remove(0).unwrap().basis.position();

    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    // The files are masked under the ledgers as the database read them, and held unrooted at that mark.
    let mark = rtdb_fold_core::erasure::LedgerMark(vec![([7; 16], Some(4))]);
    flush.erasures(rtdb_fold_core::erasure::LineageErasures::none(), Some(mark.clone()));
    let root = flush.flush(&mut one, Version(written)).await.unwrap();
    assert_eq!(flush.take_unrooted(), Some(mark), "a flush that wrote files holds the mark it masked them under");
    assert_eq!(flush.take_unrooted(), None);
    assert_eq!((root.shard, root.frontier), (ShardId(1), Version(written)));
    assert_eq!(rtdb_value::coord::SpaceId(root.root.name.space.bytes()), rtdb_fold_persisted::catalog::catalog_id(writer.options().database, ShardId(1)),
        "a shard's root is named under its own catalog id");
    assert_eq!(one.head().catalog().places(), Some(&[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }][..]));
    assert!(one.head().live().last_writes().is_empty(), "the shard's rows are in its files");

    use rtdb_log::restorable_floor::RestorableFloor;
    let raised = RestorableFloor { position: home_written, time_micros: None };
    handle.raise_restorable_floor(handle.observe_head().await.unwrap(), raised, logkeeper_contract::Lsn(raised.position)).await.unwrap();
    let in_force = RestorableFloor::from_head(&handle.observe_head().await.unwrap().head).unwrap().position;
    assert!(in_force >= home_written && in_force > 0, "the floor advanced");

    flush.publish_roots(&mut runtime.home_writer, vec![root]).await.unwrap();
    let retention = writer.options().adapter_receipt_retention;
    let Ok(reopened) = Committed::read_head(&writer.segment_log(), writer.catalogs(), retention, None).await else {
        panic!("home's log replays from scratch");
    };
    let (_, newest) = reopened.root_publishes.as_ref().unwrap();
    assert_eq!(newest.root_publish.writer_history_floor, in_force, "the root records the floor in force on its database");
}

/// The union of exact reads across shard roots assumes every root's image complete: a shard's flush refuses to publish a
/// root whose catalog leaves a table's last write unflushed, as home's flush does.
#[tokio::test]
async fn a_shard_s_flush_refuses_to_publish_a_root_whose_image_is_incomplete() {
    use crate::{CatalogFlush, ShardFlush, ShardWriter};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_fold_persisted::{catalog::CatalogEvent, head::HeadState};
    use rtdb_value::{id::{Place, TableRef}, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let databases: Arc<dyn crate::ShardDatabases> = writer.shard_databases().unwrap();
    let mut runtime = writer.shard_runtime().await.unwrap();
    runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(writer.options().database, writer.catalogs());
    let durable = rtdb_tx::transact::TransactState::new(empty, Arc::clone(&writer.options().memory));
    let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options().limits).unwrap();
    let port = own_shard_port(&runtime.home, databases, ShardId(1)).await;
    let parts = runtime.writer_parts(ShardId(1), 1, durable, unpublished, Version(0)).unwrap();
    let mut one = ShardWriter::open(crate::ShardWriterParts { port: port as Arc<dyn crate::ShardPort>, ..parts }).await.unwrap();
    let written = one.transact(&[shard_delete(b"a", Place::At([0x50, 0, 0, 0]))]).await.remove(0).unwrap().basis.position();
    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    flush.flush(&mut one, Version(written)).await.unwrap();
    // A batch touch of `docs` no file covers leaves the shard's last write past what any flush wrote.
    let head = one.head().clone();
    let at = Version(written + 1);
    let touched = head.catalog().step(at, &CatalogEvent::BatchTouch { tables: vec![TableRef::new("public", "docs")], at }).unwrap();
    assert!(!touched.image_complete(at));
    one.rebase(head.with_catalog(Arc::new(touched))).unwrap();
    let refused = flush.flush(&mut one, at).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/shard-image-incomplete");
    assert!(!one.head().catalog().image_complete(at), "a refused flush leaves the shard's head as it was");
}

/// The root of roots lists home among the roots exact reads across shards take complete: home's flush refuses to publish
/// a root whose catalog leaves a table's last write unflushed, as a shard's flush does, and appends nothing.
#[tokio::test]
async fn home_s_flush_refuses_to_publish_a_root_whose_image_is_incomplete() {
    use crate::CatalogFlush;
    use rtdb_fold_persisted::catalog::CatalogEvent;
    use rtdb_value::{id::{Place, TableRef}, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let mut runtime = writer.shard_runtime().await.unwrap();
    let written = runtime.home_writer.transact(&[shard_delete(b"b", Place::Home)]).await.remove(0).unwrap().basis.position();
    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    // A batch touch of `docs` no file covers leaves home's last write past what any flush wrote.
    let head = runtime.home_writer.head().clone();
    let at = Version(written + 1);
    let touched = head.catalog().step(at, &CatalogEvent::BatchTouch { tables: vec![TableRef::new("public", "docs")], at }).unwrap();
    runtime.home_writer.rebase(head.with_catalog(Arc::new(touched))).unwrap();
    let end = writer.segment_log().head().await.unwrap();
    let refused = flush.publish_roots(&mut runtime.home_writer, Vec::new()).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/shard-image-incomplete");
    assert_eq!(writer.segment_log().head().await.unwrap(), end, "a refused root of roots appends nothing");
}

/// A shard's flush masks a row the lineage chain erased out of the file it writes, while a row no erase names stays,
/// and its root's catalog drops the column sketches of a table an inherited erase names, by a `SketchesDropped` of home's
/// stream in the root's own group, as today's root does: no sketch page the root names was taken from an erased value.
#[tokio::test]
async fn a_shard_s_flush_masks_an_erased_row_out_of_its_file_and_its_root_drops_the_erased_table_s_sketches() {
    use rtdb_tx::log_entry::RecordLog as _;
    use crate::CatalogFlush;
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_format::log_record::Record;
    use rtdb_value::{id::{EntityId, Place, TableRef}, timestamp::Timestamp};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let mut runtime = writer.shard_runtime().await.unwrap();
    for key in [b"erased".as_slice(), b"kept"] {
        runtime.home_writer.transact(&[shard_delete(key, Place::Home)]).await.remove(0).unwrap();
    }
    let docs = TableRef::new("public", "docs");
    let (erased_id, kept_id) = (EntityId::Binary(b"erased".to_vec()), EntityId::Binary(b"kept".to_vec()));
    let head = runtime.home_writer.head().clone();
    let rows = RowIids::new(head.snapshot().lineage_keys().table(&docs), head.snapshot().placement(&docs).clone());
    let iid = rows.of(&erased_id, None).unwrap();
    // Another database of the chain erased the row through every version: the erase is inherited, so it names the
    // table's sketches too.
    let mut inherited = LineageErasures::default();
    inherited.erase_through(&docs, iid, EraseMark { time: Timestamp::MAX, version: u64::MAX, ordinal: u64::MAX });
    let mut erased = LineageErasures::default();
    erased.extend_inherited(&inherited);
    let erased = Arc::new(erased);

    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    flush.erasures(Arc::clone(&erased), None);
    let before = writer.segment_log().head().await.unwrap();
    flush.publish_roots(&mut runtime.home_writer, Vec::new()).await.unwrap();
    assert!(runtime.home_writer.head().live().last_writes().is_empty(), "home's rows are in its file");

    let memory = Arc::clone(&writer.options().memory);
    // Masking rewrites each erased version as an erase of the row (`LiveState::masking_erased`, as today's cut does): the
    // file holds no version of it but the erase, which a point read returns as it lies.
    let masked = runtime.home_writer.read_point(&docs, &erased_id, None, &memory).await.unwrap();
    assert!(!masked.is_empty() && masked.iter().all(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Erase)),
        "the erased row is masked out of the file: {masked:?}");
    let kept = runtime.home_writer.read_point(&docs, &kept_id, None, &memory).await.unwrap();
    assert!(matches!(kept.first().map(|event| &event.operation), Some(rtdb_format::event::StoredOperation::Delete)),
        "a row no erase names stays: {kept:?}");

    assert!(!flush.drops_sketches(runtime.home_writer.head().catalog()), "the root's catalog dropped the erased table's sketches");
    let end = writer.segment_log().head().await.unwrap();
    let mut records = writer.segment_log().records(Lsn(before.0 + 1)..=end);
    let mut group = Vec::new();
    while let Some(record) = futures::StreamExt::next(&mut records).await {
        let (at, bytes) = record.unwrap();
        group.push(writer.segment_log().decode(at, &bytes).unwrap().sections);
    }
    // Catalog records are sections (Pass B); the beacon the root names is an empty entry.
    let holds = |entry: &rtdb_history::Entry, name: &str| entry.section(name).is_some();
    let dropped = group.iter().position(|entry| holds(entry, <rtdb_fold_persisted::sections::SketchesDropped as rtdb_value::schema::Schema>::NAME))
        .expect("home's root group drops the erased table's sketches");
    assert!(group[dropped + 1].is_empty() && holds(&group[dropped + 2], <rtdb_fold_persisted::sections::RootPublish as rtdb_value::schema::Schema>::NAME),
        "the drop precedes the beacon the root names: {group:?}");
}

/// SHARD-v2 R70 / V11 (unrun; GUESSED fixtures: that `StoredEvent::position` is `Some` for a head's live row, with
/// `transaction.0` and `ordinal` the `u64` coordinates of an `EraseMark`, and that a head with no ancestors has no common
/// prefix with a foreign issuer): a placed flush binds the family mask to its own head's history before it freezes its rows.
/// An exact mark a foreign issuer names at a source this history does not share masks nothing of the owner's file, where the
/// raw mask, flat in the issuer's coordinates, would have erased the owner's own row at the same coordinates.
#[tokio::test]
async fn a_shard_s_flush_binds_the_family_mask_to_its_history_before_freezing_so_a_foreign_exact_mark_masks_no_own_row() {
    use crate::CatalogFlush;
    use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures};
    use rtdb_value::id::{EntityId, Place, RowIids, TableRef};
    use std::collections::{BTreeMap, BTreeSet};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let mut runtime = writer.shard_runtime().await.unwrap();
    runtime.home_writer.transact(&[shard_delete(b"own", Place::Home)]).await.remove(0).unwrap();
    let docs = TableRef::new("public", "docs");
    let own = EntityId::Binary(b"own".to_vec());
    let memory = Arc::clone(&writer.options().memory);
    let head = runtime.home_writer.head().clone();
    let rows = RowIids::new(head.snapshot().lineage_keys().table(&docs), head.snapshot().placement(&docs).clone());
    let iid = rows.of(&own, None).unwrap();
    let live = runtime.home_writer.read_point(&docs, &own, None, &memory).await.unwrap();
    let position = live.first().and_then(|event| event.position).expect("the live row names its position");
    let version = u64::try_from(position.transaction.0).expect("the live row has an ordered transaction");
    let source = EraseMark { time: live[0].system_from, version, ordinal: position.ordinal };

    // A foreign issuer erased exactly the coordinates of the owner's own row: the issuer's source, not this history's.
    let foreign = [0xF0; 16];
    let subjects = ErasedSubjects {
        t_e: live[0].system_from, version: version + 1, tables: BTreeMap::new(),
        versions: BTreeMap::from([(docs.clone(), BTreeMap::from([(iid, BTreeSet::from([source]))]))]),
    };
    let mut erased = LineageErasures::default();
    erased.record_boundaries(foreign, &subjects);

    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    flush.erasures(Arc::new(erased), None);
    flush.publish_roots(&mut runtime.home_writer, Vec::new()).await.unwrap();

    let after = runtime.home_writer.read_point(&docs, &own, None, &memory).await.unwrap();
    assert!(matches!(after.first().map(|event| &event.operation), Some(rtdb_format::event::StoredOperation::Delete)),
        "a foreign exact mark outside the common prefix masks no row of the owner's file: {after:?}");
}

/// `put(key, id, text)` anchored at `anchor`, so a database of shards routes it to the shard that owns `anchor`.
fn placed_put(key: u8, id: i64, text: &str, anchor: rtdb_value::id::Place) -> rtdb_tx::transact::GuardedWrite {
    rtdb_tx::transact::GuardedWrite { anchor, ..put(key, id, text) }
}

/// The range shard 1 takes in the tests below.
fn shard_one_places() -> Vec<rtdb_format::log_record::shard::PlaceRange> {
    vec![rtdb_format::log_record::shard::PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]
}

async fn placed_birth_with_unaligned_home(cell: &Cell, log: &Mem) -> (WriterCore, u64) {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let (handle, cold) = born(cell, log).await;
    let mut writer = wake(cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let mut version = 0;
    for key in 1..=32 {
        let write = placed_put(key, i64::from(key), "on shard 1", Place::At([0x50, 0, 0, 0]));
        version = writer.shard_transact(&write).await.unwrap().basis.position();
    }
    let owner = writer.sharded().unwrap().writer(ShardId(1)).unwrap();
    assert_eq!(owner.applied_through().0, version);
    (writer, version)
}

#[tokio::test]
async fn birth_root_awake_fork_accepts_a_head_version_above_the_home_log_position() {
    let cell = Cell::new();
    let log = Mem::new();
    let (mut writer, owned_version) = placed_birth_with_unaligned_home(&cell, &log).await;
    let buffers = writer.buffers();
    let limits = writer.catalogs().fold_meta_limits;
    let birth = writer.sharded_or_refuse().unwrap().fork_birth(CHILD, ForkFrom::Head, &buffers, limits).await.unwrap();
    assert!(owned_version > birth.at.0);
    assert!(birth.cut.basis.position() >= owned_version);
    assert_eq!(birth.head.cut().basis.position(), birth.at.0);
    assert!(birth.head.catalog().shard_roots().is_empty());
}

#[tokio::test]
async fn an_inherited_placed_fork_uses_the_base_pipeline_until_its_own_first_split() {
    use rtdb_format::log_record::shard::ShardId;
    use std::num::NonZeroU32;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut parent, NonZeroU32::new(2).unwrap()).await.unwrap();
    parent.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let point = parent.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let child = parent.forks().shared_birth(CHILD, &point, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), CHILD, &child, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(child.root, point.basis()).await.unwrap();

    super::exercise_unsized_birth(&cell, CHILD).await;
}

#[tokio::test]
async fn birth_root_listed_fork_accepts_a_cut_above_the_parked_root_position() {
    use rtdb_format::log_record::shard::ShardId;

    let cell = Cell::new();
    let log = Mem::new();
    let (mut writer, owned_version) = placed_birth_with_unaligned_home(&cell, &log).await;
    let buffers = writer.buffers();
    let limits = writer.catalogs().fold_meta_limits;
    let point = writer.sharded_or_refuse().unwrap().fork_point(ForkFrom::Head, &buffers).await.unwrap();
    let parked = point.home.flushed_image().unwrap().unwrap();
    drop(writer);
    assert!(!parked.meta.shard_placement().ranges_of(ShardId(1)).is_empty());
    assert!(owned_version > point.at.0);
    let registered = rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot::require(
        cell.store.as_ref(), DATABASE, Lsn(point.at.0), point.root,
    ).await.unwrap();
    let birth = crate::multi::fork::compose_listed(
        &parked, CHILD, ForkFrom::Position(owned_version), registered, &buffers, limits,
    ).await.unwrap();
    assert_eq!(birth.cut.basis.position(), owned_version);
    assert_eq!(birth.head.cut().basis.position(), point.at.0);
    assert!(birth.head.catalog().shard_roots().is_empty());
}

#[tokio::test]
async fn registered_roots_awake_fork_pin_cannot_register_a_stray_digest() {
    let cell = Cell::new();
    let log = Mem::new();
    let (mut writer, _) = placed_birth_with_unaligned_home(&cell, &log).await;
    let buffers = writer.buffers();
    let point = writer.sharded_or_refuse().unwrap().fork_point(ForkFrom::Head, &buffers).await.unwrap();
    let pin = rtdb_history::lineage::ForkPinned::new(rtdb_value::coord::DatabaseId::from(CHILD), point.at, [0xf1; 32]);
    let error = writer.shard_pin_fork(pin).await.unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::BASIS_RETIRED);
    let lineage = rtdb_unit_store::crypt::lineage::lineage(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(!lineage.edges.contains_key(&rtdb_unit_store::crypt::lineage::edge_key(CHILD)));
}

#[tokio::test]
async fn an_awake_home_fork_pin_resolves_the_version_after_its_beacon() {
    use futures::StreamExt;
    use rtdb_fold_persisted::sections::RootPublish;
    use rtdb_history::lineage::ForkPinned;
    use rtdb_tx::floor::{FloorClamp, FloorHolder};
    use rtdb_value::coord::DatabaseId;

    let cell = Cell::new();
    let log = Mem::new();
    let (mut writer, _) = placed_birth_with_unaligned_home(&cell, &log).await;
    let buffers = writer.buffers();
    let point = writer.sharded_or_refuse().unwrap().fork_point(ForkFrom::Head, &buffers).await.unwrap();
    let publish_at = Lsn(point.at.0 + 1);
    let publication = {
        let log = writer.segment_log();
        let (_, bytes) = log.records(publish_at..=publish_at).next().await.unwrap().unwrap();
        log.decode(publish_at, &bytes).unwrap().sections.decode_section::<RootPublish>().unwrap().unwrap().0
    };
    assert_eq!((publication.through, publication.root), (point.at, point.root));
    assert_ne!(publication.frontier.0, point.at.0);
    writer.shard_pin_fork(ForkPinned::new(DatabaseId::from(CHILD), point.at, point.root)).await.unwrap();
    let head = writer.sharded_or_refuse().unwrap().home_head().unwrap();
    assert_eq!(writer.floor_clamp(&head).await.unwrap(),
        Some(FloorClamp { holder: FloorHolder::ForkBirth, at: publication.frontier.0, shard: None }));
}

#[tokio::test]
async fn registered_roots_cold_fork_refuses_a_checkpoint_removed_from_inventory() {
    let cell = Cell::new();
    let log = Mem::new();
    let (mut writer, _) = placed_birth_with_unaligned_home(&cell, &log).await;
    let point = writer.shard_fork_point(ForkFrom::Head).await.unwrap();
    let checkpoint = rtdb_fold_persisted::durable_roots::newest_checkpoint(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    assert_eq!(checkpoint.through, Lsn(point.at.0 + 1));
    rtdb_unit_store::reclaim_ledger::CollectionRecords::new(cell.store.as_ref()).delete_root_register(DATABASE).await.unwrap();
    let error = writer.shard_listed_cut(ForkFrom::Head).await.unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::BASIS_RETIRED);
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
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    assert_eq!(writer.role(), rtdb_writer::Role::Follower, "home appends for every shard");
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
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
    assert_eq!(writer.segment_log().head().await.unwrap(), published, "home's RootPublish is the log's last record");
    let roots = writer.sharded().unwrap().roots();
    assert_eq!(roots.iter().map(|root| root.shard).collect::<Vec<_>>(), vec![ShardId(1)]);
    assert_eq!(roots[0].frontier, one, "shard 1's root covers its last write");
    let replayed = Committed::read_head(&writer.segment_log(), writer.catalogs(), writer.options().adapter_receipt_retention, None)
        .await.unwrap_or_else(|_| panic!("home's recorded census prefix replays"));
    writer.fixture_install_committed(replayed);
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
    writer.flush_writer().park().await.unwrap();
    assert!(writer.sharded().is_none());
    let parked_mark = writer.head().meta.shard_placement().mark_w().unwrap();
    assert!(parked_mark >= placed.basis.position().max(homed.basis.position()));
    assert!(matches!(writer.role(), rtdb_writer::Role::Writer(_)), "today's writer took the log back");
    assert_eq!(super::visible_docs(&writer).await, 2, "home holds both shards' rows after the merge");
    assert_eq!(writer.head().meta.census_aggregate().ungrouped(), totals);

    writer.set_shards(std::num::NonZeroU32::new(1).unwrap());
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let woken = wake(&cell, &handle, sealed).await;
    // Which runtime a merged-back database wakes into is pinned by `a_merged_back_database_wakes_into_the_shard_runtime_with_home_alone`:
    // a merge keeps its epochs, so the wake is not "at N = 1" in the sense of running no runtime.
    assert_eq!(super::visible_docs(&woken).await, 2);
}

/// A database split in two and written on both shards, merged back into home by its park, parked and woken: the state of every
/// database that was ever split and then merged back (N = 1 design review G7). The two writes' receipts come with it. GUESSED
/// fixtures (unrun): that a flush before the park leaves nothing for the park to refuse.
async fn merged_back_woken(cell: &Cell, log: &Mem) -> (WriterCore, Receipt, Receipt, rtdb_value::coord::Version) {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let (handle, cold) = born(cell, log).await;
    let mut writer = wake(cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let placed = writer.shard_transact(&placed_put(1, 1, "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    let homed = writer.shard_transact(&placed_put(2, 2, "at home", Place::Home)).await.unwrap();
    let mark = writer.sharded().unwrap().home().mark_through(rtdb_value::coord::Version(homed.basis.position())).await.unwrap();
    writer.shard_flush().await.unwrap();
    writer.flush_writer().park().await.unwrap();
    assert!(writer.sharded().is_none(), "the park merged shard 1 into home and handed the log back");
    writer.set_shards(std::num::NonZeroU32::new(1).unwrap());
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let sealed = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    (wake(cell, &handle, sealed).await, placed, homed, mark)
}

/// The place the merge tests below write in shard 1's range.
const MOVED: rtdb_value::id::Place = rtdb_value::id::Place::At([0x60, 0, 0, 0]);

/// A database whose home flushed a row at `MOVED` into a file, then split `MOVED`'s range off to shard 1, which wrote a second
/// row there, rewrote the first, and flushed a file of its own: shard 1 lists home's file under home's name beside its own
/// (SHARD-v2 R60 P1). GUESSED fixtures (unrun): that `shard_flush` before the split writes home's row into a file the
/// receiver's base lists, and that shard 1's flush after it writes a second file rather than rewriting the first.
async fn split_with_a_flushed_receiver(cell: &Cell, log: &Mem) -> (DatabaseLog, WriterCore) {
    use rtdb_format::log_record::shard::ShardId;

    let (handle, cold) = born(cell, log).await;
    let mut writer = wake(cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.shard_transact(&placed_put(1, 1, "before the split", MOVED)).await.unwrap();
    writer.shard_flush().await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    writer.shard_transact(&placed_put(2, 2, "after the split", MOVED)).await.unwrap();
    writer.shard_transact(&placed_put(3, 1, "rewritten after the split", MOVED)).await.unwrap();
    writer.shard_flush().await.unwrap();
    (handle, writer)
}

/// Replays home's log into `writer`, as a restart does, and answers how many `docs` rows it then reads.
async fn replayed_docs(writer: &mut WriterCore) -> u64 {
    use rtdb_tx::replay::Committed;

    let retention = writer.options().adapter_receipt_retention;
    let replayed = Committed::read_head(&writer.segment_log(), writer.catalogs(), retention, None)
        .await.unwrap_or_else(|_| panic!("home's log replays through the merge's Adopted"));
    writer.fixture_install_committed(replayed);
    super::visible_docs(writer).await
}

/// SHARD-v2 R60 P1, the merge bug (unrun): a receiver that flushed beside the files it inherited from home merges back. The
/// merge composes home's catalog at its `Adopted` instead of refusing after it, so home reads every row once, the rewritten
/// row at its newest version; a restart replays the `Adopted` into the same catalog; and a second split, flush and merge of
/// the same cells composes again, every row still read once.
#[tokio::test]
async fn a_receiver_that_flushed_beside_home_s_files_merges_back_and_every_row_is_read_once_across_restarts_and_repeats() {
    use rtdb_format::log_record::shard::ShardId;

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, mut writer) = split_with_a_flushed_receiver(&cell, &log).await;
    let merged = writer.merge_shard(ShardId(1)).await.unwrap();
    let place = merged.handoff.place;
    assert!(writer.sharded().unwrap().writer(ShardId::HOME).unwrap().composed(place), "home composed the merge at its Adopted");
    assert_eq!(super::visible_docs(&writer).await, 2, "home reads each row once: the stale copy of the rewritten row is masked");
    let digest = writer.head().catalog().top_digest().unwrap();
    assert_eq!(replayed_docs(&mut writer).await, 2, "a restart replays the Adopted into the same rows");
    assert_eq!(writer.head().catalog().top_digest().unwrap(), digest, "and the same catalog");

    writer.split_shard(ShardId::HOME, ShardId(2), shard_one_places(), None).await.unwrap();
    writer.shard_transact(&placed_put(4, 4, "after the second split", MOVED)).await.unwrap();
    writer.shard_transact(&placed_put(5, 2, "rewritten after the second split", MOVED)).await.unwrap();
    writer.shard_flush().await.unwrap();
    writer.merge_shard(ShardId(2)).await.unwrap();
    assert_eq!(super::visible_docs(&writer).await, 3, "a repeat composes again, every row read once");
    assert_eq!(replayed_docs(&mut writer).await, 3);
}

/// SHARD-v2 R60 P1 (unrun): a park of the same database merges the receiver back and parks at one shard with every row read once.
#[tokio::test]
async fn a_park_of_a_receiver_that_flushed_beside_home_s_files_merges_it_back() {
    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, mut writer) = split_with_a_flushed_receiver(&cell, &log).await;
    writer.flush_writer().park().await.unwrap();
    assert!(writer.sharded().is_none(), "the park merged shard 1 into home and handed the log back");
    assert_eq!(super::visible_docs(&writer).await, 2);
}

/// PINS today's behaviour (N = 1 design review G7; the fix is step B4, which runs home on `WriterCore`): a merge keeps its
/// epochs, so `placed_shards` still names two shards and every wake of a merged-back database restarts the shard runtime with
/// home alone as a `ShardWriter`. Reads and writes work. When B4 lands, this test is rewritten deliberately: the wake then
/// starts no runtime where no range is placed out, and the assertions on `sharded()` flip with it.
#[tokio::test]
async fn a_merged_back_database_wakes_into_the_shard_runtime_with_home_alone() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{coord::Version, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (mut woken, placed, homed, mark) = merged_back_woken(&cell, &log).await;
    assert_eq!(woken.placed_shards(), std::num::NonZeroU32::new(2), "the merge kept shard 1's epoch, so the placement still names two shards");
    assert!(woken.is_sharded(), "the wake restarted the shard runtime (G7): a merged-back database is not at N = 1");
    let sharded = woken.sharded().expect("the wake's runtime");
    assert_eq!(sharded.shards(), std::collections::BTreeSet::from([ShardId::HOME]), "home alone runs: wake_own_shards skips a shard that owns no range");
    assert!(sharded.home().placement().ranges_of(ShardId(1)).is_empty(), "shard 1 owns nothing: its range went back to home");
    assert!(sharded.writer(ShardId(1)).is_none());
    assert!(sharded.writer(ShardId::HOME).is_some(), "home is a ShardWriter behind the lane, not today's pipelined writer");

    // Both receipts, one anchored in the merged range, are found at home after the wake.
    assert_eq!(woken.writes().tx_status_at(&placed.key, Place::At([0x50, 0, 0, 0])).await.unwrap().basis, placed.basis);
    assert_eq!(woken.writes().tx_status_at(&homed.key, Place::Home).await.unwrap().basis, homed.basis);

    // Writes in the merged range and at home both run on home.
    let before = homed.basis.position().max(mark.0);
    let merged_range = woken.shard_transact(&placed_put(3, 3, "in the merged range after the wake", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    let at_home = woken.shard_transact(&placed_put(4, 4, "at home after the wake", Place::Home)).await.unwrap();
    assert!(merged_range.basis.position() > before && at_home.basis.position() > merged_range.basis.position(), "versions go on above the park's");
    assert_eq!(woken.sharded().unwrap().writer(ShardId::HOME).unwrap().applied_through().0, at_home.basis.position(), "home's writer applied both");
    let reads = woken.sharded().map(Sharded::reads).expect("the runtime serves home's head");
    let read = reads.fresh(&std::collections::BTreeSet::from([ShardId::HOME]), None).await.unwrap();
    assert_eq!(read.version, Version(at_home.basis.position()), "a read answers at home's head, which holds the wake's writes");
}

/// PINS today's refusals of a merged-back database (N = 1 design review G7; each one lifts only with step B4, and its lift edits
/// this test on purpose). It runs the shard runtime, so a request that today's writer takes is refused by the shard path:
/// 1. a leased Stage (R71): `SHARD_UNSUPPORTED` (`stage_publication_part` refuses on `is_sharded()`);
/// 2. a submit on a speculative basis: `GenerationEnded` (`require_speculative_basis` answers it whenever `is_sharded()`);
/// 3. a validation-only request: `SHARD_UNSUPPORTED` (`ShardWriter::admit`: "runs no validation").
/// GUESSED fixtures (unrun): that a part admits at home before a lease check, that the ordinary Stage is accepted as in
/// `writer_tests::staged`, and that a never-placed database answers a validation-only request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merged_back_database_refuses_a_leased_stage_a_speculative_basis_and_a_validation_only_request() {
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
    use rtdb_value::{cell::Cell as Coordinate, coord::{DatabaseId, LogId, SpeculativeGeneration}, error::{ConflictKind, Kind}};
    use rtdb_writer::{adapter_submit::SpeculativeSubmit, publication::PublicationAdmission};

    let cell = Cell::new();
    let log = Mem::new();
    let (mut woken, ..) = merged_back_woken(&cell, &log).await;
    assert!(woken.is_sharded(), "the fixture is a merged-back database running the shard runtime (see the wake test)");
    let epoch = woken.sharded().unwrap().home().home_epoch().0;
    let admission = PublicationAdmission { writer: woken.writes().adapter_writer().await.unwrap(), grant: None };
    let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: vec![4; 16] };
    // An empty submission: the basis is refused before the submission is read.
    let speculative = rtdb_typed::submit::Submit {
        database_id: LogId::of(DatabaseId(woken.database_id())).bytes(), retry_key: vec![9; 16], guards: vec![], ops: vec![],
        alternative: None, within: None,
    };
    let handle = WriterHandle::fixture(woken);

    // 1. A leased Stage is refused; the same part without a lease is staged.
    let part = || Part::new(Vec::new(), Vec::new(), None).unwrap();
    let key = |name: u8| PartKey { cell: PartCell::at(Coordinate::At(0x50 << 56)), name: vec![name] };
    let leased = part().with_stage_lease(Some(StageLease::Requested { until: rtdb_value::timestamp::Timestamp::MAX }));
    let refused = handle.stage_publication_part(admission, id.clone(), key(1), None, leased).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::SHARD_UNSUPPORTED, "a leased Stage needs lease admission at its append, which the shard path has not");
    handle.stage_publication_part(admission, id, key(2), None, part()).await.expect("an unleased Stage is staged at home");

    // 2. A submit on a speculative basis is answered `GenerationEnded`, whatever the generation.
    let basis = SpeculativeGeneration { incarnation: [7; 16], generation: 4 };
    let ended = handle.adapter_submit_ordered(
        epoch, [4; 32], speculative, rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted(),
        Default::default(), None, SpeculativeSubmit { span: false, basis_generation: Some(basis), decided: None },
    ).await.unwrap_err();
    assert_eq!(ended.code, Kind::Conflict(ConflictKind::GenerationEnded).code(), "a merged-back database publishes no speculative head");

    // 3. A validation-only request (no adapter submission, no effect in either branch) is refused by the shard writer.
    let validation = || GuardedWrite { then: Effects::default(), otherwise: Effects::default(), ..put(5, 5, "validated") };
    assert!(validation().validates_only());
    let refused = handle.transact(validation()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::SHARD_UNSUPPORTED, "ShardWriter::admit: a shard writer runs no validation");

    // The same request at a database never placed is answered: the refusal is the merged-back database's alone.
    let plain = Cell::new();
    plain.create(DATABASE).await;
    let never_placed = WriterHandle::fixture(plain.writer(DATABASE, 1).await);
    never_placed.transact(validation()).await.expect("a never-placed database answers a validation-only request");
}

/// SHARD-v1 stage 2 on Logkeeper (§8, §9, §4), at N = 2 and N = 4: a database of shards
/// splits each shard off home into its own Logkeeper database, a sibling of home's created born empty and seated by a
/// `Hot` seal; the receiver's copied `Adopted` and its writes land there, its root's `through` is a position of that
/// log and the root of roots lists it; a follower merges the streams across the logs; and a merge back disposes of the
/// database with a terminal end.
#[tokio::test]
async fn a_database_of_shards_writes_each_shard_to_its_own_logkeeper_database() {
    use crate::{HomeLog as _, ShardDatabases as _};
    use rtdb_format::log_record::shard::{AdoptedTail, PlaceRange, ShardId, ShardRecord};
    use rtdb_value::{id::Place, coord::Version};

    for shards in [2u32, 4] {
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let mut writer = wake(&cell, &handle, cold).await;
        ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(shards).unwrap()).await.unwrap();

        let mut moved = Vec::new();
        for shard in 1..shards {
            let first = 0x40 * u8::try_from(shard).unwrap();
            let places = vec![PlaceRange::Prefixes { start: [first, 0, 0, 0], end: first.checked_add(0x40).map(|end| [end, 0, 0, 0]) }];
            let handoff = writer.split_shard(ShardId::HOME, ShardId(shard), places, None).await.unwrap();
            let database = writer.sharded().unwrap().own_port(ShardId(shard)).expect("the receiver has a database of its own").database();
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
            assert!(matches!(databases.log_of(*database).await.unwrap().head().await.unwrap().value, Head::Hot { .. }),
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
        let mut follower = cell.storage.fixture_reader_at_head(handle.clone(), handle.head().await.unwrap(), cell.store.as_ref(), None).await.unwrap();
        let owner = Arc::new(());
        follower.assign_follower(&owner).await.unwrap();
        let merged = follower.follower_merge(&owner, Version(0)).await.unwrap();
        for (shard, version) in &written {
            assert_eq!(merged.frames.iter().any(|(at, frame)| at == shard && frame.version.0 == *version), *version <= merged.frontier.0,
                "shard {}'s write is merged once the frontier reaches it", shard.0);
        }

        // Merging a shard back copies its tail into home's log and retires its database, kept seatable until P2′ holds
        // (SHARD-v2 R60 P1 §4): the retired-database pass ends it then.
        let (shard, database, _) = moved[0];
        writer.merge_shard(shard).await.unwrap();
        assert!(!matches!(databases.log_of(database).await.unwrap().head().await.unwrap().value, Head::End { .. }),
            "the merged shard's database is retired, not ended, by the merge");
    }
}

/// SHARD-v2 §2: a shard on its own log, written past `U` at once. It flushes and roots in its own log once its own frames
/// exceed `U`; no write is refused for another shard's bytes, and a write the shard's own admission turns away is
/// retried after the flush round that its account asked.
#[tokio::test]
async fn a_shard_over_u_flushes_in_its_own_log_and_every_write_completes() {
    use crate::ShardDatabases as _;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{id::Place, coord::Version};

    const FLUSH_BUDGET: u64 = 2_000;
    let shard = ShardId(1);
    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    writer.fixture_options().limits = rtdb_fold_persisted::catalog::Limits { unpublished_bytes: FLUSH_BUDGET, ..writer.options().limits };
    writer.start_shards(&ShardPlane::default()).await.unwrap();
    writer.split_shard(ShardId::HOME, shard, shard_one_places(), None).await.unwrap();
    let database = writer.sharded().unwrap().own_port(shard).expect("the receiver has a database of its own").database();

    let (mut refused, mut asked) = (0u32, false);
    for key in 0..120u8 {
        let request = placed_put(key, i64::from(key), "written at once after the split", Place::At([0x50, 0, 0, 0]));
        let mut landed = false;
        for _ in 0..8 {
            match writer.shard_transact(&request).await {
                Ok(_) => {
                    landed = true;
                    break;
                }
                Err(error) => {
                    assert_eq!(error.overload(), Some(rtdb_value::error::Overload::UnpublishedBytes), "a write is refused only as Busy: {error:?}");
                    refused += 1;
                    writer.shard_enforce_flush().await.unwrap();
                }
            }
        }
        assert!(landed, "write {key} completes once the own flush landed");
        if writer.sharded().unwrap().flush_pending() {
            asked = true;
            assert!(writer.sharded().unwrap().must_flush().contains(&shard), "only the shard over `U` is asked to flush");
            writer.shard_enforce_flush().await.unwrap();
            assert!(!writer.sharded().unwrap().gate(shard).unwrap().must_flush(), "the own root covers the shard's own frames");
        }
    }
    assert!(asked || refused > 0, "past U the shard's own account asked a flush");

    let frames = writer.shard_databases().unwrap().reader(database).await.unwrap().stream_end(shard, Version(0)).await.unwrap();
    assert!(!frames.is_empty(), "the shard's frames live in its own log");
}

/// A node's capacity estimate covers the shards it seats (SHARD-v2 R16, adaptive depth): every shard's own-log seat feeds
/// the one estimator home's seat does, so the node publishes one capacity for the writers it hosts, not for home alone.
#[tokio::test]
async fn a_node_seating_two_shards_reports_a_capacity_that_includes_both() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_log::append_capacity::AppendCapacity;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let capacity = Arc::new(AppendCapacity::new(
        std::num::NonZeroUsize::new(4).unwrap(), Arc::new(rtdb_effects::system::SystemEffects::new()),
    ));
    let handle = handle.pool().with_append_capacity(Arc::clone(&capacity)).database(handle.database());
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(3).unwrap()).await.unwrap();

    let mut shards = Vec::new();
    for shard in 1..3u32 {
        let first = 0x40 * u8::try_from(shard).unwrap();
        let places = vec![PlaceRange::Prefixes { start: [first, 0, 0, 0], end: first.checked_add(0x40).map(|end| [end, 0, 0, 0]) }];
        writer.split_shard(ShardId::HOME, ShardId(shard), places, None).await.unwrap();
        let database = writer.sharded().unwrap().own_port(ShardId(shard)).expect("the receiver has a database of its own").database();
        shards.push((shard, database, first));
    }
    let databases = writer.shard_databases().unwrap();
    for (shard, database, first) in &shards {
        let key = u8::try_from(*shard).unwrap();
        writer.shard_transact(&placed_put(key, i64::from(*shard), "own", Place::At([first + 0x10, 0, 0, 0]))).await.unwrap();
        let seated = databases.append_capacity_of(*database).expect("a shard's seat feeds a capacity estimator");
        assert!(Arc::ptr_eq(&seated, &capacity), "shard {shard} feeds the node's estimator, the one home's seat feeds");
    }
    let home = writer.segment_log().seat().unwrap().writer.append_capacity().expect("home's seat feeds the estimator");
    assert!(Arc::ptr_eq(home, &capacity));
    assert!(capacity.estimate().is_some_and(|estimate| estimate.appends_per_second > 0),
        "the node's capacity estimate covers the acknowledged appends of the shards it seats");
}

/// SHARD-v2 §2, V10: a shard's log bytes are independent of other shards' traffic. The same writes to shard 1 leave its
/// own database with the same frames whether home writes heavily beside it or not, and home's log holds none of them.
#[tokio::test]
async fn a_shard_s_log_bytes_do_not_depend_on_other_shards_traffic() {
    use crate::ShardDatabases as _;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_history::frame_header::FrameStream;
    use rtdb_tx::log_entry::RecordLog as _;
    use rtdb_value::{id::Place, coord::Version};

    async fn run(home_writes: u8) -> (usize, usize) {
        use futures::StreamExt as _;
        let shard = ShardId(1);
        let cell = Cell::new();
        let log = Mem::new();
        let (handle, cold) = born(&cell, &log).await;
        let mut writer = wake(&cell, &handle, cold).await;
        ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        writer.split_shard(ShardId::HOME, shard, shard_one_places(), None).await.unwrap();
        let database = writer.sharded().unwrap().own_port(shard).expect("the receiver has a database of its own").database();
        for key in 0..8u8 {
            for other in 0..home_writes {
                writer.shard_transact(&placed_put(100 + other, i64::from(100 + other), "home's traffic", Place::Home)).await.unwrap();
            }
            writer.shard_transact(&placed_put(key, i64::from(key), "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap();
        }
        let frames = writer.shard_databases().unwrap().reader(database).await.unwrap().stream_end(shard, Version(0)).await.unwrap();
        let bytes = frames.iter()
            .map(|frame| rtdb_tx::log_entry::copied_frame(frame.version, &frame.record, &frame.sections).unwrap().len()).sum::<usize>();
        // Home's log holds no frame of shard 1's stream.
        let end = writer.segment_log().head().await.unwrap();
        let mut records = writer.segment_log().records(Lsn(1)..=end);
        while let Some(record) = records.next().await {
            let Ok((at, frame)) = record else { continue };
            assert_eq!(writer.segment_log().decode(at, &frame).unwrap().coordinates.stream, FrameStream::Home, "home's log holds home's stream alone");
        }
        (frames.len(), bytes)
    }

    let alone = run(0).await;
    let beside_heavy_traffic = run(6).await;
    assert_eq!(alone.0, beside_heavy_traffic.0, "shard 1's own database holds the same frames");
    assert_eq!(alone.1, beside_heavy_traffic.1, "and the same bytes of them");
    assert!(alone.0 >= 8, "its own writes are in it");
}

/// The flush a shard over `U` asks reads the lineage chain's ledgers only when one is asked: under `U` it reads and
/// appends nothing, and a later flush of every shard still publishes.
#[tokio::test]
async fn a_flush_under_u_reads_no_ledger_and_appends_nothing() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    writer.shard_transact(&placed_put(1, 1, "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    assert!(!writer.sharded().unwrap().flush_pending(), "one write is far under U");
    let before = writer.segment_log().head().await.unwrap();
    writer.shard_enforce_flush().await.unwrap();
    assert_eq!(writer.segment_log().head().await.unwrap(), before, "no flush was due, so no root was published");
    let published = writer.shard_flush().await.unwrap().unwrap();
    assert!(published > before);
}

#[tokio::test]
async fn today_s_writer_resumes_after_a_park_as_stream_zero_at_the_last_frame_s_offset() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_history::frame_header::FrameCoordinates;
    use rtdb_tx::replay::Committed;
    use rtdb_value::{id::Place, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    for key in 0..4 {
        writer.shard_transact(&placed_put(key, i64::from(key), "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap();
        writer.shard_transact(&placed_put(10 + key, i64::from(10 + key), "at home", Place::Home)).await.unwrap();
    }
    let retention = writer.options().adapter_receipt_retention;
    let Ok(sharded) = Committed::read_head(&writer.segment_log(), writer.catalogs(), retention, None).await else {
        panic!("home's log replays");
    };
    let top = sharded.home.last().unwrap().1;

    writer.flush_writer().park().await.unwrap();
    writer.set_shards(std::num::NonZeroU32::new(1).unwrap());
    let Ok(parked) = Committed::read_head(&writer.segment_log(), writer.catalogs(), retention, None).await else {
        panic!("the parked log replays");
    };
    let (lsn, version) = parked.home.last().unwrap();
    assert!(version > top, "the park's own frames hold versions above every stream's (V1)");
    assert_eq!(parked.stream, FrameCoordinates::aligned_at(lsn, version).unwrap(), "the hand-back map is the last frame's offset");

    let receipt = writer.apply_transaction(&put(30, 30, "after the park")).await.unwrap();
    assert_eq!(receipt.basis.position(), version.0 + 1, "today's writer takes the version after the last frame's");
    let Ok(after) = Committed::read_head(&writer.segment_log(), writer.catalogs(), retention, None).await else {
        panic!("the log replays after the hand-back");
    };
    let (next_lsn, next_version) = after.home.last().unwrap();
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
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let moved = Place::At([0x60, 0, 0, 0]);
    for key in 0..8 {
        writer.shard_transact(&placed_put(key, i64::from(key), "before the split", moved)).await.unwrap();
    }
    let before = writer.sharded().unwrap().writer(ShardId::HOME).unwrap().applied_through();
    let handoff = writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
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
    let again = writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    assert_eq!(again, handoff, "a split asked again after it ran answers its Place, which an act's retry needs");
    let other = vec![rtdb_format::log_record::shard::PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }];
    assert_eq!(writer.split_shard(ShardId::HOME, ShardId(1), other, None).await.err().map(|error| error.code.name),
        Some(crate::TOPOLOGY_INVALID), "a shard that runs a writer takes no different second split");
}

#[tokio::test]
async fn a_writer_opened_from_scratch_on_a_root_of_roots_runs_every_listed_shard_from_its_root() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut first, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    first.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let written = first.shard_transact(&placed_put(1, 1, "on shard 1", Place::At([0x50, 0, 0, 0]))).await.unwrap().basis.position();
    first.shard_flush().await.unwrap();
    let listed = first.sharded().unwrap().roots();

    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.set_shards(std::num::NonZeroU32::new(2).unwrap());
    second.seat_lifecycle().open_writer(won).await.unwrap();
    let sharded = second.sharded().expect("a wake at N = 2 runs the shard runtime");
    assert_eq!(sharded.roots(), listed, "the runtime opened from the root of roots home's root lists");
    let one = sharded.writer(ShardId(1)).expect("shard 1 opens from its listed root");
    assert_eq!(one.applied_through().0, written);
    assert_eq!(sharded.home().route(Place::At([0x50, 0, 0, 0])).shard, ShardId(1), "the placement map replays from home's stream");
    let next = second.shard_transact(&placed_put(2, 2, "after the wake", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    assert!(next.basis.position() > written, "shard 1 resumes above its stream's last version");
}

#[tokio::test]
async fn a_reopened_receiver_restores_clearance_before_replaying_its_tail() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_index::total::clearance::GroupSupport;
    use rtdb_typed::{
        index_projection::clearance_keys,
        model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, TableDef, TableName, TotalBound, Value},
        submit::{Evidence, Mutation, PutRow, Submit, Term},
    };
    use rtdb_value::{id::{Place, PlacementClass, KEY_PLACE_COLUMN}, labels::{DecisionVisibility, ReaderScopeToken}};

    let token = ReaderScopeToken([7; 32]);
    let other = ReaderScopeToken([8; 32]);
    let table = TableName::new("app", "charges").unwrap();
    let definition = TableDef {
        table: table.clone(),
        columns: vec![
            ColumnDef { name: "owner".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
            ColumnDef { name: "scopes".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
        ],
        indexes: vec![IndexDef {
            name: "rows".into(),
            kind: IndexKind::Total {
                group_by: vec!["owner".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(),
                bound: Some(TotalBound {
                    cleared_reader_scope_column: Some("scopes".into()),
                    ..TotalBound::new(String::new(), 8, vec!["owner".into()])
                }),
            },
        }],
        valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
    };

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let keys = writer.head().snapshot().lineage_keys().clone();
    let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.to_owned() };
    let place = (0u32..).map(|id| id.to_be_bytes().to_vec())
        .find(|name| matches!(rtdb_tx::typed::placer::place_in(&keys, &class, name), Place::At(prefix) if (0x40..0x80).contains(&prefix[0])))
        .unwrap();
    let request = |retry, op| Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*DATABASE.as_bytes())).bytes(),
        retry_key: vec![retry; 16], guards: Vec::new(), ops: vec![op], alternative: None, within: None,
    };
    let row = |id: &[u8], scope: ReaderScopeToken| Mutation::Put {
        table: table.clone(),
        row: PutRow {
            id: id.to_vec(), place: place.clone(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: [
                ("owner".into(), Term::Value(Value::Utf8("g".into()))),
                ("scopes".into(), Term::Value(Value::Binary(scope.0.to_vec()))),
            ].into(),
        },
    };
    for (retry, op) in [(1, Mutation::Define(definition.clone())), (2, row(b"stays", token)), (3, row(b"changes", token))] {
        let receipt = writer.writes().adapter_submit(epoch, [4; 32], request(retry, op), DecisionVisibility::unrestricted()).await.unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    }
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    writer.shard_flush().await.unwrap();

    let group = serde_json::to_vec(&[Value::Utf8("g".into())]).unwrap();
    let support = |head: &rtdb_fold_persisted::head::HeadState, token| {
        let generation = head.meta.table(&table.table_ref()).unwrap().generation;
        let key = clearance_keys(&definition, generation).next().unwrap();
        head.meta.total_clearance().section(&key).unwrap()
            .support(&group, token, head.cut().system_time)
    };
    let sharded = writer.sharded().unwrap();
    let root = sharded.roots().into_iter().find(|root| root.shard == ShardId(1)).unwrap();
    assert_eq!(support(sharded.writer(ShardId(1)).unwrap().head(), token), GroupSupport { presence: 2, support: 2 });

    let receipt = writer.writes().adapter_submit(epoch, [4; 32], request(4, row(b"changes", other)), DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    assert!(receipt.basis.position() > root.frontier.0);

    let databases = writer.shard_databases().unwrap();
    let database = writer.sharded().unwrap().placement().stream_of(ShardId(1)).unwrap().database();
    let participant_log = crate::ShardDatabases::reader(databases.as_ref(), database).await.unwrap();
    let home_log = writer.segment_log();
    let end = home_log.head().await.unwrap();
    let tail = crate::SegmentHomeLog::new(home_log.clone(), cell.units(), rtdb_value::coord::WriterEpoch(0), end).unwrap();
    let (followed, _, _) = crate::multi::remote::peers::fold_participant(
        &writer.head(), &tail, participant_log.as_ref(), ShardId(1), &root, rtdb_value::coord::Version(u64::MAX),
        &writer.options().memory, &writer.buffers(),
    ).await.unwrap();
    let expected = GroupSupport { presence: 2, support: 1 };
    assert_eq!(support(&followed, token), expected);
    assert_eq!(support(&followed, other), expected);

    let won = reseal(&cell, &mut writer).await;
    let mut reopened = writer_database(&cell).await;
    reopened.seat_lifecycle().open_writer(won).await.unwrap();
    let head = reopened.sharded().unwrap().writer(ShardId(1)).unwrap().head();
    assert_eq!(support(head, token), expected);
    assert_eq!(support(head, other), expected);
}

/// Written unrun (VERIFY-DEBT, SHARD-v1 stage 2c): a wake whose own-log shard has no listed root. Shard 1 wrote above its
/// `Stream` and no flush ever listed a root, so the wake opens it from an empty image and replays its whole own log.
/// GUESSED fixture: `two_shards_written` leaves shard 1 with one write and no root of roots entry.
#[tokio::test]
async fn a_wake_whose_own_log_shard_has_no_listed_root_replays_its_whole_own_log() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, mut first, placed, _homed, _handoff) = two_shards_written(&cell, &log).await;
    assert!(first.sharded().unwrap().roots().is_empty(), "no flush ran, so home lists no root for shard 1");

    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    let sharded = second.sharded().expect("the placement names shard 1, so the wake starts the runtime");
    let one = sharded.writer(ShardId(1)).expect("shard 1 opens with no listed root");
    assert_eq!(one.applied_through().0, placed, "its own log replays from the empty image through its last write");
    let next = second.shard_transact(&placed_put(3, 3, "after the wake", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    assert!(next.basis.position() > placed, "shard 1 resumes above its replayed log");
}

/// Written unrun (VERIFY-DEBT, SHARD-v1 stage 2c): a wake whose own-log shard's listed root lies above its `Stream` still
/// replays the frames after the root from the shard's own log, so a write made after the root survives the wake.
/// GUESSED fixture: a flush between two writes lists the root; the second write lies above it.
#[tokio::test]
async fn a_wake_replays_the_own_log_frames_above_the_listed_root() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, mut first, _placed, _homed, _handoff) = two_shards_written(&cell, &log).await;
    first.shard_flush().await.unwrap();
    let rooted = first.sharded().unwrap().roots();
    assert_eq!(rooted.iter().map(|root| root.shard).collect::<Vec<_>>(), vec![ShardId(1)]);
    let above = first.shard_transact(&placed_put(4, 4, "above the root", Place::At([0x50, 0, 0, 0]))).await.unwrap().basis.position();
    assert!(above > rooted[0].frontier.0);

    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    second.seat_lifecycle().open_writer(won).await.unwrap();
    let one = second.sharded().unwrap().writer(ShardId(1)).expect("shard 1 opens from its listed root");
    assert_eq!(one.applied_through().0, above, "the frame above the listed root replays from the shard's own log");
}

/// Written unrun (VERIFY-DEBT, SHARD-v1 §8 shard root): the masking and the sketch drop of
/// `a_shard_s_flush_masks_an_erased_row_out_of_its_file_and_its_root_drops_the_erased_table_s_sketches` on a non-home
/// shard's file. GUESSED fixture: shard 1 over its own database through `own_shard_port`, as
/// `a_shard_s_flush_refuses_to_publish_a_root_whose_image_is_incomplete` opens it; the erased table is `docs`, whose
/// rows the placement anchors by `Place::At`.
#[tokio::test]
async fn a_non_home_shard_s_flush_masks_an_erased_row_out_of_its_file_and_its_root_drops_the_erased_table_s_sketches() {
    use crate::{CatalogFlush, ShardWriter};
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_value::{coord::Version, id::{EntityId, Place, TableRef}, timestamp::Timestamp};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let databases: Arc<dyn crate::ShardDatabases> = writer.shard_databases().unwrap();
    let mut runtime = writer.shard_runtime().await.unwrap();
    runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(writer.options().database, writer.catalogs());
    let durable = rtdb_tx::transact::TransactState::new(empty, Arc::clone(&writer.options().memory));
    let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options().limits).unwrap();
    let port = own_shard_port(&runtime.home, databases, ShardId(1)).await;
    let parts = runtime.writer_parts(ShardId(1), 1, durable, unpublished, Version(0)).unwrap();
    let mut one = ShardWriter::open(crate::ShardWriterParts { port: port as Arc<dyn crate::ShardPort>, ..parts }).await.unwrap();
    let place = Place::At([0x50, 0, 0, 0]);
    let written = one.transact(&[shard_delete(b"erased", place)]).await.remove(0).unwrap().basis.position();
    one.transact(&[shard_delete(b"kept", place)]).await.remove(0).unwrap();

    let docs = TableRef::new("public", "docs");
    let (erased_id, kept_id) = (EntityId::Binary(b"erased".to_vec()), EntityId::Binary(b"kept".to_vec()));
    let head = one.head().clone();
    let rows = RowIids::new(head.snapshot().lineage_keys().table(&docs), head.snapshot().placement(&docs).clone());
    let iid = rows.of(&erased_id, None).unwrap();
    let mut inherited = LineageErasures::default();
    inherited.erase_through(&docs, iid, EraseMark { time: Timestamp::MAX, version: u64::MAX, ordinal: u64::MAX });
    let mut erased = LineageErasures::default();
    erased.extend_inherited(&inherited);

    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    flush.erasures(Arc::new(erased), None);
    let root = flush.flush(&mut one, Version(written)).await.unwrap();
    assert_eq!(root.shard, ShardId(1));
    assert!(one.head().live().last_writes().is_empty(), "the shard's rows are in its file");

    let memory = Arc::clone(&writer.options().memory);
    let masked = one.read_point(&docs, &erased_id, None, &memory).await.unwrap();
    assert!(!masked.is_empty() && masked.iter().all(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Erase)),
        "the erased row is masked out of the shard's file: {masked:?}");
    let kept = one.read_point(&docs, &kept_id, None, &memory).await.unwrap();
    assert!(matches!(kept.first().map(|event| &event.operation), Some(rtdb_format::event::StoredOperation::Delete)),
        "a row no erase names stays: {kept:?}");
    assert!(!flush.drops_sketches(one.head().catalog()), "the shard's root dropped the erased table's sketches");
}

#[tokio::test]
async fn a_wake_with_no_configured_shards_starts_exactly_what_home_s_placement_names_and_n_equals_one_starts_nothing() {
    use rtdb_format::log_record::shard::ShardId;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    assert!(first.placed_shards().is_none(), "N = 1: no placement, nothing to start");
    assert!(first.sharded().is_none());
    ShardPlane::default().start_fixture(&mut first, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    ShardPlane::default().start_fixture(&mut first, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    first.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    first.shard_flush().await.unwrap();

    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    assert_eq!(second.options().shards.get(), 1, "production configures no shard count");
    second.seat_lifecycle().open_writer(won).await.unwrap();
    let sharded = second.sharded().expect("the placement names shard 1, so the wake starts the runtime");
    assert_eq!(sharded.shards(), std::collections::BTreeSet::from([ShardId::HOME, ShardId(1)]), "exactly the shards placement names run");
}

#[tokio::test]
async fn a_reopened_prepare_bounds_the_retried_split() {
    use rtdb_format::log_record::shard::ShardId;
    use std::num::NonZeroU32;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let width = NonZeroU32::new(8).unwrap();
    let plane = ShardPlane::default();
    plane.start_fixture(&mut first, width).await.unwrap();
    first.shard_flush().await.unwrap();
    let home = first.sharded().unwrap().home();
    home.admit_shard_schemas().await.unwrap();
    home.begin_prepare(ShardId(1), DATABASE, width.get()).unwrap().0.commit().await.unwrap();
    assert!(home.placement().stream_of(ShardId(1)).is_none());

    let won = reseal(&cell, &mut first).await;
    let mut reopened = writer_database(&cell).await;
    reopened.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(plane.start(&mut reopened, NonZeroU32::new(9).unwrap()).await.unwrap_err().code,
        crate::errors::RUNTIME_RUNNING);
    plane.start(&mut reopened, NonZeroU32::new(2).unwrap()).await.unwrap();
    assert_eq!(reopened.sharded().unwrap().shard_count(), width);
    reopened.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    assert_eq!(plane.start(&mut reopened, NonZeroU32::new(9).unwrap()).await.unwrap_err().code,
        crate::errors::RUNTIME_RUNNING);
}

/// A database of two shards, shard 1 split off home, holding one write on shard 1 and a later one at home: the two
/// versions and the split's handoff, with the log handle the writer was woken from.
async fn two_shards_written(cell: &Cell, log: &Mem) -> (DatabaseLog, WriterCore, u64, u64, crate::Handoff) {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let (handle, cold) = born(cell, log).await;
    let mut writer = wake(cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let handoff = writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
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
    let reads = writer.sharded().map(Sharded::reads).expect("a database of two shards serves its shard heads");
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
    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, writer, _, _, _) = two_shards_written(&cell, &log).await;
    let mut stopped = writer.sharded().map(Sharded::reads).unwrap();
    let running = stopped.every_shard();
    stopped.readers.remove(&rtdb_format::log_record::shard::ShardId(1));
    assert_eq!(stopped.every_shard(), running, "the feed's shard set is placement's, not the running writers'");
    assert_eq!(stopped.fresh(&stopped.every_shard(), None).await.unwrap_err().code.name, crate::SHARD_INCOMPLETE,
        "no feed progress, hence no page, past a stopped owner");
}

/// SHARD-v2 R58: a feed over places on one shard is bounded by that owner's complete-through alone, so a stalled shard that
/// owns none of the places holds it back no more than it holds back a read of those places; the unselected feed still waits.
/// The fixtures are the two-shard ones above (unrun): shard 1 owns the place, home is the stalled other shard.
#[tokio::test]
async fn a_feed_over_places_on_one_shard_ignores_a_stalled_other_shard() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{coord::Version, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, writer, placed, homed, _) = two_shards_written(&cell, &log).await;
    let mut reads = writer.sharded().map(Sharded::reads).unwrap();
    let selected = std::collections::BTreeSet::from([Place::At([0x50, 0, 0, 0])]);
    let owners = reads.owners_of_places(Some(&selected), Version(0), Version(homed)).unwrap();
    assert_eq!(owners, std::collections::BTreeSet::from([ShardId(1)]), "the place's owner is shard 1, whatever home wrote later");
    assert_eq!(reads.owners_of_places(None, Version(0), Version(homed)).unwrap(), reads.every_shard(), "no selection follows every shard");
    reads.readers.remove(&ShardId::HOME);
    let read = reads.fresh(&owners, None).await.unwrap();
    assert_eq!(read.version, Version(placed), "the feed's progress is shard 1's, with home stalled");
    assert_eq!(reads.fresh(&reads.every_shard(), None).await.unwrap_err().code.name, crate::SHARD_INCOMPLETE,
        "a feed that selects no place still waits for the stalled shard");
    let at_home = std::collections::BTreeSet::from([Place::Home]);
    assert_eq!(reads.owners_of_places(Some(&at_home), Version(0), Version(homed)).unwrap(), std::collections::BTreeSet::from([ShardId::HOME]));
}

#[tokio::test]
async fn an_unbounded_read_at_two_shards_reads_every_shard_at_one_version() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, writer, placed, homed, _) = two_shards_written(&cell, &log).await;
    let reads = writer.sharded().map(Sharded::reads).unwrap();
    let read = reads.fresh(&reads.every_shard(), None).await.unwrap();
    assert_eq!(read.version, Version(homed), "v_r is the highest head of the shards read");
    let cuts: Vec<(ShardId, u64)> = read.heads.iter().map(|part| (part.shard, part.head.cut().basis.position())).collect();
    assert_eq!(cuts, vec![(ShardId::HOME, homed), (ShardId(1), placed)],
        "each shard's head holds every frame of its stream at or below v_r, and shard 1 has none above its own write");

    let mut one = writer.sharded().map(Sharded::reads).unwrap();
    one.readers.remove(&ShardId(1));
    assert_eq!(one.fresh(&reads.every_shard(), None).await.unwrap_err().code.name, crate::SHARD_INCOMPLETE,
        "a shard no writer serves here is refused, never skipped");
    assert_eq!(one.every_shard(), reads.every_shard(), "a placed shard no writer runs for still counts: the set comes from placement");
    assert_eq!(one.fresh(&one.every_shard(), None).await.unwrap_err().code.name, crate::SHARD_INCOMPLETE,
        "an unbounded read or the merged feed over a stopped placed shard is refused Busy, never answered short");
}

/// A woken writer whose log appends fail on demand.
async fn faulted(cell: &Cell) -> (Arc<FaultLog<MemoryLog>>, WriterCore) {
    let log = Mem::new();
    let (_, cold) = born(cell, &log).await;
    let faults = Arc::new(FaultLog::new(log.handle(cell, KEY)));
    let (keys, verifier) = log.roles();
    let faulty = DatabaseLog::over(Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE);
    let writer = wake(cell, &faulty, cold).await;
    (faults, writer)
}

#[tokio::test]
async fn prepare_waits_for_the_durable_placed_ever_flag() {
    use crate::{HomeLog, LoggedFrame, SegmentHomeLog};
    use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
    use rtdb_history::frame_header::FrameCoordinates;
    use rtdb_unit_store::{crypt::lineage, errors::LINEAGE_UNRESOLVED};

    let cell = Cell::new();
    let (_, mut writer) = faulted(&cell).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let home = writer.shard_runtime().await.unwrap().home;
    let end = writer.segment_log().head().await.unwrap();
    let empty_units = Arc::new(rtdb_unit_store::memory::units());
    let unavailable = SegmentHomeLog::new(writer.segment_log().clone(), empty_units, home.home_epoch(), end).unwrap();
    let frame = LoggedFrame::record(FrameCoordinates::default(), Record::Shard(ShardRecord::Prepare {
        shard: ShardId(1), database: Uuid::from_u128(42), capacity: 2,
    }));
    assert_eq!(unavailable.append(vec![frame]).await.unwrap_err().code, LINEAGE_UNRESOLVED);
    assert_eq!(writer.segment_log().head().await.unwrap(), end);
    assert!(!lineage::lineage(cell.store.as_ref(), DATABASE).await.unwrap().placed_ever());

    let (prepare, _) = home.begin_prepare(ShardId(1), DATABASE, 2).unwrap();
    let prepare = prepare.commit().await.unwrap();
    assert!(writer.segment_log().head().await.unwrap() >= prepare.lsn);
    assert!(lineage::lineage(cell.store.as_ref(), DATABASE).await.unwrap().placed_ever());
}

#[tokio::test]
async fn lost_append_reseals_in_place_with_the_logkeeper_contract_writer() {
    use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
    use rtdb_history::frame_header::FrameStream;
    use rtdb_tx::log_entry::RecordLog;
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    let (faults, mut writer) = faulted(&cell).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let home = writer.shard_runtime().await.unwrap().home;
    let log = writer.segment_log();
    let old = log.seat().unwrap().segment();
    let epoch = home.home_epoch();
    let initial_end = log.head().await.unwrap();
    let (prepare, _) = home.begin_prepare(ShardId(1), DATABASE, 2).unwrap();
    let prepare = prepare.commit().await.unwrap();

    faults.inject(LogCall::Append, WriteError::unknown(UnknownCause::Append));
    home.mark_through(prepare.through).await.unwrap();

    let seat = log.seat().unwrap();
    assert_eq!(home.home_epoch(), epoch);
    assert_eq!(seat.epoch, epoch);
    assert_ne!(seat.segment().id, old.id);
    assert_eq!(seat.segment().genesis.base, Lsn(prepare.lsn.0 + 1));
    assert_eq!(home.stream_head(ShardId::HOME), Some(prepare.through));
    let end = log.head().await.unwrap();
    let (_, retained) = log.read_retained(end, |at, bytes| log.decode(at, bytes)).await.unwrap();
    let suffix: Vec<_> = retained.iter().filter(|frame| frame.at > initial_end).collect();
    assert_eq!(suffix.len(), 2);
    assert!(matches!(suffix[0].entry.record, Record::Shard(ShardRecord::Prepare { .. })));
    assert!(matches!(suffix[1].entry.record, Record::Shard(ShardRecord::Mark { w, .. }) if Version(w) == prepare.through));
    assert_eq!(suffix[1].entry.coordinates.stream, FrameStream::Control);
    assert_eq!(suffix[1].at, seat.segment().genesis.base);
}

#[tokio::test]
async fn an_unlanded_lease_renews_again_on_the_resealed_home() {
    use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
    use rtdb_history::frame_header::FrameStream;
    use rtdb_tx::log_entry::RecordLog;

    let cell = Cell::new();
    let (faults, mut writer) = faulted(&cell).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let home = writer.shard_runtime().await.unwrap().home;
    let log = writer.segment_log();
    let old = log.seat().unwrap().segment();
    let (prepare, _) = home.begin_prepare(ShardId(1), DATABASE, 2).unwrap();
    let prepare = prepare.commit().await.unwrap();

    faults.inject(LogCall::Append, WriteError::unknown(UnknownCause::Append));
    let lease = home.ensure_lease().await.unwrap();

    let seat = log.seat().unwrap();
    assert_eq!(seat.epoch, home.home_epoch());
    assert_ne!(seat.segment().id, old.id);
    let at = Lsn(prepare.lsn.0 + 1);
    assert_eq!(seat.segment().genesis.base, at);
    assert_eq!(log.head().await.unwrap(), at);
    let (_, entries) = log.read_retained(at, |lsn, bytes| log.decode(lsn, bytes)).await.unwrap();
    let entry = &entries.last().unwrap().entry;
    assert_eq!(entry.coordinates.stream, FrameStream::Control);
    assert!(matches!(entry.record, Record::Shard(ShardRecord::Lease { lease_v, lease_t, .. })
        if lease_v == lease.0.0 && lease_t == lease.1.0));
}

/// A participant on another machine is read through its own database over a root the shard really flushed (SHARD-v2 §4 X2,
/// R4): [`DatabaseHeads`] takes the root home's root of roots lists for it, folds its stream above that root, and
/// [`RemotePeers`] publishes the head as the participant's read side; a write after the flush moves the head on, and home
/// answers the prefix complete.
#[tokio::test]
async fn a_participant_on_another_machine_is_read_over_a_flushed_root_and_the_frames_above_it() {
    use crate::{
        CatalogFlush, DatabaseHeads, HomeView, ParticipantHeads, PeerReads, RemotePeers, SegmentHomeLog, ShardFlush, ShardPort,
        ShardWriter, StreamTail,
    };
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_tx::replay::Committed;
    use rtdb_value::{id::Place, coord::Version};

    struct ViewOfHome {
        head: rtdb_fold_persisted::head::HeadState,
        tail: Arc<dyn StreamTail>,
    }

    #[async_trait::async_trait]
    impl HomeView for ViewOfHome {
        async fn view(&self) -> rtdb_value::error::Result<(rtdb_fold_persisted::head::HeadState, Arc<dyn StreamTail>)> {
            Ok((self.head.clone(), Arc::clone(&self.tail)))
        }
    }

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let databases: Arc<dyn crate::ShardDatabases> = writer.shard_databases().unwrap();
    let mut runtime = writer.shard_runtime().await.unwrap();
    runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(writer.options().database, writer.catalogs());
    let durable = rtdb_tx::transact::TransactState::new(empty, Arc::clone(&writer.options().memory));
    let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options().limits).unwrap();
    let port = own_shard_port(&runtime.home, Arc::clone(&databases), ShardId(1)).await;
    let parts = runtime.writer_parts(ShardId(1), 1, durable, unpublished, Version(0)).unwrap();
    let mut one = ShardWriter::open(crate::ShardWriterParts { port: port as Arc<dyn crate::ShardPort>, ..parts }).await.unwrap();
    let flushed = one.transact(&[shard_delete(b"a", Place::At([0x50, 0, 0, 0]))]).await.remove(0).unwrap().basis.position();

    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    let root = flush.flush(&mut one, Version(flushed)).await.unwrap();
    flush.publish_roots(&mut runtime.home_writer, vec![root.clone()]).await.unwrap();
    // A write after the flush lies above the root, in the shard's own database only.
    let above = one.transact(&[shard_delete(b"b", Place::At([0x51, 0, 0, 0]))]).await.remove(0).unwrap().basis.position();
    assert!(above > flushed);

    let end = writer.segment_log().head().await.unwrap();
    let retention = writer.options().adapter_receipt_retention;
    let Ok(reopened) = Committed::read_head(&writer.segment_log(), writer.catalogs(), retention, None).await else {
        panic!("home's log replays from scratch");
    };
    let tail = Arc::new(SegmentHomeLog::new(writer.segment_log().clone(), cell.units(), rtdb_value::coord::WriterEpoch(0), end).unwrap()) as Arc<dyn StreamTail>;
    let view = Arc::new(ViewOfHome { head: reopened.transactions.head().clone(), tail });
    let heads = Arc::new(DatabaseHeads::new(Arc::clone(&databases), view, Arc::clone(&writer.options().memory), writer.buffers()));

    let read = heads.durable_head(ShardId(1)).await.unwrap();
    assert_eq!(read.epoch, 1);
    assert_eq!(read.applied, Version(above), "the head holds the root and the frame above it");
    assert_eq!(read.head.cut().basis.position(), above);
    assert_eq!(read.head.catalog().database_id(), rtdb_value::coord::SpaceId(root.root.name.space.bytes()), "its files are the shard's own root's");
    assert!(heads.durable_head(ShardId(2)).await.is_err(), "a shard home lists no root or stream for is refused");

    let home_port = Arc::clone(&runtime.home) as Arc<dyn ShardPort>;
    let peers = RemotePeers::new(runtime.home.home_epoch(), home_port, heads);
    assert!(peers.peer(ShardId(1)).is_none());
    peers.refresh(ShardId(1)).await.unwrap();
    let reader = peers.peer(ShardId(1)).expect("an opened participant has its read side");
    assert_eq!((reader.applied(), reader.epoch()), (Version(above), 1));
    assert!(peers.answers(ShardId(1), Version(above)).await.unwrap(), "home answers the durable prefix complete");
}

/// SHARD-v2 A13, A21, R1 at N = 2: a raise is a gating global every shard folds, answered only after the idle shard 1
/// acknowledged it, so a pinned cut below the floor is refused CutRetired on the shard that never wrote after it, and
/// the raise published each shard's root.
#[tokio::test]
async fn a_raise_at_two_shards_is_folded_on_both_and_refuses_reads_below_it_on_the_idle_shard() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let low = writer.shard_transact(&placed_put(1, 1, "low", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    writer.shard_transact(&placed_put(2, 2, "mid", Place::Home)).await.unwrap();
    let high = writer.shard_transact(&placed_put(3, 3, "high", Place::Home)).await.unwrap();
    writer.shard_flush().await.unwrap();

    let raised = writer.raise_floor(high.basis.position()).await.unwrap();
    assert_eq!((raised.raised_to, raised.clamp), (high.basis.position(), None));
    let sharded = writer.sharded().unwrap();
    assert!(sharded.home().unacknowledged(sharded.home().last_global()).is_empty(), "every shard acknowledged before the answer");
    let reads = sharded.reads();
    let one = reads.readers.get(&ShardId(1)).unwrap();
    assert_eq!(one.raised_floor().map(|floor| floor.position), Some(high.basis.position()), "the idle shard folded the raise");
    let refused = reads.pin_cut(&std::collections::BTreeSet::from([ShardId(1)]), rtdb_value::coord::Version(low.basis.position()))
        .await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_writer::errors::CUT_RETIRED.name, "a read below the floor on the idle shard is refused CutRetired");
    assert!(raised.floor.position > 0, "home's restorable floor rose");
    assert!(!sharded.roots().is_empty(), "the raise published each shard's root");
}

/// SHARD-v2 R1 at N > 1: once a raise is in force, each shard of the placement reports what it has collected on home's line
/// at its placement epoch, below the raise while its own database has certified nothing; before any raise it reports none.
#[tokio::test]
async fn each_shard_reports_its_collected_prefix_at_its_placement_epoch_once_a_floor_is_raised() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    writer.shard_transact(&placed_put(1, 1, "low", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    let high = writer.shard_transact(&placed_put(2, 2, "high", Place::Home)).await.unwrap();
    writer.shard_flush().await.unwrap();
    assert!(writer.sharded().unwrap().collection_evidence().await.is_empty(), "no raise, no evidence");

    let raised = writer.raise_floor(high.basis.position()).await.unwrap();
    let sharded = writer.sharded().unwrap();
    let evidence = sharded.collection_evidence().await;
    let epoch = sharded.home().placement().epoch(ShardId(1)).unwrap();
    assert_eq!(evidence.iter().map(|proof| (proof.shard, proof.placement_epoch)).collect::<Vec<_>>(), vec![(ShardId(1), epoch)]);
    assert!(evidence[0].collected_before.0 < raised.raised_to, "its own database certified nothing yet: the receipt stays pending");
}

/// SHARD-v2 A21: a pin on shard 1 clamps the raise and the reply names shard 1.
#[tokio::test]
async fn a_pin_on_shard_two_clamps_a_raise_and_the_reply_names_the_shard() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let low = writer.shard_transact(&placed_put(1, 1, "low", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    let high = writer.shard_transact(&placed_put(2, 2, "high", Place::Home)).await.unwrap();
    let at = rtdb_value::coord::Version(low.basis.position());
    let pin = writer.sharded().unwrap().reads().pin_cut(&std::collections::BTreeSet::from([ShardId(1)]), at).await.unwrap();

    let raised = writer.raise_floor(high.basis.position()).await.unwrap();
    let clamp = raised.clamp.expect("the pin clamped the raise");
    assert_eq!((clamp.shard, clamp.at, raised.raised_to), (Some(1), at.0, at.0));
    drop(pin);
}

/// `placed_put(key, id, text, anchor)` whose row's `_units` cell carries `units`, so its file's unit set holds them.
fn placed_put_carrying(key: u8, id: i64, anchor: rtdb_value::id::Place, units: &[&[u8]]) -> rtdb_tx::transact::GuardedWrite {
    let mut transact = placed_put(key, id, "carried", anchor);
    let RowEffect::Put { rows, .. } = &mut transact.then.rows[0] else { unreachable!() };
    let units = rtdb_value::list_value::ListValue::try_from_cells(units.iter().map(|unit| Ok(Value::Binary(unit.to_vec())))).unwrap();
    rows[0].cells.insert(rtdb_typed::model::UNITS.into(), TxCell::Value(Value::List(units)));
    transact
}

/// The descriptors of every live file of `head`'s catalog.
async fn live_files(head: &rtdb_fold_persisted::head::HeadState) -> Vec<std::sync::Arc<rtdb_fold_persisted::catalog::proto::publication::File>> {
    let catalog = head.catalog();
    let mut files = Vec::new();
    for table in catalog.tables() {
        files.extend(catalog.tries(table).await.unwrap().files().iter().map(|file| Arc::clone(&file.descriptor)));
    }
    files
}

/// SHARD-v2 §2, §5.1 K11 (R56; unrun, the fixtures are guesses: the compaction policy is taken to offer a merge of shard 1's four
/// level-0 files, and the `_units` cell of a plain placed put to be read as its units): a shard other than home writes the unit
/// set of every file it flushes, as home does; the job loop plans a compaction at the shard's own root, under its catalog id, and
/// the shard's writer publishes the output into the shard's own catalog and roots it, the output carrying the set of the rows it
/// kept; and the removal pass reads that set on a Bloom hit and skips the file when it holds no due unit.
#[tokio::test]
async fn a_shard_s_files_carry_unit_sets_and_its_compaction_is_published_into_its_own_catalog() {
    use rtdb_fold_persisted::catalog::{CatalogTrie, Decision, PublicationRequest, SegmentUnits, catalog_id};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_maintenance::jobs::JobBuilder;
    use rtdb_value::{id::Place, unit_digest::UnitDigest};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let units: [&[u8]; 4] = [b"unit/one", b"unit/two", b"unit/three", b"unit/four"];
    for (key, unit) in (1u8..).zip(units) {
        writer.shard_transact(&placed_put_carrying(key, i64::from(key), Place::At([0x50, 0, 0, 0]), &[unit])).await.unwrap();
        writer.shard_flush().await.unwrap();
    }
    let flushed = live_files(&writer.sharded().unwrap().owner_head(ShardId(1)).unwrap()).await;
    assert!(!flushed.is_empty());
    for file in &flushed {
        assert!(CatalogTrie::published(file).unwrap().unit_set_object().is_some(), "a shard's flushed file carries its unit set: {file:?}");
    }

    let root = writer.flush_read().owner_job_roots().into_iter().find(|root| root.owner == Some(1))
        .expect("the job loop plans at shard 1's own root");
    let listed = writer.sharded().unwrap().roots().into_iter().find(|listed| listed.shard == ShardId(1)).unwrap();
    assert_eq!(root.top_page(writer.options().database), listed.root.name);
    assert_eq!(rtdb_value::coord::SpaceId(listed.root.name.space.bytes()), catalog_id(writer.options().database, ShardId(1)));
    assert!(writer.flush_read().job_root().is_some_and(|home| home.owner.is_none()), "home's root names no owner");

    let cancellation = tokio_util::sync::CancellationToken::new();
    let requests = cell.jobs.compaction_requests(writer.options().database, root).await.unwrap();
    assert!(!requests.is_empty(), "shard 1's level-0 files are offered a merge at its own root");
    let mut applied = 0;
    for request in requests {
        assert_eq!(request.root.owner, Some(1));
        if let Some(built) = cell.jobs.build(&request, &cancellation).await.unwrap() {
            let decision = writer.flush_writer()
                .publish_owner_job(ShardId(1), PublicationRequest::new(built, request.ledger.clone())).await.unwrap();
            applied += usize::from(decision == Decision::Applied);
        }
    }
    assert!(applied > 0, "the shard's writer applies the compaction into its own catalog");
    let after = writer.sharded().unwrap().roots().into_iter().find(|listed| listed.shard == ShardId(1)).unwrap();
    assert_ne!(after.root, listed.root, "the shard roots the publication at once, and home's root of roots lists the new root");
    assert!(writer.flush_read().owner_job_roots().iter().any(|root| root.digest == after.root.digest));

    let compacted = live_files(&writer.sharded().unwrap().owner_head(ShardId(1)).unwrap()).await;
    assert!(compacted.len() < flushed.len(), "the merge replaced the level-0 files it took");
    let memory = std::sync::Arc::clone(&writer.options().memory);
    let store = cell.units();
    let absent = UnitDigest::of(b"unit/absent");
    for file in &compacted {
        assert!(CatalogTrie::published(file).unwrap().unit_set_object().is_some(), "a compacted shard file carries its unit set");
        // A Bloom filter that hits `absent` while the exact set holds only the units the rows carry: the pass reads the set and
        // skips the file, which with no set would be a fail-safe candidate.
        let mut colliding = (**file).clone();
        let mut bloom = SegmentUnits::default();
        for unit in units.iter().map(|unit| UnitDigest::of(unit)).chain([absent]) {
            bloom.observe_unit(unit, &memory).unwrap();
        }
        colliding.unit_filter = Some(bloom.finish().unwrap().filter);
        assert!(!rtdb_maintenance::unit_purge::may_hold_units(&colliding, &[absent.0], &store, &memory).await.unwrap(),
            "K11 skips a shard file whose exact set misses every due unit");
        colliding.artefacts.retain(|artefact| !artefact.is_unit_set());
        assert!(rtdb_maintenance::unit_purge::may_hold_units(&colliding, &[absent.0], &store, &memory).await.unwrap(),
            "the same file with no set is a fail-safe candidate");
    }
}

/// SHARD-v2 §2, §5.1 K11 (R56; unrun, the fixtures are guesses: the `_units` cell of a plain placed put is read as its units, and
/// the unit digest of a unit is that of its bytes): the flush of a shard other than home writes the `unit.set` sidecar of the
/// file it flushes, a readable exact set that holds the fingerprint of the unit its row carries.
#[tokio::test]
async fn a_non_home_shard_s_flush_writes_the_unit_set_sidecar_its_rows_name() {
    use rtdb_fold_persisted::catalog::{CatalogTrie, read_unit_set, unit_fingerprint};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{id::Place, unit_digest::UnitDigest};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    writer.shard_transact(&placed_put_carrying(1, 1, Place::At([0x50, 0, 0, 0]), &[b"unit/sidecar"])).await.unwrap();
    writer.shard_flush().await.unwrap();

    let files = live_files(&writer.sharded().unwrap().owner_head(ShardId(1)).unwrap()).await;
    assert!(!files.is_empty(), "shard 1 flushed a file");
    let (store, memory) = (cell.units(), std::sync::Arc::clone(&writer.options().memory));
    for file in &files {
        assert!(file.artefacts.iter().any(|artefact| artefact.is_unit_set()), "the descriptor names the sidecar: {file:?}");
        let object = CatalogTrie::published(file).unwrap().unit_set_object().cloned().expect("a unit set object");
        let set = read_unit_set(&store, &object, &memory).await.unwrap().expect("the sidecar reads back as an exact set");
        assert!(set.contains(unit_fingerprint(&UnitDigest::of(b"unit/sidecar").0)), "the set holds the unit the row carries");
    }
}

/// SHARD-v2 §2, §5.1 K11 (R56; unrun, guessed fixtures as above): a shard root listed by home's root of roots has the same
/// `Retirement` record a database of one shard has for its root. When home's next root lists the shard's next root, the record
/// retires the superseded shard top page and names the new one as added, under the database whose collection reaches the shard
/// root through home's root of roots, so a compacted shard file's inputs and the superseded pages are collected.
#[tokio::test]
async fn a_shard_root_home_stops_listing_is_retired_by_the_root_of_roots_that_lists_its_successor() {
    use rtdb_fold_persisted::catalog::root_key;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_unit_store::reclaim_ledger::CollectionRecords;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    writer.shard_transact(&placed_put(1, 1, "one", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    writer.shard_flush().await.unwrap();
    let first = writer.sharded().unwrap().roots().into_iter().find(|listed| listed.shard == ShardId(1)).unwrap();
    writer.shard_transact(&placed_put(2, 2, "two", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    writer.shard_flush().await.unwrap();
    let second = writer.sharded().unwrap().roots().into_iter().find(|listed| listed.shard == ShardId(1)).unwrap();
    assert_ne!(first.root, second.root, "the second flush wrote a new shard root");

    let names = writer.sharded().unwrap().owner_head(ShardId(1)).unwrap().catalog().names().clone();
    let store = cell.units();
    let records = CollectionRecords::new(&store).retirements(writer.options().database).await.unwrap();
    let retired = records.iter().any(|(_, record)| record.retired_keys().contains(&root_key(&first.root, &names).unwrap()));
    let added = records.iter().any(|(_, record)| record.added_keys().contains(&root_key(&second.root, &names).unwrap()));
    assert!(retired, "the root of roots that lists the successor retires the superseded shard top page");
    assert!(added, "and records the new shard top page as added");
}

/// SHARD-v2 §5.1 K3, X12 (R56; unrun, guessed fixtures as above): the first split's scan covers history within retention, not
/// only the rows the head's newest version holds. A unit named by a row that a later write overwrote lies in the history the
/// head's files still hold (a compaction rewrites every version within retention into its output), so the scan registers it
/// at its anchor with home's marker, though no current row carries it.
#[tokio::test]
async fn the_first_split_registers_a_unit_only_an_overwritten_version_within_retention_carries() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{cell::Cell as RowCell, id::Place, unit_digest::UnitAnchorKey};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let overwritten = b"Enter-r97/overwritten";
    let current = b"Enter-r97/current";
    writer.shard_transact(&placed_put_carrying(1, 1, Place::Home, &[overwritten])).await.unwrap();
    writer.shard_flush().await.unwrap();
    writer.shard_transact(&placed_put_carrying(2, 1, Place::Home, &[current])).await.unwrap();
    writer.shard_flush().await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();

    let placement = writer.sharded().unwrap().placement();
    assert!(placement.first_split_unscanned(&shard_one_places()).unwrap().is_empty());
    assert!(!placement.first_split_unscanned(&[rtdb_format::log_record::shard::PlaceRange::Home]).unwrap().is_empty());
    writer.shard_enforce_flush().await.unwrap();
    writer.sharded().unwrap().scan_wait().unwrap().finished().await.unwrap();
    writer.shard_flush().await.unwrap();

    let home = writer.sharded().unwrap().owner_head(ShardId::HOME).unwrap();
    assert!(!home.meta.shard_placement().first_split_incomplete());
    let receiver = writer.sharded().unwrap().owner_head(ShardId(1)).unwrap();
    let placement = receiver.meta.shard_placement();
    for unit in [overwritten.as_slice(), current.as_slice()] {
        let key = UnitAnchorKey::of(unit).unwrap();
        assert_eq!(key.cell(), RowCell::At(0x456e_7465_722d_7239));
        assert_eq!(placement.owner(key.cell()).shard, ShardId(1));
        assert!(placement.unit_scopes().anchor(&key).is_some_and(|anchor| anchor.places.contains(&Place::Home)));
    }
}

/// SHARD-v2 ix-cut: one retained cut across places on two shards holds every owning shard's retention and published head
/// through a flush (which compacts to its horizon) and a raise attempt, and releases it when the cut drops.
#[tokio::test]
async fn a_retained_cut_across_places_on_two_shards_holds_through_a_flush_and_a_compaction() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let low = writer.shard_transact(&placed_put(1, 1, "low", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    let mid = writer.shard_transact(&placed_put(2, 2, "mid", Place::Home)).await.unwrap();
    let at = rtdb_value::coord::Version(mid.basis.position());
    let places = std::collections::BTreeSet::from([Place::At([0x50, 0, 0, 0]), Place::Home]);
    let cut = writer.sharded().unwrap().reads().pin_cut_for(&places, at).await.unwrap();
    assert_eq!(cut.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1)], "the cut pins every owning shard");
    let heads: Vec<_> = cut.parts().map(|part| (part.shard(), part.head().cut().basis.position())).collect();

    let high = writer.shard_transact(&placed_put(3, 3, "high", Place::Home)).await.unwrap();
    writer.shard_flush().await.unwrap();
    let raised = writer.raise_floor(high.basis.position()).await.unwrap();
    assert!(raised.raised_to <= at.0, "the raise stops at the lowest pinned version: {raised:?}");
    writer.shard_flush().await.unwrap();

    let held: Vec<_> = cut.parts().map(|part| (part.shard(), part.head().cut().basis.position())).collect();
    assert_eq!(held, heads, "each shard's published head is kept as it was across the flush");
    let reads = writer.sharded().unwrap().reads();
    assert!(reads.readers.get(&ShardId(1)).unwrap().pinned(), "retention is held through the history floor while the cut lives");
    assert!(low.basis.position() <= at.0);
    drop(cut);
    assert!(!reads.readers.get(&ShardId(1)).unwrap().pinned(), "the pins release when the cut drops");
}

/// SHARD-v2 R62 (unrun; the fixtures are guesses): a cursor pin enrolled at a version only shard 1 holds is validated by the runtime across
/// every owner, which holds the cut until home holds the ordered pin; the cover leaves nothing pinned once the hold stands.
#[tokio::test]
async fn a_cursor_pin_at_a_version_only_a_remote_owner_holds_is_covered_on_every_owner_and_released_once_held() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_history::history_pin::CursorPinCommand::Enroll;
    use rtdb_value::{coord::Version, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let low = writer.shard_transact(&placed_put(1, 1, "low", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    writer.shard_transact(&placed_put(2, 2, "mid", Place::Home)).await.unwrap();
    writer.shard_flush().await.unwrap();
    let remote_only = Version(low.basis.position());

    let grant = writer.forks().update_cursor_pin("feed".into(), Enroll { after: remote_only }).await
        .expect("the runtime vouches for a version only shard 1's stream holds");
    let sharded = writer.sharded().unwrap();
    assert_eq!(sharded.home().cursor_floor(), Some(remote_only), "home holds the enrolled cut on every owner");
    assert!(grant.window.expires > grant.window.warn_at);
    let reads = sharded.reads();
    for shard in [ShardId::HOME, ShardId(1)] {
        assert!(!reads.readers.get(&shard).unwrap().pinned(), "the cover that secured shard {} is released once home holds the pin", shard.0);
    }
    let beyond = writer.forks().update_cursor_pin("beyond".into(), Enroll { after: Version(remote_only.0 + 1_000_000) }).await;
    assert!(beyond.is_err(), "a position above every certified cut is refused before anything is ordered");
    assert_eq!(writer.sharded().unwrap().home().cursor_floor(), Some(remote_only), "a refused enrollment held nothing");
}

/// R76 (unrun; GUESS: shard 1 seated on node B by the split, with no reader of it in this process, and its seat's acknowledgement played by
/// a task that answers home's floor mail as the seat's `deliver_floors` does once its stream keeps the set): a named hold over a seated owner
/// is admitted by the owner's durable floor, never by a read cover, so the missing local reader does not refuse it; it answers only once
/// the seat acknowledged the set that holds it, and home's set, which the seat's trim and collection floor come from, keeps it.
#[tokio::test]
async fn a_hold_over_a_seated_owner_with_no_local_reader_is_admitted_by_the_owners_floor() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{coord::Version, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), Some("node-b".to_owned())).await.unwrap();
    let mid = writer.shard_transact(&placed_put(2, 2, "mid", Place::Home)).await.unwrap();
    let after = Version(mid.basis.position());
    assert!(writer.sharded().unwrap().reads().readers.get(&ShardId(1)).is_none(), "no reader of the seated owner runs here");

    let home = Arc::clone(writer.sharded().unwrap().home());
    let seat = tokio::spawn(async move {
        loop {
            let floors = home.named_floors();
            if floors.floors.iter().any(|pin| pin.name == "feed") {
                let epoch = home.placement().epoch(ShardId(1)).expect("the seat's epoch");
                home.floor_done(ShardId(1), epoch, floors.through).unwrap();
                return floors;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let held = writer.forks().pin_feed("feed", after.0, Timestamp(60_000_000_000)).await
        .expect("a hold over a seated owner is admitted without any reader of it");
    assert!(held.basis.position() > after.0);
    let taken = seat.await.unwrap();
    assert!(taken.floors.iter().any(|pin| pin.name == "feed" && pin.after == Some(after)), "the seat took the hold before it answered");
    assert!(writer.sharded().unwrap().home().named_floors().floors.iter().any(|pin| pin.name == "feed"));
}

/// SHARD-v2 R62 (unrun): an enrollment at a cut an owner already retired is refused cut-retired, before the writer orders anything.
#[tokio::test]
async fn a_cursor_pin_below_a_raised_floor_is_refused_before_it_is_ordered() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_history::history_pin::CursorPinCommand::Enroll;
    use rtdb_value::{coord::Version, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let low = writer.shard_transact(&placed_put(1, 1, "low", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    writer.shard_transact(&placed_put(2, 2, "mid", Place::Home)).await.unwrap();
    let high = writer.shard_transact(&placed_put(3, 3, "high", Place::Home)).await.unwrap();
    writer.shard_flush().await.unwrap();
    writer.raise_floor(high.basis.position()).await.unwrap();

    let refused = writer.forks().update_cursor_pin("late".into(), Enroll { after: Version(low.basis.position()) }).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_writer::errors::CUT_RETIRED.name, "an owner that retired the cut cannot be covered");
    assert_eq!(writer.sharded().unwrap().home().cursor_floor(), None, "nothing was ordered or held");
}

/// SHARD-v2 R1 at every read path of a shard: after a raise folded on the idle shard 1, a read below the floor is refused
/// CutRetired through the shard's reader, the reads of every shard, and a pinned cut, and a read at the floor or above it
/// is answered, a fresh read included.
#[tokio::test]
async fn every_read_path_of_an_idle_shard_refuses_below_the_raised_floor_and_answers_at_it() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{coord::Version, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let low = writer.shard_transact(&placed_put(1, 1, "low", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    writer.shard_transact(&placed_put(2, 2, "mid", Place::Home)).await.unwrap();
    let high = writer.shard_transact(&placed_put(3, 3, "high", Place::Home)).await.unwrap();
    writer.shard_flush().await.unwrap();
    let (below, floor) = (Version(low.basis.position()), Version(high.basis.position()));

    writer.raise_floor(floor.0).await.unwrap();
    let reads = writer.sharded().unwrap().reads();
    let one = reads.readers.get(&ShardId(1)).unwrap();
    let shard_one = std::collections::BTreeSet::from([ShardId(1)]);

    assert_eq!(one.require_not_retired(below).unwrap_err().code.name, rtdb_writer::errors::CUT_RETIRED.name);
    assert_eq!(reads.require_not_retired(below).unwrap_err().code.name, rtdb_writer::errors::CUT_RETIRED.name);
    assert_eq!(reads.pin_cut(&shard_one, below).await.unwrap_err().code.name, rtdb_writer::errors::CUT_RETIRED.name);
    one.require_not_retired(floor).unwrap();
    reads.require_not_retired(floor).unwrap();
    reads.require_not_retired(Version(floor.0 + 1)).unwrap();
    drop(reads.pin_cut(&shard_one, floor).await.unwrap());
    let fresh = reads.fresh(&shard_one, None).await.unwrap();
    assert!(fresh.version >= floor, "a fresh read answers at or above the floor");
}

/// The node's shard peer front as a test sees it: what the writer opened and closed, in order.
#[derive(Default)]
struct FrontLog {
    events: std::sync::Mutex<Vec<(&'static str, Uuid)>>,
}

impl FrontLog {
    fn events(&self) -> Vec<(&'static str, Uuid)> { self.events.lock().unwrap().clone() }
}

impl crate::ShardServing for FrontLog {
    fn open(&self, database: Uuid, _endpoint: Arc<crate::HomeEndpoint>) { self.events.lock().unwrap().push(("open", database)); }
    fn close(&self, database: Uuid) { self.events.lock().unwrap().push(("close", database)); }
}

#[tokio::test]
async fn home_opens_its_front_when_a_split_seats_a_shard_elsewhere_and_closes_it_with_the_writer() {
    use rtdb_format::log_record::shard::ShardId;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let front = Arc::new(FrontLog::default());
    let plane = ShardPlane { node: Some("node-a".to_owned()), serving: Some(front.clone()), ..Default::default() };
    plane.start_fixture(&mut first, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    assert!(front.events().is_empty(), "no shard is seated elsewhere: the front stays closed");

    first.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), Some("node-b".to_owned())).await.unwrap();
    assert_eq!(front.events(), vec![("open", DATABASE)], "the split that seats a shard on node-b opens the front, once");
    assert!(first.sharded().unwrap().serves_front());

    drop(first.take_plane());
    assert_eq!(front.events(), vec![("open", DATABASE), ("close", DATABASE)], "the runtime's drop closes the front");
}

#[tokio::test]
async fn a_wake_with_a_shard_seated_elsewhere_opens_the_front_before_it_serves_and_a_wake_at_one_shard_opens_none() {
    use rtdb_format::log_record::shard::ShardId;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let silent = Arc::new(FrontLog::default());
    assert!(first.placed_shards().is_none() && first.sharded().is_none(), "N = 1 builds no runtime");
    assert!(silent.events().is_empty(), "N = 1 opens no front");

    let plane = ShardPlane { node: Some("node-a".to_owned()), serving: Some(silent.clone()), ..Default::default() };
    plane.start_fixture(&mut first, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    first.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), Some("node-b".to_owned())).await.unwrap();
    first.shard_flush().await.unwrap();

    let won = reseal(&cell, &mut first).await;
    let mut second = writer_database(&cell).await;
    let woken = Arc::new(FrontLog::default());
    second.fixture_options().plane = Arc::new(ShardPlane { serving: Some(woken.clone()), ..plane });
    second.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(woken.events(), vec![("open", DATABASE)], "the wake serves the shard seated on node-b before it answers");
    let sharded = second.sharded().expect("the placement names shard 1");
    assert!(sharded.writer(ShardId(1)).is_none(), "node-a starts no shard seated on node-b");
}

#[tokio::test]
async fn base_replay_hands_its_authenticated_prefix_to_home_at_the_first_extension() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_tx::replay::{Committed, ReplayError};
    use std::num::NonZeroU32;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let writer = wake(&cell, &handle, cold).await;
    let base = writer.segment_log().clone();
    let placed = base.clone().with_record_protection(writer.stream_protection(&crate::write::agreement::PlacedAgreement));
    let catalogs = writer.catalogs().clone();
    let retention = writer.options().adapter_receipt_retention;
    let prefix = Committed::read_head(&base, &catalogs, retention, None).await.ok().unwrap();
    assert!(!crate::catalog_admits_placement(&prefix.transactions.head().meta));

    let writer = WriterHandle::fixture(writer);
    let handoff = writer.split_shard_to(ShardId::HOME, ShardId(1), shard_one_places(), None, NonZeroU32::new(2).unwrap()).await.unwrap();
    let end = placed.head().await.unwrap();
    let Err(ReplayError::Extension { at, through, resume }) =
        Committed::read_through(&base, &catalogs, retention, end, Some(prefix)).await
    else { panic!("the base replay must hand over a checked prefix") };
    assert_eq!(through, end);
    assert_eq!(at.0, resume.head.0 + 1);
    assert!(crate::catalog_admits_placement(&resume.transactions.head().meta));

    let replayed = ShardPlane::default().continue_replay(&placed, &catalogs, retention, at, through, *resume).await.ok().unwrap();
    assert_eq!(replayed.head, end);
    assert_eq!(replayed.transactions.head().meta.shard_placement().mark_fold_state().placed_from(), handoff.place.0);
}

#[tokio::test]
async fn a_wake_before_the_first_place_uses_the_durable_prepare_width() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_tx::{publication::{Part, PartCell, PartKey, PublicationId}, transaction_api::settlement::Outcome};
    use rtdb_value::{id::Place, unit_digest::UnitAnchorKey};
    use rtdb_writer::publication::PublicationAdmission;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let width = std::num::NonZeroU32::new(8).unwrap();
    let plane = ShardPlane::default();
    first.set_shards(width);
    first.start_shards(&plane).await.unwrap();
    let home = Arc::clone(first.sharded().unwrap().home());
    home.admit_shard_schemas().await.unwrap();
    let (prepare, _) = home.begin_prepare(ShardId(1), DATABASE, width.get()).unwrap();
    prepare.commit().await.unwrap();

    let won = reseal(&cell, &mut first).await;
    drop(home);
    drop(first);
    let mut successor = writer_database(&cell).await;
    successor.fixture_options().plane = Arc::new(plane);
    successor.seat_lifecycle().open_writer(won).await.unwrap();
    let placement = successor.state().transactions.head().meta.shard_placement();
    assert_eq!(placement.mark_fold_state().placed_from(), 0);
    assert!(placement.registers_units());
    assert_eq!(successor.sharded().unwrap().shard_count(), width);

    let binding = successor.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None };
    let publication = PublicationId { database: binding.db_log, principal: [3; 32], key: vec![4; 16] };
    let successor = WriterHandle::fixture(successor);
    let write_unit = b"reopen/write";
    let stage_unit = b"reopen/stage";
    let write = successor.transact(placed_put_carrying(1, 1, Place::Home, &[write_unit])).await.unwrap();
    assert_eq!(write.outcome, Outcome::Then);
    let part = Part::new(Vec::new(), vec![adapter_put(b"staged", b"reopened", &[stage_unit])], None).unwrap();
    let key = PartKey { cell: PartCell::HOME, name: b"prepared-home".to_vec() };
    successor.stage_publication_part(admission, publication, key, None, part).await.unwrap();

    let reads = successor.shard_reads().await.unwrap().unwrap();
    let home = &reads.readers[&ShardId::HOME];
    home.fresh(None).await.unwrap();
    let head = home.head().unwrap();
    let placement = head.meta.shard_placement();
    assert_eq!(placement.mark_fold_state().placed_from(), 0);
    assert!(head.meta.staging_root().charged_bytes() > 0);
    let scopes = placement.unit_scopes();
    for unit in [write_unit, stage_unit] {
        let anchor = UnitAnchorKey::of(unit).unwrap();
        assert!(scopes.anchor(&anchor).unwrap().places.contains(&Place::Home), "{unit:?}");
        assert!(scopes.is_marked(&anchor.digest().0, Place::Home), "{unit:?}");
    }

    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }];
    successor.split_shard(ShardId::HOME, ShardId(1), places).await.unwrap();
    assert_eq!(successor.shard_reads().await.unwrap().unwrap().placement.capacity(), Some(width));
    let error = successor.start_shards_with(std::num::NonZeroU32::new(9).unwrap()).await.unwrap_err();
    assert_eq!(error.code, crate::errors::RUNTIME_RUNNING);
    assert_eq!(error.message.as_deref(), Some("Home's Prepare recorded fewer shards than asked"));
}

/// SHARD-v1 §3 at N = 4 (owed by lanes stage2 and xshard2; GUESSED fixtures): the four shard lanes run at once. One burst
/// dispatches single-shard writes to every shard's queue with a home-only global record (a redeclaration of the table)
/// among them, without waiting on any answer, so each non-home lane takes what home owes it (the global, framed on its
/// behalf) while it is busy with its own batches. Every request is answered once with its own version, and after the
/// lanes rest home accounts every shard complete through the burst's highest version.
#[tokio::test]
async fn four_lanes_answer_single_shard_batches_and_a_home_global_at_once_and_every_shard_takes_what_home_owes() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_value::{coord::Version, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(4).unwrap()).await.unwrap();
    for shard in 1..4u8 {
        let first = 0x40 * shard;
        let places = vec![PlaceRange::Prefixes { start: [first, 0, 0, 0], end: first.checked_add(0x40).map(|end| [end, 0, 0, 0]) }];
        writer.split_shard(ShardId::HOME, ShardId(u32::from(shard)), places, None).await.unwrap();
    }

    let anchors = [Place::Home, Place::At([0x50, 0, 0, 0]), Place::At([0x90, 0, 0, 0]), Place::At([0xd0, 0, 0, 0])];
    let mut answers = Vec::new();
    let mut key = 0u8;
    for round in 0..6 {
        for anchor in anchors {
            key += 1;
            let (reply, answer) = tokio::sync::oneshot::channel();
            writer.shard_dispatch(crate::ShardRequest::Plain(placed_put(key, i64::from(key), "burst", anchor)), crate::ShardReply::Receipt(reply));
            answers.push(answer);
        }
        if round == 2 {
            // A global record only home runs, while every lane has batches queued.
            let global = rtdb_tx::transact::GuardedWrite {
                then: vec![CatalogEffect::Declare { table: table(), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)) }].into(),
                ..placed_put(200, 200, "global", Place::Home)
            };
            let (reply, answer) = tokio::sync::oneshot::channel();
            writer.shard_dispatch(crate::ShardRequest::Plain(global), crate::ShardReply::Receipt(reply));
            answers.push(answer);
        }
    }
    let receipts: Vec<_> = futures::future::join_all(answers).await.into_iter()
        .map(|answer| answer.expect("every request is answered").unwrap_or_else(|error| panic!("a dispatched write commits: {error:?}")))
        .collect();
    let versions: BTreeSet<u64> = receipts.iter().map(|receipt| receipt.basis.position()).collect();
    assert_eq!(versions.len(), receipts.len(), "every request took its own version");

    // The serial write brings every lane to rest; home folded each shard's frames and each shard took home's mail.
    writer.shard_transact(&placed_put(210, 210, "barrier", Place::Home)).await.unwrap();
    let top = Version(*versions.last().unwrap());
    let sharded = writer.sharded().unwrap();
    for shard in 0..4 {
        assert!(sharded.home().completeness(ShardId(shard), top).await.unwrap(), "shard {shard} is complete through the burst");
        assert!(sharded.writer(ShardId(shard)).is_some(), "shard {shard}'s lane came to rest with its writer");
    }
}

/// SHARD-v1 §9 stage 2c (owed): a trim the seat's checkpoint refuses leaves the log as it was. A root whose `through` lies
/// beyond every committed batch of the shard's own database cannot be checkpointed by the seat, so the trim fails and no
/// segment, frame or head changes. GUESSED: the seat refuses a position past
/// its head rather than waiting for it.
#[tokio::test]
async fn a_trim_the_seat_s_checkpoint_refuses_drops_nothing_from_the_shard_s_own_log() {
    use crate::{HomeLog as _, ShardDatabases as _};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::{coord::Version, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    let database = writer.sharded().unwrap().own_port(ShardId(1)).expect("the receiver has a database of its own").database();
    for key in 1..=3u8 {
        writer.shard_transact(&placed_put(key, i64::from(key), "own", Place::At([0x50, 0, 0, 0]))).await.unwrap();
    }
    writer.shard_flush().await.unwrap().unwrap();
    let root = writer.sharded().unwrap().roots().into_iter().find(|root| root.shard == ShardId(1)).expect("the shard's root is listed");
    let databases = writer.shard_databases().unwrap();
    let frames = || async { databases.reader(database).await.unwrap().stream_end(ShardId(1), Version(0)).await.unwrap() };
    let before = frames().await;

    let beyond = rtdb_fold_persisted::catalog::ShardRoot { through: rtdb_value::coord::Lsn(root.through.0 + 1_000_000), ..root.clone() };
    let home = writer.sharded().unwrap().home_head().unwrap();
    let refused = databases.trim(database, &beyond, &home).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::BASIS_RETIRED);
    let after = frames().await;
    assert_eq!(after.len(), before.len(), "a refused trim drops no frame");
    assert!(matches!(databases.log_of(database).await.unwrap().head().await.unwrap().value, Head::Hot { .. }), "the shard's database still serves");
    writer.shard_transact(&placed_put(9, 9, "after the refusal", Place::At([0x50, 0, 0, 0]))).await.unwrap();
}

/// Whether every object each of `files` names is still stored: what a read through the catalog that lists them fetches.
async fn stored(cell: &Cell, files: &[std::sync::Arc<rtdb_fold_persisted::catalog::proto::publication::File>]) -> bool {
    for name in files.iter().flat_map(|file| file.object_names()) {
        let key = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap();
        if cell.store.head_fresh(&key).await.is_err() {
            return false;
        }
    }
    true
}

/// A database whose home flushed four files holding rows at `MOVED`, then split `MOVED`'s range off to shard 1, which lists
/// those files by reference under home's names. GUESSED fixtures (unrun): that each `shard_flush` before the split writes one
/// level-0 file at home and that the receiver's base lists every one of them.
async fn split_over_home_files(cell: &Cell, log: &Mem) -> (DatabaseLog, WriterCore) {
    use rtdb_format::log_record::shard::ShardId;

    let (handle, cold) = born(cell, log).await;
    let mut writer = wake(cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    for key in 1u8..=4 {
        writer.shard_transact(&placed_put(key, i64::from(key), "before the split", MOVED)).await.unwrap();
        writer.shard_transact(&placed_put(key + 20, i64::from(key + 20), "home's own", rtdb_value::id::Place::Home)).await.unwrap();
        writer.shard_flush().await.unwrap();
    }
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    (handle, writer)
}

/// Two more cuts at home of a database of shards, so that no retained root names what the cuts before them replaced, then
/// a collection pass over every database of the cell.
async fn drain_and_collect(cell: &Cell, writer: &mut WriterCore, key: u8) -> Collected {
    for key in [key, key + 1] {
        writer.shard_transact(&placed_put(key, i64::from(key), "drain", rtdb_value::id::Place::Home)).await.unwrap();
        writer.shard_flush().await.unwrap();
    }
    let first = collect_all(cell).await;
    let second = collect_all(cell).await;
    Collected { deleted: first.deleted + second.deleted, pending: second.pending }
}

/// SHARD-v2 §2, K11 (unrun; GUESSED fixtures: home's job root offers a merge of its level-0 files and home's writer accepts it
/// through `accept_job` while the database is sharded; two cuts after it leave no retained root naming the inputs): after a
/// split, home compacts away files shard 1 still lists by reference. Collection takes what home's compaction alone replaced
/// and never a file shard 1 lists, so a read through shard 1 still finds every object of its catalog. Deleted them before the
/// root of roots was judged whole (live data loss).
#[tokio::test]
async fn a_file_home_compacts_away_after_a_split_is_still_read_through_the_receiver_after_collection() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, mut writer) = split_over_home_files(&cell, &log).await;
    let listed = live_files(&writer.sharded().unwrap().owner_head(ShardId(1)).unwrap()).await;
    assert!(!listed.is_empty(), "shard 1 lists home's files by reference");

    let cancellation = tokio_util::sync::CancellationToken::new();
    let root = writer.flush_read().job_root().unwrap();
    let mut applied = 0;
    for request in cell.jobs.compaction_requests(writer.options().database, root).await.unwrap() {
        if let Some(built) = cell.jobs.build(&request, &cancellation).await.unwrap() {
            applied += usize::from(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap()
                == Some(rtdb_fold_persisted::catalog::Decision::Applied));
        }
    }
    assert!(applied > 0, "home compacts its level-0 files");
    let home = live_files(&writer.sharded().unwrap().home_head().unwrap()).await;
    assert!(listed.iter().any(|file| !home.contains(file)), "home's image dropped a file shard 1 still lists");

    let collected = drain_and_collect(&cell, &mut writer, 40).await;
    assert!(collected.deleted > 0, "collection ran and took what no image reaches");
    let through_receiver = live_files(&writer.sharded().unwrap().owner_head(ShardId(1)).unwrap()).await;
    assert!(listed.iter().all(|file| through_receiver.contains(file)), "shard 1 still lists every file it took over");
    assert!(stored(&cell, &through_receiver).await, "every object a read through shard 1 fetches is still stored");
}

/// SHARD-v2 §2, K11 (unrun; GUESSED fixtures as above, and: shard 1's job root offers a merge of the level-0 files it took
/// over from home, published into its own catalog through `publish_owner_job`): after a split, shard 1 compacts away files home
/// still lists. Collection never takes a file home lists, so a read through home still finds every object of its catalog.
#[tokio::test]
async fn a_file_the_receiver_compacts_away_after_a_split_is_still_read_through_home_after_collection() {
    use rtdb_fold_persisted::catalog::{Decision, PublicationRequest};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_maintenance::jobs::JobBuilder;

    let cell = Cell::new();
    let log = Mem::new();
    let (_handle, mut writer) = split_over_home_files(&cell, &log).await;
    let home = live_files(&writer.sharded().unwrap().home_head().unwrap()).await;
    assert!(!home.is_empty(), "home lists its own files");

    let cancellation = tokio_util::sync::CancellationToken::new();
    let root = writer.flush_read().owner_job_roots().into_iter().find(|root| root.owner == Some(1))
        .expect("the job loop plans at shard 1's own root");
    let mut applied = 0;
    for request in cell.jobs.compaction_requests(writer.options().database, root).await.unwrap() {
        if let Some(built) = cell.jobs.build(&request, &cancellation).await.unwrap() {
            let decision = writer.flush_writer()
                .publish_owner_job(ShardId(1), PublicationRequest::new(built, request.ledger.clone())).await.unwrap();
            applied += usize::from(decision == Decision::Applied);
        }
    }
    assert!(applied > 0, "shard 1 compacts the files it took over");
    let receiver = live_files(&writer.sharded().unwrap().owner_head(ShardId(1)).unwrap()).await;
    assert!(home.iter().any(|file| !receiver.contains(file)), "shard 1's image dropped a file home still lists");

    let collected = drain_and_collect(&cell, &mut writer, 40).await;
    assert!(collected.deleted > 0, "collection ran and took what no image reaches");
    let through_home = live_files(&writer.sharded().unwrap().home_head().unwrap()).await;
    assert!(home.iter().all(|file| through_home.contains(file)), "home still lists every file it flushed");
    assert!(stored(&cell, &through_home).await, "every object a read through home fetches is still stored");
}

/// SHARD-v2 §2, K11 (unrun; GUESSED fixtures: parking merges shard 1 into home, re-admitting its files under their own
/// names, and the root of roots it publishes lists no shard; two N = 1 cuts after it leave no retained root naming what the
/// merge replaced): a merge drops shard 1's image from the root of roots while home re-admits its files. Collection takes the
/// merged shard's root and never a re-admitted file, so a read at home still finds every row. Deleted them before
/// `Retirement::from_keys` subtracted the added keys (live data loss).
#[tokio::test]
async fn the_files_a_merge_readmits_are_still_read_at_home_after_collection() {
    use rtdb_format::log_record::shard::ShardId;

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    for key in 1u8..=2 {
        writer.shard_transact(&placed_put(key, i64::from(key), "on shard 1", MOVED)).await.unwrap();
        writer.shard_flush().await.unwrap();
    }
    let merged = live_files(&writer.sharded().unwrap().owner_head(ShardId(1)).unwrap()).await;
    assert!(!merged.is_empty(), "shard 1 flushed files of its own");

    writer.flush_writer().park().await.unwrap();
    assert!(writer.sharded().is_none(), "the park merged shard 1 into home and handed the log back");
    let readmitted = live_files(&writer.head()).await;
    assert!(merged.iter().all(|file| readmitted.contains(file)), "home re-admitted every file of shard 1");
    for key in [40u8, 41] {
        writer.apply_transaction(&put(key, i64::from(key), "drain")).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
    }
    let first = collect_all(&cell).await;
    let second = collect_all(&cell).await;
    assert!(first.deleted + second.deleted > 0, "collection ran and took the merged shard's root");

    assert!(stored(&cell, &merged).await, "every object of a re-admitted file is still stored");
    assert_eq!(super::visible_docs(&writer).await, 4, "home reads shard 1's two rows and its own two");
}

/// R79 §3.2 "Sources of seals" 4: an owner writer keeps its own database's seal archive with home's code (`ArchiveFeed`): once
/// its appends fill a pack, the pack is archived before the append that filled it answers, and a retained cut of the owner's
/// opens from the archive with the owner's `PLACED` frame under its original seal, whatever its log still holds. Fixture guessed
/// from `a_shard_flush_root_records_...`: every `transact` below appends at least one owner frame, so 256 of them (the writer's
/// `PACK_RECORDS`) fill the owner's first pack.
#[tokio::test]
async fn an_owner_writer_archives_its_full_packs_in_its_own_database_before_it_answers() {
    use crate::{CatalogFlush, ShardDatabases, ShardFlush, ShardWriter};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_value::{id::Place, coord::Version};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_shards(std::num::NonZeroU32::new(2).unwrap());
    let databases = writer.shard_databases().unwrap();
    let mut runtime = writer.shard_runtime().await.unwrap();
    runtime.home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
    let empty = rtdb_fold_persisted::catalog::roots::empty(writer.options().database, writer.catalogs());
    let durable = rtdb_tx::transact::TransactState::new(empty, Arc::clone(&writer.options().memory));
    let unpublished = rtdb_fold_persisted::catalog::UnpublishedBudget::new(writer.options().limits).unwrap();
    let port = own_shard_port(&runtime.home, Arc::clone(&databases) as Arc<dyn ShardDatabases>, ShardId(1)).await;
    let owner = port.database();
    let parts = runtime.writer_parts(ShardId(1), 1, durable, unpublished, Version(0)).unwrap();
    let mut one = ShardWriter::open(crate::ShardWriterParts { port: port as Arc<dyn crate::ShardPort>, ..parts }).await.unwrap();
    let units = cell.units();
    let archive = rtdb_unit_store::seal_archive::Archive::new(units.as_ref(), "test", owner);
    assert!(archive.certified_ranges().await.unwrap().1.is_empty(), "no pack is due before the owner fills one");

    for key in 0..256_u32 {
        let name = format!("owner-pack-{key:04}");
        one.transact(&[shard_delete(name.as_bytes(), Place::At([0x50, 0, 0, 0]))]).await.remove(0).unwrap();
    }
    // The append that filled the pack answered only after the pack was archived.
    let (_, ranges) = archive.certified_ranges().await.unwrap();
    let &(first, last) = ranges.first().expect("the owner's first full pack is archived in its own database");
    assert!(last >= first);
    let kept = archive.cut(first).await.unwrap().expect("a retained owner cut opens from the owner's archive");
    assert_eq!(kept.position().unwrap(), first);
    assert_ne!(kept.version().unwrap(), Version(first.0));
    assert!(kept.frame.opening.header.requires_extension(), "an owner database's frame carries PLACED (R79 §3.1)");
    assert!(kept.witness.seal.as_ref().is_some_and(|seal| seal.verifies_batch(&kept.witness.genesis.header())),
        "the archived frame stands under the owner's original seal");
    assert_eq!(rtdb_log::log_address::database(&kept.witness.genesis.db).into_bytes(), owner.into_bytes(),
        "the pack lies in the owner's own database's archive, not home's");
    let home_archive = rtdb_unit_store::seal_archive::Archive::new(units.as_ref(), "test", DATABASE);
    assert!(home_archive.cut(first).await.unwrap().is_none_or(|home| home.witness.genesis.db != kept.witness.genesis.db),
        "home's archive holds no owner pack");

    let flush = CatalogFlush::new(writer.options().database, Arc::clone(&runtime.home), writer.flush_read().publications().unwrap(),
        Arc::clone(&writer.options().memory), writer.flush_read().chain_from());
    let frontier = one.applied_through();
    let root = flush.flush(&mut one, frontier).await.unwrap();
    let owner_log = databases.log_of(owner).await.unwrap();
    assert!(owner_log.segment_holding(first).await.unwrap().is_some());
    databases.take_over(owner).await.unwrap();
    flush.publish_roots(&mut runtime.home_writer, vec![root.clone()]).await.unwrap();
    databases.trim(owner, &root, runtime.home_writer.head()).await.unwrap();
    assert!(owner_log.segment_holding(first).await.unwrap().is_none());

    let served = rtdb_writer::cut_evidence::read_kept_cut(units.as_ref(), "test", owner, first)
        .await.unwrap().expect("the owner's archived seal is served after trim");
    assert_eq!(served.witness.seal, kept.witness.seal);
    assert_eq!(served.frame, kept.frame);

}

#[tokio::test]
async fn a_parked_erase_is_served_before_a_local_split() {
    use crate::{EraseTurnAnswer, multi::erase_runs::scoped_run};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_typed::submit::{EraseUnits, Mutation, Submit};
    use rtdb_tx::transaction_api::settlement::Outcome;
    use rtdb_value::{coord::{DatabaseId, LogId}, id::Place};

    let cell = Cell::new();
    let log = Mem::new();
    let (handle, cold) = born(&cell, &log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(3).unwrap()).await.unwrap();
    let unit: &[u8] = b"Enter-r87/parked-erase";
    writer.shard_transact(&placed_put_carrying(1, 1, Place::Home, &[unit])).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), shard_one_places(), None).await.unwrap();
    writer.shard_enforce_flush().await.unwrap();
    if let Some(scan) = writer.sharded().unwrap().scan_wait() {
        scan.finished().await.unwrap();
    }
    writer.shard_flush().await.unwrap();

    let home = Arc::clone(writer.sharded().unwrap().home());
    let blocker = home.request_placement(ShardId(1), Vec::new()).admit().await.unwrap();
    let erase = GuardedWrite::adapter([4; 32], Submit {
        database_id: LogId::of(DatabaseId(writer.database_id())).bytes(), retry_key: vec![2; 16],
        guards: Vec::new(), alternative: None, within: None,
        ops: vec![Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [5; 32], hold: None })],
    });
    let run = scoped_run(ShardId::HOME, &erase).unwrap();
    let handle = WriterHandle::fixture(writer);
    let mut erasing = Box::pin(handle.transact(erase));
    let bound = Duration::from_secs(10);
    tokio::time::timeout(bound, async {
        tokio::select! {
            result = erasing.as_mut() => panic!("erase answered before parking: {result:?}"),
            () = async {
                while !matches!(home.erase_turn_status(run), Some(EraseTurnAnswer::Parked(_))) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    }).await.unwrap();

    let mut splitting = Box::pin(handle.split_shard(ShardId::HOME, ShardId(2), vec![PlaceRange::Prefixes {
        start: [0x80, 0, 0, 0], end: Some([0xc0, 0, 0, 0]),
    }]));
    tokio::time::timeout(bound, async {
        tokio::select! {
            result = splitting.as_mut() => panic!("split answered while the erase was parked: {result:?}"),
            () = async {
                while home.placement_request_count() != 2 {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    }).await.unwrap();

    let write = tokio::time::timeout(bound, handle.transact(placed_put(3, 3, "while the split waits", Place::Home)))
        .await.unwrap().unwrap();
    assert!(matches!(home.erase_turn_status(run), Some(EraseTurnAnswer::Parked(_))));
    drop(blocker);
    let (erase, split) = tokio::time::timeout(bound, async { tokio::try_join!(erasing, splitting) }).await.unwrap().unwrap();
    assert!(matches!(erase.outcome, Outcome::Then));
    assert!(write.basis.version() < split.place);
    assert!(erase.basis.version() < split.place);
}
