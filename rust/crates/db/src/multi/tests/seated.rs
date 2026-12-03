//! The writer on the head register: `open_writer`, `park_cold`, the cold restore and the fork root.

use rtdb_stream_log::log::{
    Appended, BoxFuture, CellId, DbId, DbRef, Digest32, FenceCertificate, ForkFrom as LogForkFrom, Fresh, Head, HeadVersion, IdentityVerifier, Log, LogLimits,
    LogResult, Member, Next, Page, PoolId, Predecessor, Query, Record as DbLogRecord, RootBasis, SegmentId, SegmentRef, Versioned,
    RootFetch as _, WriterKey, chain_fold_leaves, db_ref, memory::{MemoryLog, MemoryLogHandle}, root_digest,
};

use super::*;
use crate::multi::{ColdParked, Won, fork::{ForkFrom, ParentRoot}, roots::{ColdImage, ColdRoot}};

const KEY: WriterKey = WriterKey([1; 32]);

fn db() -> DbId { DbId(DATABASE) }

/// A database born `Cold { empty }` in `log`.
async fn born(log: &MemoryLog) -> (MemoryLogHandle, Versioned) {
    let handle = log.as_writer(KEY);
    let empty = ColdImage::empty(crate::DEFAULT_HISTORY_WINDOW).unwrap();
    let head = handle.create(db(), empty.root).await.unwrap();
    (handle, head)
}

/// Wakes the database from `cold` and returns its seated writer.
async fn wake(cell: &Cell, handle: &MemoryLogHandle, cold: Versioned) -> MultiDatabase {
    let Head::Cold { root, through, last_masking, .. } = cold.head.clone() else { panic!("a wake starts from a Cold head") };
    let won = handle.seal(db(), cold.version, Next::Hot { writer: KEY }).await.unwrap();
    let segment = won.head.segment().expect("the wake installs a Hot head");
    let mut database = residence(cell).await;
    database.open_writer(Won {
        log: Arc::new(handle.clone()), db: db(), version: won.version, segment,
        root: ColdImage { root, through, last_masking }, tail: Vec::new(),
    }).await.unwrap();
    database
}

async fn residence(cell: &Cell) -> MultiDatabase {
    cell.storage.residence(DATABASE).await.unwrap()
}

#[tokio::test]
async fn a_writer_appends_nothing_until_the_head_names_its_segment() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let won = handle.seal(db(), cold.version, Next::Hot { writer: KEY }).await.unwrap();
    let segment = won.head.segment().expect("the wake installs a Hot head");
    let stale = Won {
        log: Arc::new(handle.clone()), db: db(), version: cold.version, segment,
        root: ColdImage::empty(crate::DEFAULT_HISTORY_WINDOW).unwrap(), tail: Vec::new(),
    };
    let mut database = residence(&cell).await;
    assert_eq!(database.open_writer(stale.clone()).await.unwrap_err().code, "rtdb/no-writer",
        "a version the head has moved past is not this writer's CAS");

    database.open_writer(Won { version: won.version, ..stale.clone() }).await.unwrap();
    let receipt = database.transact(&put(1, 1, "awake")).await.unwrap();
    let query = handle.query(&stale.segment).await.unwrap();
    assert!(query.commit.0 >= receipt.basis.position(), "the write is in the writer's own segment");
}

/// The segment the database's `Hot` head names.
async fn segment(handle: &MemoryLogHandle) -> SegmentRef {
    handle.head(db()).await.unwrap().head.segment().expect("the database is awake")
}

/// A history-window record encoded at the next position of `segment`, accepted by one keeper only.
async fn adopt_window(log: &MemoryLog, handle: &MemoryLogHandle, writer: &MultiDatabase, micros: u64) {
    let segment = segment(handle).await;
    let at = Lsn(handle.query(&segment).await.unwrap().target.0 + 1);
    let mut entry = crate::db_log::Entry {
        epoch: Epoch(writer.head_version().unwrap().0), record: Record::HistoryWindow { micros }, witnessed: Vec::new(),
    };
    log.accept_on_minority(segment.id, writer.stream.encode(at, &mut entry, None).await.unwrap());
}

#[tokio::test]
async fn a_parked_database_wakes_from_its_root_with_every_write() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let last = writer.transact(&put(1, 1, "parked")).await.unwrap();

    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked.clone()).await.unwrap();
    let Head::Cold { root, through, chain, basis: RootBasis::Segment { .. }, last_masking } = &sealed.head else {
        panic!("a park records the segment it sealed")
    };
    assert_eq!((root, *through, *last_masking), (&parked.cold.root, parked.cold.through, parked.cold.last_masking));
    assert_eq!(parked.chain, *chain, "the park seals on the chain the fence recovered");
    assert!(parked.due.iter().any(|due| due.kind == crate::DueKind::Collect), "the root moved past the empty one it opened from");
    assert_eq!(crate::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().map(|root| root.through), Some(parked.cold.through));

    let mut woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.head().cut().basis, last.basis);
    woken.transact(&put(2, 2, "after wake")).await.unwrap();
}

#[tokio::test]
async fn a_tail_adopted_at_recovery_ends_up_in_the_parked_root() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "flushed")).await.unwrap();
    writer.flush().await.unwrap();
    adopt_window(&log, &handle, &writer, 3_600_000_000).await;

    let parked = writer.park_cold().await.unwrap();
    let end = handle.query(&segment(&handle).await).await.unwrap().commit;
    assert_eq!(parked.cold.through, end, "the root is exact at the end the fence recovered, past the flush");
    let sealed = writer.seal_parked(parked).await.unwrap();

    let woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.history_window(), Duration::from_secs(3600), "the adopted record is in the root");
}

#[tokio::test]
async fn park_folds_a_record_a_keeper_accepted_after_its_fence_and_seals_again() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "before")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    adopt_window(&log, &handle, &writer, 7_200_000_000).await;

    let sealed = writer.seal_parked(parked.clone()).await.unwrap();
    let Head::Cold { through, .. } = &sealed.head else { panic!("the seal parks the database") };
    assert_eq!(*through, Lsn(parked.cold.through.0 + 1), "the retry's root covers the record the second fence adopted");

    let woken = wake(&cell, &handle, sealed).await;
    assert_eq!(woken.history_window(), Duration::from_secs(7200));
}

#[tokio::test]
async fn a_park_whose_fence_certificate_is_short_of_a_quorum_is_refused() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "before")).await.unwrap();
    log.short_fence(segment(&handle).await.id, 1);
    assert_eq!(writer.park_cold().await.unwrap_err().code, "rtdb/fence-certificate");
    assert!(matches!(handle.head(db()).await.unwrap().head, Head::Hot { .. }), "nothing was sealed");
}

#[tokio::test]
async fn a_park_sealed_on_a_chain_other_than_the_recovered_one_is_refused() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "before")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    assert_eq!(writer.seal_parked(ColdParked { chain: [9; 32], ..parked }).await.unwrap_err().code, "rtdb/chain-mismatch");
    assert!(matches!(handle.head(db()).await.unwrap().head, Head::Hot { .. }), "nothing was sealed");
}

#[tokio::test]
async fn a_parked_database_restores_with_one_seal_and_wakes_at_the_restored_state() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "before the restore point")).await.unwrap();
    writer.flush().await.unwrap();
    let c = writer.head().cut().system_time;
    writer.transact(&put(2, 2, "undone")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked.clone()).await.unwrap();

    let mut restorer = cell.storage.scratch(DATABASE).await.unwrap();
    let (sealed, restored) = restorer.restore_cold(&handle, db(), c).await.unwrap();
    assert_eq!(restored.cap, c);
    let Head::Cold { through, chain, basis: RootBasis::Reroot { prev }, .. } = &sealed.head else {
        panic!("a cold restore leaves the database parked on a re-root of the parked root")
    };
    assert_eq!(*through, Lsn(parked.cold.through.0 + 1), "the restore is one folded record past the parked end");
    assert_eq!((prev.through, prev.chain, prev.root), (parked.cold.through, parked.chain, root_digest(&parked.cold.root)),
        "the re-root names the parked root");
    assert_eq!(prev.leaves.len(), 1, "the restore folds one record");
    assert_eq!(*chain, chain_fold_leaves(parked.chain, &prev.leaves), "the folded leaves give the restored chain");
    assert_eq!(crate::checked_head(&sealed.head, handle.verifier()), Ok(()));
    let restored_chain = *chain;

    let woken = wake(&cell, &handle, sealed).await;
    let genesis = segment(&handle).await.genesis;
    assert!(matches!(genesis.predecessor, Predecessor::Root { chain, .. } if chain == restored_chain),
        "the wake's genesis continues the extended chain");
    assert_eq!(woken.last_restored().map(|restored| restored.cap), Some(c));
    let position = woken.head().meta.restores().last().unwrap().position;
    assert_eq!(woken.restore_cap_time(position).await.unwrap(), Some(c), "the cap's batch is the one committed at the restore point");
    assert_eq!(super::visible_docs(&woken).await, 1, "the write after the restore's time reads as never written");
}

/// Where `db` lives in a memory log's cell and pool.
fn parent_ref(db: Uuid) -> DbRef {
    db_ref(CellId::new("memory").unwrap(), PoolId::new("memory").unwrap(), DbId(db))
}

/// Forks `child` from `parent`'s parked head `sealed`, as the cell does: its root object, then its head adopted on the
/// parent root's `RootBasis::Fork`.
async fn fork_parked(cell: &Cell, handle: &MemoryLogHandle, parent: Uuid, sealed: &Versioned, child: Uuid) -> (ColdImage, Versioned) {
    let named = ParentRoot::parked(parent_ref(parent), &sealed.head).unwrap();
    let forked = cell.storage.scratch(parent).await.unwrap()
        .fork_cold(&named, &child.to_string(), ForkFrom::Head, crate::DEFAULT_HISTORY_WINDOW).await.unwrap();
    crate::multi::roots::put_birth_root(cell.store.as_ref(), child, &forked).await.unwrap();
    let born = named.adopt_child(handle, DbId(child), forked.root.clone()).await.unwrap();
    (forked, born)
}

/// The parent root a fork child's head names, from its `RootBasis::Fork`.
fn fork_basis(head: &Head) -> (DbRef, rtdb_stream_log::log::RootPrev) {
    let Head::Cold { basis: RootBasis::Fork { parent, from: LogForkFrom::Root(prev), .. }, .. } = head else { panic!("a fork child's head is on a Fork basis") };
    (parent.clone(), (**prev).clone())
}

#[tokio::test]
async fn a_re_root_whose_basis_names_another_previous_root_or_other_leaves_is_refused_at_open() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "before the restore point")).await.unwrap();
    writer.flush().await.unwrap();
    let c = writer.head().cut().system_time;
    writer.transact(&put(2, 2, "undone")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked.clone()).await.unwrap();
    let (sealed, _) = cell.storage.scratch(DATABASE).await.unwrap().restore_cold(&handle, db(), c).await.unwrap();
    let Head::Cold { root, through, last_masking, basis: RootBasis::Reroot { prev }, .. } = sealed.head.clone() else {
        panic!("a cold restore re-roots the parked root")
    };

    // The register's compare-and-set never inspects what it installs, so another log holds the same root on a basis
    // that only Logkeeper's own check admits.
    let forged = [
        (rtdb_stream_log::log::RootPrev { root: [9; 32], ..(*prev).clone() }, crate::multi::seat::REROOT_ROOT),
        (rtdb_stream_log::log::RootPrev { leaves: vec![[7; 32]], ..(*prev).clone() }, crate::multi::seat::REROOT_LEAVES),
    ];
    for (prev, code) in forged {
        let other = MemoryLog::default();
        let other = other.as_writer(KEY);
        let chain = chain_fold_leaves(prev.chain, &prev.leaves);
        let adopted = other.adopt(db(), root.clone(), through, chain, RootBasis::Reroot { prev: Box::new(prev) }, last_masking, HeadVersion(0))
            .await.unwrap();
        let won = other.seal(db(), adopted.version, Next::Hot { writer: KEY }).await.unwrap();
        let segment = won.head.segment().expect("the wake installs a Hot head");
        let mut database = residence(&cell).await;
        let refused = database.open_writer(Won {
            log: Arc::new(other.clone()), db: db(), version: won.version, segment,
            root: ColdImage { root: root.clone(), through, last_masking }, tail: Vec::new(),
        }).await.unwrap_err();
        assert_eq!(refused.code, code);
    }
}

#[tokio::test]
async fn a_fork_of_a_parked_database_is_adopted_on_a_fork_basis_naming_the_parents_root_and_reads_the_parent() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked.clone()).await.unwrap();

    let (forked, born) = fork_parked(&cell, &handle, DATABASE, &sealed, CHILD).await;
    assert_eq!(forked.through, parked.cold.through, "the child's log continues from the parent's root");
    assert!(crate::domain::fork_edges(cell.store.as_ref(), DATABASE).await.unwrap().contains_key(&CHILD.to_string()),
        "the edge is in the parent's manifest");
    assert_eq!(forked.birth_window().unwrap(), Some(crate::DEFAULT_HISTORY_WINDOW));

    let (parent, prev) = fork_basis(&born.head);
    assert_eq!(parent, parent_ref(DATABASE));
    assert_eq!((prev.root, prev.through, prev.chain), (root_digest(&parked.cold.root), parked.cold.through, parked.chain),
        "the basis names the parent's parked root by its digest");
    assert!(prev.leaves.is_empty());
    let ColdRoot::Fork(fork) = forked.decode().unwrap() else { panic!("a fork child is born on its ForkRoot") };
    assert_eq!(fork.parent_root, prev.root, "the ForkRoot names the root its basis names");
    assert_eq!(born.version, HeadVersion(1));
    assert_eq!(crate::checked_head(&born.head, handle.verifier()), Ok(()));
    assert!(cell.storage.parent_roots().fetch_root(&parent, &prev.root).is_some(), "the fork remembered the parent's root");

    let child = DbId(CHILD);
    let won = handle.seal(child, born.version, Next::Hot { writer: KEY }).await.unwrap();
    let segment = won.head.segment().expect("the wake installs a Hot head");
    let mut woken = cell.storage.residence(CHILD).await.unwrap();
    woken.open_writer(Won { log: Arc::new(handle.clone()), db: child, version: won.version, segment, root: forked, tail: Vec::new() })
        .await.unwrap();
    assert_eq!(super::visible_docs(&woken).await, 1);
    assert_eq!(woken.state().forked.map(|(_, pin)| pin.at), Some(parked.cold.through.0),
        "the child's first record, right after the parent's root, pins it");
}

#[tokio::test]
async fn a_fork_child_whose_basis_names_another_parent_root_than_its_fork_root_is_refused_at_open() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked.clone()).await.unwrap();

    let named = ParentRoot::parked(parent_ref(DATABASE), &sealed.head).unwrap();
    let forked = cell.storage.scratch(DATABASE).await.unwrap()
        .fork_cold(&named, &CHILD.to_string(), ForkFrom::Head, crate::DEFAULT_HISTORY_WINDOW).await.unwrap();
    crate::multi::roots::put_birth_root(cell.store.as_ref(), CHILD, &forked).await.unwrap();
    let other = ParentRoot { prev: rtdb_stream_log::log::RootPrev { root: [9; 32], ..named.prev.clone() }, ..named };
    other.adopt_child(&handle, DbId(CHILD), forked.root.clone()).await.unwrap();

    let cold = handle.head(DbId(CHILD)).await.unwrap();
    let Head::Cold { root, through, last_masking, .. } = cold.head.clone() else { panic!("the child is born parked") };
    let won = handle.seal(DbId(CHILD), cold.version, Next::Hot { writer: KEY }).await.unwrap();
    let segment = won.head.segment().expect("the wake installs a Hot head");
    let mut woken = cell.storage.residence(CHILD).await.unwrap();
    let refused = woken.open_writer(Won {
        log: Arc::new(handle.clone()), db: DbId(CHILD), version: won.version, segment,
        root: ColdImage { root, through, last_masking }, tail: Vec::new(),
    }).await.unwrap_err();
    assert_eq!(refused.code, crate::multi::seat::FORK_BASIS);
}

#[tokio::test]
async fn an_idle_awake_writer_trims_its_log_once_an_epoch() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "yesterday")).await.unwrap();
    writer.flush().await.unwrap();
    let floor = writer.retained_floor().unwrap();
    assert_eq!(writer.flush().await.unwrap(), None);
    assert_eq!(writer.retained_floor(), Some(floor), "within an epoch an idle writer trims nothing");

    let epoch = i64::try_from(super::super::flush::EPOCH.as_micros()).unwrap();
    cell.at(10 + epoch);
    writer.flush().await.unwrap();
    let head = writer.state().head;
    assert!(writer.retained_floor().unwrap() > floor, "a day later the log is trimmed past yesterday's records");
    assert!(writer.retained_floor().unwrap().0 + 1 >= head.0, "only the two newest roots remain");
}

/// Wakes database `id` from its `Cold` head in `handle`'s log and returns its seated writer.
async fn wake_db(cell: &Cell, handle: &MemoryLogHandle, id: Uuid) -> MultiDatabase {
    let cold = handle.head(DbId(id)).await.unwrap();
    let Head::Cold { root, through, last_masking, .. } = cold.head.clone() else { panic!("a wake starts from a Cold head") };
    let won = handle.seal(DbId(id), cold.version, Next::Hot { writer: KEY }).await.unwrap();
    let segment = won.head.segment().expect("the wake installs a Hot head");
    let mut database = cell.storage.residence(id).await.unwrap();
    database.open_writer(Won {
        log: Arc::new(handle.clone()), db: DbId(id), version: won.version, segment,
        root: ColdImage { root, through, last_masking }, tail: Vec::new(),
    }).await.unwrap();
    database
}

fn depth_of(database: &MultiDatabase) -> u32 { database.state().transactions.head().meta.fork_depth() }

#[tokio::test]
async fn a_chain_of_eight_cold_forks_is_born_the_ninth_is_refused_and_each_depth_survives_a_park() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "the chain's first row")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let mut sealed = writer.seal_parked(parked.clone()).await.unwrap();

    let mut parent = DATABASE;
    for depth in 1..=rtdb_index::fold_meta::MAX_FORK_DEPTH {
        let child = Uuid::from_u128(0x1000 + u128::from(depth));
        let (forked, born) = fork_parked(&cell, &handle, parent, &sealed, child).await;
        assert_eq!(forked.depth().unwrap(), depth);
        assert_eq!(fork_basis(&born.head).0, parent_ref(parent), "each child's basis names its own parent");
        let mut woken = wake_db(&cell, &handle, child).await;
        assert_eq!(depth_of(&woken), depth, "the fold opened from the ForkRoot carries its depth");
        let parked = woken.park_cold().await.unwrap();
        assert_eq!(parked.cold.depth().unwrap(), depth, "the child's own root copies the depth forward");
        sealed = woken.seal_parked(parked.clone()).await.unwrap();
        assert_eq!(crate::newest_root(cell.store.as_ref(), child).await.unwrap().map(|root| root.depth), Some(depth));
        parent = child;
    }
    let named = ParentRoot::parked(parent_ref(parent), &sealed.head).unwrap();
    let refused = cell.storage.scratch(parent).await.unwrap().fork_cold(&named, "ninth", ForkFrom::Head, crate::DEFAULT_HISTORY_WINDOW).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/fork-depth");
}

/// Fails `failed`'s writer over to `next` by a `Hot` → `Hot` seal, and opens `next`'s writer from the genesis walk.
async fn fail_over(cell: &Cell, log: &MemoryLog, failed: WriterKey, next: WriterKey) -> (MultiDatabase, Won) {
    log.silence(failed);
    let handle = log.as_writer(next);
    let current = handle.head(db()).await.unwrap();
    let won = handle.seal(db(), current.version, Next::Hot { writer: next }).await.unwrap();
    let won = Won::failover(Arc::new(handle), cell.store.as_ref(), db(), won).await.unwrap();
    let mut database = residence(cell).await;
    database.open_writer(won.clone()).await.unwrap();
    (database, won)
}

#[tokio::test]
async fn a_failover_finds_its_tail_by_walking_genesis_predecessors_down_to_the_newest_root() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.transact(&put(1, 1, "unflushed")).await.unwrap();
    let one = segment(&handle).await;

    let (mut second, won) = fail_over(&cell, &log, KEY, WriterKey([2; 32])).await;
    assert_eq!((won.root.decode().unwrap(), won.tail.clone()), (ColdRoot::Empty { window: crate::DEFAULT_HISTORY_WINDOW }, vec![one]),
        "with no root of its own cut, the walk reaches the birth root the first wake wrote");
    assert_eq!(super::visible_docs(&second).await, 1);
    second.transact(&put(2, 2, "flushed")).await.unwrap();
    second.flush().await.unwrap();
    second.transact(&put(3, 3, "above the root")).await.unwrap();

    let (third, won) = fail_over(&cell, &log, WriterKey([2; 32]), WriterKey([3; 32])).await;
    assert_eq!(won.tail, vec![won_segment_before(&log, &won.segment).await], "the walk stops at the segment the root object lies in");
    assert!(matches!(won.root.decode().unwrap(), ColdRoot::Root(_)));
    assert_eq!(super::visible_docs(&third).await, 3);
}

/// The segment `segment`'s genesis continues.
async fn won_segment_before(log: &MemoryLog, segment: &SegmentRef) -> SegmentRef {
    log.as_writer(KEY).predecessor(segment).await.unwrap().expect("the segment continues another")
}

#[tokio::test]
async fn a_write_acknowledged_after_the_last_flush_survives_a_planned_move() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.transact(&put(1, 1, "flushed")).await.unwrap();
    first.flush().await.unwrap();
    let acknowledged = first.transact(&put(2, 2, "after the flush")).await.unwrap();

    // The writer hands its database to another node: it fences its segment, and the next writer seals at once.
    let next = log.as_writer(WriterKey([2; 32]));
    let version = first.head_version().unwrap();
    let committed = handle.query(&segment(&handle).await).await.unwrap().commit;
    assert_eq!(first.fence_for_move().await.unwrap(), committed);
    assert!(first.transact(&put(3, 3, "after the move")).await.is_err(), "the old writer has withdrawn");
    let moved = next.seal(db(), version, Next::Hot { writer: WriterKey([2; 32]) }).await.unwrap();
    let won = Won::failover(Arc::new(next), cell.store.as_ref(), db(), moved).await.unwrap();
    assert_eq!(won.tail.len(), 1, "the old writer's last segment is the tail above its root");
    let mut second = residence(&cell).await;
    second.open_writer(won).await.unwrap();

    assert_eq!(second.head().cut().basis, acknowledged.basis);
    assert_eq!(super::visible_docs(&second).await, 2);
}

#[tokio::test]
async fn a_loss_successor_carries_its_marker_and_a_loss_link_that_outlives_its_birth_root() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "before the loss")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked.clone()).await.unwrap();
    assert_eq!(cell.storage.newest_root(DATABASE).await.unwrap(), Some(parked.cold.clone()));
    let mut awake = wake(&cell, &handle, sealed).await;
    awake.transact(&put(2, 2, "flushed before the loss")).await.unwrap();
    awake.flush().await.unwrap();
    let newest = cell.storage.newest_root(DATABASE).await.unwrap().unwrap();
    assert!(newest.through > parked.cold.through, "a flush root above the parked one");
    let lost = handle.head(db()).await.unwrap();

    let successor = Uuid::from_u128(0x3001);
    let named = ParentRoot::continued(parent_ref(DATABASE), &handle, &lost.head).await.unwrap();
    let cold = cell.storage.scratch(DATABASE).await.unwrap().fork_lost(&named, &newest, successor).await.unwrap();
    let born = named.adopt_child(&handle, DbId(successor), cold.root.clone()).await.unwrap();
    let (parent, prev) = fork_basis(&born.head);
    assert_eq!(parent, parent_ref(DATABASE));
    assert_eq!((prev.root, prev.through, prev.chain), (root_digest(&parked.cold.root), parked.cold.through, parked.chain),
        "the successor's basis names the root the lost head continues");
    assert_eq!(born.head.recorded(), parked.cold.through, "the successor continues the lost history from that root");
    let woken = wake_db(&cell, &handle, successor).await;
    assert_eq!(woken.lost_parent(), Some(DATABASE));
    assert_eq!(cell.storage.loss_links([DATABASE]).await.unwrap(), [(DATABASE, successor)].into(),
        "the successor's manifest records its DeclaredLoss birth, and the lost database's lists it as a child");
    assert_eq!(super::visible_docs(&woken).await, 2, "the successor inherits the newest durable root, not the parked one");

    cell.store.delete(&crate::multi::roots::root_key(successor, Lsn(0)).unwrap()).await.unwrap();
    assert_eq!(cell.storage.loss_links([DATABASE]).await.unwrap(), [(DATABASE, successor)].into(),
        "the loss link outlives the successor's birth root, which retires like any other");
}

#[tokio::test]
async fn unflushed_bytes_count_what_no_flushed_root_holds() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    assert_eq!(writer.unflushed_bytes(), 0);
    writer.transact(&put(1, 1, "unflushed")).await.unwrap();
    let written = writer.unflushed_bytes();
    assert!(written > 0);
    writer.flush().await.unwrap();
    assert!(writer.unflushed_bytes() < written, "a flush absorbs what it wrote");
}

#[tokio::test]
async fn a_writer_whose_member_is_lost_reseals_onto_fresh_members_with_every_write() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    let acknowledged = first.transact(&put(1, 1, "before the reseal")).await.unwrap();
    assert!(!first.needs_reseal());
    log.lose_member(segment(&handle).await.id);
    assert!(first.needs_reseal());

    first.fence_for_move().await.unwrap();
    let won = Won::reseal(Arc::new(handle.clone()), cell.store.as_ref(), db()).await.unwrap();
    assert_eq!(won.tail.len(), 1, "the degraded segment is the tail above the empty root");
    let mut second = residence(&cell).await;
    second.open_writer(won).await.unwrap();
    assert_eq!(second.head().cut().basis, acknowledged.basis);
    second.transact(&put(2, 2, "after the reseal")).await.unwrap();
}

#[tokio::test]
async fn a_fork_as_of_a_time_records_the_parked_root_on_its_edge_and_its_settlement_closes_the_edge() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "before the cut")).await.unwrap();
    writer.flush().await.unwrap();
    let cut = writer.head().cut().system_time;
    writer.transact(&put(2, 2, "after the cut")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked).await.unwrap();
    let named = ParentRoot::parked(parent_ref(DATABASE), &sealed.head).unwrap();

    let mut parent = cell.storage.scratch(DATABASE).await.unwrap();
    let point = parent.cold_fork_point(&named, "copy", ForkFrom::AsOf(cut)).await.unwrap();
    assert_eq!(point.cap, Some(cut));
    assert_eq!(Lsn(point.at), named.prev.through, "the fork inherits the parked root");
    let edges = crate::domain::fork_edges(cell.store.as_ref(), DATABASE).await.unwrap();
    assert_eq!(edges["copy"].roots, [(point.at, point.root)], "the edge records the root its fork read");
    assert_eq!(parent.cold_fork_point(&named, "copy", ForkFrom::AsOf(cut)).await.unwrap().root, point.root, "a repeat keeps the edge");

    crate::close_fork_edge(&cell.storage, DATABASE, "copy").await.unwrap();
    assert!(crate::domain::fork_edges(cell.store.as_ref(), DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_awake_parents_fork_at_a_cut_in_its_unflushed_tail_flushes_without_parking_and_reads_the_parent_at_the_cut() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "before the cut")).await.unwrap();
    let cut = writer.head().cut().system_time;
    writer.transact(&put(2, 2, "after the cut")).await.unwrap();
    let awake = handle.head(db()).await.unwrap();
    let named = ParentRoot::continued(parent_ref(DATABASE), &handle, &awake.head).await.unwrap();

    let point = writer.fork_root(&named, &CHILD.to_string(), ForkFrom::AsOf(cut)).await.unwrap();
    assert_eq!(point.cap, Some(cut));
    assert!(Lsn(point.at) > named.prev.through, "the child inherits a root flushed above the one its basis names");
    assert_eq!(handle.head(db()).await.unwrap(), awake, "the parent kept its segment: nothing parked it");
    writer.transact(&put(3, 3, "after the fork")).await.unwrap();

    let forked = point.cold(&named, crate::DEFAULT_HISTORY_WINDOW).unwrap();
    crate::multi::roots::put_birth_root(cell.store.as_ref(), CHILD, &forked).await.unwrap();
    let born = named.adopt_child(&handle, DbId(CHILD), forked.root.clone()).await.unwrap();
    assert_eq!(born.head.recorded(), named.prev.through, "the child's log continues after the root its basis names");
    let mut child = wake_db(&cell, &handle, CHILD).await;
    assert_eq!(super::visible_docs(&child).await, 1, "the child reads the parent as of the cut");
    assert!(child.tx_status(&[1; 16]).await.is_ok() && child.tx_status(&[2; 16]).await.is_err());
    child.transact(&put(4, 4, "the child's own")).await.unwrap();
    assert_eq!(super::visible_docs(&child).await, 2);
}

#[tokio::test]
async fn a_fork_at_a_past_cut_of_a_parked_parent_inherits_exactly_the_rows_at_or_below_the_cut() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let first = writer.transact(&put(1, 1, "before the cut")).await.unwrap();
    writer.flush().await.unwrap();
    let cut = writer.head().cut().system_time;
    writer.transact(&put(2, 2, "after the cut")).await.unwrap();
    writer.flush().await.unwrap();
    writer.transact(&put(3, 3, "at the park")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked).await.unwrap();
    let named = ParentRoot::parked(parent_ref(DATABASE), &sealed.head).unwrap();

    for (child, from) in [(CHILD, ForkFrom::AsOf(cut)), (super::SIBLING, ForkFrom::Position(first.basis.position()))] {
        let forked = cell.storage.scratch(DATABASE).await.unwrap()
            .fork_cold(&named, &child.to_string(), from, crate::DEFAULT_HISTORY_WINDOW).await.unwrap();
        crate::multi::roots::put_birth_root(cell.store.as_ref(), child, &forked).await.unwrap();
        named.adopt_child(&handle, DbId(child), forked.root.clone()).await.unwrap();
        let mut woken = wake_db(&cell, &handle, child).await;
        assert_eq!(super::visible_docs(&woken).await, 1, "{from:?} reads the parked root as of the cut");
        assert!(woken.tx_status(&[1; 16]).await.is_ok() && woken.tx_status(&[2; 16]).await.is_err());
    }
}

#[tokio::test]
async fn a_fork_below_the_parents_history_floor_is_refused_history_window() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    writer.transact(&put(1, 1, "below the floor")).await.unwrap();
    writer.flush().await.unwrap();
    let cut = writer.head().cut().system_time;
    cell.at(1_000_000);
    writer.transact(&put(2, 2, "above it")).await.unwrap();
    writer.flush().await.unwrap();
    assert!(writer.restorable_range().await.unwrap().from > cut, "the narrowed window put the floor above the cut");
    let awake = handle.head(db()).await.unwrap();
    let named = ParentRoot::continued(parent_ref(DATABASE), &handle, &awake.head).await.unwrap();

    let refused = writer.fork_root(&named, &CHILD.to_string(), ForkFrom::AsOf(cut)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/history-window");
}

/// Parks a database holding one flushed row and one more, and returns its sealed head.
async fn parked_with_two_rows(cell: &Cell, handle: &MemoryLogHandle, cold: Versioned) -> Versioned {
    let mut writer = wake(cell, handle, cold).await;
    writer.transact(&put(1, 1, "before the pass")).await.unwrap();
    writer.flush().await.unwrap();
    writer.transact(&put(2, 2, "added while the pass runs")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap()
}

/// Forks `CHILD` from `DATABASE`'s sealed head while a collection pass of `DATABASE` runs, collects everything once
/// the grace has passed, and wakes the child.
async fn fork_racing_a_pass(cell: &Cell, handle: &MemoryLogHandle, sealed: &Versioned) -> MultiDatabase {
    let named = ParentRoot::parked(parent_ref(DATABASE), &sealed.head).unwrap();
    let mut parent = cell.storage.scratch(DATABASE).await.unwrap();
    let child = CHILD.to_string();
    let (forked, pass) = futures::join!(
        parent.fork_cold(&named, &child, ForkFrom::Head, crate::DEFAULT_HISTORY_WINDOW),
        cell.storage.collect_db(DATABASE),
    );
    let forked = forked.unwrap();
    pass.unwrap();
    cell.at(10 + 60_000_005);
    super::collect_all(cell).await;

    crate::multi::roots::put_birth_root(cell.store.as_ref(), CHILD, &forked).await.unwrap();
    named.adopt_child(handle, DbId(CHILD), forked.root.clone()).await.unwrap();
    wake_db(cell, handle, CHILD).await
}

#[tokio::test]
async fn a_collection_pass_racing_a_fork_keeps_every_file_the_childs_root_names() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;

    let child = fork_racing_a_pass(&cell, &handle, &sealed).await;
    assert_eq!(super::visible_docs(&child).await, 2, "the files flushed before the pass and at the park are both there");
}

#[tokio::test]
async fn a_collection_pass_racing_a_fork_with_its_edge_but_no_root_yet_deletes_nothing_that_root_names() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let sealed = parked_with_two_rows(&cell, &handle, cold).await;
    let Head::Cold { root, through, last_masking, .. } = sealed.head.clone() else { panic!("parked") };
    let ColdRoot::Root(parked) = (ColdImage { root, through, last_masking }).decode().unwrap() else { panic!("a parked root") };
    let newest = Some((parked.root_publish.through.0, parked.root_publish.root));
    crate::domain::open_edge(cell.store.as_ref(), DATABASE, &CHILD.to_string(), 0, newest).await.unwrap();
    let pending = &crate::domain::fork_edges(cell.store.as_ref(), DATABASE).await.unwrap()[&CHILD.to_string()];
    assert!(pending.roots.is_empty(), "the edge is pending");
    assert_eq!(pending.newest, newest, "and pins the parent's newest root by name");

    let child = fork_racing_a_pass(&cell, &handle, &sealed).await;
    assert_eq!(super::visible_docs(&child).await, 2);
}

#[tokio::test]
async fn a_fork_childs_birth_root_keeps_the_parents_root_through_a_collection_before_its_first_flush() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "inherited")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked.clone()).await.unwrap();
    fork_parked(&cell, &handle, DATABASE, &sealed, CHILD).await;
    crate::close_fork_edge(&cell.storage, DATABASE, &CHILD.to_string()).await.unwrap();

    // The parent moves on and nothing of its own names the root the child was born on.
    let mut writer = wake(&cell, &handle, sealed).await;
    writer.transact(&put(2, 2, "after the fork")).await.unwrap();
    writer.flush().await.unwrap();
    crate::domain::forget_roots(cell.store.as_ref(), DATABASE).await.unwrap();
    for db in [DATABASE, CHILD] {
        cell.storage.collect_db(db).await.unwrap();
    }

    let child = wake_db(&cell, &handle, CHILD).await;
    assert_eq!(super::visible_docs(&child).await, 1);
}

#[tokio::test]
async fn a_failover_from_a_flush_root_skips_the_publications_the_root_already_folds() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    first.transact(&put(1, 1, "flushed")).await.unwrap();
    first.flush().await.unwrap();
    first.transact(&put(2, 2, "above the root")).await.unwrap();

    // The root object names the flush's `FlushCut`; its `Publish` and `RootPublish` follow it in the tail.
    let (mut second, won) = fail_over(&cell, &log, KEY, WriterKey([2; 32])).await;
    assert!(matches!(won.root.decode().unwrap(), ColdRoot::Root(_)));
    assert_eq!(super::visible_docs(&second).await, 2);
    second.transact(&put(3, 3, "the successor's")).await.unwrap();
    second.flush().await.unwrap();

    let (third, _) = fail_over(&cell, &log, WriterKey([2; 32]), WriterKey([3; 32])).await;
    assert_eq!(super::visible_docs(&third).await, 3, "the successor's own publication is applied, not skipped");
}

async fn witnessed_lower(database: &MultiDatabase) -> rtdb_types::Timestamp {
    crate::WitnessSource::time_witness(database.witnessed.as_ref(), [0; 32]).await.unwrap().lower
}

#[tokio::test]
async fn a_keeper_whose_clock_runs_ahead_never_brings_an_after_t_action_forward() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    let fast = segment(&handle).await.members()[0].keeper;
    log.set_time(1_000_000);
    log.skew(fast, 3_600_000_000);
    writer.transact(&put(1, 1, "witnessed")).await.unwrap();

    // An action due an hour on is not yet due: the quorum's slowest clock bounds now from below.
    assert_eq!(witnessed_lower(&writer).await, rtdb_types::Timestamp(1_000_000));
    assert!(witnessed_lower(&writer).await < rtdb_types::Timestamp(1_000_000 + 3_600_000_000));
}

#[tokio::test]
async fn the_witnessed_interval_a_writer_folded_survives_replay_into_its_successor() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(1_000);
    first.transact(&put(1, 1, "witnessed at 1000")).await.unwrap();
    log.set_time(2_000);
    first.transact(&put(2, 2, "folds 1000")).await.unwrap();

    // The keepers' clocks fall back; the successor's appends cannot take back what the log already folded.
    log.set_time(500);
    let (second, _) = fail_over(&cell, &log, KEY, WriterKey([2; 32])).await;
    assert_eq!(second.state().witnessed.as_ref().map(|witness| witness.lo), Some(1_000));
    assert_eq!(witnessed_lower(&second).await, rtdb_types::Timestamp(1_000));
}

#[tokio::test]
async fn a_waker_whose_segment_expired_before_its_first_append_reseals_and_commits() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let Head::Cold { root, through, last_masking, .. } = cold.head.clone() else { panic!("born Cold") };
    let sealed = handle.seal(db(), cold.version, Next::Hot { writer: KEY }).await.unwrap();
    let segment = sealed.head.segment().unwrap();

    // The waker paused past the keepers' expiry of its empty segment.
    log.expire(segment.id);
    let mut paused = residence(&cell).await;
    let won = Won {
        log: Arc::new(handle.clone()), db: db(), version: sealed.version, segment,
        root: ColdImage { root, through, last_masking }, tail: Vec::new(),
    };
    let refused = match paused.open_writer(won).await {
        Ok(_) => paused.transact(&put(1, 1, "after the pause")).await.map(|_| ()),
        Err(error) => Err(error),
    };
    assert!(refused.is_err(), "the first append finds the tombstone");
    assert!(paused.needs_reseal());

    let won = Won::reseal(Arc::new(handle.clone()), cell.store.as_ref(), db()).await.unwrap();
    let mut resealed = residence(&cell).await;
    resealed.open_writer(won).await.unwrap();
    resealed.transact(&put(1, 1, "after the reseal")).await.unwrap();
    assert_eq!(super::visible_docs(&resealed).await, 1);
}

fn before(key: u8, id: i64, deadline: i64) -> Transact {
    let mut timed = put(key, id, "before the deadline");
    timed.window.before = Some(rtdb_types::Timestamp(deadline));
    timed
}

#[tokio::test]
async fn a_before_t_write_whose_own_witness_is_late_is_refused_and_replay_agrees() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(2_000);
    let _ = first.transact(&before(1, 1, 1_500)).await;
    assert_eq!(super::visible_docs(&first).await, 0);

    let (second, _) = fail_over(&cell, &log, KEY, WriterKey([2; 32])).await;
    assert_eq!(super::visible_docs(&second).await, 0, "replay voids it on the same folded witness");
}

#[tokio::test]
async fn an_applied_before_t_write_is_backed_by_its_folded_witness_through_replay() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(1_000);
    first.transact(&before(1, 1, 1_500)).await.unwrap();
    assert_eq!(super::visible_docs(&first).await, 1);
    assert!(first.state().witnessed.as_ref().is_some_and(|witness| witness.hi < 1_500), "the terminal folded the original's witness");

    log.set_time(5_000);
    let (second, _) = fail_over(&cell, &log, KEY, WriterKey([2; 32])).await;
    assert_eq!(super::visible_docs(&second).await, 1);
}

#[tokio::test]
async fn a_before_t_write_whose_writer_dies_before_its_terminal_is_absent_then_void_after_failover() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(1_000);
    // The original commits; the keepers stop answering before its terminal, whose header would fold the witness.
    log.limit_appends(KEY, 2);
    assert!(first.transact(&before(1, 1, 1_500)).await.is_err());
    assert_eq!(super::visible_docs(&first).await, 0, "between the write and its witness the effect is pending, so absent");

    let (second, _) = fail_over(&cell, &log, KEY, WriterKey([2; 32])).await;
    assert_eq!(super::visible_docs(&second).await, 0, "with no folded witness the write is void");
}

#[tokio::test]
async fn a_beacon_folds_the_newest_witness_when_no_write_follows() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut first = wake(&cell, &handle, cold).await;
    log.set_time(1_000);
    first.transact(&put(1, 1, "witnessed at 1000")).await.unwrap();
    assert!(first.witness_beacon_due(std::time::Duration::ZERO));
    log.set_time(3_000);
    first.witness_beacon().await.unwrap();

    let (second, _) = fail_over(&cell, &log, KEY, WriterKey([2; 32])).await;
    assert_eq!(second.state().witnessed.as_ref().map(|witness| witness.lo), Some(1_000), "the beacon carried it");
}

#[tokio::test]
async fn a_fork_with_a_birth_window_out_of_bounds_is_refused_before_its_edge_opens() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "parent")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked.clone()).await.unwrap();

    let named = ParentRoot::parked(parent_ref(DATABASE), &sealed.head).unwrap();
    let mut parent = cell.storage.scratch(DATABASE).await.unwrap();
    for window in [Duration::ZERO, crate::MAX_HISTORY_WINDOW + Duration::from_micros(1)] {
        let refused = parent.fork_cold(&named, "child", ForkFrom::Head, window).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.multi/history-window");
    }
    assert!(!crate::domain::fork_edges(cell.store.as_ref(), DATABASE).await.unwrap().contains_key("child"),
        "nothing was written for the refused child");
}

#[tokio::test]
async fn a_root_written_whose_publish_never_commits_does_not_advance_the_trim() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    for key in 1..=2 {
        writer.transact(&put(key, i64::from(key), "published")).await.unwrap();
        writer.flush().await.unwrap().expect("live rows are due");
    }
    let newest = writer.state().root_publishes.clone().unwrap().1;
    let root_published = crate::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().expect("a root").through;

    writer.transact(&put(3, 3, "unpublished")).await.unwrap();
    log.limit_appends(KEY, 2);
    writer.flush().await.expect_err("the crash: the cut's FlushCut and Publish records commit, its RootPublish does not");
    let orphan = crate::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().expect("a root").through;
    assert!(orphan > root_published, "the root object was written ahead of its RootPublish");

    let page = handle.read(&segment(&handle).await, newest.at, 1).await
        .expect("the newest committed RootPublish is still in the log: no trim went past it");
    assert_eq!(page.records.first().map(|(at, _)| *at), Some(newest.at));
}

#[tokio::test]
async fn recovery_from_the_newest_root_never_asks_for_a_day_the_epoch_trim_passed() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    log.seal_at_rest(cell.epochs.clone());
    let (handle, cold) = born(&log).await;
    let mut writer = wake(&cell, &handle, cold).await;
    writer.transact(&put(1, 1, "day zero")).await.unwrap();
    writer.flush().await.unwrap();

    let day = i64::try_from(super::super::flush::EPOCH.as_micros()).unwrap();
    cell.at(10 + day);
    log.set_time(10 + day);
    writer.transact(&put(2, 2, "day one")).await.unwrap();
    writer.flush().await.unwrap();
    assert_eq!(handle.oldest_epoch_held(segment(&handle).await.id), Some(1), "the epoch trim passed every record of day zero");

    cell.epochs.forget_epoch("memory", "memory", 0).await.unwrap();
    log.forget_epoch(0);
    cell.db_log_keys.take_asked();
    log.take_days_read();

    let (recovered, _) = fail_over(&cell, &log, KEY, WriterKey([2; 32])).await;
    assert_eq!(super::visible_docs(&recovered).await, 2, "both days' writes survive in the newest root and the log above it");
    let (read, punctured) = log.take_days_read();
    assert!(!cell.db_log_keys.take_asked().contains(&0), "recovery asked the log for the forgotten day's key");
    assert!(!read.contains(&0), "recovery read a log record of the forgotten day");
    assert!(punctured.is_empty(), "recovery met a punctured day: {punctured:?}");
}

/// A `Cold` or `End` whose basis certificate keeps one reply: a minority, which only a declared loss may record.
fn forged_minority(mut head: Head) -> Head {
    if let Head::Cold { basis: RootBasis::Segment { certificate, .. }, .. }
    | Head::End { basis: RootBasis::Segment { certificate, .. }, .. } = &mut head
    {
        certificate.replies.truncate(1);
    }
    head
}

/// A `Cold` or `End` stripped of the basis its seal recorded: an `Empty` one, which admits only position zero.
fn stripped(mut head: Head) -> Head {
    if let Head::Cold { basis, .. } | Head::End { basis, .. } = &mut head {
        *basis = RootBasis::Empty;
    }
    head
}

/// A `Cold` or `End` whose basis names another segment's end than the one it records.
fn mismatched(mut head: Head) -> Head {
    if let Head::Cold { basis: RootBasis::Segment { end, .. }, .. } | Head::End { basis: RootBasis::Segment { end, .. }, .. } = &mut head {
        *end = Lsn(end.0 + 1);
    }
    head
}

/// A register whose head and settled fresh reads come back through `forge`, as a writer of the register could leave
/// them: its compare-and-set never inspects the value it installs.
struct Forged {
    inner: MemoryLogHandle,
    forge: fn(Head) -> Head,
}

impl Log for Forged {
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        Box::pin(async move {
            let mut read = self.inner.head(db).await?;
            read.head = (self.forge)(read.head);
            Ok(read)
        })
    }
    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>> {
        Box::pin(async move {
            Ok(match self.inner.fresh(db).await? {
                Fresh::Settled(mut read) => {
                    read.head = (self.forge)(read.head);
                    Fresh::Settled(read)
                }
                hot => hot,
            })
        })
    }
    fn create(&self, db: DbId, root: bytes::Bytes) -> BoxFuture<'_, LogResult<Versioned>> { self.inner.create(db, root) }
    fn adopt(&self, db: DbId, root: bytes::Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>
    {
        self.inner.adopt(db, root, through, chain, basis, last_masking, after)
    }
    fn verifier(&self) -> &dyn IdentityVerifier { self.inner.verifier() }
    fn seal_floor(&self, db: DbId) -> BoxFuture<'_, LogResult<()>> { self.inner.seal_floor(db) }
    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> { self.inner.seal(db, expected, next) }
    fn reseal(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> { self.inner.reseal(db) }
    fn limits(&self) -> Option<LogLimits> { self.inner.limits() }
    fn needs_reseal(&self, segment: SegmentId) -> bool { self.inner.needs_reseal(segment) }
    fn oldest_epoch_held(&self, segment: SegmentId) -> Option<u32> { self.inner.oldest_epoch_held(segment) }
    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<DbLogRecord>) -> BoxFuture<'a, LogResult<Appended>> {
        self.inner.append(segment, at, records)
    }
    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>> { self.inner.query(segment) }
    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>> {
        self.inner.genesis(segment, members)
    }
    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>> {
        self.inner.predecessor(segment)
    }
    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>> {
        self.inner.read(segment, from, max)
    }
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>> { self.inner.fence(segment) }
    fn trim<'a>(&'a self, segment: &'a SegmentRef, through: Lsn) -> BoxFuture<'a, LogResult<()>> { self.inner.trim(segment, through) }
    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<()>> { self.inner.drop_segment(segment) }
}

/// A database parked on a quorum's certificate, and the head that records it.
async fn parked_on_a_quorum(cell: &Cell, log: &MemoryLog) -> (MemoryLogHandle, Versioned) {
    let (handle, cold) = born(log).await;
    let mut writer = wake(cell, &handle, cold).await;
    writer.transact(&put(1, 1, "parked")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked).await.unwrap();
    assert!(matches!(sealed.head, Head::Cold { basis: RootBasis::Segment { .. }, .. }), "a park records the segment it sealed");
    (handle, sealed)
}

#[tokio::test]
async fn a_parked_head_passes_the_check_until_its_certificate_is_short_of_a_quorum() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    assert_eq!(crate::checked_head(&sealed.head, handle.verifier()), Ok(()));
    assert_eq!(crate::checked_head(&forged_minority(sealed.head), handle.verifier()).unwrap_err().code, crate::FENCE_CERTIFICATE,
        "a one-reply certificate on a Cold that declares no loss");
}

#[tokio::test]
async fn a_head_stripped_of_its_basis_or_on_a_mismatched_one_is_refused() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    assert_eq!(crate::checked_head(&stripped(sealed.head.clone()), handle.verifier()).unwrap_err().code, crate::FENCE_CERTIFICATE);
    assert_eq!(crate::checked_head(&mismatched(sealed.head), handle.verifier()).unwrap_err().code, crate::FENCE_CERTIFICATE);
    let forged = crate::FreshProbe::new(Arc::new(Forged { inner: handle, forge: stripped }), db());
    assert_eq!(forged.cut().await.unwrap_err().code, crate::FENCE_CERTIFICATE, "a fresh read settled on a stripped head");
}

#[tokio::test]
async fn a_head_signed_by_identities_the_cell_ca_did_not_issue_is_refused() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    let other = MemoryLog::default();
    assert_eq!(crate::checked_head(&sealed.head, other.identities().as_ref()).unwrap_err().code, crate::FENCE_CERTIFICATE);
    assert_eq!(crate::checked_head(&sealed.head, handle.verifier()), Ok(()));
}

#[tokio::test]
async fn a_cold_restore_of_a_head_on_a_minority_certificate_is_refused_before_its_seal() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, sealed) = parked_on_a_quorum(&cell, &log).await;
    let forged = Forged { inner: handle.clone(), forge: forged_minority };
    let mut restorer = cell.storage.scratch(DATABASE).await.unwrap();
    let refused = restorer.restore_cold(&forged, db(), Timestamp(0)).await.unwrap_err();
    assert_eq!(refused.code, crate::FENCE_CERTIFICATE);
    assert_eq!(handle.head(db()).await.unwrap(), sealed, "nothing was sealed");
}

#[tokio::test]
async fn a_fresh_read_settled_on_a_minority_certificate_is_refused() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, _) = parked_on_a_quorum(&cell, &log).await;
    assert!(matches!(crate::FreshProbe::new(Arc::new(handle.clone()), db()).cut().await.unwrap(), crate::FreshCut::Cold { .. }));
    let forged = crate::FreshProbe::new(Arc::new(Forged { inner: handle, forge: forged_minority }), db());
    assert_eq!(forged.cut().await.unwrap_err().code, crate::FENCE_CERTIFICATE);
}
