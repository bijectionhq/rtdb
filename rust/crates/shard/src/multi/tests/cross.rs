//! Home's side of a cross-shard transaction (SHARD-v2 §4): the framed grant, the coordinator's `Xact` in its own
//! database, each other participant's copy appended in its own stream in order, the participants held until their copies
//! land, and the installed end deciding a transaction its coordinator never decided (X7).

use std::{collections::BTreeSet, time::Duration};

use rtdb_format::log_record::shard::{CopyKind, HolderSlots, Share, ShareKind, XactOutcome};

use super::*;

const PARTICIPANT: ShardId = ShardId(1);
const TRANSACTION: [u8; 32] = [8; 32];

#[tokio::test]
async fn r87_xact_take_parks_before_granting_a_quiescing_resting_or_gated_owner() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    let request = XactAsk { guards: BTreeSet::new(),
        vector_seen: 0, span: None, joined: Vec::new(),
        shard: ShardId::HOME, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH,
        globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION, participants: BTreeSet::from([ShardId::HOME, PARTICIPANT]), scoped: None,
    };

    let mut arm = ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH);
    arm.asks[0].global = true;
    let armed = database.home.grant(arm).await.unwrap().grants[0].version;
    let deferred = database.home.grant_xact(request.clone()).await.unwrap_err();
    assert_eq!(deferred.code, crate::errors::TAKE_DEFERRED);
    assert_eq!(deferred.context.get("shard"), Some(&PARTICIPANT.0.into()));
    database.home.submit(FrameBatch {
        terms: Default::default(), shard: ShardId::HOME, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH,
        released: vec![armed], frames: Vec::new(),
    }).await.unwrap();

    database.home.quiesce_owner_intake(std::iter::once(PARTICIPANT));
    assert_eq!(database.home.grant_xact(request.clone()).await.unwrap_err().code, crate::errors::TAKE_DEFERRED);
    database.home.rest_owner_intake(PARTICIPANT);
    assert_eq!(database.home.grant_xact(request.clone()).await.unwrap_err().code, crate::errors::TAKE_DEFERRED);
    database.home.resume_owner_intake(PARTICIPANT);
    assert_eq!(database.home.grant_xact(request).await.unwrap().grants[0].version, Version(armed.0 + 1));
}

#[tokio::test]
async fn r87_xact_take_parks_on_a_quiescing_or_resting_guard_without_holding_it() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    let mut arm = ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH);
    arm.asks[0].global = true;
    let armed = database.home.grant(arm).await.unwrap().grants[0].version;
    let request = XactAsk {
        guards: BTreeSet::from([PARTICIPANT]),
        vector_seen: 0, span: None, joined: Vec::new(),
        shard: ShardId::HOME, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH,
        globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION, participants: BTreeSet::from([ShardId::HOME]), scoped: None,
    };

    let mut pushed = database.home.pushed();
    database.home.quiesce_owner_intake(std::iter::once(PARTICIPANT));
    for _ in 0..2 {
        let deferred = database.home.grant_xact(request.clone()).await.unwrap_err();
        assert_eq!(deferred.code, crate::errors::TAKE_DEFERRED);
        assert_eq!(deferred.context.get("shard"), Some(&PARTICIPANT.0.into()));
        database.home.rest_owner_intake(PARTICIPANT);
    }

    pushed.borrow_and_update();
    database.home.resume_owner_intake(PARTICIPANT);
    assert!(pushed.has_changed().unwrap());
    let take = database.home.grant_xact(request).await.unwrap();
    assert_eq!(take.grants[0].version, Version(armed.0 + 1));
    assert!(database.home.loss_holder_debt().is_empty());
}

#[tokio::test]
async fn x22_guard_can_take_a_later_version_without_owing_a_mark_entry() {
    let database = Database::new();
    let guard = ShardId(2);
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], guard, 1).await.unwrap();
    let grant = database.home.grant_xact(XactAsk {
        guards: BTreeSet::from([guard]), vector_seen: 0, span: None, joined: Vec::new(),
        shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION, participants: BTreeSet::from([ShardId::HOME, PARTICIPANT]), scoped: None,
    }).await.unwrap().grants[0];

    let owed = database.home.loss_holder_debt();
    assert!(owed.iter().any(|debt| debt.v == grant.version && debt.holder == ShardId::HOME));
    assert!(!owed.iter().any(|debt| debt.holder == guard));
    let granted = database.home.grant(ask(guard, 1, HOME_EPOCH)).await.unwrap();
    assert!(granted.grants[0].version > grant.terminal.unwrap());
}

/// The slots Home's take reserved for each holder of a framed grant, as its `Granted` reply carries them (R87 X1-S).
type Holders = std::collections::BTreeMap<ShardId, HolderSlots>;

/// The role a share of `holder` carries in an `Xact` (X.37.1): a Holder at exactly the slots Home's take reserved for it.
fn holder(holders: &Holders, holder: ShardId) -> ShareKind {
    ShareKind::Holder(*holders.get(&holder).expect("Home's take reserved slots for every holder"))
}

/// A database whose shard 1 owns the second quarter, and the transaction shard 1 coordinates over itself and home.
async fn opened() -> (Database, ShardGrant, Holders) {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    granted(database).await
}

/// The transaction shard 1 coordinates over itself and home, granted through its own port, with the slots Home's take
/// reserved for its holder.
async fn granted(database: Database) -> (Database, ShardGrant, Holders) {
    let ask = XactAsk { guards: BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
        shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION,
        participants: BTreeSet::from([ShardId::HOME, PARTICIPANT]),
        scoped: None,
    };
    let granted = database.port(PARTICIPANT).await.grant_xact(ask).await.unwrap();
    let [grant] = granted.grants.as_slice() else { panic!("one grant") };
    let grant = *grant;
    (database, grant, granted.holders)
}

#[tokio::test]
async fn span_orders_coverage_and_releases_a_principal_at_the_decision() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    let turn = database.home.admit_span([1; 32]).unwrap();
    let other = database.home.admit_span([2; 32]).unwrap();
    let ordinary = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap();
    let released = ordinary.grants.iter().map(|grant| grant.version).collect();
    database.home.submit(FrameBatch {
        terms: Default::default(), shard: ShardId::HOME, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH,
        released, frames: Vec::new(),
    }).await.unwrap();

    let mut request = XactAsk { guards: BTreeSet::new(),
        vector_seen: 0,
        span: Some(turn.grant()), joined: Vec::new(),
        shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION, participants: BTreeSet::from([PARTICIPANT]), scoped: None,
    };
    let port = database.port(PARTICIPANT).await;
    assert!(crate::is_stale(&port.grant_xact(request.clone()).await.unwrap_err()));
    request.participants.insert(ShardId::HOME);
    let granted = port.grant_xact(request).await.unwrap();
    let grant = granted.grants[0];
    database.home.xact_ready(grant.version).await.unwrap();
    assert_eq!(database.home.admit_span([1; 32]).unwrap_err().code, crate::errors::SPAN_BUSY);
    submit_xact(&database, grant, xact_of(grant, &granted.holders, TRANSACTION, XactOutcome::Refuse, Vec::new(), Vec::new())).await.unwrap().unwrap();
    assert_ne!(database.home.admit_span([1; 32]).unwrap().grant(), turn.grant());
    assert_eq!(other.grant().principal, [2; 32]);
    assert_eq!(turn.grant().principal, [1; 32]);
}

#[tokio::test]
async fn span_different_principals_take_concurrently_at_different_coordinators() {
    let database = Database::new();
    let second = ShardId(2);
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], second, 1).await.unwrap();

    let ask = |shard, turn, guards| XactAsk {
        guards, vector_seen: 0, span: Some(turn), joined: Vec::new(), shard, epoch: 1, home_epoch: HOME_EPOCH,
        globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION, participants: BTreeSet::from([shard]), scoped: None,
    };
    let a = database.home.admit_span([1; 32]).unwrap();
    let b = database.home.admit_span([2; 32]).unwrap();
    let first = database.home.grant_xact(ask(PARTICIPANT, a.grant(), BTreeSet::from([ShardId::HOME, second])))
        .await.unwrap().grants[0];
    let later = database.home.grant_xact(ask(second, b.grant(), BTreeSet::from([ShardId::HOME, PARTICIPANT])))
        .await.unwrap().grants[0];
    assert!(later.version > first.terminal.unwrap());
    assert_eq!(database.home.admit_span([1; 32]).unwrap_err().code, crate::errors::SPAN_BUSY);
    assert_eq!(database.home.admit_span([2; 32]).unwrap_err().code, crate::errors::SPAN_BUSY);
}

/// The cross-shard records the database's logs hold (home's, and each shard's own), as `(stream, version, record)`.
fn cross_frames(database: &Database) -> Vec<(u32, Version, ShardRecord)> {
    let logs = std::iter::once((0, database.log.frames())).chain((1..4).map(|shard| (shard, database.own_frames(ShardId(shard)))));
    let mut frames = Vec::new();
    for (stream, logged) in logs {
        for (lsn, frame) in logged {
            let at = frame.version(lsn).unwrap();
            if let Record::Shard(record @ (ShardRecord::Xact { .. } | ShardRecord::Copy { .. } | ShardRecord::Held { .. })) = frame.record {
                frames.push((stream, at, record));
            }
        }
    }
    frames
}

/// An `Xact` of the transaction at `grant`, naming home, a Holder at the slots `holders` carries for it, and the
/// coordinator, with the writes `home` and `own`.
fn xact_of(grant: ShardGrant, holders: &Holders, transaction: [u8; 32], outcome: XactOutcome, home: Vec<u8>, own: Vec<u8>) -> Record {
    Record::Shard(ShardRecord::Xact {
        v: grant.version.0, transaction, coordinator: PARTICIPANT, outcome,
        writes: vec![
            Share { kind: holder(holders, ShardId::HOME), hold: None, shard: ShardId::HOME, payload: home, sections: Vec::new() },
            Share { kind: ShareKind::Coordinator, hold: None, shard: PARTICIPANT, payload: own, sections: Vec::new() },
        ],
        scoped: None,
    })
}

async fn submit_xact(database: &Database, grant: ShardGrant, record: Record) -> Result<Option<Bound>> {
    database.port(PARTICIPANT).await.submit(FrameBatch {
        terms: Default::default(), shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(grant.terminal.unwrap(), record)],
    }).await
}

async fn commit(database: &Database, grant: ShardGrant, holders: &Holders) -> Result<Option<Bound>> {
    submit_xact(database, grant, xact_of(grant, holders, TRANSACTION, XactOutcome::Commit, vec![1, 2], Vec::new())).await
}

#[tokio::test]
async fn a_place_waits_for_the_copy_of_a_transaction_that_holds_home() {
    let (database, grant, holders) = opened().await;
    let v = grant.version;
    database.home.xact_ready(v).await.unwrap();

    let home = Arc::clone(&database.home);
    let placing = tokio::spawn(async move { home.place(vec![quarter(0x80)], ShardId(2), 1).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!placing.is_finished(), "a placement change lands after the transaction's copy, never inside it");
    assert!(cross_frames(&database).iter().all(|(_, _, record)| !matches!(record, ShardRecord::Copy { .. })), "no copy lands before the Xact");

    commit(&database, grant, &holders).await.unwrap().unwrap();
    assert_eq!(database.home.xact_end(v).await.unwrap(), XactEnd::Commit);
    let placed = tokio::time::timeout(Duration::from_secs(5), placing).await.expect("the Place proceeds once the copy lands").unwrap().unwrap();
    assert!(placed.through > v, "the Place takes a version above the transaction's copy");
}

/// SHARD-v2 §1 A20: a gating global's append waits until every `Xact` below its version is decided.
#[tokio::test]
async fn a_gating_global_appends_only_after_every_xact_below_it_is_decided() {
    let (database, grant, holders) = opened().await;
    database.home.xact_ready(grant.version).await.unwrap();
    let home = Arc::clone(&database.home);
    home.bar_owner_epoch(PARTICIPANT, 1).await.unwrap();
    let fencing = tokio::spawn(async move { home.fence(PARTICIPANT, 1, None).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!fencing.is_finished(), "the global waits for the Xact below it");
    commit(&database, grant, &holders).await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(5), fencing).await.expect("the global lands once the Xact is decided").unwrap().unwrap();
}

#[tokio::test]
async fn a_transaction_covers_both_versions_and_holds_each_participant_until_its_copy_lands() {
    let (database, grant, holders) = opened().await;
    let v = grant.version;
    assert_eq!(grant.terminal, Some(Version(v.0 + 1)), "a transaction takes (v, v + 1)");
    database.home.xact_ready(v).await.unwrap();
    // R87 X.19, X1-D: home, the one holder, acknowledges by its durable `Held` below v; nothing else lands before the decision.
    let before: Vec<(u32, ShardRecord)> = cross_frames(&database).into_iter().map(|(stream, at, record)| {
        assert!(at < v, "the Held lies at its reserved slot below v");
        (stream, record)
    }).collect();
    assert!(matches!(&before[..], [(0, ShardRecord::Held { v: named, .. })] if *named == v.0),
        "only home's Held lands before the decision: {before:?}");
    assert!(!database.home.completeness(ShardId::HOME, v).await.unwrap(), "a participant is incomplete through v until its copy");
    assert!(!database.home.complete_through(PARTICIPANT, v));

    let held = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap_err();
    assert_eq!(held.code, crate::errors::HELD_BEHIND);
    assert_eq!(held.context.get("version"), Some(&v.0.into()));

    commit(&database, grant, &holders).await.unwrap().unwrap();
    assert_eq!(database.home.xact_end(v).await.unwrap(), XactEnd::Commit);
    let frames = cross_frames(&database);
    assert!(frames.iter().any(|(stream, at, record)| *stream == PARTICIPANT.0 && *at == Version(v.0 + 1)
        && matches!(record, ShardRecord::Xact { v: named, outcome: XactOutcome::Commit, .. } if *named == v.0)),
        "the coordinator's stream holds the Xact at v + 1");
    let copies: Vec<(u32, ShardRecord)> = frames.into_iter().filter(|(_, at, _)| *at > Version(v.0 + 1))
        .map(|(stream, _, record)| (stream, record)).collect();
    assert_eq!(copies, vec![(0, ShardRecord::Copy { v: v.0, kind: CopyKind::Xact { share: vec![1, 2], sections: Vec::new() } })],
        "home copies its share, and the coordinator's Xact is its own copy");
    super::executor::assert_held_and_terminal_per_holder(&cross_frames(&database), v.0, &[0]);
    assert!(database.home.completeness(ShardId::HOME, v).await.unwrap());

    let granted = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap();
    assert!(granted.grants[0].version > v);
    assert!(granted.stream.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Copy { v: named, .. }) if *named == v.0)),
        "the grant ships home's own copy to fold before it decides");
}

/// X3: the record always lands, and a `Refuse` is copied by every participant.
#[tokio::test]
async fn a_refuse_is_copied_by_every_participant() {
    let (database, grant, holders) = opened().await;
    let v = grant.version;
    submit_xact(&database, grant, xact_of(grant, &holders, TRANSACTION, XactOutcome::Refuse, Vec::new(), Vec::new())).await.unwrap().unwrap();
    assert_eq!(database.home.xact_end(v).await.unwrap(), XactEnd::Refuse);
    database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap();
    assert!(cross_frames(&database).iter().any(|(stream, _, record)| *stream == 0
        && matches!(record, ShardRecord::Copy { v: named, kind: CopyKind::Refuse } if *named == v.0)), "home writes a Refuse copy");
    super::executor::assert_held_and_terminal_per_holder(&cross_frames(&database), v.0, &[0]);
}

/// A `Refuse` carries no writes.
#[tokio::test]
async fn a_refuse_carrying_writes_is_refused_stale() {
    let (database, grant, holders) = opened().await;
    let with_writes = xact_of(grant, &holders, TRANSACTION, XactOutcome::Refuse, vec![1], Vec::new());
    assert_eq!(submit_xact(&database, grant, with_writes).await.unwrap_err().code, crate::errors::SHARD_STALE);
}

#[tokio::test]
async fn an_xact_from_another_shard_or_epoch_or_transaction_is_refused_stale_and_no_writer_appends_a_copy() {
    let (database, grant, holders) = opened().await;
    database.home.xact_ready(grant.version).await.unwrap();
    let foreign = submit_xact(&database, grant, xact_of(grant, &holders, [9; 32], XactOutcome::Refuse, Vec::new(), Vec::new())).await.unwrap_err();
    assert_eq!(foreign.code, crate::errors::SHARD_STALE, "an Xact names its transaction");
    let copy = database.port(PARTICIPANT).await.submit(FrameBatch {
        terms: Default::default(), shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(grant.terminal.unwrap(), Record::Shard(ShardRecord::Copy { v: grant.version.0, kind: CopyKind::Void }))],
    }).await.unwrap_err();
    assert_eq!(copy.code, crate::errors::SHARD_STALE, "no writer appends a participant's copy");
    let partial = Record::Shard(ShardRecord::Xact {
        v: grant.version.0, transaction: TRANSACTION, coordinator: PARTICIPANT, outcome: XactOutcome::Commit,
        writes: vec![Share { kind: ShareKind::Coordinator, hold: None, shard: PARTICIPANT, payload: Vec::new(), sections: Vec::new() }],
        scoped: None,
    });
    assert_eq!(submit_xact(&database, grant, partial).await.unwrap_err().code, crate::errors::SHARD_STALE, "an Xact names every participant");
}

/// X7: the coordinator's installed end decides. A fence of its epoch with no `Xact` in the log voids the transaction
/// on every participant, which write a `Void` copy, and its late `Xact` is refused.
#[tokio::test]
async fn a_fenced_coordinator_s_undecided_transaction_is_voided_on_every_participant() {
    let (database, grant, holders) = opened().await;
    database.home.xact_ready(grant.version).await.unwrap();
    database.home.bar_owner_epoch(PARTICIPANT, 1).await.unwrap();
    database.home.fence(PARTICIPANT, 1, None).await.unwrap();
    assert_eq!(database.home.xact_end(grant.version).await.unwrap(), XactEnd::Void);
    // The coordinator's port appends the `Void` copy home owes it, as its idle lane does.
    database.port(PARTICIPANT).await.forwarded(PARTICIPANT, Version(0), Version(0)).await.unwrap();
    database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap();
    let voids: Vec<u32> = cross_frames(&database).into_iter()
        .filter(|(_, _, record)| matches!(record, ShardRecord::Copy { v, kind: CopyKind::Void } if *v == grant.version.0))
        .map(|(stream, ..)| stream).collect();
    assert_eq!(voids.len(), 2, "the coordinator voids its own v too");
    let late = commit(&database, grant, &holders).await.unwrap_err();
    assert_eq!(late.code, crate::errors::SHARD_STALE, "no Xact of the fenced epoch lands after its fence");
}

/// A reseated home reads its open transactions from the Marks of its log (SHARD-v2 §3), and decides each by its coordinator's
/// own stream through the coordinator's installed end (X6, X7): one whose `Xact` the stream does not hold is voided, each
/// participant the Mark predicted and that has not copied it is owed its `Void` copy, and a participant's grant appends
/// it before it is granted.
#[tokio::test]
async fn a_reseated_home_voids_the_transactions_its_coordinators_stream_holds_no_xact_for() {
    let (database, grant, _) = opened().await;
    database.home.xact_ready(grant.version).await.unwrap();
    database.home.mark_through(grant.version).await.unwrap();
    let (resume, meta) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
    let epoch = WriterEpoch(database.home.home_epoch().0 + 1);
    let reseated = Home::resuming(Arc::clone(&database.log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), epoch, meta, resume).unwrap();
    assert!(!reseated.complete_through(ShardId::HOME, grant.version), "the Mark's prediction holds home until its copy: the transaction is not decided yet");
    database.own_port(PARTICIPANT).await.follow(Arc::clone(&reseated)).await.unwrap();
    reseated.resolve_resumed().await.unwrap();
    assert_eq!(reseated.xact_end(grant.version).await.unwrap(), XactEnd::Void);
    let granted = reseated.grant(ask(ShardId::HOME, epoch.0, epoch)).await.unwrap();
    assert!(granted.stream.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Copy { v, kind: CopyKind::Void }) if *v == grant.version.0)));
    assert!(reseated.complete_through(ShardId::HOME, grant.version));
}

/// A reseat does not void an `Xact` that sits only in its coordinator's own stream (SHARD-v2 §4 X7: it commits iff it is
/// durable there): home's log holds no record of it, and the reseated home reads it from the coordinator's database.
#[tokio::test]
async fn a_reseated_home_reads_an_xact_that_sits_only_in_its_coordinators_stream_and_does_not_void_it() {
    let (database, grant, holders) = opened().await;
    database.home.xact_ready(grant.version).await.unwrap();
    database.home.mark_through(grant.version).await.unwrap();
    commit(&database, grant, &holders).await.unwrap().unwrap();
    let (resume, meta) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
    let epoch = WriterEpoch(database.home.home_epoch().0 + 1);
    let reseated = Home::resuming(Arc::clone(&database.log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), epoch, meta, resume).unwrap();
    database.own_port(PARTICIPANT).await.follow(Arc::clone(&reseated)).await.unwrap();
    reseated.resolve_resumed().await.unwrap();
    assert_eq!(reseated.xact_end(grant.version).await.unwrap(), XactEnd::Commit, "the coordinator's stream holds the Xact");
    assert!(cross_frames(&database).iter().all(|(_, _, record)| !matches!(record, ShardRecord::Copy { kind: CopyKind::Void, .. })),
        "no participant is owed a Void copy of a committed transaction");
}

struct UnreadableCoordinator;

#[async_trait::async_trait]
impl HomeLog for UnreadableCoordinator {
    fn next(&self) -> logkeeper_contract::Lsn { unreachable!("the fixture only exposes a reader") }

    async fn append(&self, _: Vec<LoggedFrame>) -> Result<HomeAppended> {
        unreachable!("recovery only reads the coordinator's stream")
    }
}

#[tokio::test]
async fn an_unreadable_coordinator_keeps_its_xact_pending_until_its_decision_is_read() {
    let (database, grant, holders) = opened().await;
    database.home.mark_through(grant.version).await.unwrap();
    commit(&database, grant, &holders).await.unwrap().unwrap();
    let (resume, meta) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
    let epoch = WriterEpoch(database.home.home_epoch().0 + 1);
    let home = Home::resuming(
        Arc::clone(&database.log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), epoch,
        meta, resume,
    ).unwrap();

    home.resolve_resumed().await.unwrap();
    assert!(!home.complete_through(ShardId::HOME, grant.version));
    home.read_own_log(PARTICIPANT, Arc::new(UnreadableCoordinator));
    assert_eq!(home.resolve_resumed().await.unwrap_err().code, rtdb_writer::errors::SHARD_UNSUPPORTED);
    assert!(!home.complete_through(ShardId::HOME, grant.version));

    database.own_port(PARTICIPANT).await.follow(Arc::clone(&home)).await.unwrap();
    home.resolve_resumed().await.unwrap();
    assert_eq!(home.xact_end(grant.version).await.unwrap(), XactEnd::Commit);
}

/// Home's log that loses the answer of its first append holding a participant's copy: the append lands (`lands`) or
/// not, and home learns neither at the append. Its SL′ recovery does not answer the append's own attempt either
/// (`unanswered`); the appender's next one fences and answers the installed end (R87 X.37.3).
struct LosesCopy {
    inner: Arc<MemoryHomeLog>,
    lands: bool,
    armed: std::sync::atomic::AtomicBool,
    unanswered: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl HomeLog for LosesCopy {
    fn next(&self) -> logkeeper_contract::Lsn { self.inner.next() }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.inner.version_ceiling().await }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> { self.inner.raise_version_ceiling(ceiling).await }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let copy = frames.iter().any(|frame| matches!(frame.record, Record::Shard(ShardRecord::Copy { .. })));
        if copy && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            if self.lands {
                self.inner.append(frames).await?;
            }
            return Err(Anomaly::from_code(super::TEST_LOST_APPEND, "The append's answer was lost"));
        }
        self.inner.append(frames).await
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> { self.inner.stream_end(shard, after).await }

    async fn recover_append(&self, _first: logkeeper_contract::Lsn) -> Result<Option<crate::owner::home::log::RecoveredAppend>> {
        if self.unanswered.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(Anomaly::from_code(super::TEST_LOST_APPEND, "The recovery's answer was lost too"));
        }
        let end = logkeeper_contract::Lsn(self.inner.next().0.saturating_sub(1));
        Ok(Some(crate::owner::home::log::RecoveredAppend { end, appended: None }))
    }
}

/// A database whose home log loses its first copy's answer, and the transaction shard 1 coordinates over itself and
/// home, committed with home's share.
async fn lost_copy(lands: bool) -> (Database, ShardGrant) {
    let inner = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1)));
    let log = Arc::new(LosesCopy {
        inner: Arc::clone(&inner), lands, armed: std::sync::atomic::AtomicBool::new(true),
        unanswered: std::sync::atomic::AtomicBool::new(true),
    });
    let home = Home::new(log as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0), DbHead::genesis([1; 16]));
    let database = Database::over(home, inner);
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    let (database, grant, holders) = granted(database).await;
    database.home.xact_ready(grant.version).await.unwrap();
    commit(&database, grant, &holders).await.unwrap().unwrap();
    (database, grant)
}

/// Waits until every participant of the transaction at `v` has copied it.
async fn copied(database: &Database, v: Version) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(database.home.complete_through(ShardId::HOME, v) && database.home.complete_through(PARTICIPANT, v)) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }).await.expect("every participant copies its transaction without a reseat");
}

/// A copy whose append's answer was lost but which landed is settled by home's own SL′ recovery at the installed end,
/// never by reading the participant's stream back, and is never appended twice (R87 X.37.3).
#[tokio::test]
async fn a_lost_copy_that_landed_is_settled_by_the_seat_s_recovery_without_a_reseat() {
    let (database, grant) = lost_copy(true).await;
    copied(&database, grant.version).await;
    let copies: Vec<u32> = cross_frames(&database).into_iter()
        .filter(|(_, _, record)| matches!(record, ShardRecord::Copy { v, .. } if *v == grant.version.0))
        .map(|(stream, ..)| stream).collect();
    assert_eq!(copies, vec![0], "home holds exactly one copy: {copies:?}");
    let granted = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap();
    assert!(granted.stream.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Copy { v, .. }) if *v == grant.version.0)),
        "the participant folds the copy home read back");
}

/// A copy whose append's answer was lost and which did not land is owed again at its slot once home's own SL′ recovery
/// answers, and lands once (R87 X.37.3).
#[tokio::test]
async fn a_lost_copy_that_did_not_land_is_appended_again_once_the_seat_s_recovery_answers() {
    let (database, grant) = lost_copy(false).await;
    copied(&database, grant.version).await;
    let copies = cross_frames(&database).into_iter()
        .filter(|(_, _, record)| matches!(record, ShardRecord::Copy { v, .. } if *v == grant.version.0))
        .count();
    assert_eq!(copies, 1, "home holds exactly one copy");
    assert!(!database.log.frames().iter().any(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Mark { .. })) && frame.coordinates.stream == rtdb_history::frame_header::FrameStream::Home));
}

#[tokio::test]
async fn a_mark_begun_while_home_owes_a_copy_leaves_the_copy_landable() {
    let (database, grant, holders) = opened().await;
    let v = grant.version;
    database.home.xact_ready(v).await.unwrap();
    let before = database.home.stream_head(ShardId::HOME);
    database.home.mark_through(v).await.unwrap();
    assert_eq!(database.home.stream_head(ShardId::HOME), before);
    assert!(!database.home.completeness(ShardId::HOME, v).await.unwrap());

    commit(&database, grant, &holders).await.unwrap().unwrap();
    copied(&database, v).await;
    assert!(database.home.completeness(ShardId::HOME, v).await.unwrap());
}

/// SHARD-v2 §3: home's own stream decides home's completeness. A Mark lists home as owing its copy of a transaction;
/// once the copy landed and home went idle, the next Mark retracts the entry, so a follower that starts from a trimmed
/// root, which keeps no frame of home's that is no Mark, is complete without home writing another frame.
#[tokio::test]
async fn a_follower_from_a_trimmed_root_is_complete_once_the_mark_after_home_s_copy_retracts_its_entry() {
    use std::collections::BTreeMap;
    use crate::{MarkVector, Marks};

    let (database, grant, holders) = opened().await;
    let v = grant.version;
    database.home.set_mark_backstop(Duration::from_millis(20));
    database.home.xact_ready(v).await.unwrap();
    database.home.mark_through(v).await.unwrap();
    let owing = MarkVector::of_placement(&database.home.placement()).expect("a Mark is durable");
    assert_eq!(owing.last_grant.get(&ShardId::HOME), Some(&v), "the Mark lists home at v while its copy is owed");

    commit(&database, grant, &holders).await.unwrap().unwrap();
    copied(&database, v).await;
    assert!(database.home.unaccounted(), "the copy landed: the listing of home is stale until a Mark retracts it");
    let attached = database.home.attach();
    tokio::time::timeout(Duration::from_secs(5), async {
        while database.home.unaccounted() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await.expect("the backstop writes the Mark that retracts home's entry");
    drop(attached);

    let trimmed: BTreeMap<ShardId, Version> = BTreeMap::from([(ShardId::HOME, Version(0))]);
    let retracted = MarkVector::of_placement(&database.home.placement()).unwrap();
    assert_eq!(retracted.last_grant.get(&ShardId::HOME), Some(&Version(0)), "home owes nothing any more");
    assert_eq!(Marks::newest(Some(retracted)).complete_through(v, &trimmed), Some(true));
    assert_eq!(owing.w, Version(v.0 - 1), "R87 X.36: the Mark written while home owed its copy certifies only below v");
    assert_eq!(Marks::newest(Some(owing)).complete_through(v, &trimmed), None, "the capped Mark never judges v");
}

/// SHARD-v2 §6, R55: home's sequencer assigns each instant at grant and judges it against the window the ask carries.
/// A window the line can satisfy is filled, and one it cannot (it ends before the line's time, or has not opened) is
/// refused by kind, never by a requested instant: the grant still names a time. UNRUN: the instants rest on the
/// 1_000 floor of the `ask` fixture and a genesis database with no predecessor time.
#[tokio::test]
async fn a_window_is_filled_at_grant_and_an_impossible_one_is_refused_by_kind() {
    use rtdb_tx::time_window::{TimeWindow, WindowFit};
    let database = Database::new();
    let open = Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: TimeWindow::OPEN, global: false };
    let bounded = |not_before: Option<i64>, before: Option<i64>| Ask {
        window: TimeWindow { not_before: not_before.map(Timestamp), before: before.map(Timestamp) }, ..open
    };
    let mut batch = ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH);
    batch.asks = vec![bounded(None, Some(1_000_000)), bounded(None, Some(1)), bounded(Some(9_000_000), None), open];
    let granted = database.home.grant(batch).await.unwrap();
    let fits: Vec<WindowFit> = granted.grants.iter().map(|grant| grant.fit).collect();
    assert_eq!(fits, vec![WindowFit::Inside, WindowFit::Late, WindowFit::Early, WindowFit::Inside]);
    assert!(granted.grants.iter().all(|grant| grant.time.is_ok()), "the line's instant is assigned either way: V11 and V1 keep their slot");
    let times: Vec<_> = granted.grants.iter().map(|grant| grant.time.unwrap()).collect();
    // SHARD-v2 V11 (R70): the line's instants never fall in version order; two versions may share one, so the law is
    // non-decreasing, and no reader may rely on an increment between them.
    assert!(times.windows(2).all(|pair| pair[0] <= pair[1]), "the instants never decrease in version order");
}

/// SHARD-v2 R56: a participant whose share only reads is validated at the granted version (it answered the coordinator's
/// read at `v − 1` from its durable prefix, X2) and takes no hold past the decision: home owes it no copy, so its own
/// writes are not blocked, and the transaction is still atomic (the writer's copy and the coordinator's `Xact` land, and
/// the transaction ends once). UNRUN, guessed fixture: shards 1 and 2 are stage-1 shards placed over the second and third
/// quarters, whose holds home acknowledges at the opening.
#[tokio::test]
async fn a_read_only_participant_takes_no_copy_and_its_own_writes_are_not_blocked_after_the_decision() {
    const READER: ShardId = ShardId(2);
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], READER, 1).await.unwrap();
    let ask_of = XactAsk { guards: BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
        shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION, participants: BTreeSet::from([ShardId::HOME, PARTICIPANT, READER]),
        scoped: None,
    };
    let granted = database.port(PARTICIPANT).await.grant_xact(ask_of).await.unwrap();
    let grant = granted.grants[0];
    let v = grant.version;
    database.home.xact_ready(v).await.unwrap();
    let held = database.port(READER).await.grant(ask(READER, 1, HOME_EPOCH)).await.unwrap_err();
    assert_eq!(held.code, crate::errors::HELD_BEHIND);

    let record = Record::Shard(ShardRecord::Xact {
        v: v.0, transaction: TRANSACTION, coordinator: PARTICIPANT, outcome: XactOutcome::Commit,
        writes: vec![
            Share { kind: holder(&granted.holders, ShardId::HOME), hold: None, shard: ShardId::HOME, payload: vec![1, 2], sections: Vec::new() },
            Share { kind: ShareKind::Coordinator, hold: None, shard: PARTICIPANT, payload: Vec::new(), sections: Vec::new() },
            Share { kind: holder(&granted.holders, READER), hold: None, shard: READER, payload: Vec::new(), sections: Vec::new() },
        ],
        scoped: None,
    });
    submit_xact(&database, grant, record).await.unwrap().unwrap();
    assert_eq!(database.home.xact_end(v).await.unwrap(), XactEnd::Commit);

    let reader = tokio::time::timeout(Duration::from_secs(5), database.port(READER).await.grant(ask(READER, 1, HOME_EPOCH)))
        .await.expect("the reader's own writes are not blocked once the transaction is decided").unwrap();
    assert!(reader.grants[0].version > Version(v.0 + 1), "it takes a version above the transaction");
    assert!(reader.stream.iter().all(|frame| !matches!(&frame.record, Record::Shard(ShardRecord::Copy { v: named, .. }) if *named == v.0)),
        "home shipped it no copy of v");
    assert!(database.home.completeness(READER, v).await.unwrap(), "it owes nothing at v (V5')");
    let copies: Vec<u32> = cross_frames(&database).into_iter()
        .filter(|(_, _, record)| matches!(record, ShardRecord::Copy { v: named, .. } if *named == v.0)).map(|(stream, ..)| stream).collect();
    assert_eq!(copies, vec![0], "only the writing participant, home, copies the transaction");
}

/// SHARD-v2 §4 X4, R56: home grants the writes ahead of a transaction first and its framed `(v, v + 1)` after, in one
/// grant, so their versions are contiguous with `v`; their frames and the `Xact` are one append, and the participant is
/// still held above `v` until its copy lands (X4, X5). UNRUN, guessed fixture: Record::Beacon frames stand for the writes.
#[tokio::test]
async fn the_writes_ahead_of_a_transaction_share_its_grant_and_its_append() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    let open = Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false };
    let asked = XactAsk { guards: BTreeSet::new(),
        vector_seen: 0,
        span: None, joined: vec![open, open],
        shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: open, transaction: TRANSACTION, participants: BTreeSet::from([ShardId::HOME, PARTICIPANT]),
        scoped: None,
    };
    let port = database.port(PARTICIPANT).await;
    let granted = port.grant_xact(asked).await.unwrap();
    let [first, second, grant] = granted.grants.as_slice() else { panic!("two writes and the transaction: {:?}", granted.grants) };
    assert_eq!((first.terminal, second.terminal), (None, None), "a write takes one version");
    assert_eq!((second.version.0, grant.version.0), (first.version.0 + 1, first.version.0 + 2), "contiguous with v: nothing interleaves");
    assert_eq!(grant.terminal, Some(Version(grant.version.0 + 1)), "the transaction takes (v, v + 1)");
    assert!(first.time.unwrap() < second.time.unwrap() && second.time.unwrap() < grant.time.unwrap(), "instants rise with the versions");
    database.home.xact_ready(grant.version).await.unwrap();

    let held = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap_err();
    assert_eq!(held.code, crate::errors::HELD_BEHIND);

    let frames = vec![
        ShardFrame::record(first.version, Record::Beacon),
        ShardFrame::record(second.version, Record::Beacon),
        ShardFrame::record(grant.terminal.unwrap(), xact_of(*grant, &granted.holders, TRANSACTION, XactOutcome::Commit, vec![1, 2], Vec::new())),
    ];
    let bound = port.submit(FrameBatch {
        terms: Default::default(), shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(), frames,
    }).await.unwrap().unwrap();
    assert_eq!(bound.through, Version(grant.version.0 + 1), "one append, through the Xact");
    assert_eq!(database.home.xact_end(grant.version).await.unwrap(), XactEnd::Commit);
    let reply = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap();
    assert!(reply.grants[0].version > Version(grant.version.0 + 1), "the participant is granted above the transaction once its copy landed");
}

#[tokio::test]
async fn past_x8_a_gating_global_waiting_on_the_silent_owner_is_refused_and_an_armed_one_withdrawn() {
    let (database, _grant, _) = opened().await;
    let home = &database.home;
    let sections = super::gate::erase_global;
    let armed = home.begin_global_sections(sections()).await.unwrap();
    let mut waiting = Box::pin(armed.commit());
    assert!(futures::poll!(waiting.as_mut()).is_pending());

    home.mark_unreachable(PARTICIPANT);
    assert_eq!(home.unreachable_owners(), vec![PARTICIPANT]);
    assert_eq!(waiting.await.unwrap_err().code, crate::errors::OWNER_UNREACHABLE);

    let refused = home.begin_global_sections(sections()).await.map(drop).unwrap_err();
    assert_eq!(refused.code, crate::errors::OWNER_UNREACHABLE);
    assert_eq!(refused.context.get("shard").and_then(|shard| shard.as_u64()), Some(u64::from(PARTICIPANT.0)));

    let c0 = database.home.stream_head(ShardId::HOME).unwrap_or(Version(0));
    database.home.declare_owner_lost(PARTICIPANT, uuid::Uuid::from_u128(0x10), uuid::Uuid::from_u128(0x11), c0, None).await
        .expect("a declaration is never refused by M2");
}


#[tokio::test]
async fn a20p_stream_waits_for_home_without_taking_a_version_and_withdraws_on_loss() {
    let (database, grant, holders) = opened().await;
    let home = &database.home;
    let stream = || Record::Shard(ShardRecord::Stream {
        shard: ShardId(2), database: uuid::Uuid::from_u128(0x22),
    });
    let head = home.stream_head(ShardId::HOME);
    let mut first = Box::pin(home.begin_placement(stream()));
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert_eq!(home.stream_head(ShardId::HOME), head);
    let refused = home.grant_xact(XactAsk { guards: BTreeSet::new(),
        vector_seen: 0, span: None, joined: Vec::new(), scoped: None,
        shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: [9; 32], participants: BTreeSet::from([ShardId::HOME, PARTICIPANT]),
    }).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::PLACE_DRAINING);
    home.mark_unreachable(PARTICIPANT);
    assert_eq!(first.await.map(drop).unwrap_err().code, crate::errors::OWNER_UNREACHABLE);
    assert_eq!(home.stream_head(ShardId::HOME), head);

    home.xact_ready(grant.version).await.unwrap();
    submit_xact(&database, grant, xact_of(grant, &holders, TRANSACTION, XactOutcome::Refuse, Vec::new(), Vec::new()))
        .await.unwrap().unwrap();
    let pending = home.begin_placement(stream()).await.unwrap();
    assert!(pending.version() > grant.terminal.unwrap());
    pending.commit().await.unwrap();
}

#[tokio::test]
async fn ticketed_freeze_parks_after_reservation_growth_and_grants_joined_writes_alone() {
    use crate::{AskEraseTurn, EraseDeferred, EraseGrant, ErasePlan, EraseTurnAnswer, EraseXactAsk};
    use rtdb_value::unit_digest::{UnitAnchorKey, UnitDigest};

    let database = Database::new();
    let home = &database.home;
    let c = ShardId(1);
    let other = ShardId(2);
    home.place(vec![quarter(0x40)], c, 1).await.unwrap();
    home.place(vec![quarter(0x80)], other, 1).await.unwrap();
    let units = vec![UnitAnchorKey::from_parts(0x4000000000000042, UnitDigest([3; 32]))];
    let run = ErasePlan { coordinator: c, plan: [5; 32] };
    let EraseTurnAnswer::Turn(turn) = home.ask_erase_turn(AskEraseTurn {
        run, coordinator_epoch: 1, home_epoch: HOME_EPOCH, units: units.clone(),
        places_hint: BTreeSet::new(), participants: BTreeSet::from([c]), holds: false,
    }).unwrap() else { panic!("no placement holds the coordinator"); };

    let moving = home.begin_placement(Record::Shard(ShardRecord::Place {
        places: vec![quarter(0xc0)], shard: other, epoch: 1, seat: None,
    })).await.unwrap();
    let write = Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false };
    let reply = home.grant_erase_xact(EraseXactAsk {
        run, turn, units, frozen: None, holds: false, xact: XactAsk { guards: BTreeSet::new(),
            shard: c, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
            vector_seen: 0, ask: write, joined: vec![write], transaction: TRANSACTION, participants: BTreeSet::from([c, other]),
            span: None, scoped: None,
        },
    }).await.unwrap();
    let EraseGrant::Deferred { disposition: EraseDeferred::Current(EraseTurnAnswer::Parked(parked)), joined } = reply
        else { panic!("the freeze meets the receiver's armed placement"); };
    assert_eq!(parked, turn.ticket);
    assert_eq!(joined.grants.len(), 1);
    assert!(joined.grants[0].terminal.is_none());
    moving.commit().await.unwrap();
}

#[test]
fn hold_gate_preserves_the_coordinators_terminal_while_releasing_earlier_writes() {
    use crate::{AppendTerms, owner::port::hold_gate_releases};

    let coordinator = ShardId::HOME;
    let pending = Record::Shard(ShardRecord::Xact {
        v: 5, transaction: [0; 32], coordinator, outcome: XactOutcome::Commit, scoped: None,
        writes: vec![Share { kind: ShareKind::Coordinator, hold: None, shard: coordinator, payload: Vec::new(), sections: Vec::new() }],
    });
    let batch = FrameBatch {
        shard: coordinator, epoch: 1, home_epoch: WriterEpoch(1),
        frames: vec![ShardFrame::record(Version(4), Record::Beacon), ShardFrame::record(Version(6), pending)],
        released: vec![Version(3)], terms: AppendTerms::default(),
    };
    assert_eq!(hold_gate_releases(&batch), vec![Version(4), Version(3)]);
}
