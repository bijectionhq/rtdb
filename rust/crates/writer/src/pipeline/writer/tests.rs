use {rtdb_value::object::ObjectName, rtdb_catalog::publish::Publication, rtdb_value::coord::Version};
use rtdb_typed::{filter::{Predicate, ValidSelect}, submit::{self as adapter, BoundedAdd}};

use super::*;
use super::publication::StagingRootInstall;
use super::transact_kind_tests::{add, erase, table};

impl WriterHandle {
    /// Queues a group whose required reads hold the ordered turn through completion.
    pub(in crate::pipeline) fn enqueue_pinned_writes(&self, writes: impl IntoIterator<Item = (GuardedWrite, Origin)>) {
        for (request, origin) in writes {
            assert!(request.claims().next().is_none());
            let work = Work {
                request, origin, claims: VerifiedClaims::default(), prefetched: None,
                timing: Some(submission_time::WriteTime::Queued(self.monotonic.now())), force_stamped: false, preparation: Preparation::Pinned,
            };
            assert!(work.batchable());
            assert!(self.input.try_send(Submission::Write(work)).is_ok(), "the fixture writes fit in the actor's queue");
        }
    }
}

fn pinned_input<'a>(request: &'a GuardedWrite, claims: &'a VerifiedClaims, prefetched: &'a mut Option<Prefetched>) -> decisions::DecisionInput<'a> {
    decisions::DecisionInput {
        append_witness: false,
        request, prefetched, order: TransactionOrder::Local, premises: rtdb_tx::adapter::FreshPremises::NONE, preparation: Preparation::Pinned, claims,
    }
}

#[tokio::test]
async fn open_write_uses_only_append_stamps_and_advances_keeper_time() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let database = cell.writer(DATABASE, 1).await;
    let seat = database.db_log.seat().unwrap().clone();
    let clock = database.seat.phase.writer().unwrap().keeper_time.clone();
    let writer = WriterHandle::new(database);
    cell.at(10_000);
    let rounds = seat.stamp_rounds();
    let before = clock.lower();
    let receipt = writer.transact(put(1, 1, "plain")).await.unwrap();
    let witness = seat.witnessed.latest().unwrap();
    let raw = witness.online_raw().expect("live append retains raw witness");
    assert_eq!(seat.stamp_rounds(), rounds);
    assert_eq!(raw.lo, 10_000);
    assert!(clock.lower() > before);
    assert_eq!(clock.lower(), Timestamp(witness.safe_lower().as_micros()));
    assert!(receipt.system_time >= Timestamp(raw.hi));
}

/// The first keeper group of a batch takes the last room, so the second waits after the first landed. A command that ends the
/// writer ends the wait, and the batch is told as one that may be held.
#[tokio::test]
async fn a_batch_that_waits_for_room_behind_its_first_group_hears_that_the_writer_leaves() {
    use crate::{pipeline::test_support::gated::Gate, test_support::{Cell, DATABASE}};
    use std::time::Duration;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let gate = Gate::new();
    let mut writer = cell.logs.gated_writer(DATABASE, 1, std::num::NonZeroUsize::new(2).unwrap(), &gate).await.unwrap();
    let epoch = writer.authority().unwrap();
    let leave = writer.write_state.leave.clone();
    let mut busy = gate.busy.subscribe();
    gate.fill_after_next();
    let beacons = vec![rtdb_format::log_record::ContinuingRecord::Beacon; logkeeper_contract::MAX_APPEND_RECORDS + 1];
    let mut writes = writer.writes();
    let append = writes.append_group(epoch, beacons);
    let asks = async {
        busy.wait_for(|busy| *busy >= 2).await.unwrap();
        leave.ask()
    };
    let (ended, _leaving) = tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(append, asks) }).await
        .expect("the batch hears that the writer leaves");
    let refused = ended.unwrap_err();
    assert_ne!(refused.kind, rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Withdrawn), "the first group landed");
}

#[tokio::test]
async fn wall_ahead_redecides_with_a_stamp_then_uses_the_learned_offset() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let database = cell.writer(DATABASE, 1).await;
    let seat = database.db_log.seat().unwrap().clone();
    let writer = WriterHandle::new(database);
    cell.at(1_000);
    cell.set_keeper_interval(500_000, 500_000);
    assert!(seat.writer.propose_witness_ceiling(1_000).unwrap() < 500_000);
    let before = seat.stamp_rounds();
    let first = writer.transact(put(1, 1, "retry")).await.unwrap();
    assert!(first.system_time >= Timestamp(500_000));
    assert!(seat.writer.propose_witness_ceiling(1_000).unwrap() > 500_000);
    let rounds = seat.stamp_rounds();
    assert!(rounds > before);
    cell.set_keeper_interval(501_000, 501_000);
    let next = writer.transact(put(2, 2, "learned")).await.unwrap();
    assert_eq!(seat.stamp_rounds(), rounds);
    assert!(next.system_time > first.system_time);
    assert!(next.system_time >= Timestamp(501_000));
}

#[tokio::test]
async fn a_node_far_behind_asks_for_its_time_until_the_clocks_meet() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    const ELEVEN_MINUTES: i64 = 660_000_000;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let database = cell.writer(DATABASE, 1).await;
    let seat = database.db_log.seat().unwrap().clone();
    let writer = WriterHandle::new(database);
    cell.at(1_000);
    cell.set_keeper_interval(ELEVEN_MINUTES, ELEVEN_MINUTES);
    let first = writer.transact(put(1, 1, "refused")).await.unwrap();
    assert!(first.system_time >= Timestamp(ELEVEN_MINUTES));
    assert_eq!(seat.writer.propose_witness_ceiling(1_000), None, "the clock here is too far behind to propose a time");
    let rounds = seat.stamp_rounds();
    writer.transact(put(2, 2, "stamped")).await.unwrap();
    assert!(seat.stamp_rounds() > rounds);

    cell.at(ELEVEN_MINUTES + 1_000);
    writer.transact(put(3, 3, "stamped still")).await.unwrap();
    assert!(seat.writer.propose_witness_ceiling(ELEVEN_MINUTES).is_some(), "an accepted append opens the path again");
    let rounds = seat.stamp_rounds();
    writer.transact(put(4, 4, "append")).await.unwrap();
    assert_eq!(seat.stamp_rounds(), rounds);
}

/// The wall clock of the host jumps two years ahead while a turn is live.
#[tokio::test]
async fn a_wall_years_ahead_ends_no_live_turn() {
    use std::{num::{NonZeroU32, NonZeroU64}, sync::atomic::{AtomicI64, Ordering}};
    use crate::test_support::{Cell, DATABASE};
    use rtdb_typed::{
        model::TableName,
        reservation::{AfterConflict, ChargingLimits, DecidingConflict, Footprint, StockLimit},
    };
    const START: i64 = 1_000_000_000;
    const MINUTE: i64 = 60_000_000;

    let cell = Cell::new();
    cell.at(START);
    cell.create(DATABASE).await;
    let wall = Arc::new(AtomicI64::new(START));
    let gap = Arc::new(rtdb_log::wall_gap::WallGap::new(rtdb_effects::manual::SharedWall::over(Arc::clone(&wall))));
    let mut writer = cell.logs.measured_writer(DATABASE, 1, &gap).await.unwrap();
    writer.options.wall = rtdb_effects::manual::SharedWall::over(Arc::clone(&wall));
    let lease = NonZeroU64::new(5 * MINUTE as u64).unwrap();
    writer.options.reservation_policy = crate::ReservationPolicy::Fixed(Some(ChargingLimits {
        attempt_lease_micros: lease, stock: StockLimit { count: NonZeroU32::MIN, lease_micros: lease },
    }));
    writer.keeper_time().await.unwrap();

    let head = writer.head();
    let conflict = AfterConflict::admitted(DecidingConflict {
        database: *DATABASE.as_bytes(), principal: [2; 32], scope: [3; 32], incarnation: head.incarnation(),
        position: head.ordering_position(), attempt: [4; 32], guard: 0,
    }, vec![Footprint::Predicate(Predicate {
        table: TableName::new("app", "items").unwrap(), places: [b"a".to_vec()].into(), families: Default::default(),
        valid: ValidSelect::All, filter: None,
    })]);
    let epoch = writer.authority().unwrap().epoch.0;
    let deadline = Timestamp(writer.reservation_now().0 + 5 * MINUTE);
    writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap();
    let ended = |writer: &WriterCore| {
        let head = writer.head();
        head.meta.reservation_register().lapsed_turns(writer.reservation_now(), head.incarnation()).count()
    };

    wall.store(START + 2 * 365 * 24 * 60 * MINUTE, Ordering::SeqCst);
    assert_eq!(ended(&writer), 0, "the keepers' time says that the turn is live");
    wall.store(START + 6 * MINUTE, Ordering::SeqCst);
    assert_eq!(ended(&writer), 1, "a wall within reach ends it");
}

#[tokio::test]
async fn bounded_writes_still_stamp_before_append() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let database = cell.writer(DATABASE, 1).await;
    let seat = database.db_log.seat().unwrap().clone();
    let writer = WriterHandle::new(database);
    cell.at(2_000_000);
    let rounds = seat.stamp_rounds();
    let mut lower = put(1, 1, "lower");
    lower.window.not_before = Some(Timestamp(400_000));
    writer.transact(lower).await.unwrap();
    assert_eq!(seat.stamp_rounds(), rounds + 1);
    let mut upper = put(2, 2, "upper");
    upper.key = rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(2_700_000), upper.key.as_bytes()).unwrap();
    writer.transact(upper).await.unwrap();
    assert_eq!(seat.stamp_rounds(), rounds + 2);
    let mut bounded = put(3, 3, "horizon");
    bounded.key = rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(30_000_000), bounded.key.as_bytes()).unwrap();
    let receipt = writer.transact(bounded.clone()).await.unwrap();
    assert_eq!(seat.stamp_rounds(), rounds + 2, "a horizon well past the ceiling commits in 1 RTT");
    assert_eq!(receipt.key, bounded.key);
}

#[tokio::test]
async fn concurrent_bounded_key_writes_survive_clock_advance_and_rebind() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let database = cell.writer(DATABASE, 1).await;
    let writer = Arc::new(WriterHandle::new(database));
    cell.at(10_000);
    // Seed table and establish initial witness.
    let mut seed = put(200, 0, "seed");
    seed.key = rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(30_000_000), seed.key.as_bytes()).unwrap();
    writer.transact(seed).await.unwrap();

    for wave in 0..8u64 {
        if wave == 2 {
            cell.set_keeper_interval(100_000, 100_000);
        } else if wave == 5 {
            cell.set_keeper_interval(250_000, 250_000);
        }
        let mut tasks = Vec::new();
        for i in 0..8u64 {
            let w = Arc::clone(&writer);
            let k = (wave * 8 + i + 1) as u8;
            let id = (wave * 8 + i + 1) as i64;
            tasks.push(tokio::spawn(async move {
                let mut req = put(k, id, "val");
                req.key = rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(60_000_000), req.key.as_bytes()).unwrap();
                if let rtdb_tx::transact::RowEffect::Put { rows, .. } = &mut req.then.rows[0] {
                    rows[0].valid = Some(rtdb_tx::valid_time::ValidTime::new(
                        rtdb_tx::valid_time::ValidTimeBound::TransactionMicros(0),
                        rtdb_tx::valid_time::ValidTimeBound::Instant(Timestamp::MAX),
                    ).unwrap());
                }
                w.transact(req).await
            }));
        }
        for t in tasks {
            t.await.unwrap().unwrap();
        }
    }
}

#[tokio::test]
async fn confirm_cut_accepts_a_segment_this_writer_rolled_off_in_place() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut database = cell.writer(DATABASE, 1).await;
    cell.at(10_000);
    database.apply_transaction(&put(1, 1, "before-roll")).await.unwrap();
    let old_segment = database.db_log.seat().unwrap().segment().id;
    let old_head = database.state().head;
    let rolled_cut = rtdb_log::FreshCut::Hot { segment: old_segment, target: old_head, last_masking: Lsn(0) };

    let seat = database.db_log.seat().unwrap().clone();
    seat.writer.roll(old_segment, None).await.unwrap();
    assert_ne!(seat.segment().id, old_segment);
    assert!(seat.writer.owns_segment(old_segment));

    let confirmed = database.seat_lifecycle().confirm_cut(rolled_cut).await.unwrap();
    assert_eq!(confirmed.through(), old_head.0);
    assert!(database.seat.phase.serving().is_some(), "rolling off its own segment must not withdraw the writer");
}

#[test]
fn binding_park_honors_the_shorter_caller_deadline_without_extending_it() {
    use logkeeper_contract::effects::Tick;
    use rtdb_typed::submit::{HistoryWindow, SubmitGrant};
    use std::time::{Duration, Instant};

    let now = Tick::from_std(Instant::now());
    let grant = Some(SubmitGrant { expiry: Timestamp(201), erases: false });
    let within = Some(HistoryWindow::Between { not_before: Timestamp(50), before: Timestamp(401) });
    let caller_end = binding_caller_end(within, grant);
    assert_eq!(caller_end, Some(Timestamp(201)));
    assert_eq!(binding_caller_end(within, None), Some(Timestamp(401)));
    assert_eq!(binding_caller_end(Some(HistoryWindow::NotBefore(Timestamp(50))), None), None);

    let end = binding_park_end(now, 101, caller_end, None);
    assert_eq!(end - now, Duration::from_micros(100));
    assert_eq!(binding_park_end(now, 90, caller_end, Some(end)), end);
    assert_eq!(binding_park_end(now, 201, caller_end, Some(end)), now);
    assert_eq!(binding_park_end(now, 101, None, None) - now, Duration::from_secs(15));
}

#[tokio::test]
async fn a_submission_deferred_again_and_again_ends_with_its_deferral_at_the_reordering_deadline() {
    use crate::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let handle = WriterHandle::new(cell.writer(DATABASE, 1).await);
    tokio::time::pause();
    let started = handle.monotonic.now();
    let wall = handle.wall.now().as_micros();
    let lapse = Timestamp(wall + 60_000_000);
    let mut reordering = Reordering::new(None);
    let deadline = reordering.deadline(started, wall);
    assert_eq!(deadline - started, std::time::Duration::from_secs(15));
    let mut applied = handle.watch_applied();
    let mut waits = 0;
    let ended = loop {
        match handle.reorder(&mut reordering, &mut applied, rtdb_tx::transact::reservation_deferred(lapse)).await {
            Ok(()) => waits += 1,
            Err(error) => break error,
        }
        assert_eq!(reordering.deadline, Some(deadline));
        assert!(waits < 1_000, "a deferral that never lapses is ordered again forever");
    };
    assert_eq!(ended.code, rtdb_tx::errors::RESERVATION_DEFERRED);
    assert_eq!(reordering.deadline, Some(deadline));
    assert!(handle.monotonic.now() >= deadline);
    let other = Anomaly::from_code(crate::errors::INCOMPLETE, "not a refusal to wait on");
    assert_eq!(handle.reorder(&mut Reordering::new(None), &mut applied, other).await.unwrap_err().code, crate::errors::INCOMPLETE);
}

#[tokio::test]
async fn the_deadline_of_a_replan_keeps_what_the_writer_said_of_the_key() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_value::error::OutcomeEffect;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let handle = WriterHandle::new(cell.writer(DATABASE, 1).await);
    let mut applied = handle.watch_applied();
    let passed = Some(Timestamp(handle.wall.now().as_micros() - 1));
    for (refusal, effect) in [
        (rtdb_tx::errors::binding_replan(), OutcomeEffect::NotApplied),
        (rtdb_tx::errors::binding_replan().with_prior_use_unknown(), OutcomeEffect::MayHaveApplied),
    ] {
        let ended = handle.reorder(&mut Reordering::new(passed), &mut applied, refusal).await.unwrap_err();
        let got_effect = ended.effect();
        assert_eq!((ended.code, got_effect), (crate::errors::INCOMPLETE, effect));
    }
}

#[tokio::test]
async fn an_ended_writer_never_tells_a_write_that_its_key_was_not_applied() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_value::error::OutcomeEffect;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let handle = WriterHandle::new(cell.writer(DATABASE, 1).await);
    handle.end().await.unwrap();
    while !handle.actor_gone() { tokio::task::yield_now().await; }
    let write = GuardedWrite::adapter([4; 32], rtdb_typed::submit::Submit {
        fence_lineage: None, blinding: None, database_id: [1; 32],
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(),
        guards: Vec::new(), ops: Vec::new(), alternative: None, within: None,
    });
    let refused = handle.transact(write).await.unwrap_err();
    let refused_effect = refused.effect();
    assert_eq!((refused.code, refused_effect), (rtdb_log::errors::NO_WRITER, OutcomeEffect::MayHaveApplied));
    let plain = handle.job_root().await.unwrap_err();
    let plain_effect = plain.effect();
    assert_eq!((plain.code, plain_effect), (rtdb_log::errors::NO_WRITER, OutcomeEffect::NotApplied));
}

#[test]
fn descendant_probe_rounds_are_capped() {
    let mut reordering = Reordering::new(None);
    for _ in 0..Reordering::PROBE_ROUNDS {
        reordering.probe_round().unwrap();
    }
    assert_eq!(reordering.probe_round().unwrap_err().code, crate::errors::INCOMPLETE);
}

/// admits an inline Submit's: a writer with no durable deadline index refuses them. GUESSED: the test cell's writer is unsharded,
/// and the predicate is exercised directly.
#[tokio::test]
async fn reaction_edits_require_a_durable_deadline_index() {
    use crate::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.options.row_deadline_store = None;
    assert_eq!(writer.require_reaction_index().unwrap_err().code, crate::errors::ROW_DEADLINE_TIMER);
}

#[tokio::test]
async fn publish_refuses_a_foreign_database_before_key_classification() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::PublicationId;
    use rtdb_value::{coord::{DatabaseId, LogId}, error::IncorrectKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let bound = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bound, grant: None, request: None };
    let id = PublicationId { database: LogId::of(DatabaseId([0; 16])), principal: [3; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap() };
    let head = writer.head().cut();
    let error = writer.publish_publication(admission, &id, [0; 32], None, None, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert_eq!(error.kind, Kind::Incorrect(IncorrectKind::PublicationWrongDatabase));
    assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
    assert_eq!(writer.head().cut(), head);
}

/// The publication may have been published in the lost suffix, above the root this successor was born on.
#[tokio::test]
async fn a_loss_successor_does_not_say_that_an_unknown_publication_was_not_applied() {
    use crate::test_support::{CHILD, Cell, DATABASE};
    use rtdb_tx::publication::PublicationId;
    use rtdb_value::{coord::{DatabaseId, LogId}, error::ConflictKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    drop(parent);
    cell.loss_successor(DATABASE, at, root).await;
    let mut writer = cell.writer(CHILD, 1).await;
    assert_eq!(writer.head().meta.succeeds_loss(), Some(DATABASE.into_bytes()));
    let bound = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bound, grant: None, request: None };
    let id = PublicationId {
        database: LogId::of(DatabaseId(CHILD.into_bytes())), principal: [3; 32],
        key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap(),
    };
    let head = writer.head().cut();
    let error = writer.publish_publication(admission, &id, [0; 32], None, None, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert_eq!(error.kind, Kind::Conflict(ConflictKind::RetryHistoryLost));
    assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
    assert_eq!(writer.head().cut(), head);
}

#[tokio::test]
async fn an_ordered_lease_lapse_at_equality_survives_reopen() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
    use rtdb_value::{coord::{DatabaseId, LogId}, error::PublicationMoveCause};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([5; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: vec![1] };
    let deadline = Timestamp(20_000_000);
    let part = |until| Part::new(Vec::new(), Vec::new(), None).unwrap()
        .with_stage_lease(Some(StageLease::Requested { until }));
    cell.at(10_000_000);
    let staged = writer.stage_publication_part(admission, &id, key.clone(), None, part(deadline), 4096).await.unwrap();
    let held = writer.head().meta.staging_root().clone();
    let row_cut = writer.head().cut();
    let log_head = writer.state().head;
    assert!(writer.head().meta.publication_order_time() < deadline);
    writer.require_live_publication_time(Timestamp(deadline.0 - 1), deadline).await.unwrap();
    assert_eq!(writer.state().head, log_head);

    let lapse = writer.require_live_publication_time(deadline, deadline).await.unwrap_err();
    assert_eq!(lapse.kind, Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease }));
    assert!(writer.state().head > log_head);
    assert_eq!(writer.head().cut(), row_cut);
    assert_eq!(writer.head().meta.staging_root(), &held);
    drop(writer);

    let mut writer = cell.writer(DATABASE, 2).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    assert_eq!(writer.head().meta.publication_order_time(), deadline);
    let renewal = writer.stage_publication_part(admission, &id, key, Some(staged.part), part(Timestamp(25_000_000)), 4096)
        .await.unwrap_err();
    assert_eq!(renewal.kind, Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease }));
    assert_eq!(writer.head().meta.staging_root(), &held);
}

#[tokio::test]
async fn a_staged_part_gives_its_room_back_once_its_lease_is_over() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
    use rtdb_value::{coord::{DatabaseId, LogId}, error::{IncorrectKind, PublicationMoveCause}, retry_identity::RetryIdentity};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let id = |name| PublicationId {
        database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: RetryIdentity::perpetual([name; 16]).unwrap(),
    };
    let key = || PartKey { cell: PartCell::HOME, name: vec![1] };
    let part = |until| Part::new(Vec::new(), Vec::new(), None).unwrap()
        .with_stage_lease(Some(StageLease::Requested { until: Timestamp(until) }));

    cell.at(10_000_000);
    let ended = writer.stage_publication_part(admission, &id(4), key(), None, part(30_000_000), 4096).await.unwrap();
    let room = writer.head().meta.staging_root().charged_bytes();
    let full = writer.stage_publication_part(admission, &id(5), key(), None, part(35_000_000), room).await.unwrap_err();
    assert_eq!(full.code, crate::errors::STAGING_EXHAUSTED, "a part that can still be published keeps its room");

    cell.at(60_000_000);
    writer.stage_publication_part(admission, &id(5), key(), None, part(80_000_000), room).await.unwrap();
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), room, "the new part alone is charged");
    let refused = writer.publish_publication(admission, &id(4), ended.manifest, None, None, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    let lapsed = Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease });
    assert!(refused.is(&lapsed) && !refused.prior_use_unknown());
    assert!(writer.abandon_publication(admission, &id(4), ended.manifest).await.unwrap_err().is(&lapsed));

    cell.at(120_000_000);
    writer.flush_writer().flush().await.unwrap();
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0, "a flush gives the room back too");

    let unleased = crate::publication::stored_body(Part::new(Vec::new(), Vec::new(), None).unwrap()).unwrap();
    let refused = writer.stage_stored_part(admission, &id(6), key(), None, unleased, 4096, &DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert!(refused.is(&Kind::Incorrect(IncorrectKind::Invalid)) && refused.to_string().contains("must have a lease"), "{refused}");
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
}

/// A key that lost a part takes no other one, also after a restore to before the loss: a Publish would apply the rest alone.
#[tokio::test]
async fn a_key_that_lost_a_part_takes_no_other_part() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
    use rtdb_value::{coord::{DatabaseId, LogId}, error::PublicationMoveCause, retry_identity::RetryIdentity};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let id = |name| PublicationId {
        database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: RetryIdentity::perpetual([name; 16]).unwrap(),
    };
    let key = |name| PartKey { cell: PartCell::HOME, name: vec![name] };
    let part = |until| Part::new(Vec::new(), Vec::new(), None).unwrap()
        .with_stage_lease(Some(StageLease::Requested { until: Timestamp(until) }));
    let lapsed = Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease });

    let write = |tag: u8| GuardedWrite::adapter([1; 32], rtdb_typed::submit::Submit {
        fence_lineage: None, blinding: None, database_id: admission.writer.db_log.bytes(),
        retry_key: RetryIdentity::perpetual([tag; 16]).unwrap(), guards: vec![],
        ops: vec![adapter::Mutation::SetGlobal { key: vec![1], value_digest: [tag; 32] }], alternative: None, within: None,
    });

    cell.at(10_000_000);
    let before_the_loss = writer.apply_transaction(&write(8)).await.unwrap().system_time;
    let first = writer.stage_publication_part(admission, &id(4), key(1), None, part(20_000_000), 4096).await.unwrap();
    writer.stage_publication_part(admission, &id(4), key(2), None, part(35_000_000), 4096).await.unwrap();
    cell.at(30_000_000);
    writer.apply_transaction(&write(9)).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0, "no Publish could take the live part without the lapsed one");
    let refused = writer.stage_publication_part(admission, &id(4), key(3), None, part(50_000_000), 4096).await.unwrap_err();
    assert!(refused.is(&lapsed), "{refused:?}");

    // A Stage that finds no room gets none from its own publication.
    writer.stage_publication_part(admission, &id(5), key(1), None, part(40_000_000), 4096).await.unwrap();
    let room = writer.head().meta.staging_root().charged_bytes();
    cell.at(70_000_000);
    let refused = writer.stage_publication_part(admission, &id(5), key(2), None, part(90_000_000), room).await.unwrap_err();
    assert!(refused.is(&lapsed), "{refused:?}");
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);

    writer.forks().restore_to(before_the_loss).await.unwrap();
    for (name, place) in [(4, 1), (4, 3), (5, 2)] {
        let refused = writer.stage_publication_part(admission, &id(name), key(place), None, part(90_000_000), 4096).await.unwrap_err();
        assert!(refused.is(&lapsed), "{refused:?}");
    }
    let refused = writer.publish_publication(admission, &id(4), first.manifest, None, None, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert!(refused.is(&lapsed), "{refused:?}");
}

#[tokio::test]
async fn publish_requires_every_staged_leg_live_at_its_grant() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
    use rtdb_value::coord::{DatabaseId, LogId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap() };
    let key = |name| PartKey { cell: PartCell::HOME, name: vec![name] };
    let part = |until| Part::new(Vec::new(), Vec::new(), None).unwrap()
        .with_stage_lease(Some(StageLease::Requested { until: Timestamp(until) }));

    cell.at(10_000_000);
    let first = writer.stage_publication_part(admission, &id, key(1), None, part(20_000_000), 4096).await.unwrap();
    let second = writer.stage_publication_part(admission, &id, key(2), None, part(30_000_000), 4096).await.unwrap();
    cell.at(15_000_000);
    let renewed = writer.stage_publication_part(admission, &id, key(1), Some(first.part), part(40_000_000), 4096).await.unwrap();
    assert_eq!(renewed.part, first.part);
    assert_eq!(renewed.manifest, second.manifest);

    cell.at(33_000_000);
    let root = writer.head().meta.staging_root().clone();
    let refused = writer.publish_publication(admission, &id, renewed.manifest, None, None, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::PublicationMoved { cause: rtdb_value::error::PublicationMoveCause::Lease })));
    assert_eq!(writer.head().meta.staging_root(), &root);
    let late = writer.stage_publication_part(admission, &id, key(2), Some(second.part), part(50_000_000), 4096).await;
    assert!(late.is_err());
    assert_eq!(writer.head().meta.staging_root(), &root);
    assert_eq!(writer.abandon_publication(admission, &id, renewed.manifest).await.unwrap(), root.charged_bytes());
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
}

/// SHARD-v2 R40: a staged Publish at a single log carries a reservation turn and is ordered by the writer's own book like any
/// turn-bearing decision: a ticket the book holds no live turn for is refused before the manifest settles anything (the staged
/// stock is kept), and the holder's publication takes its turn and ends it in its receipt frame. (Unrun; guessed fixture: the
/// deadline formula of `local_reservation_defers_a_candidate_until_the_holder_settles_and_replays_its_receipt`.)
#[tokio::test]
async fn a_staged_publish_takes_its_turn_and_ends_it_with_its_receipt() {
    use std::num::{NonZeroU32, NonZeroU64};
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{
        filter::{Predicate, ValidSelect},
        model::TableName,
        reservation::{AfterConflict, ChargingLimits, DecidingConflict, Footprint, StockLimit, Ticket, Turn},
        submit::Evidence,
    };
    use rtdb_value::coord::{DatabaseId, LogId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let lease = NonZeroU64::new(10_000_000).unwrap();
    writer.options.reservation_policy = crate::ReservationPolicy::Fixed(Some(ChargingLimits {
        attempt_lease_micros: lease,
        stock: StockLimit { count: NonZeroU32::new(4).unwrap(), lease_micros: lease },
    }));
    let head = writer.head();
    let basis = head.cut().basis;
    let predicate = Predicate {
        table: TableName::new("app", "items").unwrap(), places: [b"a".to_vec()].into(), families: Default::default(),
        valid: ValidSelect::All, filter: None,
    };
    let conflict = AfterConflict::admitted(DecidingConflict {
        database: basis.database_id(), principal: [3; 32], scope: [1; 32],
        incarnation: head.meta.incarnation_at(basis.position()), position: basis.position(), attempt: [4; 32], guard: 0,
    }, vec![Footprint::Predicate(predicate)]);
    let deadline = Timestamp(writer.reservation_now().0 + 5_000_000);
    let issued = writer.redeem_local_conflict(admission.writer.epoch, conflict, deadline).await.unwrap();

    let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap() };
    let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
    let staged = writer.stage_publication_part(admission, &id, PartKey { cell: PartCell::HOME, name: vec![1] }, None, part, 11).await.unwrap();
    let held = writer.head().meta.staging_root().charged_bytes();
    assert!(held > 0, "the part holds staging stock until its publication settles");

    let unknown = Turn {
        attempt: Some(Ticket::new(basis.database_id(), issued.ticket.sequence() + 9, issued.lapse)),
    };
    let refused = writer.publish_publication_ordered(
        admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted(), unknown, false, None, None, None, Default::default(), None,
    ).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_INVALID, "the book holds no live turn for the ticket");
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), held, "a refused publication settles nothing");

    let own = Turn { attempt: Some(issued.ticket.clone()) };
    let receipt = writer.publish_publication_ordered(
        admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted(), own, false, None, None, None, Default::default(), None,
    ).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
    assert_eq!(writer.head().meta.reservation_register().reservations().count(), 0, "the turn ended in the publication's receipt frame");
}

#[tokio::test]
async fn a_publication_installs_a_home_global_and_placed_rows_at_one_version() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, PlaceBy, TableDef},
        submit::{Evidence, Mutation, Submit},
    };

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let id = PublicationId { database: binding.db_log, principal: [3; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap() };
    let register = b"selector";
    writer.apply_transaction(&GuardedWrite::adapter(id.principal, Submit {
        fence_lineage: None, blinding: None,
        database_id: binding.db_log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap(), guards: vec![],
        ops: vec![Mutation::Define(TableDef {
            table: table(), columns: vec![ColumnDef {
                name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None,
            }], indexes: vec![], valid_mode: false.into(), expires: false, place_by: Some(PlaceBy::place()),
            domain: None,
        })], alternative: None, within: None,
    })).await.unwrap();
    let before = writer.head().cut().basis.version();

    let global = Part::new(vec![], vec![Mutation::SetGlobal {
        key: register.to_vec(), value_digest: [8; 32],
    }], None).unwrap();
    let add = add();
    let row_cell = {
        let head = writer.head();
        let snapshot = head.snapshot();
        let table = add.table.table_ref();
        let keys = snapshot.lineage_keys();
        let place = rtdb_tx::typed::placer::place_in(keys, snapshot.placement(&table), &add.place);
        rtdb_tx::typed::placer::cell_in(keys, &table, place, &rtdb_value::place::row_key(&add.place, &add.id))
    };
    let placed = PartKey { cell: PartCell::at(row_cell), name: b"placed".to_vec() };
    assert_ne!(placed.cell, PartCell::HOME);
    assert!(writer.stage_publication_part(admission, &id, placed.clone(), None, global.clone(), 8192).await.is_err());
    writer.stage_publication_part(admission, &id, PartKey {
        cell: PartCell::HOME, name: b"global".to_vec(),
    }, None, global, 8192).await.unwrap();
    let staged = writer.stage_publication_part(admission, &id, placed, None,
        Part::new(vec![], vec![Mutation::Add(add)], None).unwrap(), 8192).await.unwrap();
    assert_eq!(writer.head().cut().basis.version(), before);
    assert_eq!(writer.head().meta.named_generation(register, before), None);

    let receipt = writer.publish_publication(admission, &id, staged.manifest, None,
        None, DecisionVisibility::unrestricted()).await.unwrap();
    let Some(Evidence::Applied { adds, .. }) = receipt.adapter else { panic!("applied receipt") };
    assert_eq!(adds.len(), 1);
    let version = receipt.basis.version();
    assert!(version > before);
    assert_eq!(writer.head().meta.named_generation(register, version), Some(version));
    assert_eq!(writer.head().meta.named_generation(register, before), None);
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
}

#[tokio::test]
async fn staged_global_expectations_follow_the_decider_and_bind_replay() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::{Evidence, GlobalRef, Guard, Mutation, Refusal, Submit};
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let id = PublicationId { database: binding.db_log, principal: [3; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"selector".to_vec() };
    let set = |byte| Mutation::SetGlobal { key: key.name.clone(), value_digest: [byte; 32] };
    let change = |byte: u8| GuardedWrite::adapter(id.principal, Submit {
        fence_lineage: None, blinding: None,
        database_id: binding.db_log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([(byte).max(1); 16]).unwrap(), guards: vec![],
        ops: vec![set(byte)], alternative: None, within: None,
    });
    let incarnation = writer.head().meta.fence_incarnation();
    let part = |generation, expected, ops| Part::new(vec![Guard::Global {
        record: GlobalRef::Named(key.name.clone()), generation,
    }], ops, None).unwrap().with_expected_incarnation(Some(expected)).unwrap();
    let first = writer.apply_transaction(&change(1)).await.unwrap().basis.version();

    let staged = writer.stage_publication_part(admission, &id, key.clone(), None,
        part(first, incarnation, vec![set(4)]), 8192).await.unwrap();
    let second = writer.apply_transaction(&change(2)).await.unwrap().basis.version();
    let visibility = DecisionVisibility::unrestricted();
    let refused = writer.publish_publication(admission, &id, staged.manifest, None,
        None, visibility.clone()).await.unwrap();
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::GlobalChangedAt { guard: 0 }))));
    assert_eq!(writer.head().cut().basis.version(), second);

    let other_incarnation = rtdb_typed::fence::FenceIncarnation { marker: Version(second.0 + 1), ..incarnation };
    let fresh = writer.stage_publication_part(admission, &id, key.clone(), Some(staged.part),
        part(second, other_incarnation, vec![set(4)]), 8192).await.unwrap();
    let refused = writer.publish_publication(admission, &id, fresh.manifest, None,
        None, visibility.clone()).await.unwrap();
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::IncarnationChanged))));
    assert_eq!(writer.head().cut().basis.version(), second);

    let correct = writer.stage_publication_part(admission, &id, key.clone(), Some(fresh.part),
        part(second, incarnation, vec![set(4)]), 8192).await.unwrap();
    assert_ne!(fresh.manifest, correct.manifest);
    let tail = part(second, incarnation, vec![]);
    let receipt = writer.publish_publication(admission, &id, correct.manifest, Some(&tail),
        None, visibility.clone()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(writer.head().meta.named_generation(&key.name, receipt.basis.version()), Some(receipt.basis.version()));
    let retry = writer.publish_publication(admission, &id, correct.manifest, Some(&tail),
        None, visibility.clone()).await.unwrap();
    assert_eq!(retry, Receipt { replayed: true, ..receipt });
    let changed = part(first, incarnation, vec![]);
    let refused = writer.publish_publication(admission, &id, correct.manifest, Some(&changed),
        None, visibility).await.unwrap();
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
}

/// A typed submission carries its window in `within`, not in the request's own window, and the arm's fence judges that one.
#[tokio::test]
async fn an_armed_submit_applies_within_its_fence_and_is_refused_past_it() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_history::history_pin::{PinClass, PinSettling, PinTerms, SettlesOn, settling_key};
    use rtdb_tx::publication;
    use rtdb_typed::submit::{Evidence, HistoryWindow};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&crate::pipeline::tests::put(1, 1, "pin basis")).await.unwrap();
    let database = writer.writes().adapter_writer().await.unwrap().db_log;
    let cut = writer.head().cut();
    let (principal, fence) = ([3; 32], Timestamp(cut.system_time.0 + 30_000_000));
    let key = rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap();
    let request = settling_key(rtdb_typed::submit::receipt_key(&principal, &key).as_bytes());
    writer.forks().pin_feed("placed", cut.basis.position(), Timestamp(cut.system_time.0 + 60_000_000), PinClass::Durable,
        PinTerms { settling: Some(PinSettling { request, on: SettlesOn::Refusal, fence }), account: None }).await.unwrap();
    let submit = |before| {
        let mut submit = publication::join(database, key.clone(), Some(HistoryWindow::Before(before)), []).unwrap();
        submit.ops.push(adapter::Mutation::SetGlobal { key: b"armed".to_vec(), value_digest: [5; 32] });
        submit
    };

    let late = writer.apply_transaction(&GuardedWrite::adapter(principal, submit(Timestamp(fence.0 + 1)))).await.unwrap_err();
    assert_eq!(late.code, crate::errors::PIN_REQUEST_OUTSIDE_FENCE);
    let applied = writer.apply_transaction(&GuardedWrite::adapter(principal, submit(fence))).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(writer.head().meta.pin("placed").map(|pin| pin.settling), Some(None), "its receipt records the placement");
}

/// The write before an armed submission is acknowledged after the submission was decided, at a time past the fence. The next
/// frame carries that witness, and a replay folds it before the record. So the submission is never sealed in that frame.
#[tokio::test]
async fn an_armed_submit_is_withdrawn_once_its_frame_would_carry_a_witness_past_its_fence() {
    use crate::{pipeline::test_support::replayed::assert_replay_agrees, test_support::{Cell, DATABASE}};
    use rtdb_history::history_pin::{PinClass, PinSettling, PinTerms, SettlesOn, settling_key};
    use rtdb_typed::submit::HistoryWindow;
    use rtdb_value::error::{InterruptedKind, Kind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(10_000_000);
    writer.apply_transaction(&crate::pipeline::tests::put(1, 1, "pin basis")).await.unwrap();
    let database = writer.writes().adapter_writer().await.unwrap().db_log;
    let cut = writer.head().cut();
    let (principal, fence) = ([3; 32], Timestamp(cut.system_time.0 + 30_000_000));
    let key = rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap();
    let transaction = rtdb_typed::submit::receipt_key(&principal, &key);
    let settling = PinSettling { request: settling_key(transaction.as_bytes()), on: SettlesOn::Refusal, fence };
    writer.forks().pin_feed("placed", cut.basis.position(), Timestamp(cut.system_time.0 + 90_000_000), PinClass::Durable,
        PinTerms { settling: Some(settling), account: None }).await.unwrap();
    let mut submit = rtdb_tx::publication::join(database, key, Some(HistoryWindow::Before(fence)), []).unwrap();
    submit.ops.push(adapter::Mutation::SetGlobal { key: b"armed".to_vec(), value_digest: [5; 32] });
    let submit = GuardedWrite::adapter(principal, submit);

    let epoch = writer.authority().unwrap();
    let earlier = decide_fresh(&mut writer, &crate::pipeline::tests::put(2, 2, "earlier")).await;
    let armed = decide_fresh(&mut writer, &submit).await;
    assert_eq!(armed.decision.as_ref().and_then(crate::speculation::HeadDecision::settles_before), Some(fence));
    cell.at(fence.0 + 10_000_000);
    writer.writes().commit_group(epoch, vec![earlier]).await.unwrap();
    let withdrawn = writer.writes().commit_group(epoch, vec![armed]).await.err().expect("the fence has passed");
    assert_eq!(withdrawn.kind, Kind::Interrupted(InterruptedKind::Withdrawn), "nothing was sent, so it may be asked again");
    assert_replay_agrees(&writer).await;

    let again = writer.apply_transaction(&submit).await.unwrap_err();
    assert_eq!(again.code, crate::errors::PIN_REQUEST_OUTSIDE_FENCE, "a repeat is refused for good");
    writer.apply_transaction(&crate::pipeline::tests::put(3, 3, "carrier")).await.unwrap();
    let head = writer.head();
    assert!(head.meta.pin("placed").is_none() && head.meta.pin_request_refused(transaction.as_bytes(), None));
    assert_replay_agrees(&writer).await;
}

async fn decide_fresh(writer: &mut WriterCore, request: &GuardedWrite) -> Append {
    let planned = writer.writes().decide_one(request, TransactionOrder::Local, &VerifiedClaims::default(), None,
        rtdb_tx::adapter::FreshPremises::NONE).await.unwrap();
    let Planned::Append(mut write) = planned else { panic!("a fresh decision is appended") };
    write.materialize_entry().unwrap();
    write
}

/// An attempt too large for an inline Submit is published. Its pins are armed on its retry key, whichever verb orders it.
#[tokio::test]
async fn a_published_attempt_settles_the_pins_armed_on_its_retry_key() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_history::history_pin::{PinClass, PinSettling, PinTerms, SettlesOn, settling_key};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::{Evidence, HistoryWindow};

    for applies in [true, false] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&crate::pipeline::tests::put(1, 1, "pin basis")).await.unwrap();
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
        let key = rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap();
        let id = PublicationId { database: admission.writer.db_log, principal: [3; 32], key };
        let cut = writer.head().cut();
        let request = settling_key(rtdb_typed::submit::receipt_key(&id.principal, &id.key).as_bytes());
        let fence = Timestamp(cut.system_time.0 + 30_000_000);
        writer.forks().pin_feed("released", cut.basis.position(), Timestamp(cut.system_time.0 + 60_000_000),
            PinClass::Durable, PinTerms::default()).await.unwrap();
        for (name, on) in [("placed", SettlesOn::Refusal), ("released", SettlesOn::Commit)] {
            writer.forks().pin_feed(name, cut.basis.position(), Timestamp(cut.system_time.0 + 60_000_000), PinClass::Durable,
                PinTerms { settling: Some(PinSettling { request, on, fence }), account: None }).await.unwrap();
        }
        let part = PartKey { cell: PartCell::HOME, name: vec![1] };
        let staged = writer.stage_publication_part(admission, &id, part, None, Part::new(Vec::new(), Vec::new(), None).unwrap(), 11).await.unwrap();
        let within = Some(HistoryWindow::Before(if applies { fence } else { Timestamp(1) }));
        let receipt = writer.publish_publication(admission, &id, staged.manifest, None, within, DecisionVisibility::unrestricted()).await.unwrap();
        assert_eq!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), applies);
        let held = |name| writer.head().meta.pin(name).map(|pin| pin.settling);
        assert_eq!(held("placed"), applies.then_some(None), "an applied receipt records the placement and a refused one frees it");
        assert_eq!(held("released"), (!applies).then_some(None), "the applied receipt frees the pin its commit releases");
    }
}

/// A Publish of a key an inline Submit was received under applies nothing, and its staged parts stay releasable.
#[tokio::test]
async fn one_retry_key_applies_once_whichever_verb_orders_it() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{self, Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::{Evidence, Refusal};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let key = rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap();
    let id = PublicationId { database: admission.writer.db_log, principal: [3; 32], key };
    let at = PartKey { cell: PartCell::HOME, name: vec![1] };
    let staged = writer.stage_publication_part(admission, &id, at, None, Part::new(Vec::new(), Vec::new(), None).unwrap(), 11).await.unwrap();
    let mut submit = publication::join(id.database, id.key.clone(), None, []).unwrap();
    submit.ops.push(adapter::Mutation::SetGlobal { key: b"inline".to_vec(), value_digest: [5; 32] });
    let inline = writer.apply_transaction(&GuardedWrite::adapter(id.principal, submit)).await.unwrap();
    assert!(matches!(inline.adapter, Some(Evidence::Applied { .. })));
    let published = writer.publish_publication(admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(published.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))), "the key already has its receipt: {:?}", published.adapter);
    assert_eq!(writer.head().cut().basis, inline.basis);
    assert!(writer.abandon_publication(admission, &id, staged.manifest).await.unwrap() > 0);
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
}

#[tokio::test]
async fn publish_commits_its_receipt_and_releases_stock_at_one_order_point() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::{Evidence, HistoryWindow, Refusal};
    use rtdb_value::coord::{DatabaseId, LogId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let before = writer.head().cut();
    let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap() };
    let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
    let part_key = PartKey { cell: PartCell::HOME, name: vec![1] };
    let staged = writer.stage_publication_part(admission, &id, part_key.clone(), None, part.clone(), 11).await.unwrap();
    let receipt = writer.publish_publication(admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
    let Some(Evidence::Applied { head, .. }) = receipt.adapter else { panic!("applied receipt") };
    assert_eq!(head.cut.through, receipt.basis.version());
    assert!(receipt.basis.version() > before.basis.version());
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
    let key = id.receipt_key();
    drop(writer);
    let mut writer = cell.writer(DATABASE, 2).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let reopened = writer.writes().tx_status(&key).await.unwrap();
    assert_eq!(reopened.basis, receipt.basis);
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);

    let replayed = writer.publish_publication(admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed, reopened);
    let before_inline = writer.head().cut();
    let inline = rtdb_tx::publication::join(id.database, id.key.clone(), None, [&part]).unwrap();
    let conflict = writer.apply_transaction(&GuardedWrite::adapter(id.principal, inline)).await.unwrap();
    assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
    assert_eq!(writer.head().cut().basis, before_inline.basis);
    for (manifest, tail, within) in [
        ([0; 32], None, None),
        (staged.manifest, Some(&part), None),
        (staged.manifest, None, Some(HistoryWindow::NotBefore(Timestamp(3)))),
    ] {
        let changed = writer.publish_publication(admission, &id, manifest, tail, within, DecisionVisibility::unrestricted()).await.unwrap();
        assert!(matches!(changed.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
    }
    let error = writer.stage_publication_part(admission, &id, part_key, None, part, 11).await.unwrap_err();
    assert_eq!(error.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
    assert_eq!(writer.head().cut().basis, receipt.basis);
}

#[tokio::test]
async fn recorded_publish_window_refusal_closes_stage_even_when_the_prepared_root_is_current() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::{Evidence, HistoryWindow, Refusal, WindowSide};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let id = PublicationId { database: admission.writer.db_log, principal: [3; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"first".to_vec() };
    let other = PartKey { cell: PartCell::HOME, name: b"second".to_vec() };
    let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
    let staged = writer.stage_publication_part(admission, &id, key.clone(), None, part.clone(), 8192).await.unwrap();

    let head = writer.head();
    let held = head.meta.staging_root().clone();
    let units = part.validate_stage(head.snapshot(), other.cell).unwrap();
    let pages = writer.publication_pages().await.unwrap();
    let directory = crate::publication::Directory::new(&pages, &writer.options.memory);
    let (_, edit) = directory.stage(&held, &id, other, None, part.clone(), 8192).await.unwrap();
    let edit = edit.unwrap();
    pages.finish().await.unwrap();

    let within = Some(HistoryWindow::Before(head.cut().system_time));
    let original = writer.publish_publication(admission, &id, staged.manifest, None, within,
        DecisionVisibility::unrestricted()).await.unwrap();
    assert_eq!(original.adapter, Some(Evidence::Refused(Refusal::OutsideWindow(WindowSide::Late))));
    assert_eq!(writer.head().meta.staging_root(), &held);
    let until = writer.longest_lease().await;
    let install = StagingRootInstall::Stage { units: &units, staging_limit: 8192, manifest: [0; 32], lease_until: until, lease_cutoff: until };
    let error = writer.commit_staging_root(admission, &id, edit, install).await.unwrap_err();
    assert_eq!(error.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
    let duplicate = writer.stage_publication_part(admission, &id, key, None, part, 8192).await.unwrap_err();
    assert_eq!(duplicate.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
    assert_eq!(writer.head().meta.staging_root(), &held);

    let released = writer.abandon_publication(admission, &id, staged.manifest).await.unwrap();
    assert_eq!(released, held.charged_bytes());
    drop(writer);
    let mut writer = cell.writer(DATABASE, 2).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let replayed = writer.publish_publication(admission, &id, staged.manifest, None, within,
        DecisionVisibility::unrestricted()).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!((replayed.basis, replayed.system_time, replayed.adapter), (original.basis, original.system_time, original.adapter));
    let changed = writer.publish_publication(admission, &id, staged.manifest, None, None,
        DecisionVisibility::unrestricted()).await.unwrap();
    assert_eq!(changed.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict)));
    assert_eq!(writer.head().cut().basis, original.basis);
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
}

#[tokio::test]
async fn staged_parts_survive_writer_replay_and_abandon_has_no_row_effects() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
    use rtdb_value::coord::{DatabaseId, LogId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let before = writer.head().cut();
    let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [2; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: vec![4] };
    let lease = StageLease::Requested { until: writer.longest_lease().await };
    let part = Part::new(Vec::new(), Vec::new(), None).unwrap().with_stage_lease(Some(lease));
    let staged = writer.stage_publication_part(admission, &id, key.clone(), None, part.clone(), 11).await.unwrap();
    drop(writer);
    let mut writer = cell.writer(DATABASE, 2).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let pages = rtdb_fold_persisted::history::StagingPageReader::new(&writer.store);
    let protected = writer.head().meta.staging_root().reachable_objects(&pages).await.unwrap();
    let claims = rtdb_reclaim_ledger::collection::CollectionRecords::new(&writer.store).log_tail_claims(DATABASE).await.unwrap();
    let tail = claims.into_iter().map(|claim| claim.object).collect::<BTreeSet<_>>();
    assert!(!protected.is_empty());
    assert!(protected.is_subset(&tail));
    assert_eq!(writer.stage_publication_part(admission, &id, key.clone(), None, part.clone(), 11).await.unwrap(), staged);
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 11);
    assert_eq!(writer.abandon_publication(admission, &id, staged.manifest).await.unwrap(), 11);
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
    assert_eq!(writer.head().cut(), before);
    drop(writer);
    let mut writer = cell.writer(DATABASE, 3).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    assert_eq!(writer.abandon_publication(admission, &id, staged.manifest).await.unwrap(), 11);
    assert!(writer.abandon_publication(admission, &id, [0; 32]).await.is_err());
    assert!(writer.stage_publication_part(admission, &id, key, None, part, 11).await.is_err());
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
    assert_eq!(writer.head().cut(), before);
}

#[tokio::test]
async fn publication_commands_require_the_seated_writer_binding() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
    use rtdb_typed::submit::{AdapterWriter, Evidence, SubmitGrant};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut core = cell.writer(DATABASE, 1).await;
    core.options.staging_stock_bytes = 11;
    let lease = StageLease::Requested { until: core.longest_lease().await };
    let handle = WriterHandle::new(core);
    let writer = handle.adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer, grant: None, request: None };
    let stale = PublicationAdmission { writer: AdapterWriter { epoch: writer.epoch + 1, ..writer }, grant: None, request: None };
    let expired = PublicationAdmission { writer, grant: Some(SubmitGrant { expiry: Timestamp::MIN, erases: false }), request: None };
    let id = PublicationId { database: writer.db_log, principal: [2; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: vec![4] };
    let part = Part::new(Vec::new(), Vec::new(), None).unwrap().with_stage_lease(Some(lease));
    let stage = |admission| handle.stage_publication_part(admission, id.clone(), key.clone(), None, part.clone(), DecisionVisibility::unrestricted());

    assert_eq!(stage(stale).await.unwrap_err().code, crate::errors::FENCED);
    assert_eq!(stage(expired).await.unwrap_err().code, crate::errors::WORKLOAD_GRANT);
    let overstock = PartKey { cell: PartCell::HOME, name: vec![4, 5] };
    assert_eq!(
        handle.stage_publication_part(admission, id.clone(), overstock, None, part.clone(), DecisionVisibility::unrestricted()).await.unwrap_err().code,
        crate::errors::STAGING_EXHAUSTED,
    );
    let staged = stage(admission).await.unwrap();
    let publish = |admission| handle.publish_publication(admission, id.clone(), staged.manifest,
        None, None, DecisionVisibility::unrestricted());
    assert_eq!(handle.abandon_publication(stale, id.clone(), staged.manifest).await.unwrap_err().code, crate::errors::FENCED);
    let refused = publish(stale).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::FENCED);
    assert!(refused.prior_use_unknown());
    let original = publish(admission).await.unwrap().0;
    assert!(matches!(original.adapter, Some(Evidence::Applied { .. })));
    let replayed = publish(stale).await.unwrap().0;
    assert!(replayed.replayed);
    assert_eq!(replayed.basis, original.basis);
}

#[tokio::test]
async fn a_staging_directory_is_charged_at_its_order_point_without_moving_the_row_cut() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
    use rtdb_format::cow_page::{PageDigest, RootParts, RootRef};
    use rtdb_value::object::PhysicalObjectName;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let id = rtdb_tx::publication::PublicationId {
        database: binding.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap(),
    };
    let before = writer.head().cut();
    let next = StagingRoot::new(
        Some(RootRef::try_from(RootParts {
            address: PhysicalObjectName { database_id: Uuid::from_u128(0x00000000000040008000000000000002), sequence: 10 },
            digest: PageDigest([1; 32]), length: 1024, height: 0, summary: vec![],
        }).unwrap()),
        2048,
        None,
        None,
    ).unwrap();
    let stage = StagingRootEdit::new(StagingRoot::EMPTY, next.clone());
    let units = rtdb_tx::publication::Part::new(vec![], vec![], None).unwrap()
        .validate_stage(writer.head().snapshot(), rtdb_tx::publication::PartCell::HOME).unwrap();
    let until = writer.longest_lease().await;
    let install = |staging_limit| StagingRootInstall::Stage { units: &units, staging_limit, manifest: [0; 32], lease_until: until, lease_cutoff: until };
    let refused = writer.commit_staging_root(admission, &id, stage.clone(), install(2047)).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::STAGING_EXHAUSTED);
    assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
    writer.commit_staging_root(admission, &id, stage.clone(), install(2048)).await.unwrap();
    assert_eq!(writer.head().meta.staging_root(), &next);
    let stale = writer.commit_staging_root(admission, &id, stage, install(0)).await.unwrap_err();
    assert_eq!(stale.kind, Kind::Conflict(ConflictKind::PublicationMoved {
        cause: rtdb_value::error::PublicationMoveCause::Root,
    }));
    let unchanged = StagingRootEdit::new(next.clone(), next.clone());
    writer.commit_staging_root(admission, &id, unchanged, install(0)).await.unwrap();
    writer.commit_staging_root(admission, &id, StagingRootEdit::new(next, StagingRoot::EMPTY), StagingRootInstall::Abandon).await.unwrap();
    assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
    assert_eq!(writer.head().cut(), before);
}

#[tokio::test]
async fn a_grant_that_expires_before_staging_root_install_leaves_the_root_and_cut_held() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
    use rtdb_typed::submit::SubmitGrant;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let id = rtdb_tx::publication::PublicationId {
        database: binding.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap(),
    };
    let expiry = Timestamp(writer.options.wall.now().as_micros().saturating_add(100));
    let admission = PublicationAdmission { writer: binding, grant: Some(SubmitGrant { expiry, erases: false }), request: None };
    writer.begin_publication(admission, &id).await.unwrap();
    let cut = writer.head().cut();
    cell.time.store(expiry.0, std::sync::atomic::Ordering::SeqCst);
    let edit = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY);
    let error = writer.commit_staging_root(admission, &id, edit, StagingRootInstall::Abandon).await.unwrap_err();
    assert_eq!(error.code, crate::errors::WORKLOAD_GRANT);
    assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
    assert_eq!(writer.head().cut(), cut);
}

#[tokio::test]
async fn protected_staging_abandons_or_erases_only_the_retired_part_keys() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_blob::{error::Error, key::ObjectKey};
    use rtdb_fold_persisted::history::StagingPageReader;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::Submit;
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let bind = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bind, grant: None, request: None };
    let publication = |key: u8| PublicationId { database: bind.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let protected = |unit: &[u8]| Part::new(Vec::new(), vec![adapter::Mutation::Add(BoundedAdd {
        units_on_create: [unit.to_vec()].into(), ..add()
    })], None).unwrap();
    let store = cell.units();
    let read = StagingPageReader::new(&store);
    let before = writer.head().cut();
    let abandoned = writer.stage_publication_part(admission, &publication(2), key.clone(), None, protected(b"unit/other"), 4096).await.unwrap();
    let first = writer.head().meta.staging_root().protected_payloads(&read).await.unwrap();
    assert_eq!(first.len(), 1);
    let erased = writer.stage_publication_part(admission, &publication(3), key.clone(), None, protected(b"unit/subject"), 4096).await.unwrap();
    assert_ne!(abandoned.manifest, erased.manifest);
    assert_eq!(writer.head().cut(), before);
    let both = writer.head().meta.staging_root().protected_payloads(&read).await.unwrap();
    let abandoned_object = ObjectKey::new(first.first().unwrap().to_string()).unwrap();
    let erased_object = ObjectKey::new(both.difference(&first).next().unwrap().to_string()).unwrap();

    drop(writer);
    let mut writer = cell.writer(DATABASE, 2).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let charge = writer.abandon_publication(admission, &publication(2), abandoned.manifest).await.unwrap();
    assert_eq!(writer.abandon_publication(admission, &publication(2), abandoned.manifest).await.unwrap(), charge);
    assert!(matches!(store.read_object(&abandoned_object, rtdb_store::ObjectRead::Fresh).await, Err(Error::KeyPunctured { .. })));
    assert!(store.read_object(&erased_object, rtdb_store::ObjectRead::Fresh).await.is_ok());

    let request = GuardedWrite::adapter([1; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: bind.db_log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([6; 16]).unwrap(), guards: vec![], ops: vec![erase()],
        alternative: None, within: None,
    });
    let previous = writer.state().head;
    let receipt = cell.erase(&mut writer, &request).await.unwrap();
    assert!(receipt.erasure.is_some());
    assert_eq!(writer.state().head.0, previous.0 + 1);
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
    drop(writer);
    let mut writer = cell.writer(DATABASE, 3).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let release = writer.abandon_publication(admission, &publication(3), erased.manifest).await.unwrap_err();
    assert!(matches!(release.kind, Kind::Conflict(ConflictKind::StagedErased { position, released_bytes: Some(bytes) })
        if position == receipt.basis.position() && bytes > 0));
    let publish = writer.publish_publication(admission, &publication(3), erased.manifest, None, None, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert_eq!(publish.kind, release.kind);
    assert!(matches!(store.read_object(&erased_object, rtdb_store::ObjectRead::Fresh).await, Err(Error::KeyPunctured { .. })));
    assert!(CollectionRecords::new(&store).staged_payload_page(DATABASE, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().is_empty());
    let refusal = writer.stage_publication_part(admission, &publication(3), key, None, protected(b"unit/subject"), 4096).await.unwrap_err();
    assert_eq!(refusal.erased_unit(), Some(b"unit/subject".as_slice()));
}

/// F01-6: an ancestor's erase acknowledged after a Stage last read the ledgers and before it uploads. The erase job may
/// already have read this member's custody, so the Stage must upload nothing.
#[tokio::test(start_paused = true)]
async fn a_stage_overtaken_by_an_ancestors_erase_uploads_no_payload() {
    use crate::{pipeline::tests::{end_idle_hold, put}, test_support::{CHILD, Cell, DATABASE}};
    use rtdb_blob::key::ObjectKey;
    use rtdb_fold_persisted::{durable_roots::put_birth_root, meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom};
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::Submit;

    for overtaken in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut root = cell.writer(DATABASE, 1).await;
        root.apply_transaction(&put(1, 1, "history")).await.unwrap();
        let origin = root.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
        let birth = root.forks().shared_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
        put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
        cell.logs.observer(CHILD).adopt_fork(birth.root, birth.basis).await.unwrap();
        let mut member = cell.writer(CHILD, 1).await;

        let bind = member.writes().adapter_writer().await.unwrap();
        let admission = PublicationAdmission { writer: bind, grant: None, request: None };
        let id = PublicationId { database: bind.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap() };
        let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
        let part = Part::new(Vec::new(), vec![adapter::Mutation::Add(BoundedAdd {
            units_on_create: [b"unit/subject".to_vec()].into(), ..add()
        })], None).unwrap();
        let head = member.head();
        let held = head.meta.staging_root().clone();
        let units = part.validate_stage(head.snapshot(), key.cell).unwrap();
        member.require_staging_units_open(&units).await.unwrap();
        let pages = member.publication_pages().await.unwrap();
        let (staged, edit) = crate::publication::Directory::new(&pages, &member.options.memory)
            .stage(&held, &id, key.clone(), None, part.clone(), 4096).await.unwrap();

        let store = cell.units();
        let records = CollectionRecords::new(&store);
        let custody = records.staged_payload_page(CHILD, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap();
        assert_eq!(custody.len(), 1, "custody is recorded while the erase job can still read it");
        let object = ObjectKey::new(custody[0].address.to_string()).unwrap();
        assert!(!cell.stored(&object).await, "no byte is uploaded before the ledgers are read again");

        if overtaken {
            end_idle_hold(&member).await;
            let database_id = root.writes().adapter_writer().await.unwrap().db_log.bytes();
            let request = GuardedWrite::adapter([1; 32], Submit {
                fence_lineage: None, blinding: None, database_id, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([6; 16]).unwrap(), guards: vec![], ops: vec![erase()],
                alternative: None, within: None,
            });
            assert!(cell.erase(&mut root, &request).await.unwrap().erasure.is_some());
        }
        let until = member.longest_lease().await;
        let install = StagingRootInstall::Stage {
            units: &units, staging_limit: 4096, manifest: staged.manifest, lease_until: until, lease_cutoff: until,
        };
        let installed = member.install_stage(admission, &id, &pages, &units, edit.unwrap(), install).await;
        let left = records.staged_payload_page(CHILD, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap();
        if overtaken {
            assert_eq!(installed.unwrap_err().erased_unit(), Some(b"unit/subject".as_slice()));
            assert!(!cell.stored(&object).await, "the overtaken Stage uploaded its payload");
            assert!(left.is_empty(), "the refused Stage left its custody behind");
            assert_eq!(member.head().meta.staging_root(), &held);
            let later = member.stage_publication_part(admission, &id, key, None, part, 4096).await.unwrap_err();
            assert_eq!(later.erased_unit(), Some(b"unit/subject".as_slice()), "the member has not resolved the erase");
            assert!(records.staged_payload_page(CHILD, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().is_empty());
        } else {
            installed.unwrap();
            assert!(cell.stored(&object).await);
            assert_eq!(left.len(), 1);
            assert_ne!(member.head().meta.staging_root(), &held);
        }
    }
}

#[tokio::test]
async fn restore_preserves_surviving_abandon_and_records_its_own_staging_release() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::Submit;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let bind = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bind, grant: None, request: None };
    let id = |tag: u8| PublicationId { database: bind.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([(tag).max(1); 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: vec![1] };
    let body = Part::new(Vec::new(), Vec::new(), None).unwrap();
    let write = |tag: u8| GuardedWrite::adapter([1; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: bind.db_log.bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([(tag).max(1); 16]).unwrap(),
        guards: vec![],
        ops: vec![adapter::Mutation::SetGlobal { key: vec![1], value_digest: [tag; 32] }],
        alternative: None,
        within: None,
    });

    cell.at(10_000);
    let surviving = writer.stage_publication_part(admission, &id(2), key.clone(), None, body.clone(), 4096).await.unwrap();
    let bytes = writer.abandon_publication(admission, &id(2), surviving.manifest).await.unwrap();
    let cap = writer.apply_transaction(&write(5)).await.unwrap();
    cell.at(20_000);
    writer.apply_transaction(&write(6)).await.unwrap();
    let undone = writer.stage_publication_part(admission, &id(3), key.clone(), None, body.clone(), 4096).await.unwrap();
    writer.abandon_publication(admission, &id(3), undone.manifest).await.unwrap();
    let pending = writer.stage_publication_part(admission, &id(4), key.clone(), None, body.clone(), 4096).await.unwrap();
    let pending_bytes = writer.head().meta.staging_root().charged_bytes();

    cell.at(30_000);
    writer.forks().restore_to(cap.system_time).await.unwrap();
    let marker = writer.head().meta.last_restore_marker().unwrap().0;
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
    assert!(writer.head().meta.staging_root().release_ledger().is_some());
    drop(writer);

    let mut writer = cell.writer(DATABASE, 2).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    let at = writer.state().head;
    assert_eq!(writer.abandon_publication(admission, &id(2), surviving.manifest).await.unwrap(), bytes);
    let former = writer.abandon_publication(admission, &id(3), undone.manifest).await.unwrap_err();
    assert_eq!(former.kind, Kind::Conflict(ConflictKind::PublicationMoved {
        cause: rtdb_value::error::PublicationMoveCause::Manifest,
    }));
    let release = writer.abandon_publication(admission, &id(4), pending.manifest).await.unwrap_err();
    assert_eq!(release.kind, Kind::Conflict(ConflictKind::StagedRestored {
        position: marker, cap: cap.basis.position(), released_bytes: pending_bytes,
    }));
    let closed = writer.stage_publication_part(admission, &id(4), key.clone(), None, body.clone(), 4096).await.unwrap_err();
    assert_eq!(closed.kind, release.kind, "a key whose part a restore took takes no other one");
    assert_eq!(writer.state().head, at);
    let anew = writer.stage_publication_part(admission, &id(3), key, None, body, 4096).await.unwrap();
    assert_ne!(anew.manifest, undone.manifest, "the same body staged anew commits under its own salt");
}

#[tokio::test]
async fn a_flush_goes_on_after_the_floor_passes_a_staging_release() {
    use crate::{pipeline::{flush::history_floor_in_force, tests::put}, test_support::{Cell, DATABASE}};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(std::time::Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let bind = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bind, grant: None, request: None };
    let id = PublicationId { database: bind.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap() };
    let body = Part::new(Vec::new(), Vec::new(), None).unwrap();
    let staged = writer.stage_publication_part(admission, &id, PartKey { cell: PartCell::HOME, name: vec![1] }, None, body, 4096).await.unwrap();
    writer.abandon_publication(admission, &id, staged.manifest).await.unwrap();
    let released = writer.head().cut().basis.position();
    assert!(writer.head().meta.staging_root().release_ledger().is_some());

    let mut above = None;
    for key in 2..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        above = Some(writer.apply_transaction(&put(key, i64::from(key), "above")).await.unwrap());
    }
    let raised = writer.raise_floor(above.unwrap().basis.position()).await;
    let floor = history_floor_in_force(&writer.db_log.seat().unwrap().log).await.unwrap();
    assert!(floor > released, "the floor {floor} passed the release at {released}");

    for key in 4..=5u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.apply_transaction(&put(key, i64::from(key), "flushed")).await.unwrap();
        writer.flush_writer().flush().await.expect("the floor passing a staging release stops no flush");
    }
    raised.unwrap();
    assert!(writer.head().meta.staging_root().release_ledger().is_some(), "a Stage before the closing could still be live");
    assert!(writer.stage_publication_part(admission, &id, PartKey { cell: PartCell::HOME, name: vec![2] }, None,
        Part::new(Vec::new(), Vec::new(), None).unwrap(), 4096).await.is_err(), "the key is closed");
    cell.at(32_000_000);
    writer.apply_transaction(&put(6, 6, "witnessed")).await.unwrap();
    writer.apply_transaction(&put(7, 7, "folds the witness")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.head().meta.staging_root().release_ledger().is_none(), "the release is retired");
}

#[tokio::test]
async fn staged_payload_retirement_respects_the_home_root_and_writer_epoch() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_blob::{error::Error, key::ObjectKey};
    use rtdb_fold_persisted::history::{StagingPageReader, StagingRoot};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let bind = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bind, grant: None, request: None };
    let id = PublicationId { database: bind.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let body = Part::new(Vec::new(), vec![adapter::Mutation::Add(BoundedAdd {
        units_on_create: [b"unit/held".to_vec()].into(), ..add()
    })], None).unwrap();
    let staged = writer.stage_publication_part(admission, &id, key, None, body, 4096).await.unwrap();
    let store = cell.units();
    let head = writer.head();
    let root = head.meta.staging_root();
    let reader = StagingPageReader::new(&store);
    let payloads = root.protected_payloads(&reader).await.unwrap();
    let object = ObjectKey::new(payloads.first().unwrap().to_string()).unwrap();

    super::publication::retire_unheld_payloads(
        &store, DATABASE, bind.epoch.checked_sub(1).unwrap(), writer.options.units.lineage(), &StagingRoot::EMPTY,
        &cell.keeper_time(DATABASE),
    ).await.unwrap();
    assert!(store.read_object(&object, rtdb_store::ObjectRead::Fresh).await.is_ok());

    writer.retire_staged_payload_keys().await.unwrap();
    assert!(store.read_object(&object, rtdb_store::ObjectRead::Fresh).await.is_ok());
    writer.abandon_publication(admission, &id, staged.manifest).await.unwrap();
    assert!(matches!(store.read_object(&object, rtdb_store::ObjectRead::Fresh).await, Err(Error::KeyPunctured { .. })));
    assert!(
        !rtdb_reclaim_ledger::collection::CollectionRecords::new(store.as_ref())
            .retired_key_leases(DATABASE).await.unwrap().entries.is_empty(),
        "F13-Q13: retiring unheld staged payload keys must record a RetiredKeyLease(Unbounded)",
    );
}

#[tokio::test]
async fn publish_rejects_an_unreadable_home_part_without_settling_its_stock() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_blob::{error::MISSING_OBJECT, key::ObjectKey};
    use rtdb_fold_persisted::history::StagingPageReader;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let bind = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bind, grant: None, request: None };
    let id = PublicationId { database: bind.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let body = Part::new(Vec::new(), vec![adapter::Mutation::Add(BoundedAdd {
        units_on_create: [b"unit/counter".to_vec()].into(), ..add()
    })], None).unwrap();
    let staged = writer.stage_publication_part(admission, &id, key, None, body, 4096).await.unwrap();
    let store = cell.units();
    let reader = StagingPageReader::new(&store);
    let cut = writer.head().cut();
    let root = writer.head().meta.staging_root().clone();
    let payloads = root.protected_payloads(&reader).await.unwrap();
    let object = ObjectKey::new(payloads.first().unwrap().to_string()).unwrap();
    cell.lose(&object).await;

    let error = writer.publish_publication(admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert_eq!(error.code, MISSING_OBJECT);
    assert_eq!(writer.head().cut(), cut);
    assert_eq!(writer.head().meta.staging_root(), &root);
}

#[tokio::test]
async fn stage_refuses_a_closed_binding_proposal_before_installing_a_part() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{erase::binding::{BindingIntent, BindingRef, BoundUnit}, submit::{EraseUnits, PutRow, Submit}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let id = PublicationId { database: binding.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let old = BoundUnit::new_dated(37, 0, [5; 10]).unwrap();
    let older = BoundUnit::new_dated(37, 0, [4; 10]).unwrap();
    let fresh = BoundUnit::new_dated(37, 0, [6; 10]).unwrap();
    let erase = GuardedWrite::adapter(id.principal, Submit {
        fence_lineage: None, blinding: None,
        database_id: id.database.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(), guards: vec![], alternative: None, within: None,
        ops: vec![adapter::Mutation::Erase(EraseUnits { units: [old.bytes(), older.bytes()].into(), permit: [1; 32], hold: None, requested_at: None })],
    });
    let receipt = cell.erase(&mut writer, &erase).await.unwrap();
    assert!(receipt.erasure.is_some());

    let part = |proposed: &[BoundUnit]| Part::new(Vec::new(), vec![adapter::Mutation::PutBound {
        table: table(), row: PutRow {
            bound_debits: Default::default(),
            id: b"row".to_vec(), place: b"place".to_vec(), units: BTreeSet::new(),
            valid_from: None, valid_to: None, expires: None, columns: Default::default(),
        }, bindings: proposed.iter().zip(1..).map(|(unit, subject)| {
            BindingRef { place: b"place".to_vec(), subject: [subject; 32], intent: BindingIntent::Propose(*unit) }
        }).collect(),
    }], None).unwrap();
    let refused = writer.stage_publication_part(admission, &id, key.clone(), None, part(&[fresh, old, older]), 4096).await.unwrap_err();
    assert_eq!(refused.erased_unit(), Some(old.bytes().as_slice()));
    assert_eq!(rtdb_tx::errors::staged_binding_location(&refused),
        Some(rtdb_tx::anchors::StageBindingLocation { mutation_ordinal: 0, binding_ref_index: 1 }));
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
    assert_eq!(writer.head().cut().basis, receipt.basis);

    writer.stage_publication_part(admission, &id, key, None, part(&[fresh]), 4096).await.unwrap();
    assert!(writer.head().meta.staging_root().charged_bytes() > 0);
}


#[tokio::test]
async fn staged_binding_conflict_names_the_reference_without_settling_the_part() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{
        erase::binding::{self, BindingIntent, BindingRef, BoundUnit},
        model::TableDef,
        submit::PutRow,
    };
    use rtdb_value::{labels::{ReaderScope, Visibility, WriteLabels}};
    use rtdb_value::cell::{Cell as CellAddress};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let writer_binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: writer_binding, grant: None, request: None };
    let id = PublicationId { database: writer_binding.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap() };
    let write = |retry: u8, ops| GuardedWrite::adapter(id.principal, adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id: id.database.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([(retry).max(1); 16]).unwrap(), guards: vec![], alternative: None, within: None, ops,
    });
    let defined = writer.apply_transaction(&write(3, vec![
        adapter::Mutation::Define(TableDef {
            table: table(), columns: vec![], indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
            domain: None,
        }),
        adapter::Mutation::DefineGoverned {
            def: binding::definition(), visibility: Visibility { column: "_place".into() },
        },
    ])).await.unwrap();
    assert!(matches!(defined.adapter, Some(adapter::Evidence::Applied { .. })));

    let place = b"singleton".to_vec();
    let proposal = |subject: [u8; 32], nonce: u8| {
        let key = rtdb_value::place::row_key(&place, &subject);
        let CellAddress::At(cell) =
        rtdb_tx::typed::placer::place_row(&writer.head(), &binding::table(), &key).unwrap()
            else { panic!("binding point has a numeric cell"); };
        BindingRef { place: place.clone(), subject, intent: BindingIntent::Propose(BoundUnit::new_dated(cell, 0, [nonce; 10]).unwrap()) }
    };
    let incumbent = proposal([7; 32], 1);
    let conflicting = proposal([7; 32], 2);
    let first = proposal([9; 32], 3);
    let carrier = |id: &[u8], bindings| adapter::Mutation::PutBound {
        table: table(), row: PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(), place: place.clone(), units: BTreeSet::new(),
            valid_from: None, valid_to: None, expires: None, columns: Default::default(),
        }, bindings,
    };
    cell.reach(writer.head().cut().system_time.0 + 1);
    let seeded = writer.apply_transaction(&write(4, vec![carrier(b"seed", vec![incumbent.clone()])])).await.unwrap();
    assert!(matches!(seeded.adapter, Some(adapter::Evidence::Applied { .. })));
    cell.reach(writer.head().cut().system_time.0 + 1);

    let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let part = Part::new(vec![], vec![carrier(b"staged", vec![first, conflicting.clone()])], None).unwrap();
    let staged = writer.stage_publication_part(admission, &id, key, None, part, 8192).await.unwrap();
    let before = writer.head().cut();
    let held = writer.head().meta.staging_root().clone();
    let blind = ReaderScope::PublicOnly.for_decision().with_write_labels(WriteLabels::Only([place].into()));
    let refused = writer.publish_publication(admission, &id, staged.manifest, None, None, blind).await.unwrap();
    assert_eq!(refused.adapter, Some(adapter::Evidence::Unrecorded(adapter::Refusal::BindingConflict {
        mutation: 0, current: incumbent.intent.unit(), binding_ref_index: 1, binding_ref: conflicting,
    })));
    assert_eq!(writer.head().cut(), before);
    assert_eq!(writer.head().meta.staging_root(), &held);
}

#[tokio::test]
async fn a_unit_closed_after_stage_preparation_prevents_root_installation() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_fold_persisted::history::StagingRoot;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::Submit;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let id = PublicationId { database: binding.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap() };
    let part_key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let subject = b"unit/subject".to_vec();
    let part = Part::new(Vec::new(), vec![adapter::Mutation::Add(BoundedAdd {
        units_on_create: [subject.clone()].into(), ..add()
    })], None).unwrap();
    let units = part.validate_stage(writer.head().snapshot(), part_key.cell).unwrap();
    writer.require_staging_units_open(&units).await.unwrap();
    let pages = writer.publication_pages().await.unwrap();
    let directory = crate::publication::Directory::new(&pages, &writer.options.memory);
    let (_, edit) = directory.stage(&StagingRoot::EMPTY, &id, part_key, None, part, 4096).await.unwrap();
    pages.finish().await.unwrap();
    let erase = GuardedWrite::adapter(id.principal, Submit {
        fence_lineage: None, blinding: None,
        database_id: id.database.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([6; 16]).unwrap(), guards: vec![], ops: vec![erase()],
        alternative: None, within: None,
    });
    let receipt = cell.erase(&mut writer, &erase).await.unwrap();
    assert!(receipt.erasure.is_some());
    let until = writer.longest_lease().await;
    let staging = StagingRootInstall::Stage { units: &units, staging_limit: 4096, manifest: [0; 32], lease_until: until, lease_cutoff: until };
    let error = writer.commit_staging_root(admission, &id, edit.unwrap(), staging).await.unwrap_err();
    assert_eq!(error.erased_unit(), Some(subject.as_slice()));
    assert_eq!(rtdb_tx::errors::staged_binding_location(&error), None);
    assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
    assert_eq!(writer.head().cut().basis, receipt.basis);
}

#[tokio::test]
async fn staged_unchanged_guards_survive_reopen_and_conflict_only_on_their_covered_rows() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{model::TableDef, submit::{Evidence, PutRow, Refusal, Submit}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let publication = |key: u8| PublicationId { database: binding.db_log, principal: [1; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap() };
    let write = |key: u8, ops| GuardedWrite::adapter([1; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: binding.db_log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap(),
        guards: vec![], ops, alternative: None, within: None,
    });
    let row = |place: &[u8]| adapter::Mutation::Put {
        table: table(), row: PutRow {
            bound_debits: Default::default(),
            id: b"row".to_vec(), place: place.to_vec(), units: BTreeSet::new(),
            valid_from: None, valid_to: None, expires: None, columns: Default::default(),
        },
    };
    let before = writer.apply_transaction(&write(3, vec![adapter::Mutation::Define(TableDef {
        table: table(), columns: vec![], indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
    })])).await.unwrap().basis.position();
    writer.apply_transaction(&write(4, vec![row(b"earlier-unrelated")])).await.unwrap();
    let part = Part::new(vec![adapter::Guard::Unchanged {
        predicate: Predicate {
            table: table(), places: [b"guarded".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All, filter: None,
        },
        since: before,
    }, adapter::Guard::Absent {
        predicate: Predicate {
            table: table(), places: [b"empty".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All, filter: None,
        },
    }], vec![], None).unwrap();
    let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let first = writer.stage_publication_part(admission, &publication(5), key.clone(), None, part.clone(), 4096).await.unwrap();
    let second = writer.stage_publication_part(admission, &publication(6), key.clone(), None, part, 4096).await.unwrap();
    drop(writer);

    let mut writer = cell.writer(DATABASE, 2).await;
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
    writer.apply_transaction(&write(7, vec![row(b"later-unrelated")])).await.unwrap();
    let applied = writer.publish_publication(admission, &publication(5), first.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    let charge = writer.head().meta.staging_root().charged_bytes();
    assert!(charge > 0);

    writer.apply_transaction(&write(8, vec![row(b"empty")])).await.unwrap();
    let conflict = writer.publish_publication(admission, &publication(6), second.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 1, competitor: Some(_) }))));
    writer.apply_transaction(&write(9, vec![row(b"guarded")])).await.unwrap();
    let conflict = writer.publish_publication(admission, &publication(6), second.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), charge);
}


#[tokio::test]
async fn row_retries_need_an_available_durable_prefix() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::{seat::Health, tests::put};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.seat.phase.fail(|_| Health::Unavailable(None));
    let claims = VerifiedClaims::default();
    let request = put(1, 1, "unavailable");

    let single = writer.writes().decide_one(&request, TransactionOrder::Local, &claims, None, rtdb_tx::adapter::FreshPremises::NONE).await;
    assert!(matches!(single, Err(error) if error.code.name == "rtdb/no-writer"));
    let group = writer.writes().decide_group(vec![
        pinned_input(&request, &claims, &mut None),
        pinned_input(&put(2, 2, "unavailable"), &claims, &mut None),
    ]).await;
    assert_eq!(group.len(), 2);
    assert!(group.into_iter().all(|result| matches!(result, decisions::GroupDecision::Decided(Err(error)) if error.code.name == "rtdb/no-writer")));
}

#[tokio::test]
async fn control_reads_refuse_cleanly_without_a_recovered_prefix() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::seat::Health;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.seat.phase.fail(|_| Health::Unavailable(None));
    let handle = WriterHandle::new(writer);

    let applied = handle.applied_head().await;
    assert!(matches!(applied, Err(error) if error.code.name == "rtdb/no-writer"));
    let floors = handle.applied_fence_floors().await;
    assert!(matches!(floors, Err(error) if error.code.name == "rtdb/no-writer"));
    let census = handle.recorded_census_at(None).await;
    assert!(matches!(census, Err(error) if error.code.name == "rtdb/no-writer"));
}

#[tokio::test]
async fn grouped_witnessed_writes_take_successive_grant_versions_and_times() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::tests::put;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let predecessor = writer.apply_transaction(&put(1, 1, "prior")).await.unwrap();
    cell.at(10_000);
    let speculation = writer.seat.phase.writer().unwrap();
    let first = speculation.next;
    let upper = speculation.keeper_time.witness().await.unwrap().upper();
    let time = upper.max(predecessor.system_time.next().unwrap());
    let stream = writer.state().stream;
    let writes = [put(2, 2, "first"), put(3, 3, "second")];
    let claims = VerifiedClaims::default();
    let mut prepared = [None, None];
    let requests = writes.iter().zip(&mut prepared).map(|(request, slot)| pinned_input(request, &claims, slot)).collect();

    let decisions = writer.writes().decide_group(requests).await;
    assert_eq!(decisions.len(), 2);
    let expected = [(first, time), (Lsn(first.0 + 1), time.next().unwrap())];
    for (decision, (position, time)) in decisions.into_iter().zip(expected) {
        let decisions::GroupDecision::Decided(Ok(Planned::Append(mut write))) = decision else { panic!("expected an append"); };
        write.materialize_entry().unwrap();
        let Some(rtdb_tx::transact::EntryBatch::Application(tx)) = rtdb_tx::transact::EntryBatch::read(&write.entry.sections).unwrap() else {
            panic!("expected a transaction record");
        };
        let version = stream.version(position).unwrap();
        assert_eq!(write.at, position);
        assert_eq!(write.version, version);
        assert_eq!(tx.receipt().basis.version(), version);
        assert_eq!(tx.receipt().system_time, time);
    }
}

#[tokio::test]
async fn a_group_defers_an_unticketed_submit_that_overlaps_a_live_turn() {
    use std::num::{NonZeroU32, NonZeroU64};
    use crate::test_support::{Cell, DATABASE};
    use super::super::tests::{adapter_definition, adapter_put, adapter_table};
    use rtdb_typed::{
        filter::{Predicate, ValidSelect},
        reservation::{AfterConflict, ChargingLimits, DecidingConflict, Footprint, StockLimit},
        submit::{Evidence, Mutation, Submit},
    };

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let principal = [1; 32];
    let submission = |key: u8, ops| GuardedWrite::adapter(principal, Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*DATABASE.as_bytes())).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap(), guards: Vec::new(), ops, alternative: None, within: None,
    });
    writer.apply_transaction(&submission(1, vec![Mutation::Define(adapter_definition())])).await.unwrap();
    let lease = NonZeroU64::new(10_000_000).unwrap();
    writer.options.reservation_policy = crate::ReservationPolicy::Fixed(Some(ChargingLimits {
        attempt_lease_micros: lease, stock: StockLimit { count: NonZeroU32::MIN, lease_micros: lease },
    }));
    let head = writer.head();
    let conflict = AfterConflict::admitted(DecidingConflict {
        database: *DATABASE.as_bytes(), principal: [2; 32], scope: [3; 32], incarnation: head.incarnation(),
        position: head.ordering_position(), attempt: [4; 32], guard: 0,
    }, vec![Footprint::Predicate(Predicate {
        table: adapter_table(), places: BTreeSet::from([b"home".to_vec()]), families: BTreeSet::new(),
        valid: ValidSelect::All, filter: None,
    })]);
    let authority = writer.authority().unwrap();
    let deadline = Timestamp(writer.reservation_now().0 + 5_000_000);
    writer.redeem_local_conflict(authority.epoch.0, conflict, deadline).await.unwrap();

    let blocked = submission(2, vec![adapter_put(b"reserved", b"blocked", &[])]);
    let mut definition = adapter_definition();
    definition.table = rtdb_typed::model::TableName::new("app", "unrelated").unwrap();
    let sibling = submission(3, vec![Mutation::Define(definition)]);
    let claims = VerifiedClaims::default();
    let decisions = writer.writes().decide_group(vec![
        pinned_input(&blocked, &claims, &mut None),
        pinned_input(&sibling, &claims, &mut None),
    ]).await;
    let [blocked, sibling]: [_; 2] = decisions.try_into().ok().unwrap();
    assert!(matches!(blocked, decisions::GroupDecision::Decided(Err(error)) if error.code == rtdb_tx::errors::RESERVATION_DEFERRED));
    let decisions::GroupDecision::Decided(Ok(Planned::Append(write))) = sibling else { panic!("the unrelated submission must append") };
    let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
    let [receipt]: [Receipt; 1] = receipts.try_into().unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
}

#[tokio::test]
async fn a_durable_row_retry_is_answered_before_parking_refuses_admission() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::tests::put;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let request = put(1, 1, "original");
    let original = writer.apply_transaction(&request).await.unwrap();
    let before = writer.db_log.head().await.unwrap();
    writer.seat.phase.begin_parking().unwrap();

    let retry = writer.apply_transaction(&request).await.unwrap();
    assert_eq!(retry, Receipt { replayed: true, ..original });

    let claims = VerifiedClaims::default();
    let mut decisions = writer.writes().decide_group(vec![
        pinned_input(&put(1, 2, "changed"), &claims, &mut None),
        pinned_input(&put(2, 2, "new"), &claims, &mut None),
    ]).await.into_iter();
    assert!(matches!(decisions.next(), Some(decisions::GroupDecision::Decided(Err(error))) if error.code.name == "rtdb/idempotency-key"));
    assert!(matches!(decisions.next(), Some(decisions::GroupDecision::Decided(Err(error))) if error.code.name == "rtdb/parking"));
    assert_eq!(writer.db_log.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_retry_and_conflicting_body_wait_for_the_original_receipt() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::tests::put;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let work = |request| {
        let (reply, answer) = oneshot::channel();
        (Work { request, claims: VerifiedClaims::default(), origin: Origin::Local(reply), prefetched: None, timing: None, force_stamped: false, preparation: Preparation::Pinned }, answer)
    };
    let (original, mut original_answer) = work(put(1, 1, "original"));
    let (retry, mut retry_answer) = work(put(1, 1, "original"));
    let mut elsewhere = put(1, 1, "original");
    elsewhere.anchor = rtdb_value::id::Place::At([7; 4]);
    let (other, other_answer) = work(elsewhere);
    let (changed, mut changed_answer) = work(put(1, 2, "changed"));
    let mut staged = VecDeque::new();
    let mut joined = JoinedRetries::default();

    stage_batch(&mut writer, &mut staged, &mut joined, vec![original, retry, changed, other], &mut submission::SideRefresh::default()).await;
    assert_eq!(staged.len(), 1);
    assert!(matches!(original_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    assert!(matches!(retry_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    assert!(matches!(changed_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

    let Staged { work, write, .. } = staged.pop_front().unwrap();
    let mut authority = writer.write_view().append_authority(write.entry.epoch).unwrap();
    let Appended { accepted, .. } = authority.append(vec![write]).await.ok().unwrap();
    let receipts = writer.writes().publish_staged(authority.writer_epoch, accepted).await.unwrap().receipts();
    let [receipt]: [Receipt; 1] = receipts.try_into().unwrap();
    joined.answer(&writer, work, Ok(receipt)).await;

    let original = original_answer.await.unwrap().unwrap();
    let retry = retry_answer.await.unwrap().unwrap();
    assert_eq!(retry, Receipt { replayed: true, ..original });
    let missing = other_answer.await.unwrap().unwrap_err();
    assert_eq!(missing.code, rtdb_tx::errors::UNKNOWN_TRANSACTION);
    assert!(missing.prior_use_unknown());
    assert_eq!(changed_answer.await.unwrap().unwrap_err().code.name, "rtdb/idempotency-key");
}

#[tokio::test]
async fn retained_and_joined_conflicts_expose_only_the_callers_projected_receipt_position() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::tests::{put, request, table};
    use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Declaration, RowEffect};
    use rtdb_value::{labels::{ReaderScope, Visibility}, value::Value};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let declaration = request(1, CatalogEffect::Declare {
        table: table(), change: Declaration::Visibility(Visibility { column: "label".into() }),
    });
    writer.apply_transaction(&declaration).await.unwrap();
    let labelled = |key, id, label, value| {
        let mut write = put(key, id, value);
        let RowEffect::Put { rows, .. } = &mut write.then.rows[0] else { unreachable!() };
        rows[0].cells.insert("label".into(), TxCell::Value(Value::Binary(vec![label])));
        write
    };
    writer.apply_transaction(&labelled(2, 1, 2, "hidden before")).await.unwrap();
    let scope = || {
        let labels = LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) };
        let visibility = ReaderScope::scoped(labels.clone()).for_decision();
        Scope { labels, namespace: [7; 32], visibility }
    };
    let work = |request| {
        let (reply, answer) = oneshot::channel();
        (Work { request, claims: VerifiedClaims::default(), origin: Origin::Scoped(scope(), reply), prefetched: None, timing: None, force_stamped: false, preparation: Preparation::Pinned }, answer)
    };
    let visible = labelled(3, 2, 1, "visible");
    let different = labelled(3, 2, 1, "different");
    let (original, original_answer) = work(visible.clone());
    let (joined_retry, joined_answer) = work(different.clone());
    let mut staged = VecDeque::new();
    let mut joined = JoinedRetries::default();
    stage_batch(&mut writer, &mut staged, &mut joined, vec![original, joined_retry], &mut submission::SideRefresh::default()).await;
    let Staged { work, write, .. } = staged.pop_front().unwrap();
    let mut authority = writer.write_view().append_authority(write.entry.epoch).unwrap();
    let Appended { accepted, .. } = authority.append(vec![write]).await.ok().unwrap();
    let [receipt]: [Receipt; 1] = writer.writes().publish_staged(authority.writer_epoch, accepted)
        .await.unwrap().receipts().try_into().unwrap();
    let raw = receipt.basis.position();
    joined.answer(&writer, work, Ok(receipt)).await;
    let projected = original_answer.await.unwrap().unwrap().basis.position();
    let conflict = joined_answer.await.unwrap().unwrap_err();
    let position = |error: &Anomaly| error.context.get("receipt-position").and_then(|value| value.as_u64());
    assert!(projected < raw);
    assert_eq!(position(&conflict), Some(projected));

    writer.apply_transaction(&labelled(4, 3, 2, "hidden after")).await.unwrap();
    let pipeline = WriterHandle::new(writer);
    let replay = pipeline.transact_scoped(visible, scope().labels, [7; 32], scope().visibility).await.unwrap();
    let conflict = pipeline.transact_scoped(different, scope().labels, [7; 32], scope().visibility).await.unwrap_err();
    assert!(replay.replayed);
    assert_eq!(replay.basis.position(), projected);
    assert_eq!(position(&conflict), Some(projected));
}

fn record(inputs: u64, absorbs_erase: Option<Version>) -> Box<PublishRecord> {
    let publication = Publication {
        table_oid: 1,
        base: rtdb_value::coord::Lsn(1),
        inputs: (0..inputs).map(|seq| ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([1; 32]), seq }).collect(),
        tail: None,
        outputs: Vec::new(),
        absorbs_erase, horizon: None,
    };
    Box::new(PublishRecord::fixture(&publication, Vec::new()).unwrap())
}

fn offer(waiting: &mut Waiting<PublicationRequest>, record: Box<PublishRecord>, deadline: Option<Timestamp>) {
    offer_rewrite(waiting, record, deadline, None);
}

fn offer_rewrite(waiting: &mut Waiting<PublicationRequest>, record: Box<PublishRecord>, deadline: Option<Timestamp>, rewrite: Option<CapRewrite>) {
    let class = DerivedClass::of(&record, |_| deadline.ok_or_else(|| Anomaly::from_code(rtdb_value::error::Code::new("test/unknown-deadline", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "unknown")), rewrite);
    assert!(waiting.offer(class, Box::new(PublicationRequest::prepare(*record, rtdb_fold_core::erasure::LedgerMark::empty()).unwrap()), oneshot::channel().0).is_ok());
}

#[tokio::test]
async fn a_planned_entry_carries_its_grants_version_and_the_append_checks_its_position_holds_it() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::tests::put;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let Planned::Append(mut sample) = writer.writes().decide_one(&put(1, 1, "planned"), TransactionOrder::Local, &VerifiedClaims::default(), None, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
    else { panic!("decide_one plans an append") };
    sample.materialize_entry().unwrap();
    assert!(sample.entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME).is_some());
    assert!(places_version(writer.state().stream, &sample));
    for offset in [0, 9] {
        let stream = FrameCoordinates::aligned_at(Lsn(7), Version(7 + offset)).unwrap();
        sample.version = Version(7 + offset);
        sample.at = Lsn(7);
        assert!(places_version(stream, &sample));
        sample.at = Lsn(8);
        assert!(!places_version(stream, &sample), "a position that holds another version is refused at append");
    }
}

#[tokio::test]
async fn maintenance_reopens_after_each_control_and_speculative_write_lands() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::{flush::Trigger, tests::put};
    use rtdb_maintenance::jobs::RetirementOwner;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut db = cell.writer(DATABASE, 1).await;
    db.apply_transaction(&put(1, 1, "base")).await.unwrap();
    db.flush_writer().flush().await.unwrap().unwrap();
    let root = db.flush_read().job_root().unwrap();
    let epoch = db.settled_prefix().unwrap().authority;
    let control = db.writes().reserve_control(epoch, Record::Beacon).unwrap();
    assert_eq!(db.seat.phase.serving().unwrap().pipeline.in_flight(), 0);
    assert_eq!(db.seat.phase.serving().unwrap().acknowledged, db.state().head);
    assert!(db.flush_read().publication_basis().is_err());
    assert!(db.flush_read().job_root().is_none());
    assert!(matches!(db.flush_read().retirement_owners_leased().await.unwrap().as_slice(), [RetirementOwner::Unavailable(_)]));
    assert!(db.flush_writer().job_checkpoint().await.is_err());
    db.writes().commit_one(epoch, control).await.unwrap();
    assert_eq!(db.flush_read().job_root().unwrap().digest, root.digest);

    db.apply_transaction(&put(2, 2, "frozen")).await.unwrap();
    let upload = db.flush_writer().begin_cut(epoch, Trigger::Park).await.unwrap().unwrap();
    let Planned::Append(write) = db.writes().decide_one(
        &put(3, 3, "racing"), TransactionOrder::Local, &VerifiedClaims::default(), None,
        rtdb_tx::adapter::FreshPremises::NONE,
    ).await.unwrap() else { panic!("expected a fresh decision") };
    assert_eq!(db.seat.phase.serving().unwrap().pipeline.in_flight(), 1);
    assert!(db.flush_writer().begin_cut(epoch, Trigger::Policy).await.unwrap().is_none());
    assert!(db.flush_writer().begin_cut(epoch, Trigger::Park).await.is_err());
    assert!(db.flush_read().job_root().is_none());
    assert!(db.settled_flush(epoch).is_err());
    db.writes().commit_one(epoch, write).await.unwrap();
    let files = upload.upload().await.unwrap();
    db.settled_flush(epoch).unwrap().finish_cut(epoch, files).await.unwrap().unwrap();
    assert!(db.flush_read().job_root().unwrap().through > root.through);
    assert!(db.flush_writer().flush().await.unwrap().is_some());
    db.db_log.seat().unwrap().stand().mark_fenced();
    assert!(db.settled_prefix().is_err());
    assert!(db.flush_read().job_root().is_none());
}

/// The durable state cannot name a write that is still being decided. A status that missed there would call it unknown to
/// the log while its row may already be stored.
#[tokio::test]
async fn every_status_reports_a_key_still_being_decided_as_pending() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};
    use rtdb_tx::transact::ReceiptMatch;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut db = cell.writer(DATABASE, 1).await;
    let epoch = db.settled_prefix().unwrap().authority;
    let request = put(1, 1, "deciding");
    let Planned::Append(write) = db.writes().decide_one(
        &request, TransactionOrder::Local, &VerifiedClaims::default(), None, rtdb_tx::adapter::FreshPremises::NONE,
    ).await.unwrap() else { panic!("expected a fresh decision") };
    let queries = || [ReceiptMatch::Key, ReceiptMatch::AdapterFingerprint([7; 32])];
    for wanted in queries() {
        let error = db.writes().anchored_receipt(&request.key, None, Place::Home, wanted).await.unwrap_err();
        assert_eq!(error.code, crate::errors::TRANSACTION_PENDING);
        assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied, "its row may already be stored");
    }
    db.writes().commit_one(epoch, write).await.unwrap();
    for wanted in queries() {
        if let Err(error) = db.writes().anchored_receipt(&request.key, None, Place::Home, wanted).await {
            assert_ne!(error.code, crate::errors::TRANSACTION_PENDING);
        }
    }
    assert!(db.writes().tx_status(&request.key).await.unwrap().replayed);
}

#[tokio::test]
async fn a_full_successor_upload_overlaps_retirement_and_remains_recoverable_on_withdrawal() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::tests::put;
    let cell = Cell::with_limits(rtdb_catalog::Limits { unpublished_bytes: 512 << 10, l0_files_per_table: 64 });
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let mut upload = None;
    start_cut(&mut writer, IdleSlot::of(&mut upload).expect("an empty slot is idle")).await;
    let mut phase = upload.unwrap();
    let first = writer.state().cut.as_ref().unwrap().through();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    writer.flush_cut.upload_gate = Some(Arc::clone(&gate));
    let payload = "x".repeat(8192);
    let first_bytes = writer.head().live().live_batch_bytes();
    let mut last = 1u8;
    while writer.head().live().live_batch_bytes() - first_bytes < 256 << 10 {
        last += 1;
        writer.apply_transaction(&put(last, i64::from(last), &payload)).await.unwrap();
    }
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while writer.state().newest_root().is_none_or(|root| root.root_publish.frontier.0 < first) {
            phase = advance_cut(&mut writer, phase.ready().await, Continuation::IfDue).await.unwrap().task().unwrap();
        }
        let pending = writer.state().cut.as_ref().unwrap();
        assert!(pending.through() > first);
        let boundary = pending.at;
        let frozen = pending.hi.unwrap();
        gate.add_permits(1);
        while gate.available_permits() != 0 { tokio::task::yield_now().await; }
        drop(phase);
        drop(writer);
        let mut successor = cell.writer(DATABASE, 2).await;
        let recovered = successor.state().cut.as_ref().unwrap();
        assert_eq!(recovered.through(), boundary);
        assert_eq!(recovered.hi, Some(frozen));
        successor.flush_writer().flush().await.unwrap().unwrap();
        assert_eq!(successor.state().newest_root().unwrap().root_publish.frontier.0, boundary);
        for key in 1..=last {
            let identity = rtdb_value::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap();
            assert!(successor.writes().tx_status(&identity).await.is_ok());
        }
    }).await.unwrap();
}

#[tokio::test]
async fn policy_flush_reserves_the_last_retention_search_and_keeps_the_current_lease() {
    use crate::test_support::{Cell, DATABASE};
    use super::super::tests::put;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(std::time::Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "held")).await.unwrap();
    cell.at(2_000_000);
    writer.apply_transaction(&put(2, 2, "frozen")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut upload = None;
        start_cut(&mut writer, IdleSlot::of(&mut upload).expect("an empty slot is idle")).await;
        let mut files = upload.unwrap();
        let mut tables = advance_cut(&mut writer, files.ready().await, Continuation::Drain).await.unwrap().task().unwrap();
        let mut image = advance_cut(&mut writer, tables.ready().await, Continuation::Drain).await.unwrap().task().unwrap();
        let mut ready = image.ready().await;
        let mut pin = None;
        for attempt in 0..DROP_ATTEMPTS {
            let gate = Arc::new(tokio::sync::Barrier::new(2));
            writer.flush_cut.retention_gate = Some(Arc::clone(&gate));
            let mut search = advance_cut(&mut writer, ready, Continuation::Drain).await.unwrap().task().unwrap();
            gate.wait().await;
            let reserved = attempt + 1 == DROP_ATTEMPTS;
            assert_eq!(search.blocks_intake(search.is_finished()), reserved);
            if !reserved {
                let key = 3 + attempt as u8;
                writer.apply_transaction(&put(key, i64::from(key), "later")).await.unwrap();
                pin = if pin.is_none() { Some(writer.pin_read(first.basis.version()).unwrap().0) } else { None };
            }
            gate.wait().await;
            ready = search.ready().await;
            assert!(search.blocks_intake(search.is_finished()));
            assert!(writer.state().cut.is_some());
        }
        let mut segments = advance_cut(&mut writer, ready, Continuation::Drain).await.unwrap().task().unwrap();
        assert!(writer.state().cut.is_none());
        assert_eq!(writer.state().newest_root().unwrap().root_publish.reader_lease_floor, pin.unwrap().time());
        assert!(advance_cut(&mut writer, segments.ready().await, Continuation::Drain).await.unwrap().task().is_none());
    }).await.unwrap();
}

#[test]
fn post_cut_turns_seal_after_deadlines_then_yield_before_each_ordinary_publication() {
    let mut waiting = Waiting::default();
    assert!(matches!(waiting.release().as_slice(), [PublicationTurn::Catalog]));
    offer(&mut waiting, record(2, None), None);
    offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(10)));
    offer(&mut waiting, record(2, None), None);
    let turns = waiting.release();
    assert!(matches!(turns.as_slice(), [
        PublicationTurn::Derived(DerivedClass::Erasure { .. }, ..),
        PublicationTurn::Catalog,
        PublicationTurn::Derived(DerivedClass::Compaction, ..),
        PublicationTurn::Derived(DerivedClass::Compaction, ..),
    ]));
    assert_eq!(turns.iter().map(PublicationTurn::allows_writes).collect::<Vec<_>>(), [false, false, true, true]);
}

#[test]
fn an_erasure_rewrite_is_admitted_before_a_compaction_that_waited_longer() {
    let mut waiting = Waiting::default();
    offer(&mut waiting, record(2, None), None);
    offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(10)));
    let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
    assert_eq!(classes, [DerivedClass::Erasure { deadline: Timestamp(10) }, DerivedClass::Compaction]);
    assert!(waiting.drain().is_empty(), "one gap admits every waiting publication");
}

#[test]
fn the_erasure_rewrite_with_the_earlier_deadline_is_admitted_first_whatever_the_arrival_order() {
    let mut waiting = Waiting::default();
    offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(20)));
    offer(&mut waiting, record(0, Some(Version(2))), Some(Timestamp(10)));
    offer(&mut waiting, record(0, Some(Version(3))), None);
    offer(&mut waiting, record(0, Some(Version(4))), Some(Timestamp(10)));
    let admitted = waiting.drain().into_iter()
        .map(|(class, derived, _)| (class, derived.record().publication().absorbs_erase))
        .collect::<Vec<_>>();
    assert_eq!(admitted, [
        (DerivedClass::Erasure { deadline: Timestamp::MIN }, Some(Version(3))),
        (DerivedClass::Erasure { deadline: Timestamp(10) }, Some(Version(2))),
        (DerivedClass::Erasure { deadline: Timestamp(10) }, Some(Version(4))),
        (DerivedClass::Erasure { deadline: Timestamp(20) }, Some(Version(1))),
    ], "an unknown deadline is due now, then earliest deadline first, arrival order within a tie");
}

#[test]
fn a_horizon_rewrite_is_admitted_after_a_compaction() {
    let mut waiting = Waiting::default();
    let expired = Publication { horizon: Some(Timestamp(5)), ..record(1, None).publication().clone() };
    offer(&mut waiting, Box::new(PublishRecord::fixture(&expired, Vec::new()).unwrap()), None);
    offer(&mut waiting, record(2, None), None);
    let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
    assert_eq!(classes, [DerivedClass::Compaction, DerivedClass::Horizon]);
}

#[test]
fn an_indexed_tables_cap_rewrite_is_admitted_after_erasures_and_before_compactions_and_an_unindexed_one_last() {
    let mut waiting = Waiting::default();
    offer_rewrite(&mut waiting, record(1, None), None, Some(CapRewrite::Last));
    offer(&mut waiting, record(2, None), None);
    let expired = Publication { horizon: Some(Timestamp(5)), ..record(1, None).publication().clone() };
    offer(&mut waiting, Box::new(PublishRecord::fixture(&expired, Vec::new()).unwrap()), None);
    offer_rewrite(&mut waiting, record(1, None), None, Some(CapRewrite::First));
    offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(10)));
    let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
    assert_eq!(classes, [
        DerivedClass::Erasure { deadline: Timestamp(10) }, DerivedClass::RestoreIndexes,
        DerivedClass::Compaction, DerivedClass::Horizon, DerivedClass::Materialize,
    ]);
}

#[test]
fn a_full_slot_hands_the_publication_back() {
    let mut waiting = Waiting::default();
    for _ in 0..WAITING_CAPACITY {
        offer(&mut waiting, record(2, None), None);
    }
    assert!(waiting.offer(DerivedClass::Compaction, Box::new(PublicationRequest::prepare(*record(2, None), rtdb_fold_core::erasure::LedgerMark::empty()).unwrap()), oneshot::channel().0).is_err());
}

#[tokio::test]
async fn seeded_read_holders_fill_the_installed_class_across_writer_replay() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_history::history_pin::{PinAccount, PinAccountAsked, PinClass, PinTerms, refused_account, refused_class};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&crate::pipeline::tests::put(1, 1, "pin basis")).await.unwrap();
    let cut = writer.head().cut();
    let after = cut.basis.position();
    let until = Timestamp(cut.system_time.0 + 60_000_000);
    let limit = writer.head().meta.pin_register(&[], None).limits.read;
    let holders: Vec<_> = (0..limit).map(|i| {
        let holder = format!("reader-{i}").into_bytes();
        PinAccountAsked { account: PinAccount::of(&holder, 1), holder }
    }).collect();
    let seed = 41;
    for offset in 0..limit {
        let i = (seed + offset) % limit;
        let terms = PinTerms { account: Some(holders[i].account), settling: None };
        writer.forks().pin_feed(&format!("read-{i}"), after, until, PinClass::Read, terms).await.unwrap();
    }
    drop(writer);
    let mut successor = cell.writer(DATABASE, 2).await;
    let full = successor.head().meta.pin_register(&holders, None);
    assert_eq!(full.occupancy.read, limit, "RT-E13 seed {seed}");
    assert!(full.accounts.iter().all(|account| account.live == 1));
    let refused = successor.forks().pin_feed("extra", after, until, PinClass::Read, PinTerms::default()).await.unwrap_err();
    assert_eq!(refused_class(&refused), Some(PinClass::Read));
    let i = seed % limit;
    let terms = PinTerms { account: Some(holders[i].account), settling: None };
    let refused = successor.forks().pin_feed("duplicate", after, until, PinClass::Read, terms).await.unwrap_err();
    assert_eq!(refused_account(&refused), Some(holders[i].account.id));
    successor.forks().release_pin(&format!("read-{i}")).await.unwrap();
    successor.forks().pin_feed("replacement", after, until, PinClass::Read, terms).await.unwrap();
    assert_eq!(successor.head().meta.pin_register(&holders, None), full);
}

#[tokio::test]
async fn seeded_full_handover_settles_one_holder_across_writer_replay() {
    use crate::test_support::{Cell, DATABASE};
    use rtdb_catalog::Limits;
    use rtdb_fold_persisted::meta::HeadLimits;
    use rtdb_history::history_pin::{
        PinAccount, PinAccountAsked, PinClass, PinSettling, PinTerms, SettlesOn, refused_account, refused_class, settling_key,
    };
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::{Evidence, HistoryWindow, Refusal, WindowSide};

    for seed in [42u8, 43] {
        let applies = seed % 2 == 1;
        let mut limits = HeadLimits::default();
        limits.pins.durable = 2;
        let cell = Cell::with_fold_meta_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 }, limits);
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&crate::pipeline::tests::put(1, 1, "pin basis")).await.unwrap();
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None, request: None };
        let key = rtdb_value::retry_identity::RetryIdentity::perpetual([seed; 16]).unwrap();
        let id = PublicationId { database: admission.writer.db_log, principal: [3; 32], key };
        let cut = writer.head().cut();
        let after = cut.basis.position();
        let until = Timestamp(cut.system_time.0 + 60_000_000);
        let fence = Timestamp(cut.system_time.0 + 30_000_000);
        let request = settling_key(adapter::receipt_key(&id.principal, &id.key).as_bytes());
        let asked = [b"orders".as_slice(), b"peer".as_slice()].map(|holder| PinAccountAsked {
            holder: holder.to_vec(), account: PinAccount::of(holder, 1),
        });
        let terms = |on| PinTerms {
            account: Some(asked[0].account),
            settling: Some(PinSettling { request, on, fence }),
        };
        let class = PinClass::Durable;
        writer.forks().pin_feed("peer", after, until, class, PinTerms {
            account: Some(asked[1].account), settling: None,
        }).await.unwrap();
        writer.forks().pin_feed("old", after, until, class, PinTerms {
            account: Some(asked[0].account), settling: None,
        }).await.unwrap();
        writer.forks().pin_feed("old", after, until, class, terms(SettlesOn::Commit)).await.unwrap();
        let full = writer.head().meta.pin_register(&asked, None);
        assert_eq!((full.occupancy.durable, full.free(class)), (2, 0));
        let mut foreign = terms(SettlesOn::Refusal);
        foreign.settling.as_mut().unwrap().request = settling_key(b"unrelated");
        let denied = writer.forks().pin_feed("foreign", after, until, class, foreign).await.unwrap_err();
        assert_eq!(refused_account(&denied), Some(asked[0].account.id));
        writer.forks().pin_feed("new", after, until, class, terms(SettlesOn::Refusal)).await.unwrap();
        let pending = writer.head().meta.pin_register(&asked, None);
        assert_eq!((pending.occupancy.durable, pending.accounts[0].live, pending.accounts[1].live), (3, 2, 1));
        let denied = writer.forks().pin_feed("overflow", after, until, class, PinTerms::default()).await.unwrap_err();
        assert_eq!(refused_class(&denied), Some(class));

        let part = PartKey { cell: PartCell::HOME, name: vec![seed] };
        let staged = writer.stage_publication_part(admission, &id, part, None, Part::new(Vec::new(), Vec::new(), None).unwrap(), 11).await.unwrap();
        let within = Some(HistoryWindow::Before(if applies { fence } else { Timestamp(1) }));
        let receipt = writer.publish_publication(admission, &id, staged.manifest, None, within, DecisionVisibility::unrestricted()).await.unwrap();
        let (held, freed) = if applies {
            assert!(matches!(receipt.adapter, Some(Evidence::Applied { branch: adapter::Branch::Primary, .. })));
            ("new", "old")
        } else {
            assert_eq!(receipt.adapter, Some(Evidence::Refused(Refusal::OutsideWindow(WindowSide::Late))));
            ("old", "new")
        };
        drop(writer);
        let mut successor = cell.writer(DATABASE, 2).await;
        let head = successor.head();
        assert_eq!(head.meta.pin_register(&asked, None), full, "RT-E13 seed {seed}");
        assert_eq!(head.meta.pin(held).map(|pin| (pin.account, pin.settling)), Some((Some(asked[0].account), None)));
        assert!(head.meta.pin(freed).is_none());
        assert_eq!(head.meta.pin("peer").unwrap().account, Some(asked[1].account));
        let extra = PinTerms { account: Some(asked[0].account), settling: None };
        let denied = successor.forks().pin_feed("extra", after, until, class, extra).await.unwrap_err();
        assert_eq!(refused_account(&denied), Some(asked[0].account.id));
    }
}

#[tokio::test]
async fn release_ownership_transfers_at_enqueue_and_the_close_survives_takeover() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};
    use rtdb_history::history_pin::{PinClass, PinTerms};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut core = cell.writer(DATABASE, 1).await;
    core.apply_transaction(&put(1, 1, "basis")).await.unwrap();
    let cut = core.head().cut();
    let until = Timestamp(cut.system_time.0 + 60_000_000);
    let writer = WriterHandle::new(core);
    drop(writer.release_pin("never-sent"));
    // The current-thread actor cannot run between enqueue and cancellation.
    let mut release = Box::pin(writer.release_pin("late"));
    assert!(futures::poll!(release.as_mut()).is_pending());
    drop(release);
    let head = writer.applied_head().await.unwrap();
    assert!(!head.meta.pin_closed("never-sent", None));
    assert!(head.meta.pin_closed("late", None));
    let (a, b) = tokio::join!(writer.release_pin("late"), writer.release_pin("late"));
    a.unwrap();
    b.unwrap();
    assert_eq!(writer.applied_head().await.unwrap().applied_version(), head.applied_version());
    writer.shutdown().await.unwrap();
    drop(writer);
    let mut next = cell.writer(DATABASE, 2).await;
    assert!(next.head().meta.pin_closed("late", None));
    let refused = next.forks().pin_feed("late", cut.basis.position(), until, PinClass::Read, PinTerms::default()).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/pin-conflict");
    assert!(next.head().meta.pin("late").is_none());
}

#[tokio::test]
async fn closing_the_fifo_before_and_after_handoff_has_different_retry_advice() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};
    use rtdb_value::error::{OutcomeEffect, Retry};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = WriterHandle::new(cell.writer(DATABASE, 1).await);
    let (input, mut queue) = mpsc::channel(1);
    let actor = std::mem::replace(&mut writer.input, input);
    let request = put(1, 1, "interrupted");
    let lost = async {
        let work = queue.recv().await.unwrap();
        drop(work);
        drop(queue);
    };
    let (reply, ()) = tokio::join!(writer.transact(request.clone()), lost);
    let unknown = reply.unwrap_err();
    assert_eq!(unknown.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
    assert_eq!(unknown.retry(), Retry::ResolveFirst);
    assert_eq!(unknown.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(writer.transact(request.clone()).await.unwrap_err().code, crate::errors::WRITE_PIPELINE_CLOSED);
    writer.input = actor;
    assert!(!writer.transact(request).await.unwrap().replayed);
}

#[tokio::test]
async fn dropping_a_queued_caller_does_not_withdraw_its_decision() {
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = WriterHandle::new(cell.writer(DATABASE, 1).await);
    let (input, mut queue) = mpsc::channel(1);
    let actor = std::mem::replace(&mut writer.input, input);
    let request = put(1, 1, "queued");
    {
        let permit = writer.input.reserve().await.unwrap();
        let mut waiting = std::pin::pin!(writer.transact(request.clone()));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(permit);
    }
    assert!(matches!(queue.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
    let queued = tokio::select! {
        work = queue.recv() => work.unwrap(),
        reply = writer.transact(request.clone()) => panic!("reply before dequeue: {reply:?}"),
    };
    drop(queue);
    assert_eq!(writer.transact(request.clone()).await.unwrap_err().code, crate::errors::WRITE_PIPELINE_CLOSED);
    writer.input = actor;
    writer.input.send(queued).await.unwrap();
    let original = writer.tx_status(&request.key).await.unwrap();
    let later = writer.transact(put(2, 1, "queued")).await.unwrap();
    assert!(later.basis.position() > original.basis.position());
    assert!(later.system_time > original.system_time);
    assert_eq!(writer.transact(put(1, 1, "changed")).await.unwrap_err().code, rtdb_tx::errors::IDEMPOTENCY_KEY);
    let retry = writer.transact(request).await.unwrap();
    assert!(retry.replayed);
    assert_eq!(retry, original);
}

#[tokio::test]
async fn recovering_seat_cannot_answer_a_miss_from_the_previous_prefix() {
    use crate::{pipeline::{seat::RecoveryCause, tests::put}, test_support::{Cell, DATABASE}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut database = cell.writer(DATABASE, 1).await;
    let key = put(1, 1, "pending").key;
    let miss = database.writes().tx_status(&key).await.unwrap_err();
    assert_eq!(miss.code, rtdb_tx::errors::UNKNOWN_TRANSACTION);
    database.seat.phase.recover(RecoveryCause::Other);
    let unavailable = database.writes().tx_status(&key).await.unwrap_err();
    assert_ne!(unavailable.code, miss.code);
    assert!(unavailable.prior_use_unknown());
}

#[tokio::test]
async fn a_writer_whose_thread_is_refused_runs_on_its_callers_runtime() {
    use crate::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let database = cell.writer(DATABASE, 1).await;
    let served = database.role();
    assert!(matches!(served, Role::Writer(_)));
    let (input, receive) = mpsc::channel(1);
    let (_control, controls) = mpsc::channel(1);
    let status = Observations {
        status: watch::channel(WriterStatus::of(&database)).0,
        fresh: Arc::new(std::sync::Mutex::new(None)),
        register: Arc::new(std::sync::Mutex::new(None)),
        snapshot: watch::channel(None).0,
    };
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    let actor = WriterActor::isolated(
        runtime, Writer { database, status, input: receive, controls },
        |_| Err(std::io::Error::other("the system has no thread left")),
    );

    assert!(matches!(actor, WriterActor::Shared(_)));
    let (reply, role) = oneshot::channel();
    let inspect = Submission::Inspect(Box::new(move |database| { let _ = reply.send(database.role()); }));
    assert!(input.send(inspect).await.is_ok());
    assert_eq!(role.await.unwrap(), served);
}

#[tokio::test]
async fn a_writer_that_panicked_vacates_its_seat_and_wakes_its_residency() {
    use crate::{SeatOccupancy, pipeline::tests::put, test_support::{Cell, DATABASE}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = WriterHandle::new(cell.writer(DATABASE, 1).await);
    let Role::Writer(epoch) = writer.status().role else { panic!("the writer serves") };
    assert!(writer.status().occupancy.holds(epoch.0));
    let (woken, mut wakes) = mpsc::unbounded_channel();
    writer.on_local_progress(move || { let _ = woken.send(()); });

    writer.end_by_panic().await;

    wakes.recv().await.unwrap();
    let status = writer.status();
    assert_eq!(status.role, Role::Follower);
    assert_eq!(status.occupancy, SeatOccupancy::Vacated);
    assert!(status.occupancy.releases(epoch.0));
    assert_eq!(status.failure.unwrap().code.name, crate::errors::WRITE_PIPELINE_CLOSED.name);
    assert!(writer.bind_submit_writer().is_err());
    let refused = writer.transact(put(1, 1, "after the panic")).await.unwrap_err();
    assert_eq!(refused.code.name, crate::errors::WRITE_PIPELINE_CLOSED.name);
}

#[test]
fn a_moved_publication_is_prepared_again_only_within_one_upload_lease() {
    use rtdb_value::error::PublicationMoveCause;

    let moved = |cause| Anomaly::publication_moved(cause, "moved");
    let last = WRITER_UPLOAD_LEASE - std::time::Duration::from_nanos(1);
    assert!(prepare_again(moved(PublicationMoveCause::Root), last).is_ok());
    assert_eq!(prepare_again(moved(PublicationMoveCause::Root), WRITER_UPLOAD_LEASE).unwrap_err().code, crate::errors::ROOT_OVERTAKEN);
    for error in [moved(PublicationMoveCause::Lease), no_writer()] {
        assert_eq!(prepare_again(error.clone(), std::time::Duration::ZERO).unwrap_err(), error);
    }
}
