use std::collections::BTreeSet;

use rtdb_erasure::progress::EraseEvidence;
use rtdb_index::generation::RouterRetirement;
use rtdb_storage_encoding::{coord::Version, id::Iid};
use rtdb_storage_encoding::id::TableRef;

use super::*;

#[test]
fn only_a_judged_drop_that_stopped_is_told_and_a_refused_one_leaves_no_due() {
    use rtdb_cell_registers::standing::{SuspensionCut, SuspensionParty};

    let identity = SuspensionId { database_id: Uuid::from_u128(1), writer_epoch: 4, retry_key: b"k".to_vec(), began_by: SuspensionParty::caller("owner") };
    let cut = SuspensionCut { head_version: 5, head_position: 9, cut_version: rtdb_storage_encoding::coord::Version(9), time_micros: None, frame_digest: None };
    let suspended = |relied_on| Standing::Live {
        service: Service::Suspended {
            identity: identity.clone(), fence: cut, cut, verified_through: 9, non_erase_at: None, retired_through: 0,
            fence_sealed: None, relied_on,
        },
        quarantine: None,
        retired_move: None, unbound: false,
    };
    for standing in [Standing::default(), suspended(false), suspended(true)] {
        assert_eq!(unended(&standing, DROP_UNFINISHED_AFTER - 1), Unended::Wait);
    }
    assert_eq!(unended(&suspended(true), DROP_UNFINISHED_AFTER), Unended::Left(&identity));
    assert_eq!(unended(&suspended(false), DROP_UNFINISHED_AFTER), Unended::Refused, "its caller can resume it");
    assert_eq!(unended(&Standing::default(), DROP_UNFINISHED_AFTER), Unended::Refused, "it serves");
}

/// Unrun.
#[test]
fn a_suspension_is_told_once_it_outlasts_the_window() {
    let window = std::time::Duration::from_secs(60);
    assert!(!outlasts(1_000, 61_000, window));
    assert!(outlasts(1_000, 61_001, window));
    assert!(!outlasts(1_000, Millis::MAX, std::time::Duration::MAX), "an unbounded window is never outlasted");
}

/// P6-10-cross-pool-drive: a member in another pool is driven by dues of its own pool, keyed by the member. One keyed
/// by the issuer would be held there as a database that lives elsewhere.
#[tokio::test]
async fn a_member_of_another_pool_is_driven_by_its_own_pools_dues() {
    let registers = DueStore::in_memory();
    let (cell, here, there) = (Cell::new("cell"), Pool::new("issuer"), Pool::new("member"));
    let (near, far, ended) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)), Db(Uuid::from_u128(3)));
    let records = registers.control_records();
    records.publish_unnamed_route(&cell, &here, near).await.unwrap();
    records.publish_unnamed_route(&cell, &there, far).await.unwrap();
    assert_eq!(member_pool(&registers, &cell, &here, near).await.unwrap(), None);
    assert_eq!(member_pool(&registers, &cell, &here, ended).await.unwrap(), None, "a member with no route is driven here");
    assert_eq!(member_pool(&registers, &cell, &here, far).await.unwrap(), Some(there.clone()));

    let kinds = [DueKind::Collect, DueKind::Maintenance];
    for _ in 0..2 {
        arm_member_drops(&registers, &cell, &here, far, near, &kinds).await.unwrap();
    }
    let timers = registers.timers();
    let armed: BTreeSet<_> = timers.markers_of(&there, &far.to_string()).await.unwrap().into_iter()
        .map(|marker| (marker.kind, marker.db())).collect();
    assert_eq!(armed, kinds.map(|kind| (kind, Some(far))).into());
    assert!(timers.markers_of(&here, &far.to_string()).await.unwrap().is_empty());
}

/// A collection that another due ran leaves its rest to a stored due, which a node that starts later reads from the same
/// registers.
#[tokio::test]
async fn an_unfinished_collection_of_another_due_outlives_the_node_that_ran_it() {
    let registers = DueStore::in_memory();
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    let (owed, done) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)));
    for db in [owed, done] {
        registers.control_records().publish_unnamed_route(&cell, &pool, db).await.unwrap();
    }
    let left = rtdb_erasure::Collected { deleted: 3, pending: 1, revisit: None };
    arm_unfinished(&registers, &cell, &pool, owed, owed, &left).await.unwrap();
    arm_unfinished(&registers, &cell, &pool, done, done, &rtdb_erasure::Collected { pending: 0, ..left }).await.unwrap();

    let restarted = DueStore::on(registers.directory().clone(), rtdb_effects::system::entropy(), None);
    let kinds = async |db: Db| -> Vec<DueKind> {
        restarted.timers().markers_of(&pool, &db.to_string()).await.unwrap().into_iter().map(|marker| marker.kind).collect()
    };
    assert_eq!(kinds(owed).await, [DueKind::Collect]);
    assert_eq!(kinds(done).await, []);
}

#[tokio::test]
async fn a_standing_one_log_hold_survives_its_due_until_issuer_seat_settle() {
    use rtdb_fold_persisted::obligations::DueReporter;
    use crate::maintenance::due_queue::{Attempt, DueMarker};
    use crate::maintenance::due_runner::CellDueReporter;
    use crate::test_support::hosted_cell::HostedCell;
    use rtdb_format_keys::log_record::scope::FreezeAttempt;
    use rtdb_store::register::NodeId;
    use rtdb_unit_store::{lineage::fork_fence::ForkFence, lineage::fork_fence::HoldOpen, lineage::fork_fence::SlotRecord};
    use rtdb_value::{error::BusyKind, timestamp::Timestamp};

    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let issuer = Uuid::from_u128(1);
    cell.create(issuer).await;
    let registers = DueStore::in_memory();
    let timers = registers.timers();
    let pool = Pool::new("pool");
    let node = NodeId::new("n");
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), node.as_str());
    let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
        ports.due_reporter = Some(reporter.clone());
    }));
    let writer = logs.writer(issuer, 1).await.unwrap();
    let (_, rtdb_storage_encoding::coord::WriterEpoch(epoch)) = logs.observer(issuer).head_with_epoch().await.unwrap();
    let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch, h: 0 };
    let held = [(b"hold".to_vec(), BTreeSet::from([[7; 32]]))].into();
    let fence = ForkFence::hold(issuer, issuer, [2; 32], attempt, held);
    let store = cell.store().as_ref();
    let HoldOpen::Opened(standing) = fence.open_hold(store, Vec::new(), None, None, || 10).await.unwrap() else {
        panic!("the issuer opens a hold in the empty family slot");
    };

    let close = HoldFenceClose(issuer);
    let marker = DueMarker::scope_job(pool.clone(), 0, &ScopeJobDue::HoldFenceClose(close));
    reporter.arm_hold_fence_close(close, close.0).await.unwrap();
    let work = timers.due(&pool, &marker.prefix(), 0, 1).await.unwrap().pop().unwrap();
    let claim = timers.retime(&work, 0, 100, Attempt::Claim { by: &node }).await.unwrap().unwrap();

    let refusal = writer.restore_to(Timestamp(10)).await.unwrap_err();
    assert_eq!(refusal.code.detail, Some(public::ERASURE_FENCED));
    let before = SlotRecord::current(store, issuer).await.unwrap();
    assert_eq!(before.instances, [standing]);

    writer.settle_left_family_hold().await.unwrap();
    assert!(SlotRecord::current(store, issuer).await.unwrap().instances.is_empty(), "the live issuer ends what its erase left");
    let HoldOpen::Opened(_) = fence.open_hold(store, Vec::new(), None, None, || 10).await.unwrap() else {
        panic!("the issuer opens a hold in the empty family slot");
    };

    timers.settle(&claim.work, 1).await.unwrap();
    assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap(), [DueMarker { at: 1, ..marker }]);

    drop(writer);
    let successor = logs.writer(issuer, 2).await.unwrap();
    assert!(matches!(successor.status().role, rtdb_writer::Role::Writer(successor_epoch) if successor_epoch.0 > epoch));
    assert!(SlotRecord::current(store, issuer).await.unwrap().instances.is_empty());
}

#[test]
fn a_live_writer_is_asked_without_a_quorum_round_and_a_redirect_ends_no_awake_due() {
    assert_eq!(awake_standing(NamedWriter::Live), AwakeStanding::Ask);
    assert_eq!(woken(Outcome::Redirect { writer: [4; 32] }), Some(FireOutcome::NotYet));
    assert_eq!(woken(Outcome::Writing { db: Db(Uuid::from_u128(1)) }), None);
}

#[test]
fn a_settled_absence_wakes_over_the_exact_writer_that_was_read() {
    let db = rtdb_log::memory::named("c1", "p1").db(Uuid::from_u128(101));
    let subject = HotWriter::named(
        db, 6, logkeeper_contract::SegmentId(9), [4; 32], rtdb_store::register::NodeId::new("absent-writer"),
    );
    let absence = WriterAbsence::certified_miss(subject, 12);
    assert_eq!(awake_standing(NamedWriter::Absent(absence.clone())), AwakeStanding::Wake(absence));
}

#[test]
fn an_unresolved_writer_is_recovered_only_by_proving_its_segment_fence() {
    assert_eq!(awake_standing(NamedWriter::Unknown), AwakeStanding::ProveFence);
}

#[test]
fn a_contradicting_fence_round_surfaces_as_the_typed_corrupted_refusal() {
    let error = log_error(Cause::Corrupted);
    assert_eq!(error.code, rtdb_log::errors::REFUSED_FAULT);
    assert_ne!(error.code, log_error(Cause::Unreachable).code, "contradicting signed fences are not unavailability");
}

#[test]
fn a_replayed_router_retirement_is_settled_by_its_owners_witness_alone() {
    let (owner, other) = (Uuid::from_u128(2), Uuid::from_u128(3));
    let model = Iid([5; 16]);
    let models = BTreeSet::from([model]);
    let retirement = AfterErase::router_retirement(owner, 9);
    let mut evidence = EraseEvidence::default();
    assert!(owed_after_erase(&retirement, &evidence, &models));
    evidence.router_retirements.insert(RouterRetirement { database: *other.as_bytes(), model, retired_at: Version(10) });
    assert!(owed_after_erase(&retirement, &evidence, &models), "another database's witness is not the owner's");
    evidence.router_retirements.insert(RouterRetirement { database: *owner.as_bytes(), model, retired_at: Version(9) });
    assert!(owed_after_erase(&retirement, &evidence, &models), "a retirement at the erase's own version is not after it");
    evidence.router_retirements.insert(RouterRetirement { database: *owner.as_bytes(), model, retired_at: Version(10) });
    assert!(!owed_after_erase(&retirement, &evidence, &models), "the due fired again finds the witness: a no-op");
}

#[test]
fn only_a_retired_erase_says_that_nothing_is_owed() {
    assert_eq!(ledger_says(Ok(Some(9))).unwrap(), LedgerSays::Entry(9));
    assert_eq!(ledger_says::<u8>(Ok(None)).unwrap(), LedgerSays::Unshown);
    assert_eq!(ledger_says::<u8>(Err(rtdb_erase_ledger::retirement::erase_retired())).unwrap(), LedgerSays::Retired);
    assert_eq!(ledger_says::<u8>(Err(router_retirement_pending())).unwrap_err().code, router_retirement_pending().code);
}

#[test]
fn a_router_follow_up_refuses_another_issuer() {
    let issuer = Db(Uuid::from_u128(1));
    let base = AfterErase::router_retirement(issuer.0, 9);
    let other = AfterErase::router_retirement(Uuid::from_u128(2), 9);
    assert!(require_base_erase_follow_up(issuer, &base).is_ok());
    assert_eq!(require_base_erase_follow_up(issuer, &other).unwrap_err().code, rtdb_cell_registers::errors::DUE_KEY);
}

#[test]
fn a_router_retirement_waits_for_issuer_coverage_and_judged_landings() {
    let (issuer, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let mut evidence = EraseEvidence::default();
    evidence.covered.insert(other, 4);
    assert!(!retirement_ready(issuer, &evidence));
    evidence.covered.insert(issuer, 4);
    assert!(retirement_ready(issuer, &evidence));
    evidence.landed.insert("landing".into());
    assert!(!retirement_ready(issuer, &evidence));
}
