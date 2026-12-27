use rtdb_store::register::Db;
use crate::{Narrowing, SeatGrant, WriterAdmission};
use rtdb_log::ScopeRef;
use rtdb_value::coord::{Lsn, SuspensionFence, Version};
use rtdb_value::error::{GONE, SUSPENDED, WRITER_EPOCH_STALE};

use super::*;

crate::pipeline::test_support::cases::suspended_writer_fixture!();

#[tokio::test]
async fn a_suspended_writer_refuses_every_commit_with_its_scope() {
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    let refused = writer.apply_transaction(&put(4, 4, "after")).await.unwrap_err();
    assert_eq!(refused.code.name, SUSPENDED, "a native write");
    assert_eq!(refused.context.get("fence-position").and_then(|at| at.as_u64()), Some(fence));
    // The binding reads no submit, so it binds; each submit is admitted by its own operations (writer.rs transact_kind).
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mixed = rtdb_typed::submit::Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
        retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([5; 16]).unwrap(),
        guards: vec![],
        ops: vec![
            rtdb_typed::submit::Mutation::Erase(rtdb_typed::submit::EraseUnits {
                units: [b"unit/subject".to_vec()].into(), permit: [7; 32], hold: None,
                requested_at: None,
            }),
            rtdb_typed::submit::Mutation::Delete {
                table: rtdb_typed::model::TableName { schema: "public".into(), name: "notes".into() },
                place: b"tenant".to_vec(), id: b"a".to_vec(), units: Default::default(),
            },
        ],
        alternative: None,
        within: None,
    };
    let refused = writer.writes().adapter_submit(epoch, [4; 32], mixed, rtdb_domain::scope::DecisionScope::unrestricted()).await.unwrap_err();
    assert_eq!(refused.code.name, SUSPENDED, "an erase beside a delete is a write, refused whole");
    assert_eq!(writer.set_history_window(std::time::Duration::from_secs(3_600)).await.unwrap_err().code.name, SUSPENDED);
    assert_eq!(writer.seat_lifecycle().adapter_handoff(None).await.unwrap_err().code.name, SUSPENDED, "no epoch is handed on");
    assert_eq!(writer.head().cut().basis.position(), fence, "nothing a refusal reached moved the head");
    assert!(writer.write_view().erasures_only_between(fence, u64::MAX).await.unwrap().is_some());
}

/// A granted (capability-bearing) submit is ordered through `TransactionOrder::Granted`, whose scope check refused every
/// granted submit while suspended: an erase-only submit under a grant that carries erase rights is admitted past it,
/// with the epoch still checked; a grant without erase rights, a mixed submit and a write stay refused.
#[tokio::test]
async fn a_granted_erasure_passes_the_suspended_scope_only_under_erase_rights() {
    use rtdb_typed::submit::{EraseUnits, Mutation, Submit};
    let cell = Cell::new();
    let (writer, fence) = suspended_writer(&cell).await;
    let Role::Writer(epoch) = writer.role() else { panic!("expected a writer") };
    let typed = |ops: Vec<Mutation>| rtdb_tx::transact::GuardedWrite::adapter([4; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
        retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([6; 16]).unwrap(), guards: vec![], ops, alternative: None, within: None,
    });
    let erase = || Mutation::Erase(EraseUnits { units: [b"unit/subject".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None });
    let delete = || Mutation::Delete {
        table: rtdb_typed::model::TableName { schema: "public".into(), name: "notes".into() },
        place: b"tenant".to_vec(), id: b"a".to_vec(), units: Default::default(),
    };
    writer.require_granted_scope(&typed(vec![erase()]), epoch.0, true).await
        .expect("an erase-only granted submit under erase rights is admitted while suspended");
    assert_eq!(writer.require_granted_scope(&typed(vec![erase()]), epoch.0 + 1, true).await.unwrap_err().code.name,
        WRITER_EPOCH_STALE, "the scope is still checked");
    assert_eq!(writer.require_granted_scope(&typed(vec![erase()]), epoch.0, false).await.unwrap_err().code.name,
        crate::errors::WORKLOAD_GRANT.name, "a grant without erase rights");
    assert_eq!(writer.require_granted_scope(&typed(vec![erase(), delete()]), epoch.0, true).await.unwrap_err().code.name,
        SUSPENDED, "a mixed submit is a write");
    assert_eq!(writer.require_granted_scope(&put(4, 4, "after"), epoch.0, true).await.unwrap_err().code.name,
        SUSPENDED, "a native write");
    assert_eq!(writer.require_scope(epoch.0).await.unwrap_err().code.name, SUSPENDED, "an ungranted scoped call is unchanged");
    assert_eq!(writer.head().cut().basis.position(), fence);
}

#[tokio::test]
async fn reads_while_suspended_are_served() {
    let cell = Cell::new();
    let (writer, fence) = suspended_writer(&cell).await;
    assert_eq!(visible_docs(&writer).await, 1, "the head reads what was committed before the suspension");
    assert_eq!(writer.head().cut().basis.position(), fence);
}

#[tokio::test]
async fn a_call_bound_to_a_writer_epoch_is_suspended_while_suspended_and_gone_once_retired() {
    let cell = Cell::new();
    let (writer, _) = suspended_writer(&cell).await;
    let Role::Writer(epoch) = writer.role() else { panic!("expected a writer") };
    assert_eq!(writer.require_scope(epoch.0).await.unwrap_err().code.name, SUSPENDED);
    assert_eq!(writer.require_scope(epoch.0 + 1).await.unwrap_err().code.name, WRITER_EPOCH_STALE);

    let successor = cell.writer(DATABASE, 2).await;
    let Role::Writer(current) = successor.role() else { panic!("expected a successor") };
    assert!(epoch.0 < current.0);
    successor.require_scope(current.0).await.unwrap();
    assert_eq!(successor.require_scope(epoch.0).await.unwrap_err().code.name, WRITER_EPOCH_STALE);
    drop(successor);

    let resumed = cell.writer_with_grant(DATABASE, 3, SeatGrant::Serving { retired_through: epoch.0 }).await;
    let Role::Writer(resumed_epoch) = resumed.role() else { panic!("expected a resumed successor") };
    assert!(current.0 < resumed_epoch.0);
    assert_eq!(resumed.require_scope(epoch.0).await.unwrap_err().code.name, GONE);
    assert_eq!(resumed.require_scope(resumed_epoch.0 + 1).await.unwrap_err().code.name, WRITER_EPOCH_STALE);
    resumed.require_scope(resumed_epoch.0).await.unwrap();
}

#[test]
fn a_scoped_read_uses_held_admission_without_register_reads_and_skips_the_head_until_its_lease_expires() {
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::Duration;
    use rtdb_store::register::RegisterStore;

    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let monotonic = Arc::clone(det.effects().monotonic());
    det.block_on(async move {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let logs = cell.logs.with_storage(cell.storage.reattached(|ports| ports.row_deadline_store = Some(rtdb_row_deadlines::DeadlineStore::memory_over(RegisterStore::new(cell.marks_space())))));
        let mut writer = logs.writer(DATABASE, 1).await.unwrap();
        let Role::Writer(epoch) = writer.role() else { panic!("expected a writer") };
        let heads = super::seated::count_scope_heads(&mut writer);
        let suspensions = cell.marks.suspension_reads.load(Relaxed);

        let writer_epoch = writer.authority().unwrap();
        writer.writes().append_control(writer_epoch, rtdb_format::log_record::ContinuingRecord::Beacon).await.unwrap();
        let before = heads.load(Relaxed);
        writer.require_scope(epoch.0).await.unwrap();
        writer.require_scope(epoch.0).await.unwrap();
        assert_eq!(heads.load(Relaxed), before);
        assert_eq!(cell.marks.suspension_reads.load(Relaxed), suspensions);

        // No head lease outlasts the keepers' quiet window, whatever rates the acknowledging keepers signed.
        let quiet = Duration::from_micros(writer.db_log.quiet_micros());
        monotonic.sleep(quiet).await;
        writer.require_scope(epoch.0).await.unwrap();
        assert_eq!(heads.load(Relaxed), before + 1);
        assert_eq!(cell.marks.suspension_reads.load(Relaxed), suspensions);

        writer.seat_lifecycle().restrict(Narrowing::ToErasureOnly).unwrap();
        assert_eq!(writer.require_scope(epoch.0).await.unwrap_err().code.name, SUSPENDED);
        assert_eq!(cell.marks.suspension_reads.load(Relaxed), suspensions);
    });
}

#[tokio::test]
async fn a_record_past_the_fence_that_is_not_erasure_is_named_and_raises_its_incident() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let fence = writer.head().cut().basis.position();
    writer.apply_transaction(&put(2, 2, "slipped through")).await.unwrap();
    let incidents = cell.incidents.count(crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL);
    faults.inject(LogCall::Read, WriteError::Definite(Refusal::NotFound));
    let planted = writer.write_view().erasures_only_between(fence, u64::MAX).await.unwrap_err();
    assert!(planted.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::NonEraseRecord)), "{planted:?}");
    assert!(planted.context.get("position").and_then(|at| at.as_u64()).is_some_and(|at| at > fence), "it names the record");
    assert!(cell.incidents.count(crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL) > incidents, "and raises its incident");
    let head = writer.head().cut().basis.position();
    assert!(writer.write_view().erasures_only_between(head, u64::MAX).await.unwrap().is_some_and(|through| through >= head), "nothing lies above the head");
}

#[tokio::test]
async fn a_suspended_writer_finds_erasure_past_its_fence_and_names_the_first_record_that_is_not() {
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    let head = writer.require_prefix().unwrap().head;
    assert_eq!(writer.write_view().non_erase_through(head).await.unwrap(), None,
        "pre-fence puts do not enter the suspension scan, and the claim's boundary cut commits nothing");
    let subject = || vec![EntityId::Binary(adapter_key(b"subject"))];
    let refused = writer.apply_transaction(&request(9, RowEffect::Erase {
        table: adapter_table().table_ref(), ids: subject(), permit_digest: None,
    })).await.unwrap_err();
    assert_eq!(refused.code.name, SUSPENDED, "a native erase is a write; only an erase-only typed submit is the erasure kind");
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let erased = writer.writes().adapter_submit(epoch, [4; 32], rtdb_typed::submit::Submit {
        fence_lineage: None, blinding: None,
        database_id,
        retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(),
        guards: vec![],
        ops: vec![rtdb_typed::submit::Mutation::Erase(rtdb_typed::submit::EraseUnits {
            units: [b"unit/subject".to_vec()].into(), permit: [7; 32], hold: None,
            requested_at: None,
        })],
        alternative: None,
        within: None,
    }, rtdb_domain::scope::DecisionScope::unrestricted()).await.unwrap();
    let head = writer.require_prefix().unwrap().head;
    assert!(head.0 >= erased.basis.position() && head.0 > fence);
    assert_eq!(writer.write_view().non_erase_through(head).await.unwrap(), None, "an erase and its maintenance are erasure");

    drop(writer);
    let mut serving = cell.writer(DATABASE, 2).await;
    let slipped = serving.apply_transaction(&put(5, 5, "slipped through")).await.unwrap().basis.position();
    drop(serving);

    let checked = cell.writer_with_grant(
        DATABASE,
        3,
        SeatGrant::from_admission(WriterAdmission::Suspended {
            scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 },
            fence: Some(SuspensionFence { at: Lsn(fence), version: Version(fence), time_micros: None }),
            retired_through: 0,
        }),
    ).await;
    let head = checked.require_prefix().unwrap().head;
    assert_eq!(checked.write_view().non_erase_through(head).await.unwrap(), Some(slipped), "a put is not erasure");
    drop(checked);

    let deciding = cell.writer_with_grant(
        DATABASE,
        4,
        SeatGrant::from_admission(WriterAdmission::Suspended {
            scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 },
            fence: None,
            retired_through: 0,
        }),
    ).await;
    let head = deciding.require_prefix().unwrap().head;
    assert_eq!(deciding.write_view().non_erase_through(head).await.unwrap(), None, "nothing is read while the suspension is being decided");
    assert_eq!(deciding.drop_limit().unwrap().0, u64::MAX, "and nothing holds a drop");
}

#[tokio::test]
async fn a_suspended_writer_advances_its_automatic_floor_while_refusing_writes() {
    let cell = Cell::new();
    let (mut writer, _) = suspended_writer(&cell).await;
    let epoch = writer.authority().unwrap();
    let refused = writer.apply_transaction(&put(20, 20, "blocked")).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
    writer.flush_read().advance_history_floor(epoch).await.unwrap();
}

#[tokio::test]
async fn a_record_that_a_suspension_refuses_gives_its_position_back() {
    use rtdb_format::log_record::{ContinuingRecord, reservation::{ReservationEvent, ReservationRecord}};

    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    let epoch = writer.authority().unwrap();
    let ended = |sequence| ContinuingRecord::Reservation(ReservationRecord { sequence, event: ReservationEvent::Ended });

    let refused = writer.writes().append_control(epoch, ended(1)).await.unwrap_err();
    assert_eq!(refused.code.name, SUSPENDED);
    assert!(writer.settled_prefix().is_ok(), "one record");
    let refused = writer.writes().append_group(epoch, vec![ContinuingRecord::Beacon, ended(2)]).await.unwrap_err();
    assert_eq!(refused.code.name, SUSPENDED);
    assert!(writer.settled_prefix().is_ok(), "a group");
    assert_eq!(writer.head().cut().basis.position(), fence);

    writer.writes().append_control(epoch, ContinuingRecord::Beacon).await.unwrap();
}
