use rtdb_store::directory::Db;
use rtdb_store::directory::registers::suspension::{ScopeRef, WriterAdmission};
use rtdb_store::directory::registers::terminal::TerminalCut;
use rtdb_types::{GONE, SUSPENDED, WRITER_EPOCH_STALE};

use super::*;

/// A writer with an erasable table holding an adapter key, then suspended at its head as a wake under a standing
/// suspension opens it: the fence, and the admission.
async fn suspended_writer(cell: &Cell) -> (MultiDatabase, u64) {
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.writes().transact(&erasable(2)).await.unwrap();
    writer.writes().transact(&put(3, 3, "before")).await.unwrap();
    let fence = writer.head().cut().basis.position();
    writer.seat_lifecycle().admit_writes(WriterAdmission::Suspended {
        scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 },
        fence: Some(TerminalCut { position: fence, time_micros: None }),
        retired_through: 0,
    });
    (writer, fence)
}

#[tokio::test]
async fn a_suspended_writer_refuses_every_commit_with_its_scope() {
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    let refused = writer.writes().transact(&put(4, 4, "after")).await.unwrap_err();
    assert_eq!(refused.code, SUSPENDED, "a native write");
    assert_eq!(refused.context.get("fence-position").and_then(|at| at.as_u64()), Some(fence));
    assert_eq!(writer.writes().adapter_writer().await.unwrap_err().code, SUSPENDED, "an adapter submit binds no writer");
    assert_eq!(writer.set_history_window(std::time::Duration::from_secs(3_600)).await.unwrap_err().code, SUSPENDED);
    assert_eq!(writer.seat_lifecycle().adapter_handoff(None).await.unwrap_err().code, SUSPENDED, "no epoch is handed on");
    assert_eq!(writer.head().cut().basis.position(), fence, "nothing a refusal reached moved the head");
    assert!(writer.write_view().erasures_only_since(fence).await.unwrap().is_some());
}

#[tokio::test]
async fn an_erase_while_suspended_is_admitted_sealed_and_moves_the_head_past_the_fence() {
    use rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    let erased = crate::erasure_test::adapter_erase::erase_rows(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    assert!(erased.basis.position() > fence, "the erase committed above the fence");
    assert!(matches!(erased.seal, rtdb_types::adapter_erase::EraseSeal::Exact(_)), "{:?}", erased.seal);
    assert_eq!(visible_adapter_rows(&writer).await, 0, "the erased key no longer reads");
    assert!(writer.write_view().erasures_only_since(fence).await.unwrap().is_some(), "every record since the fence is the erase's");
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
    assert_eq!(writer.require_scope(epoch.0).await.unwrap_err().code, SUSPENDED);
    assert_eq!(writer.require_scope(epoch.0 + 1).await.unwrap_err().code, WRITER_EPOCH_STALE);

    let mut successor = cell.writer(DATABASE, 2).await;
    let Role::Writer(current) = successor.role() else { panic!("expected a successor") };
    assert!(epoch.0 < current.0);
    successor.require_scope(current.0).await.unwrap();
    assert_eq!(successor.require_scope(epoch.0).await.unwrap_err().code, WRITER_EPOCH_STALE);
    successor.seat_lifecycle().admit_writes(WriterAdmission::Serving { retired_through: epoch.0 });
    assert_eq!(successor.require_scope(epoch.0).await.unwrap_err().code, GONE);
    assert_eq!(successor.require_scope(current.0 + 1).await.unwrap_err().code, WRITER_EPOCH_STALE);
    successor.require_scope(current.0).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_scoped_read_checks_suspension_but_skips_the_head_until_its_lease_expires() {
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::Duration;
    use rtdb_store::directory::Registers;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let logs = cell.logs.with_storage(cell.storage.clone().with_directory_registers(Registers::new(cell.marks.clone())));
    let mut writer = logs.writer(DATABASE, 1).await.unwrap();
    let Role::Writer(epoch) = writer.role() else { panic!("expected a writer") };
    let heads = super::seated::count_scope_heads(&mut writer);
    let suspensions = cell.marks.suspension_reads.load(Relaxed);

    writer.writes().witness_beacon().await.unwrap();
    let before = heads.load(Relaxed);
    writer.require_scope(epoch.0).await.unwrap();
    writer.require_scope(epoch.0).await.unwrap();
    assert_eq!(heads.load(Relaxed), before);
    assert_eq!(cell.marks.suspension_reads.load(Relaxed), suspensions + 2);

    tokio::time::advance(Duration::from_micros(writer.db_log.quiet_micros())).await;
    writer.require_scope(epoch.0).await.unwrap();
    assert_eq!(heads.load(Relaxed), before + 1);
    assert_eq!(cell.marks.suspension_reads.load(Relaxed), suspensions + 3);
}

#[tokio::test]
async fn a_record_past_the_fence_that_is_not_erasure_is_named_and_raises_its_incident() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.writes().transact(&put(1, 1, "before")).await.unwrap();
    let fence = writer.head().cut().basis.position();
    writer.writes().transact(&put(2, 2, "slipped through")).await.unwrap();
    let incidents = rtdb_maintenance::gc::writer_incidents::suspension_non_erase_record();
    let planted = writer.write_view().erasures_only_since(fence).await.unwrap_err();
    assert_eq!(planted.code, crate::SUSPENSION_NON_ERASE_RECORD);
    assert!(planted.context.get("position").and_then(|at| at.as_u64()).is_some_and(|at| at > fence), "it names the record");
    assert!(rtdb_maintenance::gc::writer_incidents::suspension_non_erase_record() > incidents, "and raises its incident");
    let head = writer.head().cut().basis.position();
    assert!(writer.write_view().erasures_only_since(head).await.unwrap().is_some_and(|through| through >= head), "nothing lies above the head");
}

#[tokio::test]
async fn an_erase_owed_while_suspended_completes_with_its_pass_audit_and_seal_before_its_deadline() {
    use rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants;
    use crate::erasure_test::erasure::audit::EraseAudit;
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    writer.forks().retained_root(None).await.unwrap();
    let erased = crate::erasure_test::adapter_erase::erase_rows(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    assert!(matches!(erased.seal, rtdb_types::adapter_erase::EraseSeal::Exact(_)), "{:?}", erased.seal);
    assert!(erased.basis.position() > fence);
    writer.forks().retained_root(None).await.unwrap();
    writer.erasure_work().reclaim_keys().await.unwrap();
    let outcomes = Collector::over(&cell.storage).run_erasures(DATABASE).await.unwrap();
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "the pass covered every file and the audit found nothing: {outcome:?}");
    assert!(writer.head().cut().system_time < erased.erase_by, "well within its deadline");
    assert_eq!(visible_adapter_rows(&cell.reader(DATABASE).await).await, 0);
    assert!(writer.write_view().erasures_only_since(fence).await.unwrap().is_some(),
        "the flushes, roots, ledger records and the pass's publications are all erasure or its maintenance");
}

#[tokio::test]
async fn a_suspended_writers_reading_names_a_record_that_is_not_erasure_and_its_release_bounds_the_covered_drop() {
    use crate::{ReadTo, SegmentReading};
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    assert!(writer.drop_limit().0 < fence, "nothing past the floor is released before it is read");
    let erased = crate::erasure_test::adapter_erase::erase_rows(&mut writer, adapter_erase(9, rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants)).await.unwrap();
    let Some(SegmentReading::Erasure { end, .. }) = writer.write_view().read_suspended(ReadTo::Head).await.unwrap() else {
        panic!("an erase and its maintenance are erasure")
    };
    assert!(end >= erased.basis.position());
    writer.seat_lifecycle().release_segments(end);
    assert_eq!(writer.drop_limit().0, end, "segments ending at or below the read head may drop");
    assert_eq!(writer.write_view().read_suspended(ReadTo::Rolled).await.unwrap(), None, "no rolled segment is unread");

    writer.seat_lifecycle().admit_writes(WriterAdmission::Serving { retired_through: 0 });
    let slipped = writer.writes().transact(&put(5, 5, "slipped through")).await.unwrap().basis.position();
    writer.seat_lifecycle().admit_writes(WriterAdmission::Suspended {
        scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 }, fence: Some(TerminalCut { position: fence, time_micros: None }), retired_through: 0,
    });
    let Some(SegmentReading::NonErase { position, .. }) = writer.write_view().read_suspended(ReadTo::Head).await.unwrap() else {
        panic!("a put is not erasure")
    };
    assert_eq!(position, slipped);
    writer.seat_lifecycle().admit_writes(WriterAdmission::Suspended {
        scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 }, fence: None, retired_through: 0,
    });
    assert_eq!(writer.write_view().read_suspended(ReadTo::Head).await.unwrap(), None, "nothing is read while the suspension is decided");
    assert_eq!(writer.drop_limit().0, u64::MAX, "and nothing holds a drop");
}
