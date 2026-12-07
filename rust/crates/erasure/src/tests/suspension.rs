use rtdb_store::directory::{Db, registers::{suspension::{ScopeRef, WriterAdmission}, terminal::TerminalCut}};
use super::*;

rtdb_testkit::suspended_writer_fixture!();

fn current_expected_head(writer: &MultiDatabase) -> rtdb_tx::adapter_erase::ExpectedHead {
    let cut = writer.head().cut();
    let position = cut.basis.position();
    rtdb_tx::adapter_erase::ExpectedHead { position, time_micros: (position > 0).then_some(cut.system_time.0) }
}

#[tokio::test]
async fn an_erase_while_suspended_is_admitted_sealed_and_moves_the_head_past_the_fence() {
    use rtdb_tx::adapter_erase::{EraseReach::IssuerAndDescendants, EraseRows, ExpectedHead};
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    let current = current_expected_head(&writer);
    let missing = crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(8, IssuerAndDescendants)).await.unwrap_err();
    assert_eq!(missing.code, rtdb_value::error::SUSPENDED, "missing expected_head while suspended is refused");
    assert_eq!(writer.head().cut().basis.position(), fence);

    let stale = EraseRows {
        expected_head: Some(ExpectedHead { position: fence.saturating_sub(1), time_micros: current.time_micros }),
        ..adapter_erase(7, IssuerAndDescendants)
    };
    let moved = crate::passes::adapter_erase::erase_rows_direct(&mut writer, stale).await.unwrap_err();
    assert_eq!(moved.code, rtdb_value::error::HEAD_MOVED, "stale expected_head on a suspended erase gives HeadMoved");
    assert_eq!(moved.context.get("head-position").and_then(|v| v.as_u64()), Some(current.position));
    assert_eq!(moved.context.get("head-time").and_then(|v| v.as_i64()), current.time_micros);
    assert_eq!(writer.head().cut().basis.position(), fence);
    assert_eq!(visible_adapter_rows(&writer).await, 1);

    let admitted = EraseRows { expected_head: Some(current), ..adapter_erase(9, IssuerAndDescendants) };
    let erased = crate::passes::adapter_erase::erase_rows_direct(&mut writer, admitted.clone()).await.unwrap();
    assert!(erased.basis.position() > fence, "the erase committed above the fence");
    assert!(matches!(erased.seal, rtdb_tx::adapter_erase::EraseSeal::Exact(_)), "{:?}", erased.seal);
    assert_eq!(visible_adapter_rows(&writer).await, 0, "the erased key no longer reads");
    assert_eq!(crate::passes::adapter_erase::erase_rows_direct(&mut writer, admitted).await.unwrap(), erased,
        "replaying a settled suspended erase returns its outcome after the head moved");
    assert!(writer.write_view().erasures_only_since(fence).await.unwrap().is_some(), "every record since the fence is the erase's");
}

#[tokio::test]
async fn an_erase_owed_while_suspended_completes_with_its_pass_audit_and_seal_before_its_deadline() {
    use rtdb_tx::adapter_erase::{EraseReach::IssuerAndDescendants, EraseRows};
    use crate::passes::erasure::audit::EraseAudit;
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    writer.forks().retained_root(None).await.unwrap();
    let request = EraseRows { expected_head: Some(current_expected_head(&writer)), ..adapter_erase(9, IssuerAndDescendants) };
    let erased = crate::passes::adapter_erase::erase_rows_direct(&mut writer, request).await.unwrap();
    assert!(matches!(erased.seal, rtdb_tx::adapter_erase::EraseSeal::Exact(_)), "{:?}", erased.seal);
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
