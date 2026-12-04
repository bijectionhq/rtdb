use rtdb_store::directory::{Db, registers::{suspension::{ScopeRef, WriterAdmission}, terminal::TerminalCut}};
use super::*;

rtdb_testkit::suspended_writer_fixture!();

#[tokio::test]
async fn an_erase_while_suspended_is_admitted_sealed_and_moves_the_head_past_the_fence() {
    use rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    let erased = crate::passes::adapter_erase::erase_rows(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    assert!(erased.basis.position() > fence, "the erase committed above the fence");
    assert!(matches!(erased.seal, rtdb_types::adapter_erase::EraseSeal::Exact(_)), "{:?}", erased.seal);
    assert_eq!(visible_adapter_rows(&writer).await, 0, "the erased key no longer reads");
    assert!(writer.write_view().erasures_only_since(fence).await.unwrap().is_some(), "every record since the fence is the erase's");
}

#[tokio::test]
async fn an_erase_owed_while_suspended_completes_with_its_pass_audit_and_seal_before_its_deadline() {
    use rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants;
    use crate::passes::erasure::audit::EraseAudit;
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    writer.forks().retained_root(None).await.unwrap();
    let erased = crate::passes::adapter_erase::erase_rows(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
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
