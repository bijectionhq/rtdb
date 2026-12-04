use rtdb_directory::Db;
use rtdb_directory::registers::suspension::{ServingScope, WriterAdmission};
use rtdb_directory::registers::terminal::TerminalCut;
use rtdb_types::{GONE, SUSPENDED};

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
        scope: ServingScope { db: Db(DATABASE), writer_epoch: 1 },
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
    assert!(writer.write_view().erasures_only_since(fence).await.unwrap());
}

#[tokio::test]
async fn an_erase_while_suspended_is_admitted_sealed_and_moves_the_head_past_the_fence() {
    use crate::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    let (mut writer, fence) = suspended_writer(&cell).await;
    let erased = crate::erase_rows(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    assert!(erased.basis.position() > fence, "the erase committed above the fence");
    assert!(matches!(erased.seal, crate::EraseSeal::Exact(_)), "{:?}", erased.seal);
    assert_eq!(visible_adapter_rows(&writer).await, 0, "the erased key no longer reads");
    assert!(writer.write_view().erasures_only_since(fence).await.unwrap(), "every record since the fence is the erase's");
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
    let (mut writer, _) = suspended_writer(&cell).await;
    assert_eq!(writer.require_scope(1).unwrap_err().code, SUSPENDED, "the suspended epoch");
    assert_eq!(writer.require_scope(5).unwrap_err().code, SUSPENDED, "any epoch while suspended");
    writer.seat_lifecycle().admit_writes(WriterAdmission::Serving { retired_through: 4 });
    assert_eq!(writer.require_scope(1).unwrap_err().code, GONE, "a resume retired the suspended epoch");
    assert_eq!(writer.require_scope(4).unwrap_err().code, GONE);
    writer.require_scope(5).unwrap();
    writer.writes().transact(&put(4, 4, "resumed")).await.unwrap();
}

#[tokio::test]
async fn a_commit_appended_since_the_fence_breaches_the_suspension() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.writes().transact(&put(1, 1, "before")).await.unwrap();
    let fence = writer.head().cut().basis.position();
    writer.writes().transact(&put(2, 2, "slipped through")).await.unwrap();
    let breached = writer.write_view().erasures_only_since(fence).await.unwrap_err();
    assert_eq!(breached.code, crate::SUSPENSION_BREACHED);
    assert!(writer.write_view().erasures_only_since(writer.head().cut().basis.position()).await.unwrap(), "nothing lies above the head");
}
