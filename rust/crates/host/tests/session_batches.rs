#![recursion_limit = "256"]
mod fixtures;

use std::collections::BTreeSet;

use rtdb_budget::memory::MemoryBudget;
use rtdb_database::retained_batches::read_applied_batches;
use fixtures::fold::FlushedDocs;
use rtdb_value::{coord::{Cut as Basis, TimedCut as Cut}, id::{EntityId, TableRef}, timestamp::Timestamp};

use rtdb_database::feeds::{ChangeImages, ChangeOrder, ChangeSource, Changes, change_page};

fn docs() -> TableRef { TableRef::new("public", "docs") }

/// A change page over a table no batch wrote, from the cap of a restore of the docs head back to batch 2 by the
/// record at 10, which the head has folded, through `until`.
async fn page_from_the_cap(until: u64) -> rtdb_database::feeds::ChangePage {
    let database = FlushedDocs::without_the_later_file().await;
    let (head, storage) = (database.restored(Some(Cut { basis: Basis::new([1; 16], 10), system_time: Timestamp(100) })), database.storage());
    let memory = MemoryBudget::new(1 << 20);
    let source = ChangeSource { head: &head, storage, memory: &memory, floor: 0, generation: None };
    let request = Changes {
        tables: BTreeSet::from([TableRef::new("public", "untouched")]),
        after: Some(Basis::new([1; 16], 2)), until: Some(Basis::new([1; 16], until)),
        order: ChangeOrder::Ascending, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
    };
    change_page(source, &request, &rtdb_value::labels::ReaderScope::Unrestricted).await.unwrap()
}

#[tokio::test]
async fn a_change_page_from_the_cap_reports_the_marker_with_no_selected_batch_and_ending_exactly_at_the_record() {
    let mark = rtdb_history::lineage::RestoreMark { position: 2, cap: Timestamp(20), at: 10 };
    let page = page_from_the_cap(10).await;
    assert!(page.groups.is_empty(), "no batch past the record is selected");
    assert_eq!((page.restored, page.through.position()), (Some(mark), 10), "the marker comes with the page that crosses the record");
    let short = page_from_the_cap(5).await;
    assert_eq!((short.restored, short.through.position()), (Some(mark), 2),
        "a page that would end inside the undone interval carries the marker and stays at the cap");
}

#[tokio::test]
async fn a_scoped_change_page_from_the_cap_with_the_record_past_the_head_advances_to_the_cap_with_the_marker() {
    use rtdb_session::ServingScope;
    let database = FlushedDocs::without_the_later_file().await;
    let (head, storage) = (database.restored(None), database.storage());
    let memory = MemoryBudget::new(1 << 20);
    let labels = rtdb_value::labels::LabelScope::default();
    let database_id = head.cut().basis.database_id();
    let cap = storage.projected(&head, &memory, &labels,
        Cut { basis: Basis::new(database_id, 2), system_time: Timestamp(20) }).await.unwrap();
    let scope = ServingScope { labels, receipt_namespace: [0; 32], hold: None };
    let source = ChangeSource { head: &head, storage, memory: &memory, floor: 0, generation: None };
    let request = Changes {
        tables: BTreeSet::new(), after: Some(cap), until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
    };
    let page = scope.changes(source, &request).await.unwrap();
    assert!(page.groups.is_empty(), "the head lies below the record, so no batch past it is read");
    assert_eq!(page.restored, Some(rtdb_history::lineage::RestoreMark { position: 2, cap: Timestamp(20), at: 10 }));
    assert_eq!(page.through, cap, "the reader stands at the cap with the marker, never inside the undone interval");
}

#[tokio::test]
async fn a_projected_cursor_resolves_to_the_last_raw_position_it_names() {
    let database = FlushedDocs::without_the_later_file().await;
    let (head, storage) = (database.restored(None), database.storage());
    let memory = MemoryBudget::new(1 << 20);
    let labels = rtdb_value::labels::LabelScope::default();
    let tip = head.cut();
    let cap = storage.projected(&head, &memory, &labels,
        Cut { basis: Basis::new(tip.basis.database_id(), 2), system_time: Timestamp(20) }).await.unwrap();
    assert_eq!(storage.projected(&head, &memory, &labels, tip).await.unwrap(), cap, "the scope sees no undone batch");
    let raw = storage.source_cut(&head, &memory, &labels, cap).await.unwrap();
    assert_eq!(raw.basis, tip.basis, "the cursor stands past every batch it cannot see, not at the first raw cut");
}

#[tokio::test]
async fn applied_batches_are_read_without_opening_files_that_start_after_the_upper_bound() {
    let database = FlushedDocs::without_the_later_file().await;
    let (head, storage) = (database.head(), database.storage());
    let batches = read_applied_batches(&head, storage, &MemoryBudget::new(1 << 20), &BTreeSet::from([docs()]), 0, 2).await.unwrap();
    assert_eq!(batches.iter().map(|batch| batch.cut.basis.position()).collect::<Vec<_>>(), vec![1, 2]);
    assert_eq!(batches.iter().map(|batch| batch.writes[0].id.clone()).collect::<Vec<_>>(), vec![EntityId::Integer(1), EntityId::Integer(2)]);
}

#[tokio::test]
async fn applied_batches_charge_the_callers_memory_budget_and_refuse_when_it_is_full() {
    let database = FlushedDocs::without_the_later_file().await;
    let (head, storage) = (database.head(), database.storage());
    let memory = MemoryBudget::new(1 << 20);
    read_applied_batches(&head, storage, &memory, &BTreeSet::from([docs()]), 0, 2).await.unwrap();
    assert!(memory.peak_bytes() > 0);

    let full = MemoryBudget::new(64);
    let error = read_applied_batches(&head, storage, &full, &BTreeSet::from([docs()]), 0, 2).await.err().unwrap();
    assert_eq!(error.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
}

#[tokio::test]
async fn a_version_is_placed_at_the_batch_that_wrote_it_not_at_a_later_record_sharing_its_time() {
    use rtdb_database::{read_capture::resolve, read_selector::ReadSelector};

    let database = FlushedDocs::without_the_later_file().await;
    let (head, storage) = (database.head(), database.storage());
    let as_of = resolve(&head, storage, ReadSelector::as_of(Timestamp(20))).await.unwrap();
    assert_eq!(as_of.basis.position(), 4,
        "the catalog's publish records at 3 and 4 carry batch 2's time");
    assert_eq!(storage.batch_written_at(&head, Timestamp(20)).await.unwrap(), 2);
    assert_eq!(storage.batch_written_at(&head, Timestamp(10)).await.unwrap(), 1);
}
