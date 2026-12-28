mod fixtures;

use std::collections::BTreeSet;

use rtdb_budget::memory::MemoryBudget;
use rtdb_adapter_feeds::retained_batches::read_applied_batches;
use fixtures::fold::FlushedDocs;
use rtdb_storage_encoding::coord::{Cut as Basis, TimedCut as Cut};
use rtdb_value::{id::{EntityId, TableRef}, timestamp::Timestamp};

use rtdb_adapter_feeds::feeds::{ChangeImages, ChangeOrder, ChangeSource, Changes, change_page};

fn docs() -> TableRef { TableRef::new("public", "docs") }

/// A change page over a table no batch wrote, from the cap of a restore of the docs head back to batch 2 by the
/// record at 10, which the head has folded, through `until`.
async fn page_from_the_cap(until: u64) -> rtdb_adapter_feeds::feeds::ChangePage {
    let database = FlushedDocs::without_the_later_file().await;
    let (head, storage) = (database.restored(Some(Cut { basis: Basis::new([1; 16], 10), system_time: Timestamp(100) })), database.storage());
    let memory = MemoryBudget::new(1 << 20);
    let source = ChangeSource { head: &head, storage, memory: &memory, floor: 0 };
    let request = Changes {
        tables: BTreeSet::from([TableRef::new("public", "untouched")]),
        after: Some(Basis::new([1; 16], 2)), until: Some(Basis::new([1; 16], until)),
        order: ChangeOrder::Ascending, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
    };
    change_page(source, &request, &rtdb_domain::scope::ScopeFilter::Unrestricted).await.unwrap()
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
    let labels = rtdb_domain::scope::ScopeGrant::default();
    let database_id = head.cut().basis.database_id();
    let cap = storage.projected(&head, &memory, &labels,
        Cut { basis: Basis::new(database_id, 2), system_time: Timestamp(20) }).await.unwrap();
    let scope = ServingScope { labels, receipt_namespace: [0; 32], hold: None };
    let source = ChangeSource { head: &head, storage, memory: &memory, floor: 0 };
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
    let labels = rtdb_domain::scope::ScopeGrant::default();
    let tip = head.cut();
    let cap = storage.projected(&head, &memory, &labels,
        Cut { basis: Basis::new(tip.basis.database_id(), 2), system_time: Timestamp(20) }).await.unwrap();
    assert_eq!(storage.projected(&head, &memory, &labels, tip).await.unwrap(), cap, "the scope sees no undone batch");
    let raw = storage.source_cut(&head, &memory, &labels, cap).await.unwrap();
    assert_eq!(raw.basis.position(), 2, "the cursor stands at the cap, and not inside what the restore undid");
    let unrestored = database.head();
    let raw = storage.source_cut(&unrestored, &memory, &labels, cap).await.unwrap();
    assert_eq!(raw.basis, unrestored.cut().basis, "without a restore it stands past every batch it cannot see");
}

/// The docs head restored to batch 2 by the record at 10, which has two later commits, read over a table no batch wrote.
async fn page_over_the_restore(after: u64, until: Option<u64>, order: ChangeOrder) -> rtdb_value::error::Result<rtdb_adapter_feeds::feeds::ChangePage> {
    let database = FlushedDocs::without_the_later_file().await;
    let head = database.restored(Some(Cut { basis: Basis::new([1; 16], 12), system_time: Timestamp(120) }));
    let memory = MemoryBudget::new(1 << 20);
    let source = ChangeSource { head: &head, storage: database.storage(), memory: &memory, floor: 0 };
    let request = Changes {
        tables: BTreeSet::from([TableRef::new("public", "untouched")]),
        after: Some(Basis::new([1; 16], after)), until: until.map(|until| Basis::new([1; 16], until)),
        order, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
    };
    change_page(source, &request, &rtdb_domain::scope::ScopeFilter::Unrestricted).await
}

#[tokio::test]
async fn a_page_that_a_restore_holds_back_never_says_that_it_is_whole() {
    use rtdb_adapter_feeds::feeds::Reach;
    for until in [Some(12), None] {
        let page = page_over_the_restore(1, until, ChangeOrder::Ascending).await.unwrap();
        assert_eq!((page.restored, page.through.position(), page.coverage.reach()), (None, 2, Reach::More));
        let next = page_over_the_restore(2, until, ChangeOrder::Ascending).await.unwrap();
        assert!(next.restored.is_some(), "the page after it carries the marker");
        assert_eq!((next.through.position(), next.coverage.reach()), (12, Reach::Whole));
    }
    let undone = page_over_the_restore(2, Some(5), ChangeOrder::Ascending).await.unwrap();
    assert!(undone.restored.is_some());
    assert_eq!((undone.through.position(), undone.coverage.reach()), (2, Reach::More), "the interval ends in what was undone");
}

#[tokio::test]
async fn a_descending_page_over_a_restore_is_refused_and_each_side_of_it_is_read_alone() {
    use rtdb_adapter_feeds::feeds::Reach;
    for (after, until) in [(1, Some(12)), (1, None), (2, Some(5))] {
        let refused = page_over_the_restore(after, until, ChangeOrder::Descending).await.err().unwrap();
        assert_eq!(refused.code.name, "rtdb/feed-restored");
    }
    let newer = page_over_the_restore(2, Some(12), ChangeOrder::Descending).await.unwrap();
    assert!(newer.restored.is_some());
    assert_eq!((newer.through.position(), newer.coverage.reach()), (2, Reach::Whole));
    let older = page_over_the_restore(1, Some(2), ChangeOrder::Descending).await.unwrap();
    assert_eq!((older.restored, older.through.position(), older.coverage.reach()), (None, 1, Reach::Whole));
}

/// Negative control: were the number a count of the batches that the scope sees now, the head would again have the number
/// of the cap, and a cursor from before the restore would pass over each new batch until the count came back to it.
#[tokio::test]
async fn a_scoped_cursor_that_a_restore_undid_is_refused_and_no_number_is_given_twice() {
    use rtdb_adapter_feeds::feeds::Reach;
    use rtdb_session::ServingScope;
    let database = FlushedDocs::without_the_later_file().await;
    let head = database.restored(Some(Cut { basis: Basis::new([1; 16], 10), system_time: Timestamp(100) }));
    let (storage, memory) = (database.storage(), MemoryBudget::new(1 << 20));
    let labels = rtdb_domain::scope::ScopeGrant::default();
    let number = |position| Basis::new([1; 16], position);
    assert_eq!(storage.projected(&head, &memory, &labels, head.cut()).await.unwrap(), number(10));
    let refused = storage.source_cut(&head, &memory, &labels, number(1)).await.err().unwrap();
    assert_eq!(refused.kind, rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::CutUndone));

    let scope = ServingScope { labels, receipt_namespace: [0; 32], hold: None };
    let page = async |after: u64, order| scope.changes(
        ChangeSource { head: &head, storage, memory: &memory, floor: 0 },
        &Changes {
            tables: BTreeSet::from([TableRef::new("public", "untouched")]), after: Some(number(after)), until: None,
            order, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
        },
    ).await;
    assert_eq!(page(1, ChangeOrder::Ascending).await.err().unwrap().code.name, "rtdb/feed-restored");
    let kept = page(0, ChangeOrder::Ascending).await.unwrap();
    assert!(kept.restored.is_some(), "a cursor at the cap reads the marker");
    assert_eq!((kept.through, kept.coverage.reach()), (number(10), Reach::Whole));
    let after = page(10, ChangeOrder::Ascending).await.unwrap();
    assert!(after.restored.is_none(), "and never again");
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
    use rtdb_adapter_feeds::read_capture::resolve;
    use rtdb_history::attachment::read_selector::ReadSelector;

    let database = FlushedDocs::without_the_later_file().await;
    let (head, storage) = (database.head(), database.storage());
    let as_of = resolve(&head, storage, ReadSelector::as_of(Timestamp(20))).await.unwrap();
    assert_eq!(as_of.basis.position(), 4,
        "the catalog's publish records at 3 and 4 carry batch 2's time");
    assert_eq!(storage.batch_written_at(&head, Timestamp(20)).await.unwrap(), 2);
    assert_eq!(storage.batch_written_at(&head, Timestamp(10)).await.unwrap(), 1);
}
