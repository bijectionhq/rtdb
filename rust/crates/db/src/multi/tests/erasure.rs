//! The erase job: successors and punctures across the issuer and its descendants, with no database woken.

use super::*;

/// A parent with rows 1 and 2, forked at its root into `CHILD`, which writes its own version of row 1 before the
/// parent erases row 1. Returns the cell and both writers.
async fn erased_in_a_family() -> (Cell, MultiDatabase, MultiDatabase) {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    parent.transact(&put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(&put(3, 1, "the child's own, before the erase")).await.unwrap();
    child.retained_root(None).await.unwrap();
    cell.at(3_000);
    parent.transact(&erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    (cell, parent, child)
}

#[tokio::test]
async fn an_erase_reaches_the_issuer_and_a_fork_childs_inherited_and_own_versions_but_not_a_later_one() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let before_the_later_version = child.head().cut();
    cell.at(4_000);
    child.transact(&put(5, 1, "written after the erase")).await.unwrap();
    child.retained_root(None).await.unwrap();

    let outcomes = cell.storage.run_erasures(DATABASE).await.unwrap();
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.reached.contains(&DATABASE) && outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(outcome.late.is_none());

    let parent = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&parent).await, 1, "the issuer reads only the row it kept");
    let child = cell.reader(CHILD).await;
    assert_eq!(visible_docs(&child).await, 2, "the child reads the kept row and its version written after t_e");
    assert_eq!(visible_docs_at(&child, before_the_later_version).await, 1,
        "as of before that version, neither the inherited nor the child's own erased version is read");
}

#[tokio::test]
async fn a_descendant_keeps_the_issuers_erase_deadline_across_coverage_passes() {
    let (cell, parent, mut child) = erased_in_a_family().await;
    let position = crate::domain::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_index::fold_meta::EraseBy::Due(issued) = parent.head().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    let applied = || async {
        crate::domain::erase_ledger::subjects(cell.store.as_ref(), "test", DATABASE, position).await.unwrap().0.erase_by
    };

    let first = cell.storage.run_erasures(DATABASE).await.unwrap();
    assert!(first[&position].reached.contains(&CHILD), "{first:?}");
    assert_eq!(applied().await, issued);

    cell.at(4_000);
    child.transact(&put(5, 3, "flushed after the first pass")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let second = cell.storage.run_erasures(DATABASE).await.unwrap();
    assert!(second[&position].reached.contains(&CHILD), "the second pass covers the child's new root: {second:?}");
    assert!(second[&position].late.is_none());
    assert_eq!(applied().await, issued, "the child's coverage applies the issuer's deadline, never one of its own");
}

#[tokio::test]
async fn a_successor_serves_the_rows_its_file_kept() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    cell.storage.run_erasures(DATABASE).await.unwrap();
    let parent = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&parent).await, 1, "row 2 shared row 1's file and is read through its successor");
}

#[tokio::test]
async fn a_copy_of_an_object_whose_leaf_is_punctured_does_not_open() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let raw: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let backup: Arc<dyn rtdb_store::ObjectStore> = Arc::new(rtdb_storage::MemoryStore::default());
    let objects: Vec<String> = unit_names(&cell).await.into_iter().filter(|name| name.starts_with("~objects/")).collect();
    for name in &objects {
        let key = rtdb_store::ObjectKey::new(name.clone()).unwrap();
        backup.put(&key, raw.get(&key).await.unwrap()).await.unwrap();
    }

    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "the family alone reads the erased files");
    let copies = rtdb_storage::sealing::unit_store::UnitStore::new(backup, Arc::clone(&cell.keyrings));
    let mut refused = 0;
    for name in objects {
        if let Err(error) = copies.get(&rtdb_store::ObjectKey::new(name).unwrap()).await {
            assert_eq!(rtdb_types::Anomaly::from(error).code, "rtdb/unit-unreadable");
            refused += 1;
        }
    }
    assert!(refused > 0, "a copy of a punctured object no longer opens");
}

#[tokio::test]
async fn a_parked_descendant_is_covered_without_being_woken() {
    let (cell, parent, child) = erased_in_a_family().await;
    drop(child);
    drop(parent);

    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "the job reached the child through its root alone");
    let child = cell.reader(CHILD).await;
    assert_eq!(visible_docs(&child).await, 1, "neither the inherited nor the child's own erased version is read");
}

async fn patches(cell: &Cell, issuer: Uuid) -> usize {
    cell.store.list(Some(&rtdb_store::ObjectKey::new(format!("data/test/patches/{}", issuer.simple())).unwrap())).await.unwrap().len()
}

#[tokio::test]
async fn a_patch_is_collected_once_no_reachable_file_names_it() {
    let (cell, mut parent, child) = erased_in_a_family().await;
    drop(child);
    cell.storage.run_erasures(DATABASE).await.unwrap();
    assert!(patches(&cell, DATABASE).await > 0, "the erase wrote its replacements into patches");
    cell.storage.collect().await.unwrap();
    assert!(patches(&cell, DATABASE).await > 0, "a successor of a reachable file keeps its patch");

    cell.storage.dispose(CHILD).await.unwrap();
    drain(&cell, DATABASE, &mut parent, 10).await;
    parent.retained_root(None).await.unwrap();
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        cell.storage.collect().await.unwrap();
    }
    assert_eq!(patches(&cell, DATABASE).await, 0, "once no reachable file names a successor, its patch goes");
}

#[tokio::test]
async fn an_erase_pass_after_a_failover_records_its_coverage() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let _failed_over = cell.writer(DATABASE, 2).await;
    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.replaced > 0, "{outcome:?}");
    let again = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(again.reached.is_empty(), "the covered roots are not walked again");
}

#[tokio::test]
async fn a_descendants_later_root_is_covered_by_the_next_pass() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    cell.storage.run_erasures(DATABASE).await.unwrap();
    child.transact(&put(6, 7, "unrelated")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.reached, [CHILD].into(), "only the database with a root newer than its coverage is walked again");
}

#[tokio::test]
async fn a_lost_databases_successor_and_the_forks_taken_before_the_loss_are_covered() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    parent.fork(rtdb_lineage::Inc(SIBLING), at).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    drop(parent);
    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    successor.transact(&erase(2, 1)).await.unwrap();
    successor.retained_root(None).await.unwrap();

    let outcome = cell.storage.run_erasures(CHILD).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(outcome.reached.contains(&SIBLING), "a fork taken of the lost database before the loss is the successor's family");
    let sibling = cell.reader(SIBLING).await;
    assert_eq!(visible_docs(&sibling).await, 0, "the sibling no longer reads the erased row");
}

#[tokio::test]
async fn a_replacement_names_no_derived_file_so_a_search_reads_it_exactly() {
    let (cell, _parent, child) = erased_in_a_family().await;
    drop(child);
    let data = |reader: &MultiDatabase| {
        let catalog = Arc::clone(&reader.state().transactions.head().catalog);
        async move {
            catalog.tries(&table()).await.unwrap().descriptors().iter()
                .map(|descriptor| (descriptor.data.as_ref().and_then(|data| data.name.clone()), descriptor.artefacts.len()))
                .collect::<Vec<_>>()
        }
    };
    let before: Vec<_> = data(&cell.reader(DATABASE).await).await.into_iter().map(|(name, _)| name).collect();
    cell.storage.run_erasures(DATABASE).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    let replacements: Vec<_> = data(&reader).await.into_iter().filter(|(name, _)| !before.contains(name)).collect();
    assert!(!replacements.is_empty(), "the issuer reads its replaced files through their successors");
    assert!(replacements.iter().all(|(_, artefacts)| *artefacts == 0), "a replacement carries no artefact built over the erased rows");
    assert_eq!(visible_docs(&reader).await, 1, "a read of the issuer finds only the kept row");
}

#[tokio::test]
async fn a_descendants_unflushed_version_is_hidden_at_once_and_never_reaches_an_object() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(&put_subject(2, 0)).await.unwrap();
    assert_eq!(visible_docs(&child).await, 3, "the inherited row, the child's kept row and its unflushed subject");

    cell.at(3_000);
    parent.transact(&request(3, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())] })).await.unwrap();
    child.refresh_ledgers().await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the parent's erase hides the child's unflushed version before any job runs");

    let before = unit_names(&cell).await;
    child.flush().await.unwrap().expect("live rows are due");
    let opened = opened_since(&cell, &before).await;
    assert!(!opened.is_empty(), "the flush wrote its files");
    for (name, plaintext) in &opened {
        assert!(!holds_subject(plaintext), "{name} holds the erased version");
    }
    assert_eq!(visible_docs(&child).await, 2);
}

#[tokio::test]
async fn an_erase_issued_after_the_fork_hides_the_childs_inherited_and_own_earlier_versions_before_any_job() {
    let (_cell, _parent, mut child) = erased_in_a_family().await;
    child.refresh_ledgers().await.unwrap();
    assert_eq!(visible_docs(&child).await, 1, "only row 2 is read: row 1's inherited and own versions are at or below t_e");
}

#[tokio::test]
async fn a_descendant_compaction_planned_before_a_ledger_entry_is_refused_and_planned_again() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    cell.at(5_000);
    child.transact(&put(5, 7, "another flush")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let request = cell.storage.compaction_requests(CHILD, child.job_root().unwrap()).await.unwrap().into_iter().next()
        .expect("the child's files offer a compaction");
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap()
        .expect("the root offers the job");

    cell.at(6_000);
    parent.transact(&erase(6, 2)).await.unwrap();
    assert_eq!(child.accept_job(&request, JobReply::Built(built)).await.unwrap(), None,
        "a job planned before the parent's newer ledger entry is not decided");
    let replanned = cell.storage.compaction_requests(CHILD, child.job_root().unwrap()).await.unwrap();
    assert!(replanned.iter().all(|planned| planned.ledger != request.ledger), "the next plan records the newer entry");
}

#[tokio::test]
async fn the_writer_refuses_at_publish_a_job_an_ancestor_erase_overtook_after_it_came_back() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    cell.at(5_000);
    child.transact(&put(5, 7, "another flush")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let request = cell.storage.compaction_requests(CHILD, child.job_root().unwrap()).await.unwrap().into_iter().next()
        .expect("the child's files offer a compaction");
    let Some(JobReply::Built(built)) = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().map(JobReply::Built) else { panic!("the root offers the job") };
    assert!(!cell.storage.ledger_overtaken(CHILD, vec![DATABASE], &request.ledger).await.unwrap(), "nothing overtook it when it came back");

    cell.at(6_000);
    parent.transact(&erase(6, 2)).await.unwrap();
    let refused = child.publish_derived(built, Some(request.ledger.clone())).await.unwrap_err();
    assert_eq!(refused.code, crate::domain::erase_ledger::OVERTAKEN, "the publish itself reads the ledgers again");
}

#[tokio::test]
async fn a_fork_taken_before_a_loss_reads_the_successors_its_lost_parents_successor_scopes_to_it() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "erased")).await.unwrap();
    parent.transact(&put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    parent.fork(rtdb_lineage::Inc(SIBLING), at).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    drop(parent);
    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    successor.transact(&erase(3, 1)).await.unwrap();
    successor.retained_root(None).await.unwrap();

    let files = |reader: &MultiDatabase| {
        let catalog = Arc::clone(&reader.state().transactions.head().catalog);
        async move {
            catalog.tries(&table()).await.unwrap().descriptors().iter()
                .map(|descriptor| descriptor.data.as_ref().and_then(|data| data.name.clone())).collect::<Vec<_>>()
        }
    };
    let before = files(&cell.reader(SIBLING).await).await;
    cell.storage.run_erasures(CHILD).await.unwrap();
    let sibling = cell.reader(SIBLING).await;
    assert_ne!(files(&sibling).await, before, "the sibling reads the replacement the successor's erase scoped to its family");
    assert_eq!(visible_docs(&sibling).await, 1);
}

#[tokio::test]
async fn a_fork_child_derives_the_same_iids_as_its_parent() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put_subject(1, 0)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    let subject = EntityId::String(SUBJECT.into());
    for table in [table(), TableRef::new("public", "registered_after_the_fork")] {
        assert_eq!(child.head().snapshot.iids(&table).of(&subject), parent.head().snapshot.iids(&table).of(&subject), "{table}");
    }
}

#[tokio::test]
async fn a_lost_marker_places_no_database_in_a_lineage() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(SIBLING).await;
    let mut unrelated = cell.writer(SIBLING, 1).await;
    unrelated.transact(&put(1, 1, "unrelated")).await.unwrap();
    unrelated.retained_root(None).await.unwrap();
    drop(unrelated);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    let marker = rtdb_store::ObjectKey::new(format!("lost/{}", DATABASE.simple())).unwrap();
    rtdb_store::ObjectStore::put(cell.store.as_ref(), &marker, bytes::Bytes::copy_from_slice(SIBLING.as_bytes())).await.unwrap();
    cell.at(2_000);
    writer.transact(&erase(2, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();

    assert!(cell.storage.loss_links([DATABASE, SIBLING]).await.unwrap().is_empty(), "reads follow no lost/ marker");
    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(!outcome.reached.contains(&SIBLING), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(SIBLING).await).await, 1);
}

#[tokio::test]
async fn a_chain_whose_ledgers_hold_more_than_the_erase_ledger_bytes_is_overloaded_on_erase() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "first")).await.unwrap();
    writer.transact(&put(2, 2, "second")).await.unwrap();
    writer.transact(&erase(3, 1)).await.unwrap();
    writer.transact(&erase(4, 2)).await.unwrap();
    writer.options.erase_ledger_bytes = crate::domain::erase_ledger::SUBJECT_BYTES;
    let error = writer.refresh_ledgers().await.unwrap_err();
    assert_eq!((error.category, error.code.as_str()), (rtdb_types::AnomalyCategory::Busy, rtdb_types::OverloadCause::Erase.code()),
        "two erased iids cost more than the bytes of one");
    writer.options.erase_ledger_bytes = 2 * crate::domain::erase_ledger::SUBJECT_BYTES;
    writer.refresh_ledgers().await.expect("two erased iids fit the bytes of two");
}

#[tokio::test]
async fn an_erase_covers_a_descendants_dropped_table_file_that_only_an_older_retained_root_reaches() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(&put_subject(2, 0)).await.unwrap();
    child.retained_root(None).await.unwrap();
    child.transact(&request(3, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Drop })).await.unwrap();
    child.retained_root(None).await.unwrap();
    assert!(child.state().transactions.head().catalog.tries(&table()).await.unwrap().descriptors().is_empty(),
        "the child's newest root holds no live file of the dropped table");

    cell.at(3_000);
    parent.transact(&request(4, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())] })).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(outcome.replaced > 0 && outcome.punctured > 0,
        "the child's file of the dropped table, which its older retained root still reaches, is replaced and punctured: {outcome:?}");
}

#[tokio::test]
async fn collection_keeps_an_erase_upload_until_its_pass_names_it_whatever_the_tenure() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let raw: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let key = rtdb_store::ObjectKey::new(format!("data/test/patches/{}/raced", DATABASE.simple())).unwrap();
    let ring = rtdb_types::kernel::KeyringId { lineage: rtdb_types::kernel::LineageId([1; 16]), keyring: [2; 16] };
    let uploads = crate::domain::tags::EraseUploads::new(Arc::clone(&raw), DATABASE);
    rtdb_storage::sealing::unit_store::UploadTag::tag(uploads.as_ref(), &key, ring).await.unwrap();
    raw.put(&key, bytes::Bytes::from_static(b"patch")).await.unwrap();
    // The interleaving the pass has to survive: a later tenure registers and collection runs between the upload and the
    // keyring compare-and-swap that would name it.
    let _later = cell.writer(DATABASE, 2).await;
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        cell.storage.collect().await.unwrap();
    }
    assert!(raw.get(&key).await.is_ok(), "a swap still in flight may yet name the upload");

    uploads.name_all().await.unwrap();
    for step in 4..7 {
        cell.at(10_000 + step * 60_000_005);
        cell.storage.collect().await.unwrap();
    }
    assert!(raw.get(&key).await.is_err(), "once named, an upload no root reaches through its successor goes");
}

#[tokio::test]
async fn an_erase_passs_replacements_survive_a_failover_and_collection() {
    let (cell, parent, child) = erased_in_a_family().await;
    drop(child);
    drop(parent);
    cell.storage.run_erasures(DATABASE).await.unwrap();
    let _later = cell.writer(DATABASE, 2).await;
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        cell.storage.collect().await.unwrap();
    }
    let parent = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&parent).await, 1, "the kept row is still read through its successor's replacement");
}

#[tokio::test]
async fn the_resolvers_head_reads_under_the_lineage_erasures() {
    use rtdb_index::catalog::{Limits, UnpublishedBudget};
    use rtdb_query::{CountRange, ReadKey};
    let (_cell, _parent, mut child) = erased_in_a_family().await;
    child.refresh_ledgers().await.unwrap();
    let head = child.writer.as_ref().unwrap().pipeline.read_head(&put(9, 9, "probe")).unwrap();
    let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec!["text".into()], valid_at: None } };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
    let reads = rtdb_query::prefetch(&head, &child.buffers, &std::collections::BTreeSet::from([key.clone()]), head.cut(), &mut admission)
        .await.unwrap();
    assert_eq!(reads.count(&key), Some(1), "a constraint resolved at the writer's head never counts the erased row");
}

#[tokio::test]
async fn the_audit_finds_what_an_erase_left_reachable_before_its_job_and_nothing_after() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let audit = || async { cell.storage.audit_erasures(DATABASE).await.unwrap().into_values().next().expect("the erase has a ledger entry") };

    let before = audit().await;
    assert!(before.data_files > 0, "the family's files still hold the erased row: {before:?}");
    assert!(before.sketch_pages > 0, "the child's own sketch page still holds the erased table's sketches: {before:?}");

    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(crate::domain::EraseAudit::default()), "{outcome:?}");
    assert_eq!(audit().await, crate::domain::EraseAudit::default());
}

#[tokio::test]
async fn a_descendants_sketch_page_is_punctured_and_a_reader_installing_its_root_keeps_the_counts_and_reads_no_sketch() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.sketch_pages > 0, "the child's sketch page held the erased table's sketches: {outcome:?}");

    let child = cell.reader(CHILD).await;
    let meta = child.head().catalog.table_catalog().metadata(&table()).cloned().expect("the child counts the table");
    assert!(meta.hlls.is_empty(), "the punctured sketch page opens to no reader");
    assert!(meta.row_count > 0, "the stats page, which holds no value-derived byte, keeps the row count");
}

#[tokio::test]
async fn a_descendants_root_whose_ancestors_erase_job_fails_rearms_that_job_as_a_due_item() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let due = Arc::new(DueItems::default());
    child.options.obligation_sink = Some(due.clone());
    let raw: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let ledger = rtdb_store::ObjectKey::new(format!("data/test/erase-ledger/{}", DATABASE.simple())).unwrap();
    for entry in raw.list(Some(&ledger)).await.unwrap() {
        raw.put(&entry.key, bytes::Bytes::from_static(b"not a ledger entry")).await.unwrap();
    }
    child.unrooted = Some(rtdb_maintenance::jobs::LedgerMark::default());

    assert!(child.cover_unrooted().await.is_err(), "the parent's erase job cannot read its ledger");
    assert!(due.at(DATABASE, crate::ObligationReason::Erase).is_some(), "the parent's erase job is due again");
    assert!(child.unrooted.is_none(), "the due item, not this writer's next root, carries the retry");
}

#[tokio::test]
async fn the_audit_reads_an_erased_version_in_a_file_whose_summary_says_it_holds_none() {
    use rtdb_index::footprint::{DataLocator, Locator as _, Reach};
    let (cell, _parent, child) = erased_in_a_family().await;
    let ledger = crate::domain::erase_ledger::listed(child.store.as_ref(), "test", DATABASE).await.unwrap();
    let (_, subjects) = crate::domain::erase_ledger::subjects(child.store.as_ref(), "test", DATABASE, ledger[0]).await.unwrap();
    let table = table();
    let catalog = child.head().catalog.with_successors(Arc::new(rtdb_index::catalog::NoSuccessors));
    let slug = catalog.table_catalog().entry(&table).expect("the child holds the table").slug.clone();

    let mut caught = 0;
    for descriptor in catalog.tries(&table).await.unwrap().descriptors() {
        if !cell.storage.content_holds(&table, &slug, descriptor, &subjects).await.unwrap() { continue; }
        let mut misleading = descriptor.as_ref().clone();
        misleading.summary.get_or_insert_with(Default::default).metadata.get_or_insert_with(Default::default)
            .temporal_metadata.get_or_insert_with(Default::default).min_system_from = Some(i64::MAX);
        assert_eq!(DataLocator.reach(&table, &misleading, &subjects).unwrap(), Reach::Untouched,
            "the summary says the file holds no version at or below t_e");
        assert!(cell.storage.content_holds(&table, &slug, &misleading, &subjects).await.unwrap(),
            "the audit finds the erased version in the file's pages whatever its summary says");
        caught += 1;
    }
    assert!(caught > 0, "before the job runs, the child reads files holding the erased row");
}

#[tokio::test]
async fn a_later_pass_reads_the_replacements_an_earlier_one_wrote_and_rewrites_none_that_hold_no_erased_version() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let first = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(first.replaced > 0, "{first:?}");
    let written = patches(&cell, DATABASE).await;
    child.transact(&put(6, 7, "unrelated")).await.unwrap();
    child.retained_root(None).await.unwrap();

    let again = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(again.reached, [CHILD].into(), "the child's later root is walked");
    assert_eq!(again.replaced, 0, "the child reads its erased files through replacements that hold no erased version");
    assert_eq!(patches(&cell, DATABASE).await, written);
    assert_eq!(again.audit, Some(crate::domain::EraseAudit::default()));
}

fn sketched(db: &MultiDatabase) -> bool {
    db.head().catalog.table_catalog().metadata(&table()).is_some_and(|meta| !meta.hlls.is_empty())
}

fn image_digest(db: &MultiDatabase) -> [u8; 32] {
    db.head().image().unwrap().top_digest().unwrap()
}

#[tokio::test]
async fn a_writer_and_followers_that_saw_the_erase_job_at_different_times_publish_one_image() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let mut before = cell.reader(CHILD).await;
    assert!(sketched(&child) && sketched(&before), "both read the child's stats page before the job");

    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.sketch_pages > 0 && outcome.punctured > 0, "{outcome:?}");
    let mut after = cell.reader(CHILD).await;
    assert!(!sketched(&after), "a replica installing the root after the job reads no sketch from the punctured page");
    assert!(sketched(&child), "the writer goes on from the page it installed");

    cell.at(4_000);
    child.transact(&put(6, 7, "unrelated")).await.unwrap();
    child.flush().await.unwrap().expect("live rows are due");
    let dropped = child.head().catalog.table_catalog().metadata(&table()).and_then(|meta| meta.sketches_dropped);
    assert!(dropped.is_some(), "the writer dropped the inherited erase's sketches before it published");
    assert!(!sketched(&child), "the root holds no sketch from before the drop");

    before.refresh().await.unwrap();
    after.refresh().await.unwrap();
    assert_eq!(image_digest(&before), image_digest(&child), "the follower that read the page folds the writer's root");
    assert_eq!(image_digest(&after), image_digest(&child), "the follower that read the successor folds the writer's root");
}

#[tokio::test]
async fn a_replica_replaying_the_log_from_a_punctured_root_reaches_the_writers_image() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    cell.storage.run_erasures(DATABASE).await.unwrap();
    cell.at(4_000);
    for key in 6..9u8 {
        child.transact(&put(key, i64::from(key) + 1, "after the job")).await.unwrap();
        child.flush().await.unwrap().expect("live rows are due");
    }
    let opened = cell.reader(CHILD).await;
    assert_eq!(image_digest(&opened), image_digest(&child));
    assert!(sketched(&child), "rows applied after the drop are sketched again");

    let mut replayed = cell.reader(CHILD).await;
    replayed.refresh().await.unwrap();
    assert_eq!(image_digest(&replayed), image_digest(&child), "a second fold of the same log names the same image");
}

#[tokio::test]
async fn a_parked_descendants_sketch_page_is_punctured_and_its_first_root_after_waking_holds_no_erased_sketch() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(&put(3, 1, "the child's own, before the erase")).await.unwrap();
    child.park().await.unwrap();
    drop(child);
    cell.at(3_000);
    parent.transact(&erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();

    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(outcome.sketch_pages > 0 && outcome.punctured > 0, "the parked root's sketch page is punctured: {outcome:?}");

    let mut woken = cell.writer(CHILD, 2).await;
    assert!(!sketched(&woken), "the woken writer cannot read the punctured sketch page");
    cell.at(4_000);
    woken.transact(&put(6, 7, "after waking")).await.unwrap();
    woken.flush().await.unwrap().expect("live rows are due");
    let meta = woken.head().catalog.table_catalog().metadata(&table()).cloned().expect("the child counts the table");
    assert!(meta.sketches_dropped.is_some(), "the first root after waking follows the drop");
    assert!(meta.hlls.is_empty(), "a tail that began before the drop adds no sketch");
    assert_eq!(image_digest(&cell.reader(CHILD).await), image_digest(&woken));
    assert_eq!(cell.storage.audit_erasures(DATABASE).await.unwrap().into_values().next(), Some(crate::domain::EraseAudit::default()));
}

#[tokio::test]
async fn an_original_the_locators_reach_is_left_unrewritten_only_once_read_whole_and_found_clean() {
    let (cell, _parent, child) = erased_in_a_family().await;
    let ledger = crate::domain::erase_ledger::listed(child.store.as_ref(), "test", DATABASE).await.unwrap();
    let (_, subjects) = crate::domain::erase_ledger::subjects(child.store.as_ref(), "test", DATABASE, ledger[0]).await.unwrap();
    let table = table();
    let catalog = child.head().catalog.with_successors(Arc::new(rtdb_index::catalog::NoSuccessors));
    let slug = catalog.table_catalog().entry(&table).expect("the child holds the table").slug.clone();

    let mut holding = 0;
    for descriptor in catalog.tries(&table).await.unwrap().descriptors() {
        let holds = cell.storage.content_holds(&table, &slug, descriptor, &subjects).await.unwrap();
        let clean = cell.storage.content_file_clean(&table, &slug, descriptor, &subjects, usize::MAX).await.unwrap();
        assert_eq!(clean, !holds, "a file read whole is clean exactly where its pages hold no erased version");
        assert!(!cell.storage.content_file_clean(&table, &slug, descriptor, &subjects, 0).await.unwrap(),
            "a file the budget leaves unread is rewritten rather than trusted");
        holding += usize::from(holds);
    }
    assert!(holding > 0, "before the job runs, the child reads files holding the erased row");
}

/// `inc`'s root objects that name a root of its own, oldest first.
async fn own_roots(cell: &Cell, inc: Uuid) -> Vec<crate::multi::roots::RootRef> {
    crate::multi::roots::root_objects(cell.store.as_ref(), inc).await.unwrap().into_iter()
        .filter_map(|(_, root)| match root {
            crate::multi::roots::ColdRoot::Root(root) => Some(root),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_parked_descendants_older_retained_roots_lose_their_erased_sketch_bytes_by_erase_by_and_each_still_opens_to_its_digest() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(&put(3, 1, "the child's own, before the erase")).await.unwrap();
    child.retained_root(None).await.unwrap();
    child.transact(&put(5, 6, "a later row, sketched into the same registers")).await.unwrap();
    child.retained_root(None).await.unwrap();
    child.park().await.unwrap();
    drop(child);
    cell.at(3_000);
    parent.transact(&erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let roots = own_roots(&cell, CHILD).await;
    assert!(roots.len() >= 2, "the parked child retains an older root beside its newest");

    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.sketch_pages >= 2, "the older retained root's sketch page is punctured with the newest's: {outcome:?}");
    assert!(outcome.late.is_none(), "the punctures land before erase_by - L_KEY, with no root retired and no database woken");
    assert_eq!(outcome.audit, Some(crate::domain::EraseAudit::default()),
        "no sketch page any retained root of the subtree names still opens: {outcome:?}");

    for root in roots {
        let opened = cell.logs.reader_from(CHILD, crate::multi::roots::ColdRoot::Root(root.clone())).await
            .unwrap_or_else(|error| panic!("the root through {:?} no longer opens to its published digest: {error:?}", root.root_publish.through));
        assert!(!sketched(&opened), "a root whose sketch page is punctured opens with no sketch of the erased table");
    }
}

#[tokio::test]
async fn a_replica_replaying_from_an_older_retained_root_through_an_publish_before_the_drop_reaches_the_writers_image() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(&put(3, 1, "the child's own, before the erase")).await.unwrap();
    let (_, older) = child.retained_root(None).await.unwrap();
    child.transact(&put(5, 6, "merged into the older root's sketches")).await.unwrap();
    child.retained_root(None).await.unwrap();
    cell.at(3_000);
    parent.transact(&erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.sketch_pages >= 2, "both of the child's pre-drop sketch pages are punctured: {outcome:?}");

    let older = own_roots(&cell, CHILD).await.into_iter().find(|root| root.root_publish.root == older)
        .expect("the older root is retained");
    let mut replayed = cell.logs.reader_from(CHILD, crate::multi::roots::ColdRoot::Root(older)).await.unwrap();
    assert_eq!(image_digest(&replayed), image_digest(&child),
        "the replica takes the newer root's punctured sketch page from that root, and folds the writer's image");
    assert!(sketched(&child) && !sketched(&replayed), "only the writer, which read its pages before the job, holds sketches");

    cell.at(4_000);
    child.transact(&put(6, 7, "after the job")).await.unwrap();
    child.flush().await.unwrap().expect("live rows are due");
    replayed.refresh().await.unwrap();
    assert_eq!(image_digest(&replayed), image_digest(&child), "after the drop, writer and replica fold the same sketches");
}

#[tokio::test]
async fn a_puncture_reaches_the_log_of_the_issuer_and_of_a_descendant_as_a_masking_record() {
    use rtdb_format::journal::Record;
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    let outcome = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "{outcome:?}");
    let position = crate::domain::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let logged = |database: &MultiDatabase| database.state().records.iter()
        .any(|record| matches!(record, Record::Punctured { issuer, erase } if *issuer == DATABASE && *erase == position));

    cell.at(5_000);
    parent.transact(&put(7, 9, "after the puncture")).await.unwrap();
    parent.retained_root(None).await.unwrap();
    child.transact(&put(8, 9, "after the puncture")).await.unwrap();
    child.retained_root(None).await.unwrap();
    assert!(logged(&parent) && logged(&child), "each writer of the subtree logs the puncture at its next root");
    for database in [DATABASE, CHILD] {
        assert!(crate::domain::erase_ledger::unlogged_punctures(cell.store.as_ref(), "test", DATABASE, database).await.unwrap().is_empty(),
            "a logged puncture is not logged again");
    }
}

#[tokio::test]
async fn an_erase_punctures_what_an_ended_ancestor_holds_that_only_its_subtree_reads() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    drop(parent);
    cell.storage.dispose(DATABASE).await.unwrap();

    let mut child = cell.writer(CHILD, 1).await;
    cell.at(3_000);
    child.transact(&erase(2, 1)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let outcome = cell.storage.run_erasures(CHILD).await.unwrap().into_values().next().unwrap();
    assert!(outcome.replaced > 0 && outcome.punctured > 0,
        "the ended parent's file, which a root it keeps for the child pins, is punctured: {outcome:?}");
}

#[tokio::test]
async fn a_late_puncture_is_raised_as_an_incident_and_counted() {
    use rtdb_maintenance::gc::erasure_incidents;
    let (cell, _parent, _child) = erased_in_a_family().await;
    let before = erasure_incidents::puncture_late();
    let bound = i64::try_from(rtdb_index::fold_meta::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    cell.at(3_000 + bound);
    let raised = cell.storage.run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(raised.code, crate::domain::ERASURE_INCIDENT, "the pass that found it fails with it");
    assert!(erasure_incidents::puncture_late() > before, "the incident is counted for rtdb-metrics");
    let again = cell.storage.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(again.reached.is_empty() && again.late.is_none(), "the work was done, so the timer's next fire clears it");
}

#[tokio::test]
async fn a_disposed_issuers_condemned_file_a_live_child_reaches_is_due_by_erase_by_and_raised_past_it() {
    use rtdb_maintenance::gc::erasure_incidents;
    let (cell, parent, child) = erased_in_a_family().await;
    cell.storage.run_erasures(DATABASE).await.unwrap();
    let position = crate::domain::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let erase_by = crate::domain::erase_ledger::subjects(cell.store.as_ref(), "test", DATABASE, position).await.unwrap().0.erase_by;
    drop(parent);
    drop(child);
    cell.storage.dispose(DATABASE).await.unwrap();

    match cell.storage.collect_disposed(DATABASE).await.unwrap() {
        crate::domain::DisposalProgress::Remaining { until } => assert!(until <= erase_by, "the next pass runs by the erase's deadline"),
        crate::domain::DisposalProgress::Gone => panic!("the live child still reaches the inherited files"),
    }

    let before = erasure_incidents::reached_past_deadline();
    cell.at(erase_by.0 + 1);
    let raised = cell.storage.collect_disposed(DATABASE).await.unwrap_err();
    assert_eq!(raised.code, crate::domain::ERASURE_INCIDENT);
    assert!(raised.message.as_deref().unwrap_or_default().contains(&CHILD.to_string()), "the incident names the live child: {raised:?}");
    assert!(erasure_incidents::reached_past_deadline() > before, "and is counted");
}
