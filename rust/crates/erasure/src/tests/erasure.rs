//! The erase job: successors and punctures across the issuer and its descendants, with no database woken.

use rtdb_store::ObjectStore as _;
use rtdb_store::ObjectRead;
use std::collections::BTreeMap;

use rtdb_value::coord::Version;

use crate::passes::erasure::{audit::{EraseAudit, ErasureAudit}, plan::ErasePlan};

use super::*;

rtdb_testkit::erased_family_fixture!();

/// A child's erase of a row only a file it inherits holds: the file is tainted in the child's catalog, the child
/// rewrites it as a file of its own without the row, and the parent's copy stays as it was.
#[tokio::test]
async fn a_childs_erase_of_a_row_only_an_inherited_file_holds_is_rewritten_in_the_child_and_leaves_the_parent() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "inherited")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(erase(3, 1)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let tainted = async |writer: &WriterHandle| {
        let catalog = Arc::clone(&writer.applied_head().await.unwrap().catalog);
        catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count()
    };
    assert_eq!(tainted(&child).await, 1, "the inherited file may hold the erased row");

    let worker = cell.storage.job_builder();
    let cancellation = tokio_util::sync::CancellationToken::new();
    let mut applied = Vec::new();
    for _ in 0..8 {
        child.retained_root(None).await.unwrap();
        let requests = cell.storage.compaction_requests(CHILD, child.job_root().await.unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            let Some(built) = worker.build(&request, &cancellation).await.unwrap() else { continue };
            applied.push((request.job.clone(), child.accept_job(request.clone(), JobReply::Built(built)).await.unwrap()));
        }
    }
    assert!(cell.storage.compaction_requests(CHILD, child.job_root().await.unwrap()).await.unwrap().is_empty(), "no job is offered for ever: {applied:?}");
    assert!(applied.iter().all(|(_, decision)| *decision == Some(rtdb_fold_persisted::catalog::Decision::Applied)), "{applied:?}");
    assert_eq!(tainted(&child).await, 0, "the child rewrote the inherited file as its own, without the row: {applied:?}");

    let outcomes = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap();
    let outcome = outcomes.values().next().expect("the child's erase has a ledger entry");
    assert_eq!(outcome.reached, BTreeSet::from([CHILD]), "the child's erase is scoped to the child: {outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the parent's copy is untouched");
}

#[tokio::test]
async fn physical_erasure_prunes_a_sibling_without_a_sharing_edge() {
    use rtdb_unit_store::crypt::lineage;
    use rtdb_value::coord::DatabaseId;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "shared with parent")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;

    lineage::record_child(cell.store.as_ref(), DATABASE, SIBLING, lineage::Birth::Fork { at, as_of: None }).await.unwrap();
    let key = rtdb_fold_persisted::placed_roots::root_key(SIBLING, logkeeper_contract::Lsn(at)).unwrap();
    cell.store.put(&key, bytes::Bytes::from_static(b"bad independent root")).await.unwrap();

    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(erase(2, 1)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.reached, BTreeSet::from([CHILD]));
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 0);
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1);
}

#[tokio::test]
async fn an_erase_reaches_the_issuer_and_a_fork_childs_inherited_and_own_versions_but_not_a_later_one() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let before_the_later_version = child.applied_head().await.unwrap().cut();
    cell.at(4_000);
    child.transact(put(5, 1, "written after the erase")).await.unwrap();
    child.retained_root(None).await.unwrap();

    let outcomes = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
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

/// The erase's `erase_by − L_KEY`, by which its punctures land.
async fn puncture_deadline(cell: &Cell) -> i64 {
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let erase_by = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().0.erase_by;
    erase_by.0 - i64::try_from(rtdb_unit_store::keyrings::L_KEY.as_micros()).unwrap()
}

#[tokio::test]
async fn a_puncture_is_late_by_keeper_witnessed_time_and_never_by_the_nodes_clock() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let deadline = puncture_deadline(&cell).await;
    cell.time.store(deadline + 1_000_000, Ordering::SeqCst);
    cell.set_keeper_interval(deadline - 10, deadline - 5);
    let outcomes = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect("a node clock past the deadline raises nothing");
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.punctured > 0 && outcome.late.is_none(), "{outcome:?}");

    let (cell, _parent, _child) = erased_in_a_family().await;
    let deadline = puncture_deadline(&cell).await;
    assert!(cell.time.load(Ordering::SeqCst) < deadline, "the node's clock stands before the deadline");
    cell.set_keeper_interval(deadline + 5, deadline + 10);
    let refused = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the keepers' time past the deadline raises it");
    assert_eq!(refused.code, crate::passes::erasure::ERASURE_INCIDENT);
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("PunctureLate")), "{refused:?}");
}

#[tokio::test]
async fn punctures_no_witness_could_judge_are_judged_late_by_the_next_pass_that_gets_one() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let deadline = puncture_deadline(&cell).await;
    let unjudged = cell.storage.incidents().puncture_unjudged();
    let outcomes = Collector::over(&erasure_storage(&cell.storage), cell.unwitnessed_keeper_time(DATABASE)).run_erasures(DATABASE).await.expect("a pass with no witness raises nothing");
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.punctured > 0 && outcome.late.is_none(), "{outcome:?}");
    assert!(cell.storage.incidents().puncture_unjudged() > unjudged, "the unjudged landing is counted");

    cell.set_keeper_interval(deadline + 5, deadline + 10);
    let refused = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the next witnessed pass judges the earlier landing");
    assert_eq!(refused.code, crate::passes::erasure::ERASURE_INCIDENT);
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("PunctureLate")), "{refused:?}");
    let judged = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect("a landing is judged once");
    assert!(judged.values().all(|outcome| outcome.late.is_none()), "{judged:?}");
}

#[tokio::test]
async fn a_descendant_keeps_the_issuers_erase_deadline_across_coverage_passes() {
    let (cell, parent, mut child) = erased_in_a_family().await;
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_budget::kernel::EraseBy::Due(issued) = parent.applied_head().await.unwrap().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    let applied = || async {
        rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().0.erase_by
    };

    let first = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(first[&position].reached.contains(&CHILD), "{first:?}");
    assert_eq!(applied().await, issued);

    cell.at(4_000);
    child.transact(put(5, 3, "flushed after the first pass")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let second = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(second[&position].reached.contains(&CHILD), "the second pass covers the child's new root: {second:?}");
    assert!(second[&position].late.is_none());
    assert_eq!(applied().await, issued, "the child's coverage applies the issuer's deadline, never one of its own");
}

#[tokio::test]
async fn a_successor_serves_the_rows_its_file_kept() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let parent = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&parent).await, 1, "row 2 shared row 1's file and is read through its successor");
}

#[tokio::test]
async fn a_live_writer_transacts_through_the_successor_of_a_file_an_erase_pass_punctured_in_its_view() {
    let (cell, mut parent, _child) = erased_in_a_family().await;
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "the pass punctured a file the writer's view names: {outcome:?}");
    cell.at(5_000);
    parent.transact(put(7, 2, "overwrites the kept row")).await.expect("the writer reads row 2 through the successor");
    assert_eq!(visible_docs(&parent).await, 1, "row 2 is read once, through its successor, and the erased row not at all");
}

#[tokio::test]
async fn a_copy_of_an_object_whose_leaf_is_punctured_does_not_open() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
    let backup: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
    let objects: Vec<String> = unit_names(&cell).await.into_iter().filter(|name| name.starts_with("~objects/")).collect();
    for name in &objects {
        let key = rtdb_blob::key::ObjectKey::new(name.clone()).unwrap();
        backup.put(&key, raw.read_object(&key, ObjectRead::Whole).await.unwrap()).await.unwrap();
    }

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "the family alone reads the erased files");
    let copies = rtdb_unit_store::unit_store::UnitStore::open(backup, Arc::clone(&cell.keyrings), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
    let mut refused = 0;
    for name in objects {
        if let Err(error) = copies.read_object(&rtdb_blob::key::ObjectKey::new(name).unwrap(), ObjectRead::Whole).await {
            assert_eq!(rtdb_value::error::Anomaly::from(error).code, "rtdb/unit-unreadable");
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

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "the job reached the child through its root alone");
    let child = cell.reader(CHILD).await;
    assert_eq!(visible_docs(&child).await, 1, "neither the inherited nor the child's own erased version is read");
}

#[tokio::test]
async fn an_erase_pass_reads_only_its_issuers_lineage_tree() {
    let (cell, parent, child) = erased_in_a_family().await;
    drop(child);
    drop(parent);
    // A root object no node could read, for each database outside the family: a domain-wide pass would refuse on it.
    for n in 0..32u128 {
        let root = rtdb_fold_persisted::placed_roots::root_key(Uuid::from_u128(0x9000 + n), Lsn(1)).unwrap();
        cell.store.put(&root, bytes::Bytes::from_static(b"not a root")).await.unwrap();
    }

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "the pass still reaches the issuer's descendants");
    assert!(ErasureAudit::over(&erasure_storage(&cell.storage)).audit_erasures(DATABASE).await.unwrap().values().all(EraseAudit::passed));
}

async fn patches(cell: &Cell, issuer: Uuid) -> usize {
    cell.store.list(Some(&rtdb_blob::key::ObjectKey::new(format!("data/test/patches/{}", issuer.simple())).unwrap())).await.unwrap().len()
}

#[tokio::test]
async fn a_patch_is_collected_once_no_reachable_file_names_it() {
    let (cell, mut parent, child) = erased_in_a_family().await;
    drop(child);
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(patches(&cell, DATABASE).await > 0, "the erase wrote its patches");
    collect_all(&cell).await;
    assert!(patches(&cell, DATABASE).await > 0, "a successor of a reachable file keeps its patch");

    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(cell.end(CHILD).await).await.unwrap();
    parent.reclaim_keys().await.expect("the pass that releases the disposed child's fork pin");
    drain(&cell, DATABASE, &mut parent, 10).await;
    parent.retained_root(None).await.unwrap();
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert_eq!(patches(&cell, DATABASE).await, 0, "once no reachable file names a successor, its patch goes");
}

#[tokio::test]
async fn an_erase_pass_after_a_failover_records_its_coverage() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let _failed_over = cell.writer(DATABASE, 2).await;
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.patched > 0, "{outcome:?}");
    let again = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(again.reached.is_empty(), "the covered roots are not walked again");
}

#[tokio::test]
async fn a_descendants_later_root_is_covered_by_the_next_pass() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    child.transact(put(6, 7, "unrelated")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.reached, [CHILD].into(), "only the database with a root newer than its coverage is walked again");
}

#[tokio::test]
async fn a_lost_databases_successor_and_the_forks_taken_before_the_loss_are_covered() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(SIBLING), at).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    drop(parent);
    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    successor.transact(erase(2, 1)).await.unwrap();
    successor.retained_root(None).await.unwrap();

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(outcome.reached.contains(&SIBLING), "a fork taken of the lost database before the loss is the successor's family");
    let sibling = cell.reader(SIBLING).await;
    assert_eq!(visible_docs(&sibling).await, 0, "the sibling no longer reads the erased row");
}

#[tokio::test]
async fn a_patched_file_names_no_derived_file_so_a_search_reads_it_exactly() {
    let (cell, _parent, child) = erased_in_a_family().await;
    drop(child);
    let metadata = async |reader: &WriterHandle| {
        let catalog = Arc::clone(&reader.applied_head().await.unwrap().catalog);
        catalog.tries(&table()).await.unwrap().descriptors().iter()
            .map(|descriptor| (descriptor.metadata.as_ref().and_then(|metadata| metadata.name.clone()), descriptor.artefacts.len()))
            .collect::<Vec<_>>()
    };
    let before: Vec<_> = metadata(&cell.reader(DATABASE).await).await.into_iter().map(|(name, _)| name).collect();
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    let patched: Vec<_> = metadata(&reader).await.into_iter().filter(|(name, _)| !before.contains(name)).collect();
    assert!(!patched.is_empty(), "the issuer reads its patched files' metadata through their successors");
    assert!(patched.iter().all(|(_, artefacts)| *artefacts == 0), "a patched file carries no artefact built over the erased rows");
    assert_eq!(visible_docs(&reader).await, 1, "a read of the issuer finds only the kept row");
}

#[tokio::test]
async fn a_descendants_unflushed_version_is_hidden_at_once_and_never_reaches_an_object() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put_subject(2, 0)).await.unwrap();
    assert_eq!(visible_docs(&child).await, 3, "the inherited row, the child's kept row and its unflushed subject");

    cell.at(3_000);
    parent.transact(request(3, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    cell.past_lease();
    child.refresh().await.unwrap();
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
    let (cell, _parent, mut child) = erased_in_a_family().await;
    cell.past_lease();
    child.refresh().await.unwrap();
    assert_eq!(visible_docs(&child).await, 1, "only row 2 is read: row 1's inherited and own versions are at or below t_e");
}

#[tokio::test]
async fn a_descendant_compaction_planned_before_a_ledger_entry_is_refused_and_planned_again() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    cell.at(5_000);
    child.transact(put(5, 7, "another flush")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let request = cell.storage.compaction_requests(CHILD, child.job_root().await.unwrap()).await.unwrap().into_iter().next()
        .expect("the child's files offer a compaction");
    let built = cell.storage.job_builder().build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap()
        .expect("the root offers the job");

    cell.at(6_000);
    parent.transact(erase(6, 2)).await.unwrap();
    assert_eq!(child.accept_job(request.clone(), JobReply::Built(built)).await.unwrap(), None,
        "a job planned before the parent's newer ledger entry is not decided");
    let replanned = cell.storage.compaction_requests(CHILD, child.job_root().await.unwrap()).await.unwrap();
    assert!(replanned.iter().all(|planned| planned.ledger != request.ledger), "the next plan records the newer entry");
}

#[tokio::test]
async fn a_descendants_artefact_built_while_an_ancestor_erase_lands_is_refused_and_its_rebuild_applies() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    let cancellation = tokio_util::sync::CancellationToken::new();
    let artefact = |requests: Vec<rtdb_maintenance::jobs::JobRequest>| requests.into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, .. } if kind == rtdb_fold_persisted::derived::entity_history::DESCRIPTOR.id.as_str()))
        .expect("the child's flushed trie lacks its entity history");
    let request = artefact(cell.storage.artefact_requests(CHILD, child.job_root().await.unwrap(), &cancellation).await.unwrap());
    let built = cell.storage.job_builder().build(&request, &cancellation).await.unwrap().expect("the root offers the artefact");
    assert!(built.is_derived());

    cell.at(6_000);
    parent.transact(erase(6, 2)).await.unwrap();
    assert_eq!(child.accept_job(request.clone(), JobReply::Built(built)).await.unwrap(), None,
        "an artefact planned before the parent's newer ledger entry is not decided");

    child.retained_root(None).await.unwrap();
    let replanned = artefact(cell.storage.artefact_requests(CHILD, child.job_root().await.unwrap(), &cancellation).await.unwrap());
    assert_ne!(replanned.ledger, request.ledger, "the next plan records the newer entry");
    let rebuilt = cell.storage.job_builder().build(&replanned, &cancellation).await.unwrap().expect("the root offers it again");
    assert_eq!(child.accept_job(replanned.clone(), JobReply::Built(rebuilt)).await.unwrap(), Some(rtdb_fold_persisted::catalog::Decision::Applied));
}

#[tokio::test]
async fn the_writer_refuses_at_publish_a_job_an_ancestor_erase_overtook_after_it_came_back() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    cell.at(5_000);
    child.transact(put(5, 7, "another flush")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let request = cell.storage.compaction_requests(CHILD, child.job_root().await.unwrap()).await.unwrap().into_iter().next()
        .expect("the child's files offer a compaction");
    let Some(JobReply::Built(built)) = cell.storage.job_builder().build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().map(JobReply::Built) else { panic!("the root offers the job") };
    assert!(!cell.storage.ledger_overtaken(CHILD, vec![DATABASE], &request.ledger).await.unwrap(), "nothing overtook it when it came back");

    cell.at(6_000);
    parent.transact(erase(6, 2)).await.unwrap();
    let before = child.applied_head().await.unwrap().cut();
    let refused = child.publish_job(built, request.ledger.clone()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::ledger::erase_ledger::OVERTAKEN, "the publish itself reads the ledgers again");
    assert_eq!(child.applied_head().await.unwrap().cut(), before, "the overtaken publish is never appended");
}

#[tokio::test]
async fn a_fork_taken_before_a_loss_reads_the_successors_its_lost_parents_successor_scopes_to_it() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(SIBLING), at).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    drop(parent);
    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    successor.transact(erase(3, 1)).await.unwrap();
    successor.retained_root(None).await.unwrap();

    let files = async |reader: &WriterHandle| {
        let catalog = Arc::clone(&reader.applied_head().await.unwrap().catalog);
        catalog.tries(&table()).await.unwrap().descriptors().iter()
            .map(|descriptor| descriptor.data.as_ref().and_then(|data| data.name.clone())).collect::<Vec<_>>()
    };
    let before = files(&cell.reader(SIBLING).await).await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap();
    let sibling = cell.reader(SIBLING).await;
    assert_ne!(files(&sibling).await, before, "the sibling reads the replacement the successor's erase scoped to its family");
    assert_eq!(visible_docs(&sibling).await, 1);
}

#[tokio::test]
async fn a_fork_child_derives_the_same_iids_as_its_parent() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_subject(1, 0)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    let subject = EntityId::String(SUBJECT.into());
    for table in [table(), TableRef::new("public", "registered_after_the_fork")] {
        assert_eq!(child.applied_head().await.unwrap().snapshot.iids(&table).of(&subject), parent.applied_head().await.unwrap().snapshot.iids(&table).of(&subject), "{table}");
    }
}

#[tokio::test]
async fn a_lost_marker_places_no_database_in_a_lineage() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(SIBLING).await;
    let mut unrelated = cell.writer(SIBLING, 1).await;
    unrelated.transact(put(1, 1, "unrelated")).await.unwrap();
    unrelated.retained_root(None).await.unwrap();
    drop(unrelated);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "erased")).await.unwrap();
    let marker = rtdb_blob::key::ObjectKey::new(format!("lost/{}", DATABASE.simple())).unwrap();
    rtdb_store::ObjectStore::put(cell.store.as_ref(), &marker, bytes::Bytes::copy_from_slice(SIBLING.as_bytes())).await.unwrap();
    cell.at(2_000);
    writer.transact(erase(2, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();

    assert!(cell.storage.loss_links([DATABASE, SIBLING]).await.unwrap().is_empty(), "reads follow no lost/ marker");
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(!outcome.reached.contains(&SIBLING), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(SIBLING).await).await, 1);
}

#[tokio::test]
async fn an_erase_hides_and_covers_a_descendants_history_of_a_table_it_has_since_dropped() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put_subject(2, 0)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let before_the_drop = child.applied_head().await.unwrap().cut();
    let held = visible_docs_at(&child, before_the_drop).await;
    child.transact(request(3, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Drop })).await.unwrap();
    child.retained_root(None).await.unwrap();
    drop(child);

    cell.at(3_000);
    parent.transact(request(4, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    parent.retained_root(None).await.unwrap();
    assert_eq!(visible_docs_at(&cell.reader(CHILD).await, before_the_drop).await, held - 1,
        "the dropped table's history as of before the drop no longer reads the erased row");

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs_at(&cell.reader(CHILD).await, before_the_drop).await, held - 1, "nor after the job rewrote its file");
}

#[tokio::test]
async fn collection_keeps_an_erase_upload_until_its_pass_names_it_whatever_the_writer_epoch() {
    let (cell, parent, _child) = erased_in_a_family().await;
    let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
    let key = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::from_u128(0xe4a5e).simple())).unwrap();
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let uploads = rtdb_unit_store::collection::EraseUploads::new(Arc::clone(&raw), DATABASE, position);
    let (_keys, sealing) = cell.storage.units().publication(uploads.clone());
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(key.clone()).unwrap(), rtdb_columnar::page_layout::ObjectForm::Opaque, bytes::Bytes::from_static(b"patch")).await.unwrap();
    // The interleaving the pass has to survive: a later writer epoch registers and collection runs between the upload and the
    // keyring compare-and-swap that would name it.
    let _later = cell.writer(DATABASE, 2).await;
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert!(raw.read_object(&key, ObjectRead::Whole).await.is_ok(), "a swap still in flight may yet name the upload");

    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    for step in 4..7 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert!(raw.read_object(&key, ObjectRead::Whole).await.is_err(), "once its erase job finishes, an unreached upload goes");
}

#[tokio::test]
async fn an_erase_passs_replacements_survive_a_failover_and_collection() {
    let (cell, parent, child) = erased_in_a_family().await;
    drop(child);
    drop(parent);
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let _later = cell.writer(DATABASE, 2).await;
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    let parent = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&parent).await, 1, "the kept row is still read through its successor's replacement");
}

#[tokio::test]
async fn the_audit_finds_what_an_erase_left_reachable_before_its_job_and_nothing_after() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let audit = || async { ErasureAudit::over(&erasure_storage(&cell.storage)).audit_erasures(DATABASE).await.unwrap().into_values().next().expect("the erase has a ledger entry") };

    let before = audit().await;
    assert!(before.data_files > 0, "the family's files still hold the erased row: {before:?}");
    assert!(before.sketch_pages > 0, "the child's own sketch page still holds the erased table's sketches: {before:?}");

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(audit().await, EraseAudit::default());
}

#[tokio::test]
async fn an_erase_whose_audit_finds_a_leftover_readable_page_does_not_complete() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    // The child recorded as covered, so the pass walks the parent alone and leaves the child's own erased version open.
    let keys = Arc::new(rtdb_unit_store::keyrings::PublicationKeys::new(Arc::clone(cell.storage.units().keys()), rtdb_budget::kernel::LineageId(*DATABASE.as_bytes())));
    let sealing = cell.storage.units().sealing(Arc::clone(&keys),
        rtdb_unit_store::collection::EraseUploads::new(Arc::clone(&cell.store), DATABASE, position) as Arc<dyn rtdb_unit_store::collection::UploadTag>);
    crate::progress::EraseProgressRecords::new(sealing.as_ref(), "test")
        .write(DATABASE, position, &crate::progress::EraseProgress::Covered { db: *CHILD.as_bytes(), through: u64::MAX }).await.unwrap();
    keys.publish().await.unwrap();

    let failed = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(failed.code, "rtdb.multi/erase-audit-failed", "{failed:?}");
    let audit = ErasureAudit::over(&erasure_storage(&cell.storage)).audit_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(audit.data_files > 0, "the child's own file still opens and holds the erased row: {audit:?}");
    let covered = crate::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").covered(DATABASE, position).await.unwrap();
    assert!(!covered.contains_key(&DATABASE), "the issuer's coverage waits for an audit that passes: {covered:?}");

    assert!(Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.is_err(), "the next pass audits again and still does not complete");
}

#[tokio::test]
async fn a_descendants_sketch_page_is_punctured_and_a_reader_installing_its_root_keeps_the_counts_and_reads_no_sketch() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.sketch_pages > 0, "the child's sketch page held the erased table's sketches: {outcome:?}");

    let child = cell.reader(CHILD).await;
    let meta = child.applied_head().await.unwrap().catalog.table_catalog().metadata(&table()).cloned().expect("the child counts the table");
    assert!(meta.hlls.is_empty(), "the punctured sketch page opens to no reader");
    assert!(meta.row_count > 0, "the stats page, which holds no value-derived byte, keeps the row count");
}

#[tokio::test]
async fn the_audit_reads_an_erased_version_in_a_file_whose_summary_says_it_holds_none() {
    use crate::footprint::{DataLocator, Locator as _, Site};
    let (cell, _parent, child) = erased_in_a_family().await;
    let ledger = rtdb_fold_persisted::ledger::erase_ledger::listed(child.erase_site().await.unwrap().store.as_ref(), "test", DATABASE).await.unwrap();
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(child.erase_site().await.unwrap().store.as_ref(), "test", DATABASE, ledger[0]).await.unwrap();
    let table = table();
    let catalog = child.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors));
    let slug = catalog.table_catalog().entry(&table).expect("the child holds the table").slug.clone();

    let mut caught = 0;
    for descriptor in catalog.tries(&table).await.unwrap().descriptors() {
        if !ErasureAudit::over(&erasure_storage(&cell.storage)).content_holds(&table, &slug, descriptor, &subjects).await.unwrap() { continue; }
        let mut misleading = descriptor.as_ref().clone();
        misleading.summary.get_or_insert_with(Default::default).metadata.get_or_insert_with(Default::default)
            .temporal_metadata.get_or_insert_with(Default::default).min_system_from = Some(i64::MAX);
        let site = Site::File { table: &table, file: &misleading };
        assert!(DataLocator.reach(&site, &subjects, &crate::passes::erasure::plan::Unrouted).await.unwrap().is_empty(),
            "the summary says the file holds no version at or below t_e");
        assert!(ErasureAudit::over(&erasure_storage(&cell.storage)).content_holds(&table, &slug, &misleading, &subjects).await.unwrap(),
            "the audit finds the erased version in the file's pages whatever its summary says");
        caught += 1;
    }
    assert!(caught > 0, "before the job runs, the child reads files holding the erased row");
}

#[tokio::test]
async fn a_later_pass_reads_the_patches_an_earlier_one_wrote_and_patches_none_that_hold_no_erased_version() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let first = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(first.patched > 0, "{first:?}");
    let written = patches(&cell, DATABASE).await;
    child.transact(put(6, 7, "unrelated")).await.unwrap();
    child.retained_root(None).await.unwrap();

    let again = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(again.reached, [CHILD].into(), "the child's later root is walked");
    assert_eq!(again.patched, 0, "the child reads its erased files through patches that hold no erased version");
    assert_eq!(patches(&cell, DATABASE).await, written);
    assert_eq!(again.audit, Some(EraseAudit::default()));
}

async fn sketched(db: &WriterHandle) -> bool {
    db.applied_head().await.unwrap().catalog.table_catalog().metadata(&table()).is_some_and(|meta| !meta.hlls.is_empty())
}

async fn image_digest(db: &WriterHandle) -> [u8; 32] {
    db.applied_head().await.unwrap().image().unwrap().top_digest().unwrap()
}

#[tokio::test]
async fn a_writer_and_followers_that_saw_the_erase_job_at_different_times_publish_one_image() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let mut before = cell.reader(CHILD).await;
    assert!(sketched(&child).await && sketched(&before).await, "both read the child's stats page before the job");

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.sketch_pages > 0 && outcome.punctured > 0, "{outcome:?}");
    let mut after = cell.reader(CHILD).await;
    assert!(!sketched(&after).await, "a replica installing the root after the job reads no sketch from the punctured page");
    assert!(sketched(&child).await, "the writer goes on from the page it installed");

    cell.at(4_000);
    child.transact(put(6, 7, "unrelated")).await.unwrap();
    child.flush().await.unwrap().expect("live rows are due");
    let dropped = child.applied_head().await.unwrap().catalog.table_catalog().metadata(&table()).and_then(|meta| meta.sketches_dropped);
    assert!(dropped.is_some(), "the writer dropped the inherited erase's sketches before it published");
    assert!(!sketched(&child).await, "the root holds no sketch from before the drop");

    before.refresh().await.unwrap();
    after.refresh().await.unwrap();
    assert_eq!(image_digest(&before).await, image_digest(&child).await, "the follower that read the page folds the writer's root");
    assert_eq!(image_digest(&after).await, image_digest(&child).await, "the follower that read the successor folds the writer's root");
}

#[tokio::test]
async fn a_replica_replaying_the_log_from_a_punctured_root_reaches_the_writers_image() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    cell.at(4_000);
    for key in 6..9u8 {
        child.transact(put(key, i64::from(key) + 1, "after the job")).await.unwrap();
        child.flush().await.unwrap().expect("live rows are due");
    }
    let opened = cell.reader(CHILD).await;
    assert_eq!(image_digest(&opened).await, image_digest(&child).await);
    assert!(sketched(&child).await, "rows applied after the drop are sketched again");

    let mut replayed = cell.reader(CHILD).await;
    replayed.refresh().await.unwrap();
    assert_eq!(image_digest(&replayed).await, image_digest(&child).await, "a second fold of the same log names the same image");
}

#[tokio::test]
async fn a_parked_descendants_sketch_page_is_punctured_and_its_first_root_after_waking_holds_no_erased_sketch() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put(3, 1, "the child's own, before the erase")).await.unwrap();
    child.park().await.unwrap();
    drop(child);
    cell.at(3_000);
    parent.transact(erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(outcome.sketch_pages > 0 && outcome.punctured > 0, "the parked root's sketch page is punctured: {outcome:?}");

    let mut woken = cell.writer(CHILD, 2).await;
    assert!(!sketched(&woken).await, "the woken writer cannot read the punctured sketch page");
    cell.at(4_000);
    woken.transact(put(6, 7, "after waking")).await.unwrap();
    woken.flush().await.unwrap().expect("live rows are due");
    let meta = woken.applied_head().await.unwrap().catalog.table_catalog().metadata(&table()).cloned().expect("the child counts the table");
    assert!(meta.sketches_dropped.is_some(), "the first root after waking follows the drop");
    assert!(meta.hlls.is_empty(), "a tail that began before the drop adds no sketch");
    assert_eq!(image_digest(&cell.reader(CHILD).await).await, image_digest(&woken).await);
    assert_eq!(ErasureAudit::over(&erasure_storage(&cell.storage)).audit_erasures(DATABASE).await.unwrap().into_values().next(), Some(EraseAudit::default()));
}

#[tokio::test]
async fn an_original_the_locators_reach_is_left_unrewritten_only_once_read_whole_and_found_clean() {
    let (cell, _parent, child) = erased_in_a_family().await;
    let ledger = rtdb_fold_persisted::ledger::erase_ledger::listed(child.erase_site().await.unwrap().store.as_ref(), "test", DATABASE).await.unwrap();
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(child.erase_site().await.unwrap().store.as_ref(), "test", DATABASE, ledger[0]).await.unwrap();
    let table = table();
    let catalog = child.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors));
    let slug = catalog.table_catalog().entry(&table).expect("the child holds the table").slug.clone();

    let mut holding = 0;
    for descriptor in catalog.tries(&table).await.unwrap().descriptors() {
        let holds = ErasureAudit::over(&erasure_storage(&cell.storage)).content_holds(&table, &slug, descriptor, &subjects).await.unwrap();
        let clean = ErasureAudit::over(&erasure_storage(&cell.storage)).content_file_clean(&table, &slug, descriptor, &subjects, usize::MAX).await.unwrap();
        assert_eq!(clean, !holds, "a file read whole is clean exactly where its pages hold no erased version");
        assert!(!ErasureAudit::over(&erasure_storage(&cell.storage)).content_file_clean(&table, &slug, descriptor, &subjects, 0).await.unwrap(),
            "a file the budget leaves unread is rewritten rather than trusted");
        holding += usize::from(holds);
    }
    assert!(holding > 0, "before the job runs, the child reads files holding the erased row");
}

#[tokio::test]
#[ignore = "§0 lane: a fork child installs its root's catalog one position past the erase it applies, so an erase on it is refused InvalidErasurePosition"]
async fn an_erase_punctures_what_an_ended_ancestor_holds_that_only_its_subtree_reads() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    drop(parent);
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(cell.end(DATABASE).await).await.unwrap();

    let mut child = cell.writer(CHILD, 1).await;
    cell.at(3_000);
    child.transact(erase(2, 1)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap().into_values().next().unwrap();
    assert!(outcome.patched > 0 && outcome.punctured > 0,
        "the ended parent's file, which a root it keeps for the child pins, is punctured: {outcome:?}");
}

#[tokio::test]
async fn a_late_puncture_is_raised_as_an_incident_and_counted() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let before = cell.storage.incidents().puncture_late();
    let bound = i64::try_from(rtdb_fold_core::erasure::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    cell.set_keeper_interval(3_000 + bound, 3_000 + bound + 5);
    let raised = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(raised.code, crate::passes::erasure::ERASURE_INCIDENT, "the pass that found it fails with it");
    assert!(cell.storage.incidents().puncture_late() > before, "the incident is counted for rtdb-metrics");
    let again = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(again.reached.is_empty() && again.late.is_none(), "the work was done, so the timer's next fire clears it");
}

#[tokio::test]
async fn a_disposed_issuers_condemned_file_a_live_child_reaches_is_due_by_erase_by_and_raised_past_it() {
    let (cell, parent, child) = erased_in_a_family().await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let erase_by = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().0.erase_by;
    drop(parent);
    drop(child);
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(cell.end(DATABASE).await).await.unwrap();

    match Reclamation::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).collect_disposed(DATABASE).await.unwrap() {
        crate::passes::collection::DisposalProgress::Remaining { until } => assert!(until <= erase_by, "the next pass runs by the erase's deadline"),
        crate::passes::collection::DisposalProgress::Gone => panic!("the live child still reaches the inherited files"),
    }

    let before = cell.storage.incidents().reached_past_deadline();
    cell.at(erase_by.0 + 1);
    cell.set_keeper_interval(erase_by.0 - 10, erase_by.0 - 5);
    assert!(Reclamation::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).collect_disposed(DATABASE).await.is_ok(), "a node clock past erase_by raises nothing while the keepers' time is before it");
    cell.at(erase_by.0 - 1_000);
    cell.set_keeper_interval(erase_by.0 + 1, erase_by.0 + 5);
    let raised = Reclamation::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).collect_disposed(DATABASE).await.unwrap_err();
    assert_eq!(raised.code, crate::passes::erasure::ERASURE_INCIDENT);
    assert!(raised.message.as_deref().unwrap_or_default().contains(&CHILD.to_string()), "the incident names the live child: {raised:?}");
    assert!(cell.storage.incidents().reached_past_deadline() > before, "and is counted");
}

fn put_many(key: u8, ids: std::ops::RangeInclusive<i64>) -> Transact {
    let rows = ids.map(|id| Row {
        id: EntityId::Integer(id),
        valid: None,
        cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(format!("row {id}"))))]),
    }).collect();
    request(key, Op::Put { table: table(), rows, if_absent: false })
}

/// A sealed data object a root publishes, as stored: its key, its seal and its pages.
struct Stored {
    key: rtdb_blob::key::ObjectKey,
    seal: rtdb_budget::kernel::UnitSeal,
    pages: u32,
}

/// The data objects `db`'s root publishes for the table, as it published them, past any successor.
async fn published_data(db: &WriterHandle) -> Vec<Stored> {
    let catalog = db.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors));
    catalog.tries(&table()).await.unwrap().descriptors().iter().map(|descriptor| stored(descriptor.data.as_ref().unwrap())).collect()
}

fn stored(object: &rtdb_format::log::proto::publication::PhysicalObject) -> Stored {
    let sealed = object.sealed.as_ref().unwrap();
    let name: rtdb_budget::kernel::ObjectName = object.name.clone().unwrap().try_into().unwrap();
    let key = rtdb_blob::key::ObjectKey::new(rtdb_columnar::object_keys::published_object_key(name).unwrap()).unwrap();
    Stored { key, seal: sealed.seal().unwrap(), pages: sealed.page_count() }
}

/// Of each page of `object`, whether it still opens to a reader of the raw store.
async fn opening_pages(cell: &Cell, object: &Stored) -> Vec<bool> {
    let units = rtdb_unit_store::unit_store::UnitStore::open(cell.store.clone(), Arc::clone(&cell.keyrings), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
    let header = units.header_of(&object.key).await.unwrap();
    let mut opens = Vec::new();
    for page in 0..object.pages {
        let range = header.page_range(page).unwrap();
        opens.push(match units.read_object(&object.key, ObjectRead::Range(range)).await {
            Ok(_) => true,
            Err(rtdb_blob::error::Error::KeyPunctured { .. }) => false,
            Err(error) => panic!("page {page} of {} neither opens nor is punctured: {error}", object.key),
        });
    }
    opens
}

/// A database with one flushed file of 4096 rows over many pages, which then erases row 7 alone. Returns the cell, the
/// writer and the file's data object as it was published.
async fn one_row_of_many_erased() -> (Cell, WriterHandle, Stored) {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=4096)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let mut data = published_data(&writer).await;
    assert_eq!(data.len(), 1, "one flush publishes one file");
    let data = data.remove(0);
    assert!(data.pages > 4, "a file of 4096 rows spans many pages: {}", data.pages);
    cell.at(2_000);
    writer.transact(erase(2, 7)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    (cell, writer, data)
}

/// The plaintext of each page of the unit `key` names, read through `units`.
async fn page_bytes(units: &rtdb_unit_store::unit_store::UnitStore, key: &rtdb_blob::key::ObjectKey) -> Vec<bytes::Bytes> {
    let header = units.header_of(key).await.unwrap();
    let mut pages = Vec::new();
    for page in 0..header.page_count() {
        pages.push(units.read_object(key, ObjectRead::Range(header.page_range(page).unwrap())).await.unwrap());
    }
    pages
}

/// The one file `reader` reads of the table, as it reads it through its successors, and the key its data is read under.
async fn followed_file(reader: &WriterHandle) -> (Arc<rtdb_format::log::proto::publication::File>, rtdb_blob::key::ObjectKey) {
    let catalog = reader.applied_head().await.unwrap().catalog.clone();
    let tries = catalog.tries(&table()).await.unwrap();
    let [descriptor] = tries.descriptors() else { panic!("one file") };
    let slug = catalog.table_catalog().entry(&table()).unwrap().slug.clone();
    let key = rtdb_fold_persisted::catalog::CatalogTrie::published(descriptor).unwrap().data_key(&slug).unwrap();
    (Arc::clone(descriptor), key)
}

#[tokio::test]
async fn an_erase_patches_only_the_pages_it_reached_and_every_other_page_is_byte_identical() {
    let (cell, writer, data) = one_row_of_many_erased().await;
    let units = rtdb_unit_store::unit_store::UnitStore::open(cell.store.clone(), Arc::clone(&cell.keyrings), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
    let before = page_bytes(&units, &data.key).await;
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let catalog = writer.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors));
    let original = catalog.tries(&table()).await.unwrap().descriptors()[0].clone();
    let holding = ErasePlan::over(&erasure_storage(&cell.storage)).erased_data_pages(&catalog, &table(), &original, &subjects).await.unwrap()
        .expect("the file has a page index");
    assert_eq!(holding.len(), 1, "one row is on one page: {holding:?}");

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    let opens = opening_pages(&cell, &data).await;
    let punctured: BTreeSet<u32> = (0..data.pages).filter(|page| !opens[*page as usize]).collect();
    assert_eq!(punctured, holding, "only the reached page is punctured: {opens:?}");
    let on: BTreeSet<u32> = cell.keyrings.fresh_object_successors(&data.key, data.seal, data.pages).await.unwrap()
        .into_iter().map(|(page, _)| page).collect();
    assert_eq!(on, holding, "the successor is on the reached page alone");

    let (_, view) = followed_file(&cell.reader(DATABASE).await).await;
    assert_ne!(view, data.key, "the issuer reads the file through a page view");
    let after = page_bytes(&units, &view).await;
    assert_eq!(after.len(), before.len());
    for (page, (before, after)) in before.iter().zip(&after).enumerate() {
        let page = u32::try_from(page).unwrap();
        assert_eq!(before.len(), after.len(), "page {page} keeps its length");
        assert_eq!(before == after, !holding.contains(&page), "page {page} is byte-identical exactly where the erase did not reach it");
    }
}

#[tokio::test]
async fn a_read_through_the_patched_view_never_returns_the_erased_row() {
    let (cell, _writer, _data) = one_row_of_many_erased().await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&reader).await, 4095, "every other row, on every page, is read, and the erased one is not");
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let (followed, _) = followed_file(&reader).await;
    let slug = reader.applied_head().await.unwrap().catalog.table_catalog().entry(&table()).unwrap().slug.clone();
    assert!(!ErasureAudit::over(&erasure_storage(&cell.storage)).content_holds(&table(), &slug, &followed, &subjects).await.unwrap(),
        "no page of the view holds a version of the erased row");
}

/// The metadata `descriptor` names, opened.
async fn opened_metadata(cell: &Cell, descriptor: &rtdb_format::log::proto::publication::File) -> rtdb_format::metadata::MetadataFile {
    let name: rtdb_budget::kernel::ObjectName = descriptor.metadata.as_ref().unwrap().name.clone().unwrap().try_into().unwrap();
    let key = rtdb_blob::key::ObjectKey::new(rtdb_columnar::object_keys::published_object_key(name).unwrap()).unwrap();
    let bytes = cell.units().read_object(&key, ObjectRead::Whole).await.unwrap();
    let length = bytes.len() as u64;
    let run_index = descriptor.run_index.as_ref().map(rtdb_format::run_index::RunIndexRef::from);
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 26);
    rtdb_format::metadata::MetadataFile::read_reserved(std::io::Cursor::new(Arc::<[u8]>::from(bytes.as_ref())),
        run_index.as_ref().map(|index| (index, length)), &memory).unwrap().file
}

/// The leaf `metadata` holds for each data block.
fn leaves(metadata: &rtdb_format::metadata::MetadataFile) -> BTreeMap<usize, rtdb_format::metadata::LeafColumns> {
    metadata.nodes().iter().filter_map(|node| match node {
        rtdb_format::metadata::MetadataNode::Leaf { data_page_index, columns } => Some((*data_page_index, columns.clone())),
        _ => None,
    }).collect()
}

/// The metadata of `one_row_of_many_erased`'s file as published and as its issuer reads it after the erase job, opened,
/// and the seed its statistics hash under.
async fn patched_metadata() -> (rtdb_format::metadata::MetadataFile, rtdb_format::metadata::MetadataFile, rtdb_value::id::StatsSeed) {
    let (cell, writer, _data) = one_row_of_many_erased().await;
    let original = writer.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors)).tries(&table()).await.unwrap().descriptors()[0].clone();
    let before = opened_metadata(&cell, &original).await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (followed, _) = followed_file(&cell.reader(DATABASE).await).await;
    assert_ne!(followed.metadata, original.metadata, "the issuer reads the file's metadata through its successor");
    let seed = cell.storage.lineage_keys(DATABASE).await.unwrap().stats_seed();
    (before, opened_metadata(&cell, &followed).await, seed)
}

#[tokio::test]
async fn the_patched_leafs_bloom_no_longer_matches_the_erased_key() {
    let (original, patched, seed) = patched_metadata().await;
    let erased = Value::Int64(7);
    let matches = |leaf: &rtdb_format::metadata::LeafColumns| {
        let statistics = leaf.statistics().unwrap();
        let blooms: Vec<Vec<u8>> = statistics.named("_id").filter_map(|column| column.bloom().map(<[u8]>::to_vec)).collect();
        blooms.iter().any(|bloom| rtdb_format::bloom::BloomFilter::from_bytes(bloom).unwrap().contains_value(&erased, seed).unwrap())
    };
    let (original, patched) = (leaves(&original), leaves(&patched));
    let holding: Vec<usize> = original.iter().filter(|(_, leaf)| matches(leaf)).map(|(block, _)| *block).collect();
    assert!(!holding.is_empty(), "the original's leaf for the erased row's page matches its key");
    assert!(holding.iter().all(|block| !matches(&patched[block])), "the rebuilt leaf does not");
}

#[tokio::test]
async fn the_patched_metadata_recomputes_the_leaf_statistics_and_drops_the_column_sketches() {
    let (original, patched, _) = patched_metadata().await;
    assert_eq!(patched.column_sketches().unwrap(), None, "a register cannot forget a value, so the distinct counts go");
    let (original, patched) = (leaves(&original), leaves(&patched));
    assert_eq!(original.keys().collect::<Vec<_>>(), patched.keys().collect::<Vec<_>>(), "every block keeps its leaf");
    let changed: Vec<usize> = original.keys().filter(|block| original[*block] != patched[*block]).copied().collect();
    assert_eq!(changed.len(), 1, "the patched page's leaf alone is rebuilt: {changed:?}");
}

#[tokio::test]
async fn the_issuers_view_follows_the_patch_and_the_completeness_gate_records_coverage() {
    let (cell, writer, data) = one_row_of_many_erased().await;
    let through = writer.applied_head().await.unwrap().catalog.at().0;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (followed, view) = followed_file(&cell.reader(DATABASE).await).await;
    let overlay = followed.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|sealed| sealed.overlay.as_ref())
        .expect("the issuer's catalog view reads the file through its patch");
    let patch = overlay.pages[0].patch.clone().unwrap();
    assert!(patch.starts_with(&format!("data/test/patches/{}/", DATABASE.simple())) && patch.ends_with(".pages"), "{patch}");
    let parsed = rtdb_unit_store::page_view::PageView::parse(&view).unwrap().expect("a page view");
    assert_eq!(parsed.base(), &data.key, "the catalog still names the original");
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let covered = crate::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").covered(DATABASE, position).await.unwrap();
    assert!(covered.get(&DATABASE).is_some_and(|covered| *covered >= through), "the patched root counts as covered: {covered:?}");
}

#[tokio::test]
async fn a_patched_files_metadata_is_punctured_whole_and_its_data_only_where_the_erase_reached() {
    let (cell, writer, data) = one_row_of_many_erased().await;
    let catalog = writer.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors));
    let descriptor = catalog.tries(&table()).await.unwrap().descriptors().iter().find(|descriptor| stored(descriptor.data.as_ref().unwrap()).key == data.key).unwrap().clone();
    let metadata = stored(descriptor.metadata.as_ref().expect("a flushed file has a metadata object"));
    assert!(opening_pages(&cell, &metadata).await.iter().all(|opens| *opens));

    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let opens = opening_pages(&cell, &metadata).await;
    assert!(opens.iter().all(|opens| !*opens), "the metadata built over the erased row is punctured on every page: {opens:?}");
    let opens = opening_pages(&cell, &data).await;
    assert!(opens.iter().any(|opens| *opens) && opens.iter().any(|opens| !*opens), "the data object only on its reached page: {opens:?}");
}

#[tokio::test]
async fn only_the_issuers_scope_follows_the_successor() {
    use rtdb_unit_store::keyrings::KeyringRead;
    let (cell, _writer, data) = one_row_of_many_erased().await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let lineage = [*DATABASE.as_bytes()];
    let followed = cell.keyrings.page_successors(&data.key, data.seal, data.pages, &lineage, KeyringRead::Fresh).await.unwrap();
    assert!(!followed.is_empty(), "the issuer follows a successor of the file");
    assert!(followed.values().all(|successor| successor.scope == *DATABASE.as_bytes()));
    assert!(cell.keyrings.page_successors(&data.key, data.seal, data.pages, &[[9; 16]], KeyringRead::Fresh).await.unwrap().is_empty(),
        "a database outside the scope reads the file itself");
}

#[tokio::test]
async fn a_sketch_page_is_found_through_its_locator() {
    use crate::footprint::{Locator as _, PageKind, Site, SketchLocator};
    let (cell, _parent, child) = erased_in_a_family().await;
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let table = table();
    let catalog = child.applied_head().await.unwrap().catalog.clone();
    let site = Site::Catalog { table: &table, catalog: &catalog, issuer: rtdb_fold_persisted::catalog::database_id(DATABASE), position: Version(position) };
    let reached = SketchLocator.reach(&site, &subjects, &crate::passes::erasure::plan::Unrouted).await.unwrap();
    let oid = catalog.table_catalog().entry(&table).unwrap().oid;
    assert_eq!(reached.iter().map(|object| (object.kind, Some(object.object.clone()))).collect::<Vec<_>>(),
        [(PageKind::Sketch, catalog.sketch_page_key(oid).unwrap())], "the child's sketch page may hold the erased row's values");

    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let reader = cell.reader(CHILD).await;
    let after = reader.applied_head().await.unwrap().catalog.clone();
    let site = Site::Catalog { table: &table, catalog: &after, issuer: rtdb_fold_persisted::catalog::database_id(DATABASE), position: Version(position) };
    assert!(SketchLocator.reach(&site, &subjects, &crate::passes::erasure::plan::Unrouted).await.unwrap().is_empty()
        || after.table_catalog().metadata(&table).is_some_and(|meta| meta.hlls.is_empty()),
        "once punctured, the child reads no sketch of the erased table");
}

#[tokio::test]
async fn the_audit_catches_a_leftover_page_that_still_opens_beside_punctured_ones_and_a_pass_patches_it() {
    use rtdb_unit_store::keyrings::{LeafPuncture, ObjectErasure};
    let (cell, writer, data) = one_row_of_many_erased().await;
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let catalog = writer.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors));
    let descriptor = catalog.tries(&table()).await.unwrap().descriptors().iter().find(|descriptor| stored(descriptor.data.as_ref().unwrap()).key == data.key).unwrap().clone();
    let holding = ErasePlan::over(&erasure_storage(&cell.storage)).erased_data_pages(&catalog, &table(), &descriptor, &subjects).await.unwrap()
        .expect("the file has a page index");
    assert_eq!(holding.len(), 1, "one row is on one page: {holding:?}");

    // Every batch page but the one holding the erased row punctured, as a wrong locator would leave them.
    let wrong: BTreeSet<u32> = (1..data.pages - 1).filter(|page| !holding.contains(page)).collect();
    let edit = ObjectErasure::puncture(data.key.clone(), data.seal, LeafPuncture::pages(wrong).unwrap());
    cell.keyrings.erase(data.seal.ring(), &[edit]).await.unwrap();
    let audit = ErasureAudit::over(&erasure_storage(&cell.storage)).audit_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(audit.data_files > 0, "the page holding the erased row still opens: {audit:?}");

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.lost.is_empty(), "a page the erase did not reach is no page it must read: {outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    let opens = opening_pages(&cell, &data).await;
    assert!(holding.iter().all(|page| !opens[*page as usize]), "the pass patched and punctured the page holding the row: {opens:?}");
}

/// A writer with an armed erase at the deadline it records; returns the writer and the erase's receipt.
async fn armed_erase(cell: &Cell) -> (WriterHandle, Receipt) {
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "erased")).await.unwrap();
    let receipt = writer.transact(erase(2, 1)).await.unwrap();
    let rtdb_budget::kernel::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(receipt.basis.position()) else {
        panic!("the erase records its deadline")
    };
    assert_eq!(receipt.erasure, Some(deadline));
    (writer, receipt)
}

#[tokio::test]
async fn an_erase_receipt_its_retry_and_its_status_are_armed_under_the_erases_deadline() {
    let cell = Cell::new();
    let (mut writer, receipt) = armed_erase(&cell).await;
    assert_eq!(writer.transact(erase(2, 1)).await.unwrap().erasure, receipt.erasure, "a retry answers the armed receipt");
    assert_eq!(writer.tx_status(&[2; 16]).await.unwrap().erasure, receipt.erasure);
    writer.transact(put(3, 2, "after")).await.expect("an armed erase fences no later write");
}

#[tokio::test]
async fn a_follower_folds_an_erase_receipt_armed_as_its_writer_does() {
    let cell = Cell::new();
    let (_writer, receipt) = armed_erase(&cell).await;
    let mut follower = cell.reader(DATABASE).await;
    assert_eq!(follower.tx_status(&[2; 16]).await.unwrap().erasure, receipt.erasure);
}

#[tokio::test]
async fn a_writers_head_follows_successors_across_its_own_flushes_and_roots() {
    use rtdb_fold_persisted::catalog::Successors as _;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert!(!writer.applied_head().await.unwrap().catalog.successors().none_apply(), "the opened head follows successors");
    for key in 1..=3u8 {
        writer.transact(put(key, i64::from(key), "stepped")).await.unwrap();
        writer.retained_root(None).await.unwrap();
        assert!(!writer.applied_head().await.unwrap().catalog.successors().none_apply(), "the head after root {key} still follows successors");
    }
}

/// Which key-home writes a [`CrashingBucket`] refuses: none, those of one keyring, or every write from the moment one
/// of that keyring's lands.
#[derive(Clone)]
enum Crash {
    Never,
    Before(String),
    After(String),
}

/// A key-home bucket that stops writing where its [`Crash`] says, as a crashed pass would.
struct CrashingBucket {
    inner: keyhome::MemoryKeyBucket,
    crash: Arc<std::sync::Mutex<Crash>>,
    crashed: Arc<std::sync::atomic::AtomicBool>,
    /// Whether the key home writes this bucket second, so that a write here completes the key home's.
    last: bool,
}

impl keyhome::KeyBucket for CrashingBucket {
    fn name(&self) -> &str { keyhome::KeyBucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, keyhome::Result<keyhome::Versioning>> { self.inner.versioning() }

    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<Option<(bytes::Bytes, keyhome::Tag)>>> {
        self.inner.get(path)
    }

    fn put<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Option<keyhome::Precondition>,
    ) -> futures::future::BoxFuture<'a, keyhome::Result<keyhome::Tag>> {
        let crash = self.crash.lock().unwrap().clone();
        let refused = self.crashed.load(Ordering::SeqCst) || matches!(&crash, Crash::Before(ring) if path.contains(ring.as_str()));
        if refused {
            return Box::pin(async { Err(keyhome::Error::Unavailable("the pass crashed".into())) });
        }
        Box::pin(async move {
            let tag = self.inner.put(path, bytes, condition).await?;
            if self.last && matches!(&crash, Crash::After(ring) if path.contains(ring.as_str())) {
                self.crashed.store(true, Ordering::SeqCst);
            }
            Ok(tag)
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<()>> {
        if self.crashed.load(Ordering::SeqCst) {
            return Box::pin(async { Err(keyhome::Error::Unavailable("the pass crashed".into())) });
        }
        self.inner.delete(path)
    }
}

/// A cell whose key home crashes where the returned [`Crash`] says, and a way to recover it.
async fn crashing_cell() -> (Cell, Arc<std::sync::Mutex<Crash>>, Arc<std::sync::atomic::AtomicBool>) {
    let crash = Arc::new(std::sync::Mutex::new(Crash::Never));
    let crashed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let bucket = |name: &str| -> Arc<dyn keyhome::KeyBucket> {
        Arc::new(CrashingBucket {
            inner: keyhome::MemoryKeyBucket::new(name), crash: Arc::clone(&crash), crashed: Arc::clone(&crashed), last: name == "secondary",
        })
    };
    let home = keyhome::KeyHome::open("test", bucket("primary"), bucket("secondary")).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
    let lineages = Arc::new(keyhome::LineageSecrets::new(Arc::new(home), kms));
    (Cell::with_keyrings(Arc::new(UnitKeyrings::new(lineages))), crash, crashed)
}

/// Three rows flushed into one file and the first erased: the cell's reader, and that file's data object.
async fn erased_from_a_small_file(cell: &Cell) -> (WriterHandle, Stored) {
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=3)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let data = published_data(&writer).await.remove(0);
    cell.at(2_000);
    writer.transact(erase(2, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    (writer, data)
}

fn ring_name(object: &Stored) -> String {
    object.seal.ring().keyring.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[tokio::test]
async fn a_pass_that_crashes_after_publishing_its_patch_and_before_its_swap_leaves_every_page_open_and_a_rerun_completes() {
    let (cell, crash, _) = crashing_cell().await;
    let (_writer, data) = erased_from_a_small_file(&cell).await;
    *crash.lock().unwrap() = Crash::Before(ring_name(&data));

    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the swap on the original's keyring does not land");
    assert!(opening_pages(&cell, &data).await.iter().all(|opens| *opens), "no page is punctured without its swap");
    assert!(cell.keyrings.fresh_object_successors(&data.key, data.seal, data.pages).await.unwrap().is_empty(),
        "and no successor is named without its puncture");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the kept rows read from the original");

    *crash.lock().unwrap() = Crash::Never;
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(opening_pages(&cell, &data).await.iter().filter(|opens| !**opens).count(), 1, "the rerun punctured the reached page");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the kept rows read through the successor");
}

#[tokio::test]
async fn a_pass_that_crashes_after_its_swap_leaves_no_page_without_its_successor_and_a_rerun_completes() {
    let (cell, crash, crashed) = crashing_cell().await;
    let (_writer, data) = erased_from_a_small_file(&cell).await;
    *crash.lock().unwrap() = Crash::After(ring_name(&data));

    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the pass stops once its swap has landed");
    assert!(crashed.load(Ordering::SeqCst), "the swap on the original's keyring landed");
    assert_eq!(opening_pages(&cell, &data).await.iter().filter(|opens| !**opens).count(), 1, "the swap punctured the reached page");
    assert!(!cell.keyrings.fresh_object_successors(&data.key, data.seal, data.pages).await.unwrap().is_empty(),
        "in the same swap that named its successor");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the kept rows read through the successor");

    *crash.lock().unwrap() = Crash::Never;
    crashed.store(false, Ordering::SeqCst);
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let audit = ErasureAudit::over(&erasure_storage(&cell.storage)).audit_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(audit, EraseAudit::default(), "nothing erased reads after the rerun");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2);
}

fn put_ids(key: u8, ids: &[EntityId]) -> Transact {
    let rows = ids.iter().map(|id| Row {
        id: id.clone(),
        valid: None,
        cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8("kept".into())))]),
    }).collect();
    request(key, Op::Put { table: table(), rows, if_absent: false })
}

/// Each id type an erase can name, as `matching` ids an erase selects and one it leaves.
fn ids_of_every_type() -> Vec<(&'static str, Vec<EntityId>, EntityId)> {
    let keyword = |name: &str| EntityId::Keyword(rtdb_value::id::Keyword::from_name(name));
    vec![
        ("integer", vec![EntityId::Integer(1), EntityId::Integer(2), EntityId::Integer(3)], EntityId::Integer(4)),
        ("string", vec![EntityId::String("sa".into()), EntityId::String("sb".into()), EntityId::String("sc".into())], EntityId::String("z".into())),
        ("uuid", vec![EntityId::Uuid([1; 16]), EntityId::Uuid([2; 16]), EntityId::Uuid([3; 16])], EntityId::Uuid([9; 16])),
        ("keyword", vec![keyword("sa"), keyword("sb"), keyword("sc")], keyword("z")),
    ]
}

#[tokio::test]
async fn a_native_erase_of_every_id_type_leaves_its_rows_absent_and_the_audit_finds_none() {
    for (kind, matching, kept) in ids_of_every_type() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.transact(put_ids(1, &[matching.clone(), vec![kept.clone()]].concat())).await.unwrap();
        writer.retained_root(None).await.unwrap();
        writer.transact(request(2, Op::Erase { table: table(), ids: matching.clone(), permit_digest: None })).await.unwrap();
        writer.retained_root(None).await.unwrap();
        assert_eq!(visible_docs(&writer).await, 1, "{kind}: only the row the erase left reads");

        let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
        assert_eq!(outcome.audit, Some(EraseAudit::default()), "{kind}: {outcome:?}");
        assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1, "{kind}: the kept row reads through the successor");
    }
}

#[tokio::test]
async fn a_predicate_erase_over_string_ids_erases_every_row_in_its_range_and_the_audit_finds_none() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let (_, matching, kept) = ids_of_every_type().remove(1);
    writer.transact(put_ids(1, &[matching, vec![kept]].concat())).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let predicate = rtdb_tx::adapter_erase::EraseRows {
        selector: rtdb_tx::adapter_erase::EraseSelector::Predicate(rtdb_fold_core::erasure::ErasePredicate::over_keys([(b"s".to_vec(), Some(b"t".to_vec()))]).unwrap()),
        ..adapter_erase(9, IssuerAndDescendants)
    };
    rtdb_testkit::erase_rows(&writer, predicate).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 1, "the three string ids in the range read absent");
    writer.retained_root(None).await.unwrap();

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
}

#[tokio::test]
async fn an_adapter_erase_by_key_names_a_string_id_under_its_own_iid() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_ids(1, &[EntityId::String("subject".into()), EntityId::String("other".into())])).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    rtdb_testkit::erase_rows(&writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 1, "the key's bytes name the string id put under them");
}

#[tokio::test]
async fn a_key_range_names_no_id_of_another_type_and_a_key_reports_it_unmatched() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    for (kind, matching, kept) in ids_of_every_type().into_iter().filter(|(kind, ..)| *kind != "string") {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.transact(put_ids(1, &[matching, vec![kept]].concat())).await.unwrap();
        writer.transact(erasable(2)).await.unwrap();
        let predicate = rtdb_tx::adapter_erase::EraseRows {
            selector: rtdb_tx::adapter_erase::EraseSelector::Predicate(rtdb_fold_core::erasure::ErasePredicate::over_keys([(Vec::new(), Some(vec![0xff]))]).unwrap()),
            ..adapter_erase(9, IssuerAndDescendants)
        };
        assert_eq!(rtdb_testkit::erase_rows(&writer, predicate).await.unwrap().resolved, 0, "{kind}: a key range names string and binary ids");
        let keyed = rtdb_testkit::erase_rows(&writer, adapter_erase(10, IssuerAndDescendants)).await.unwrap();
        assert_eq!((keyed.resolved, keyed.unmatched.len()), (0, 1), "{kind}: {keyed:?}");
        assert_eq!(visible_docs(&writer).await, 4, "{kind}: nothing was erased");
    }
}

fn keys_erase(key: u8, keys: Vec<rtdb_tx::adapter_erase::EraseKey>) -> rtdb_tx::adapter_erase::EraseRows {
    rtdb_tx::adapter_erase::EraseRows { selector: rtdb_tx::adapter_erase::EraseSelector::Keys(keys), ..adapter_erase(key, rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants) }
}

#[tokio::test]
async fn an_adapter_erase_by_typed_id_erases_every_id_type_reports_what_it_resolved_and_the_audit_finds_none() {
    for (kind, matching, kept) in ids_of_every_type() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.transact(put_ids(1, &[matching.clone(), vec![kept]].concat())).await.unwrap();
        writer.transact(erasable(2)).await.unwrap();
        writer.retained_root(None).await.unwrap();
        let absent = rtdb_tx::adapter_erase::EraseKey::Id(EntityId::String("never put".into()));
        let keys = matching.iter().cloned().map(rtdb_tx::adapter_erase::EraseKey::Id).chain([absent.clone()]).collect();

        let erased = rtdb_testkit::erase_rows(&writer, keys_erase(9, keys)).await.unwrap();
        assert_eq!((erased.resolved, erased.unmatched.clone()), (matching.len() as u64, vec![absent]), "{kind}");
        assert_eq!(visible_docs(&writer).await, 1, "{kind}: every resolved row reads absent");
        writer.retained_root(None).await.unwrap();
        let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
        assert_eq!(outcome.audit, Some(EraseAudit::default()), "{kind}: {outcome:?}");
    }
}

#[tokio::test]
async fn a_retry_of_an_adapter_erase_reports_the_counts_its_first_attempt_resolved() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_ids(1, &[EntityId::Integer(1), EntityId::Integer(2)])).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    let keys = vec![rtdb_tx::adapter_erase::EraseKey::Id(EntityId::Integer(1)), rtdb_tx::adapter_erase::EraseKey::Id(EntityId::Integer(3))];

    let first = rtdb_testkit::erase_rows(&writer, keys_erase(9, keys.clone())).await.unwrap();
    writer.transact(put_ids(3, &[EntityId::Integer(3)])).await.unwrap();
    let retried = rtdb_testkit::erase_rows(&writer, keys_erase(9, keys)).await.unwrap();
    assert_eq!((first.resolved, first.unmatched.len()), (1, 1));
    assert_eq!(retried, first, "the retry reports what the first attempt resolved, not what the keys name now");
}

#[tokio::test]
async fn an_adapter_erase_whose_keys_this_database_never_held_reports_none_resolved_and_still_erases_them() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_ids(1, &[EntityId::Integer(1)])).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    let keys = vec![rtdb_tx::adapter_erase::EraseKey::Id(EntityId::Integer(7)), rtdb_tx::adapter_erase::EraseKey::Id(EntityId::Integer(8))];

    let erased = rtdb_testkit::erase_rows(&writer, keys_erase(9, keys.clone())).await.unwrap();
    assert_eq!((erased.resolved, erased.unmatched.clone()), (0, keys.clone()));
    assert_eq!(rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap().len(), 1,
        "a descendant may hold the ids, so the erase is transacted");
    assert_eq!(rtdb_testkit::erase_rows(&writer, keys_erase(9, keys)).await.unwrap(), erased, "a retry answers alike");
    assert_eq!(visible_docs(&writer).await, 1);
}

#[tokio::test]
async fn an_adapter_erase_by_key_erases_both_the_string_and_the_binary_id_its_bytes_spell() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_ids(1, &[EntityId::String("subject".into()), EntityId::String("other".into())])).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    cell.at(1_000);
    put_adapter_key(&mut writer, 3, b"subject").await;
    assert_eq!((visible_docs(&writer).await, visible_adapter_rows(&writer).await), (2, 1));

    let erased = rtdb_testkit::erase_rows(&writer, keys_erase(9, vec![rtdb_tx::adapter_erase::EraseKey::Bytes(b"subject".to_vec())])).await.unwrap();
    assert_eq!((erased.resolved, erased.unmatched.len()), (2, 0), "{erased:?}");
    assert_eq!((visible_docs(&writer).await, visible_adapter_rows(&writer).await), (1, 0), "only the other row reads");
}

#[tokio::test]
async fn an_adapter_erase_by_key_erases_an_entity_deleted_and_compacted_into_history() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(erasable(1)).await.unwrap();
    writer.transact(put_ids(2, &[EntityId::String("gone".into()), EntityId::String("kept".into())])).await.unwrap();
    writer.flush().await.unwrap();
    let before_the_delete = writer.applied_head().await.unwrap().cut();
    writer.transact(request(3, Op::Delete { table: table(), ids: vec![EntityId::String("gone".into())], valid: None })).await.unwrap();
    writer.flush().await.unwrap();
    compact_all(&cell, DATABASE, &mut writer).await;
    assert_eq!(visible_docs_at(&writer, before_the_delete).await, 2, "the deleted row reads as of before its delete");

    let erased = rtdb_testkit::erase_rows(&writer, keys_erase(9, vec![rtdb_tx::adapter_erase::EraseKey::Bytes(b"gone".to_vec())])).await.unwrap();
    assert_eq!((erased.resolved, erased.unmatched.len()), (1, 0), "{erased:?}");
    writer.retained_root(None).await.unwrap();
    assert_eq!(visible_docs_at(&cell.reader(DATABASE).await, before_the_delete).await, 1, "no version of the erased entity reads");
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
}

#[tokio::test]
async fn an_adapter_erase_by_a_key_its_issuer_never_held_erases_a_childs_row_under_it() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(erasable(1)).await.unwrap();
    parent.transact(put_ids(2, &[EntityId::String("kept".into())])).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put_ids(3, &[EntityId::String("child-only".into())])).await.unwrap();
    child.retained_root(None).await.unwrap();
    assert_eq!(visible_docs(&child).await, 2);
    cell.at(3_000);

    let key = rtdb_tx::adapter_erase::EraseKey::Bytes(b"child-only".to_vec());
    let erased = rtdb_testkit::erase_rows(&parent, keys_erase(9, vec![key.clone()])).await.unwrap();
    assert_eq!((erased.resolved, erased.unmatched), (0, vec![key]), "the issuer holds none of it");
    parent.retained_root(None).await.unwrap();
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1, "the child's row reads absent");
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
}

#[tokio::test]
async fn a_whole_table_read_of_binary_ids_finds_the_table_written_and_refuses_a_visibility_declared_late() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    let declared = request(2, Op::Declare {
        table: table(), change: rtdb_tx::transact::Declaration::Visibility(rtdb_fold_persisted::meta::Visibility { column: "label".into() }),
    });
    let receipt = writer.transact(declared).await.unwrap();
    assert!(matches!(&receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { error } if error.code == "rtdb/visibility-declaration"),
        "a table holding binary ids is not read as empty: {receipt:?}");
}

#[tokio::test]
async fn an_adapter_erases_recorded_selection_holds_no_id_and_its_retry_echoes_its_own_unmatched_keys() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_ids(1, &[EntityId::String("alice@example.com".into()), EntityId::String("carol@example.com".into())])).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    let keys = vec![
        rtdb_tx::adapter_erase::EraseKey::Id(EntityId::String("alice@example.com".into())),
        rtdb_tx::adapter_erase::EraseKey::Bytes(b"bob@example.com".to_vec()),
    ];

    let erased = rtdb_testkit::erase_rows(&writer, keys_erase(9, keys.clone())).await.unwrap();
    assert_eq!((erased.resolved, erased.unmatched.clone()), (1, vec![keys[1].clone()]));
    let record = rtdb_testkit::erase_selection(cell.units().as_ref(), "test", DATABASE, &[9; 16]).await.unwrap()
        .expect("the selection is recorded");
    for id in [&b"alice@example.com"[..], b"bob@example.com", b"carol@example.com"] {
        assert!(!record.windows(id.len()).any(|window| window == id), "the record holds no id: {}", String::from_utf8_lossy(id));
    }
    assert_eq!(rtdb_testkit::erase_rows(&writer, keys_erase(9, keys)).await.unwrap(), erased, "a retry echoes its own unmatched key");
}

#[tokio::test]
async fn an_adapter_erases_recorded_selection_no_longer_opens_once_its_database_is_disposed() {
    use rtdb_unit_store::unit_store::UnitStore;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_ids(1, &[EntityId::String("alice@example.com".into())])).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    rtdb_testkit::erase_rows(&writer, keys_erase(9, vec![rtdb_tx::adapter_erase::EraseKey::Id(EntityId::String("alice@example.com".into()))])).await.unwrap();
    let record = rtdb_testkit::erase_selection_key("test", DATABASE, &[9; 16]).unwrap();
    let copy = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
    copy.put(&record, cell.store.read_object(&record, ObjectRead::Whole).await.unwrap()).await.unwrap();
    let opened = || UnitStore::open(
        Arc::clone(&copy) as Arc<dyn rtdb_unit_store::ObjectStore>,
        Arc::new(UnitKeyrings::new(Arc::clone(cell.keyrings.lineages()))),
        rtdb_unit_store::unit_store::PlaintextTier::Off,
    ).unwrap();
    assert!(opened().read_object(&record, ObjectRead::Whole).await.is_ok(), "the copy opens while the database lives");
    drop(writer);

    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(cell.end(DATABASE).await).await.unwrap();
    assert_eq!(Reclamation::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).collect_disposed(DATABASE).await.unwrap(), crate::passes::collection::DisposalProgress::Gone);
    assert!(opened().read_object(&record, ObjectRead::Whole).await.is_err(), "the disposal punctured the record with the erase ledger");
}

fn predicate_erase(key: u8, lo: &[u8], hi: &[u8]) -> rtdb_tx::adapter_erase::EraseRows {
    rtdb_tx::adapter_erase::EraseRows {
        selector: rtdb_tx::adapter_erase::EraseSelector::Predicate(rtdb_fold_core::erasure::ErasePredicate::over_keys([(lo.to_vec(), Some(hi.to_vec()))]).unwrap()),
        ..adapter_erase(key, rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants)
    }
}

/// How many `docs` rows `writer`'s head reads now at valid time `valid_at`.
async fn visible_docs_valid_at(writer: &WriterHandle, valid_at: Timestamp) -> u64 {
    use rtdb_fold_persisted::catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
    let head = writer.applied_head().await.unwrap();
    let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec!["text".into()], valid_at: Some(valid_at) } };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
    let reads = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers(), &std::collections::BTreeSet::from([key.clone()]), head.cut(), &mut admission)
        .await.unwrap();
    reads.count(&key).expect("the count was prefetched")
}

#[tokio::test]
async fn a_predicate_erase_erases_a_row_deleted_and_compacted_into_history() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(erasable(1)).await.unwrap();
    writer.transact(put_ids(2, &[EntityId::String("sgone".into()), EntityId::String("zkept".into())])).await.unwrap();
    writer.flush().await.unwrap();
    let before_the_delete = writer.applied_head().await.unwrap().cut();
    writer.transact(request(3, Op::Delete { table: table(), ids: vec![EntityId::String("sgone".into())], valid: None })).await.unwrap();
    writer.flush().await.unwrap();
    compact_all(&cell, DATABASE, &mut writer).await;

    let erased = rtdb_testkit::erase_rows(&writer, predicate_erase(9, b"s", b"t")).await.unwrap();
    assert_eq!(erased.resolved, 1, "{erased:?}");
    writer.retained_root(None).await.unwrap();
    assert_eq!(visible_docs_at(&cell.reader(DATABASE).await, before_the_delete).await, 1, "no version of the deleted row reads");
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
}

#[tokio::test]
async fn a_predicate_erase_erases_a_row_valid_only_in_the_past() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(erasable(1)).await.unwrap();
    let past = rtdb_value::time::Interval::new(Timestamp(10), Timestamp(20)).unwrap();
    let rows = vec![Row {
        id: EntityId::String("spast".into()),
        valid: Some(rtdb_fold_persisted::valid_time::ValidTime::Literal(past)),
        cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8("past".into())))]),
    }];
    writer.transact(request(2, Op::Put { table: table(), rows, if_absent: false })).await.unwrap();
    assert_eq!(visible_docs_valid_at(&writer, Timestamp(15)).await, 1);

    let erased = rtdb_testkit::erase_rows(&writer, predicate_erase(9, b"s", b"t")).await.unwrap();
    assert_eq!(erased.resolved, 1, "{erased:?}");
    assert_eq!(visible_docs_valid_at(&writer, Timestamp(15)).await, 0, "the row reads absent at the valid time it held");
}

/// A parent holding `sa` and `z`, forked into `CHILD`, which writes `sb` and `y` of its own at 2_000 and cuts a root.
async fn a_family_with_rows_in_range() -> (Cell, WriterHandle, WriterHandle) {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(erasable(1)).await.unwrap();
    parent.transact(put_ids(2, &[EntityId::String("sa".into()), EntityId::String("z".into())])).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put_ids(3, &[EntityId::String("sb".into()), EntityId::String("y".into())])).await.unwrap();
    child.retained_root(None).await.unwrap();
    assert_eq!(visible_docs(&child).await, 4);
    cell.at(3_000);
    (cell, parent, child)
}

/// Whether the predicate key of the erase under the request key `[key; 16]` is destroyed.
async fn predicate_key_destroyed(cell: &Cell, key: u8) -> bool {
    let request = rtdb_fold_core::erasure::predicate::request_digest(&[key; 16]);
    ErasePlan::over(&erasure_storage(&cell.storage)).predicate_vault(DATABASE).destroyed(rtdb_fold_core::erasure::predicate::key_id(DATABASE, request)).await.unwrap()
}

#[tokio::test]
async fn a_predicate_erase_hides_a_fork_childs_own_rows_in_range_and_its_key_is_destroyed_once_every_database_resolved_it() {
    let (cell, mut parent, mut child) = a_family_with_rows_in_range().await;
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    assert_eq!((erased.resolved, erased.scope.clone()), (1, vec![DATABASE, CHILD]), "{erased:?}");
    assert_eq!(visible_docs(&parent).await, 1);

    cell.past_lease();
    child.refresh().await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the inherited sa and the child's own sb read absent before any job");
    let position = erased.basis.position();
    let resolutions = rtdb_fold_persisted::ledger::erase_ledger::resolutions(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    assert!(resolutions.has_writer(CHILD), "the child's writer recorded its resolution");
    assert!(!predicate_key_destroyed(&cell, 9).await);

    child.retained_root(None).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(predicate_key_destroyed(&cell, 9).await, "every database of the scope resolved and was covered");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2, "the child reads through the successors with the key gone");
}

#[tokio::test]
async fn the_job_resolves_a_childs_root_cut_before_the_erase_and_keeps_the_key_until_its_writer_resolves() {
    let (cell, mut parent, child) = a_family_with_rows_in_range().await;
    drop(child);
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let position = erased.basis.position();

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    let resolutions = rtdb_fold_persisted::ledger::erase_ledger::resolutions(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    assert!(resolutions.all().len() == 1 && !resolutions.has_writer(CHILD), "the job resolved sb from the child's root");
    assert!(!predicate_key_destroyed(&cell, 9).await, "a root cut before the erase may miss what the child held live");
    cell.past_lease();
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2, "a reader of the child masks sa and sb");

    let mut child = cell.writer(CHILD, 2).await;
    cell.past_lease();
    child.refresh().await.unwrap();
    child.retained_root(None).await.unwrap();
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(predicate_key_destroyed(&cell, 9).await, "the child's writer resolved, so the key is spent");
}

/// A parent holding only `z`, forked into `CHILD`, which writes `sb` and `y` of its own at 2_000 and cuts a root there,
/// returned with where it cut it.
async fn a_family_whose_parent_holds_no_row_in_range() -> (Cell, WriterHandle, WriterHandle, (u64, [u8; 32])) {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(erasable(1)).await.unwrap();
    parent.transact(put_ids(2, &[EntityId::String("z".into())])).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put_ids(3, &[EntityId::String("sb".into()), EntityId::String("y".into())])).await.unwrap();
    let early = child.retained_root(None).await.unwrap();
    assert_eq!(visible_docs(&child).await, 3);
    cell.at(3_000);
    (cell, parent, child, early)
}

#[tokio::test]
async fn a_predicate_that_names_no_row_of_its_issuer_erases_the_rows_a_fork_child_holds() {
    let (cell, mut parent, mut child, _) = a_family_whose_parent_holds_no_row_in_range().await;
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    assert_eq!((erased.resolved, erased.scope.clone()), (0, vec![DATABASE, CHILD]), "{erased:?}");
    assert_eq!(erased.inflight, rtdb_fold_core::erasure::EraseInflight::DEFAULT.duration());
    assert_eq!(visible_docs(&parent).await, 1);

    cell.past_lease();
    child.refresh().await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the child's own sb reads absent before any job");
    child.retained_root(None).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&erased.basis.position()).unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert!(outcome.reached.contains(&CHILD), "the job rewrote the child's files: {outcome:?}");
    assert!(predicate_key_destroyed(&cell, 9).await, "every database of the scope resolved and was covered");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2);
}

#[tokio::test]
async fn a_fork_cut_below_a_predicate_erase_after_its_key_is_destroyed_reads_without_the_matching_rows() {
    let (cell, mut parent, mut child, (early_at, early_root)) = a_family_whose_parent_holds_no_row_in_range().await;
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    cell.past_lease();
    child.refresh().await.unwrap();
    child.retained_root(None).await.unwrap();
    parent.retained_root(None).await.unwrap();
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&erased.basis.position()).unwrap();
    assert!(predicate_key_destroyed(&cell, 9).await);

    child.fork_at(rtdb_value::coord::DatabaseId::from(NINTH), early_at).await.unwrap();
    cell.child_for(NINTH, CHILD, early_at, early_root).await;
    let fork = cell.reader(NINTH).await;
    assert_eq!(visible_docs(&fork).await, 2, "the fork at the child's root cut before the erase reads z and y, and no sb");
}

/// Whether the predicate erase at `position` of `DATABASE` has a complete resolution of `database` recorded.
async fn resolved(cell: &Cell, position: u64, database: Uuid, t_e: Timestamp) -> bool {
    rtdb_fold_persisted::ledger::erase_ledger::resolutions(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().complete(database, t_e)
}

#[tokio::test]
async fn a_disposal_that_cannot_resolve_a_childs_predicate_erase_is_refused_and_leaves_it_undisposed() {
    let (cell, mut parent, child, _) = a_family_whose_parent_holds_no_row_in_range().await;
    drop(child);
    let ended = cell.end(CHILD).await;
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    let position = erased.basis.position();
    assert!(!resolved(&cell, position, CHILD, erased.system_time).await, "the child ended before the erase and never refreshed its ledgers");

    let vault = ErasePlan::over(&erasure_storage(&cell.storage)).predicate_vault(DATABASE);
    let key = rtdb_fold_core::erasure::predicate::key_id(DATABASE, rtdb_fold_core::erasure::predicate::request_digest(&[9; 16]));
    vault.revoke(key).await.unwrap();
    cell.set_keeper_interval(3_000, 3_001);
    let refused = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(ended).await.unwrap_err();
    assert_eq!((refused.code.as_str(), refused.category), (crate::passes::erasure::DISPOSAL_AWAITS_RESOLUTION, rtdb_value::error::AnomalyCategory::Busy));
    assert!(!cell.storage.disposed(CHILD).await.unwrap(), "a disposal that cannot resolve leaves the child undisposed");
}

#[tokio::test]
async fn an_unsealed_fork_waits_for_predicate_resolution_before_disposal() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(erasable(1)).await.unwrap();
    parent.transact(put_ids(2, &[EntityId::String("z".into())])).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.end(CHILD).await;
    let head = cell.logs.head(CHILD).await.unwrap();
    let ended = rtdb_store::directory::log_ended::LogEnded::unsealed_fork(CHILD, &head.value, logkeeper_contract::Lsn(at)).unwrap();

    cell.at(3_000);
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    let position = erased.basis.position();
    assert!(erased.scope.contains(&CHILD));
    assert!(!resolved(&cell, position, CHILD, erased.system_time).await);

    let prefix = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/predicates/{}", DATABASE.simple())).unwrap();
    let objects = cell.store.list(Some(&prefix)).await.unwrap();
    let [predicate] = objects.as_slice() else { panic!("expected one sealed predicate, got {objects:?}"); };
    let saved = cell.store.read_object(&predicate.key, ObjectRead::Whole).await.unwrap();
    cell.store.delete(&predicate.key).await.unwrap();

    cell.set_keeper_interval(3_000, 3_001);
    let collector = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE));
    let refused = collector.dispose(ended).await.unwrap_err();
    assert_eq!(refused.code, crate::passes::erasure::DISPOSAL_AWAITS_RESOLUTION);
    assert!(!cell.storage.disposed(CHILD).await.unwrap());

    cell.store.put(&predicate.key, saved).await.unwrap();
    collector.dispose(ended).await.unwrap();
    assert!(resolved(&cell, position, CHILD, erased.system_time).await);
    assert!(cell.storage.disposed(CHILD).await.unwrap());
}

#[tokio::test]
async fn unborn_fork_disposal_keeps_the_tag_for_a_late_staging_write() {
    use logkeeper_contract::{CellId, FeedKey, PoolId, RetireUnborn, Scope};
    use rtdb_store::{register::Db, directory::log_ended::LogEnded};
    use rtdb_unit_store::collection::{Claimant, CollectionRecords};

    use crate::passes::collection::DisposalProgress;

    let cell = Cell::new();
    let staged = cell.storage.fork_staging(Db(CHILD)).unwrap();
    let attempt = Uuid::from_u128(42);
    let writer = staged.start(staged.prepare(attempt, 50).await.unwrap()).await.unwrap();
    let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
    let retirement = RetireUnborn {
        child: rtdb_log::log_address::db_ref(&scope, CHILD),
        feed_key: FeedKey::new(CHILD.as_bytes().to_vec()).unwrap(),
        reservation: [1; 32],
        decision: [2; 32],
    };
    let store = cell.storage.store().as_ref();
    let collection = CollectionRecords::new(store);
    let object = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/fork-staging-regression", CHILD.simple())).unwrap();
    collection.claim(CHILD, Claimant::WriterEpoch(0), None, object.clone()).await.unwrap();

    let erasure = erasure_storage(&cell.storage);
    let collector = Collector::over(&erasure, cell.keeper_time(DATABASE));
    let reclamation = Reclamation::over(&erasure, cell.keeper_time(DATABASE));
    collector.dispose(LogEnded::retired_unborn(&retirement, &retirement.receipt()).unwrap()).await.unwrap();
    assert!(matches!(reclamation.collect_disposed(CHILD).await.unwrap(), DisposalProgress::Remaining { .. }));
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    store.put(&object, bytes::Bytes::from_static(b"delayed staging object")).await.unwrap();
    assert!(matches!(reclamation.collect_disposed(CHILD).await.unwrap(), DisposalProgress::Remaining { .. }));
    assert!(store.head_fresh(&object).await.is_ok());
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    drop(writer);
    staged.close_expired(attempt, 51).await.unwrap();
    staged.drain(attempt, store).await.unwrap();
    assert_eq!(reclamation.collect_disposed(CHILD).await.unwrap(), DisposalProgress::Gone);
    assert!(collection.claims(CHILD).await.unwrap().is_empty());
    assert!(matches!(store.head_fresh(&object).await, Err(rtdb_blob::error::Error::MissingObject(_))));
}

#[tokio::test]
async fn an_unborn_fork_records_its_empty_resolution_before_disposal() {
    use logkeeper_contract::{FeedKey, Lsn, RetireUnborn, RetireUnbornOutcome};
    use rtdb_fold_persisted::{ledger::erase_ledger, meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom, placed_roots};
    use rtdb_store::directory::log_ended::LogEnded;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(erasable(1)).await.unwrap();
    parent.transact(put_ids(2, &[EntityId::String("sb".into()), EntityId::String("z".into())])).await.unwrap();
    let origin = parent.fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let birth = parent.shared_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, None).await.unwrap();
    placed_roots::put_birth_root(cell.store.as_ref(), CHILD, &birth).await.unwrap();

    cell.at(3_000);
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    let position = erased.basis.position();
    assert!(erased.scope.contains(&CHILD));
    assert!(!resolved(&cell, position, CHILD, erased.system_time).await);

    let log = cell.logs.database_log(Arc::new(cell.logs.handle(1)), CHILD);
    let retirement = RetireUnborn {
        child: log.db.clone(), feed_key: FeedKey::for_database(log.db.db), reservation: [1; 32], decision: [2; 32],
    };
    let RetireUnbornOutcome::RetiredUnborn(receipt) = log.heads.retire_unborn(retirement.clone()).await.unwrap() else {
        panic!("the child must still be unborn");
    };
    let ended = LogEnded::retired_unborn(&retirement, &receipt).unwrap();
    rtdb_unit_store::crypt::lineage::close_edge(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();

    let root = placed_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    let key = placed_roots::root_key(DATABASE, Lsn(root.root_publish.through.0)).unwrap();
    let saved = cell.store.read_object(&key, ObjectRead::Whole).await.unwrap();
    cell.store.put(&key, bytes::Bytes::from_static(b"bad root")).await.unwrap();
    cell.set_keeper_interval(3_000, 3_001);
    let collector = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE));
    let refused = collector.dispose(ended).await.unwrap_err();
    assert_eq!(refused.code, crate::passes::erasure::DISPOSAL_AWAITS_RESOLUTION);
    assert!(!cell.storage.disposed(CHILD).await.unwrap());

    cell.store.put(&key, saved).await.unwrap();
    collector.dispose(ended).await.unwrap();
    let resolutions = erase_ledger::resolutions(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    assert!(resolutions.complete(CHILD, erased.system_time));
    assert!(resolutions.all().is_empty());

    parent.retained_root(None).await.unwrap();
    let outcome = collector.run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert!(predicate_key_destroyed(&cell, 9).await);
}

#[tokio::test]
async fn a_release_that_cannot_resolve_a_predicate_erase_scoped_to_the_lost_database_keeps_its_roots() {
    let (cell, mut parent, child, early) = a_family_whose_parent_holds_no_row_in_range().await;
    drop(child);
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    parent.retained_root(None).await.unwrap();
    assert!(!resolved(&cell, erased.basis.position(), CHILD, erased.system_time).await);

    let vault = ErasePlan::over(&erasure_storage(&cell.storage)).predicate_vault(DATABASE);
    let key = rtdb_fold_core::erasure::predicate::key_id(DATABASE, rtdb_fold_core::erasure::predicate::request_digest(&[9; 16]));
    vault.revoke(key).await.unwrap();
    cell.set_keeper_interval(3_000, 3_001);
    let refused = Reclamation::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).release_lost(lost_to(CHILD, DATABASE)).await.unwrap_err();
    match refused {
        crate::LossReleaseRefusal::Anomaly(refused) => assert_eq!((refused.code.as_str(), refused.category), (crate::passes::erasure::DISPOSAL_AWAITS_RESOLUTION, rtdb_value::error::AnomalyCategory::Busy)),
        other => panic!("expected anomaly, got {other:?}"),
    }
    assert!(!rtdb_unit_store::collection::CollectionRecords::new(cell.store.as_ref()).has_final_retirement(CHILD).await.unwrap(), "a release that cannot resolve leaves the roots");
}

#[tokio::test]
async fn a_disposal_records_the_ended_childs_resolution_and_then_the_predicate_key_is_destroyed() {
    let (cell, mut parent, child, _) = a_family_whose_parent_holds_no_row_in_range().await;
    drop(child);
    let ended = cell.end(CHILD).await;
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    let position = erased.basis.position();
    assert!(!resolved(&cell, position, CHILD, erased.system_time).await);

    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(ended).await.unwrap();
    assert!(resolved(&cell, position, CHILD, erased.system_time).await, "the disposal resolved the child from the root its ended log is held at");
    parent.retained_root(None).await.unwrap();
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(predicate_key_destroyed(&cell, 9).await, "the disposed child counts through its recorded resolution");
}

const TERMINAL_RETENTION_SECONDS: u64 = 35 * 86_400;
const TERMINAL_RETENTION_UNTIL: Timestamp = Timestamp(35 * 86_400_000_000 + 3_000);

async fn retained_end(
    cell: &Cell, db: Uuid, until: Timestamp,
) -> (rtdb_log::PoolLog, rtdb_store::directory::Registers, rtdb_store::register::Cell, logkeeper_contract::Head) {
    use logkeeper_contract::{Next, Lsn};
    use rtdb_store::{register::{Cell as CellName, Db, Pool}, directory::{Registers, log_ended::LogEnded, registers::terminal::{ScopedTerminalRecord, TerminalCut, TerminalDecision, TerminalRecord}}};

    let scope = rtdb_testkit::log_cell::LogCell::scope();
    let pool = rtdb_log::PoolLog::new(Arc::new(cell.logs.handle(1)), cell.logs.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone());
    let log = pool.database(db);
    let parked = log.head().await.unwrap();
    let through = parked.value.recorded();
    let decision = TerminalDecision {
        retain_for: TERMINAL_RETENTION_SECONDS,
        ..TerminalDecision::successor(Db(OTHER), TerminalCut { position: through.0, time_micros: None }, [7; 32])
    };
    let end = Next::End(rtdb_log::terminal::decision(Lsn(through.0), decision.memo().unwrap().encode()));
    let ended = log.seal(parked.version, end).await.unwrap().into_head();
    let registers = Registers::new(Arc::new(MemoryStore::default()));
    let cell_name = CellName::new(scope.cell.as_str());
    let terminals = registers.terminals();
    terminals.put_terminal(&cell_name, Db(db), None, &ScopedTerminalRecord {
        pool: Pool::new(scope.pool.as_str()), name: "orders".to_owned(), record: TerminalRecord::Sealed(decision), retain_until: Some(until),
    }).await.unwrap();
    assert!(LogEnded::read(&registers, &cell_name, db, &ended.value).await.is_err());
    terminals.drop_terminal(&cell_name, Db(db)).await.unwrap();
    (pool, registers, cell_name, ended.value)
}

#[tokio::test]
async fn terminal_retention_defers_disposal_but_resolves_a_later_predicate_erase() {
    use rtdb_store::directory::log_ended::LogEnded;
    use rtdb_writer::domain::DisposalStep;

    let (cell, mut parent, mut child, _) = a_family_whose_parent_holds_no_row_in_range().await;
    child.park().await.unwrap();
    let until = TERMINAL_RETENTION_UNTIL;
    let (pool, registers, cell_name, head) = retained_end(&cell, CHILD, until).await;
    struct TestTerminalRetention {
        registers: rtdb_store::directory::Registers,
        cell: rtdb_store::register::Cell,
    }
    #[async_trait::async_trait]
    impl rtdb_writer::TerminalRetentionReader for TestTerminalRetention {
        async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool> {
            Ok(self.registers.terminals().terminal(&self.cell, rtdb_store::register::Db(database)).await?
                .is_some_and(|kept| kept.value.retain_until.is_some()
                    && kept.value.record.replay().is_some_and(|decision| decision.expected.position == through)))
        }
    }
    let storage = cell.storage.clone().with_terminal_retention_reader(Arc::new(TestTerminalRetention {
        registers: registers.clone(),
        cell: cell_name.clone(),
    }));
    let collector = Collector::over(&erasure_storage(&storage), cell.keeper_time(DATABASE));

    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    assert!(erased.erase_by < until);
    let position = erased.basis.position();
    parent.retained_root(None).await.unwrap();
    assert!(!resolved(&cell, position, CHILD, erased.system_time).await);
    let outcome = collector.run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert!(outcome.reached.contains(&CHILD));
    assert!(resolved(&cell, position, CHILD, erased.system_time).await);
    assert!(predicate_key_destroyed(&cell, 9).await);
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2);

    let ended = LogEnded::read(&registers, &cell_name, CHILD, &head).await.unwrap();
    cell.time.store(until.0 + 1, std::sync::atomic::Ordering::SeqCst);
    cell.set_keeper_interval(until.0 - 1, until.0 + 1);
    assert_eq!(storage.dispose(&pool, ended).await.unwrap(), DisposalStep::Remaining { until });
    assert_eq!(collector.dispose(ended).await.unwrap_err().code, "rtdb.multi/disposal-retained");
    assert!(rtdb_fold_persisted::placed_roots::newest_cold(cell.store.as_ref(), CHILD).await.unwrap().is_some());

    cell.set_keeper_interval(until.0, until.0 + 1);
    assert_ne!(storage.dispose(&pool, ended).await.unwrap(), DisposalStep::Remaining { until });
}

#[tokio::test]
async fn terminal_retention_preserves_a_new_forks_pages_after_the_parents_hold_expires() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_store::directory::log_ended::LogEnded;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    parent.flush().await.unwrap();
    parent.transact(erase(3, 1)).await.unwrap();
    parent.park().await.unwrap();
    let until = TERMINAL_RETENTION_UNTIL;
    let (pool, registers, cell_name, head) = retained_end(&cell, DATABASE, until).await;
    let ended = LogEnded::read(&registers, &cell_name, DATABASE, &head).await.unwrap();
    let collector = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE));
    cell.set_keeper_interval(3_000, 3_001);
    let mut parent = cell.storage.reader_database(DATABASE).await.unwrap();
    let origin = parent.cold_fork_point(CHILD, ForkFrom::Head).await.unwrap();
    cell.child(DATABASE, origin.point.at, origin.point.root).await;
    Reclamation::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).close_fork_edge(&pool.database(DATABASE), CHILD).await.unwrap();
    let erase = collector.run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(erase.punctured > 0);
    assert!(erase.reached.contains(&CHILD));
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
    assert_eq!(LogEnded::read(&registers, &cell_name, DATABASE, &head).await.unwrap().retain_until(), Some(until));
    assert_eq!(collector.dispose(ended).await.unwrap_err().code, "rtdb.multi/disposal-retained");

    cell.set_keeper_interval(until.0, until.0 + 1);
    collector.dispose(ended).await.unwrap();
    assert!(cell.storage.disposed(DATABASE).await.unwrap());
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
}

#[tokio::test]
async fn terminal_retention_ends_early_only_for_a_whole_database_destroy() {
    use rtdb_store::directory::log_ended::LogEnded;
    use rtdb_unit_store::crypt::PredicateVault;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let until = TERMINAL_RETENTION_UNTIL;
    let (_, registers, cell_name, head) = retained_end(&cell, DATABASE, until).await;
    let ended = LogEnded::read(&registers, &cell_name, DATABASE, &head).await.unwrap();
    let collector = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE));
    cell.set_keeper_interval(3_000, 3_001);

    let vault = PredicateVault::new(DATABASE, cell.storage.families().predicate_keys(DATABASE));
    vault.destroy([1; 16]).await.unwrap();
    assert_eq!(collector.retained_disposal_until(ended).await, Some(until));
    cell.storage.families().destroy(DATABASE).await.unwrap();
    assert_eq!(collector.retained_disposal_until(ended).await, None);
    collector.dispose(ended).await.unwrap();
}

#[tokio::test]
async fn terminal_retention_uses_a_monotone_keeper_lower_bound() {
    use rtdb_log::KeeperTime;

    let cell = Cell::new();
    let log = cell.logs.database_log(Arc::new(cell.logs.handle(1)), DATABASE);
    let clock = KeeperTime::new(&log);
    cell.at(10_000);
    let first = clock.bounded().await.unwrap();
    cell.at(9_000);
    let second = clock.clone().bounded().await;
    assert!(second.is_err() || second.unwrap().lower() >= first.lower());
}

#[tokio::test]
async fn a_disposal_waiting_on_a_stuck_resolution_raises_an_incident_within_the_margin_of_the_erase_deadline() {
    let (cell, mut parent, child, _) = a_family_whose_parent_holds_no_row_in_range().await;
    drop(child);
    let ended = cell.end(CHILD).await;
    let erased = rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    let key = rtdb_fold_core::erasure::predicate::key_id(DATABASE, rtdb_fold_core::erasure::predicate::request_digest(&[9; 16]));
    ErasePlan::over(&erasure_storage(&cell.storage)).predicate_vault(DATABASE).destroy(key).await.unwrap();

    let margin = i64::try_from(crate::passes::erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    let paging_from = erased.erase_by.0 - margin;
    cell.set_keeper_interval(paging_from - 2, paging_from - 1);
    let before = cell.storage.incidents().disposal_unresolved();
    assert_eq!(Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(ended).await.unwrap_err().code, crate::passes::erasure::DISPOSAL_AWAITS_RESOLUTION);
    assert_eq!(cell.storage.incidents().disposal_unresolved(), before, "a deferral clear of the margin waits without paging");
    cell.set_keeper_interval(paging_from, paging_from + 1);
    assert_eq!(Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(ended).await.unwrap_err().code, crate::passes::erasure::DISPOSAL_AWAITS_RESOLUTION);
    assert!(cell.storage.incidents().disposal_unresolved() > before, "a deferral within the margin of the deadline pages");
}

#[tokio::test]
async fn a_read_that_must_resolve_a_predicate_whose_key_is_destroyed_is_refused_with_an_incident() {
    let (cell, mut parent, mut child, _) = a_family_whose_parent_holds_no_row_in_range().await;
    rtdb_testkit::erase_rows(&parent, predicate_erase(9, b"s", b"t")).await.unwrap();
    let key = rtdb_fold_core::erasure::predicate::key_id(DATABASE, rtdb_fold_core::erasure::predicate::request_digest(&[9; 16]));
    ErasePlan::over(&erasure_storage(&cell.storage)).predicate_vault(DATABASE).destroy(key).await.unwrap();

    let before = cell.storage.incidents().predicate_spent();
    cell.past_lease();
    let refused = child.refresh().await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::ledger::erase_ledger::PREDICATE_SPENT, "the read fails closed rather than unmasked");
    assert!(cell.storage.incidents().predicate_spent() > before);
}

#[tokio::test]
async fn an_erase_reaching_an_object_stored_unsealed_refuses_and_raises_an_incident_rather_than_skip_it() {
    let (cell, writer, data) = one_row_of_many_erased().await;
    let catalog = writer.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors));
    let descriptor = catalog.tries(&table()).await.unwrap().descriptors().iter().find(|descriptor| stored(descriptor.data.as_ref().unwrap()).key == data.key).unwrap().clone();
    let mut unsealed_data = descriptor.as_ref().clone();
    unsealed_data.data.as_mut().unwrap().sealed = None;
    let mut unsealed_metadata = descriptor.as_ref().clone();
    unsealed_metadata.metadata.as_mut().expect("a flushed file has a metadata object").sealed = None;
    let refusals = [
        ("its data object", crate::passes::erasure::data_object(&unsealed_data, cell.storage.incidents()).map(drop)),
        ("its metadata object", crate::passes::erasure::patch::derived_objects(&unsealed_metadata, cell.storage.incidents()).map(drop)),
    ];
    for (what, refused) in refusals {
        let refused = refused.unwrap_err();
        assert_eq!(refused.code, crate::passes::erasure::ERASURE_INCIDENT, "{what}: {refused:?}");
    }
    assert!(cell.storage.incidents().unsealed() >= 2, "each incident is counted");
}

#[tokio::test]
async fn an_erase_by_the_parent_of_a_capped_fork_keeps_the_parents_version_above_the_cap() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "before the cut")).await.unwrap();
    parent.transact(put(3, 3, "erased")).await.unwrap();
    parent.flush().await.unwrap();
    let cut = parent.applied_head().await.unwrap().cut().system_time;
    cell.at(20);
    parent.transact(put(2, 2, "after the cut")).await.unwrap();
    let child = capped_fork(&cell, &mut parent, cut).await;
    assert_eq!(visible_docs(&child).await, 2);
    cell.at(30);
    parent.transact(erase(4, 3)).await.unwrap();
    parent.retained_root(None).await.unwrap();

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the parent keeps its version above the child's cap");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1, "the child reads only its row below the cap");
}

#[tokio::test]
async fn the_audit_fails_while_an_object_of_an_original_whose_metadata_the_issuer_replaced_still_opens() {
    use rtdb_unit_store::keyrings::{NonEmptySuccessors, ObjectErasure, PageSuccessor, Successor};
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "erased")).await.unwrap();
    writer.transact(put(2, 2, "kept")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let catalog = writer.applied_head().await.unwrap().catalog.with_successors(Arc::new(rtdb_fold_persisted::catalog::NoSuccessors));
    let descriptors = catalog.tries(&table()).await.unwrap().descriptors().to_vec();
    assert_eq!(descriptors.len(), 1, "one flush publishes one file");
    let original = &descriptors[0];
    let metadata = stored(original.metadata.as_ref().unwrap());
    let others = original.metadata.iter().chain(original.artefacts.iter().filter_map(|artefact| artefact.object.as_ref())).count();
    cell.at(2_000);
    writer.transact(erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];

    // A successor of the issuer's erase on the metadata, scoped where no reader follows it, with nothing punctured.
    let patch = rtdb_blob::key::ObjectKey::new(format!("data/test/patches/{}/{position:016x}-unread.meta", DATABASE.simple())).unwrap();
    let uploads = rtdb_unit_store::collection::EraseUploads::new(cell.store.clone(), DATABASE, position);
    let (keys, sealing) = cell.storage.units().publication(uploads);
    let replacement = rtdb_format::log::proto::publication::File {
        metadata: original.metadata.clone(), run_index: original.run_index.clone(), ..Default::default()
    };
    crate::passes::erasure::patch::put_metadata_patch(sealing.as_ref(), patch.clone(), replacement).await.unwrap();
    keys.publish().await.unwrap();
    let successor = Successor { patch: patch.as_str().to_owned(), page: 0, scope: [9; 16], segment: position };
    let edit = ObjectErasure::successors(metadata.key.clone(), metadata.seal, NonEmptySuccessors::one(PageSuccessor { page: 0, successor, over: BTreeSet::new() }), None);
    cell.keyrings.erase(metadata.seal.ring(), &[edit]).await.unwrap();
    let audit = ErasureAudit::over(&erasure_storage(&cell.storage)).audit_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(audit.replaced_objects, others, "{audit:?}");
    assert!(audit.failed(), "{audit:?}");
}

/// The entity-history job `writer`'s newest root offers for the table, if any.
async fn history_request(cell: &Cell, writer: &WriterHandle) -> Option<rtdb_maintenance::jobs::JobRequest> {
    use rtdb_maintenance::jobs::JobKind;
    let cancellation = tokio_util::sync::CancellationToken::new();
    cell.storage.artefact_requests(DATABASE, writer.job_root().await.unwrap(), &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, table: offered, .. }
            if kind == rtdb_fold_persisted::derived::entity_history::DESCRIPTOR.id.as_str() && *offered == table()))
}

/// Builds the entity history `writer`'s newest root lacks, and has `writer` publish it.
async fn build_history(cell: &Cell, writer: &WriterHandle) {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let request = history_request(cell, writer).await.expect("the file lacks its entity history");
    let built = cell.storage.job_builder().build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap()
        .expect("the root offers the artefact");
    assert_eq!(writer.accept_job(request.clone(), JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::catalog::Decision::Applied));
    writer.retained_root(None).await.unwrap();
}

/// The entity histories `file` carries.
fn histories(file: &rtdb_format::log::proto::publication::File) -> usize {
    file.artefacts.iter().filter(|artefact| artefact.metadata.as_ref().is_some_and(|record| record.kind() == rtdb_fold_persisted::derived::entity_history::DESCRIPTOR.id.as_str())).count()
}

#[tokio::test]
async fn a_derived_file_published_after_a_patch_stays_in_the_view_is_built_once_and_a_later_erase_audits_clean_in_one_pass() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "erased first")).await.unwrap();
    writer.transact(put(2, 2, "erased second")).await.unwrap();
    writer.transact(put(3, 3, "kept")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    build_history(&cell, &mut writer).await;
    assert_eq!(histories(&followed_file(&cell.reader(DATABASE).await).await.0), 1);

    cell.at(2_000);
    writer.transact(erase(4, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let first = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().last().unwrap();
    assert_eq!(first.audit, Some(EraseAudit::default()),
        "the history built over the erased row is dropped and punctured in the pass that patches its file: {first:?}");
    assert_eq!(histories(&followed_file(&cell.reader(DATABASE).await).await.0), 0);

    writer.retained_root(None).await.unwrap();
    build_history(&cell, &mut writer).await;
    assert_eq!(histories(&followed_file(&cell.reader(DATABASE).await).await.0), 1, "the history published after the patch is read");
    assert!(history_request(&cell, &writer).await.is_none(), "so it is not built again");

    cell.at(3_000);
    writer.transact(erase(5, 2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let second = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().last().unwrap();
    assert_eq!(second.audit, Some(EraseAudit::default()),
        "the second erase drops and punctures the history its view shows, which is all its audit reads: {second:?}");
    assert_eq!(histories(&followed_file(&cell.reader(DATABASE).await).await.0), 0);
}

#[tokio::test]
async fn an_erase_pass_whose_audit_budget_is_spent_still_patches_a_patch_page_it_reaches() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "erased first")).await.unwrap();
    writer.transact(put(2, 2, "erased second")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    cell.at(2_000);
    writer.transact(erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (followed, _) = followed_file(&cell.reader(DATABASE).await).await;
    let overlay = followed.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|sealed| sealed.overlay.clone())
        .expect("the issuer reads the file holding both rows through a patch");
    let [page] = &overlay.pages[..] else { panic!("both rows are on one page: {overlay:?}") };
    let units = rtdb_unit_store::unit_store::UnitStore::open(cell.store.clone(), Arc::clone(&cell.keyrings), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
    let key = rtdb_blob::key::ObjectKey::new(page.patch.clone().unwrap()).unwrap();
    let header = units.header_of(&key).await.unwrap();
    let patch = Stored { key, seal: header.seal, pages: header.page_count() };
    assert!(opening_pages(&cell, &patch).await.iter().all(|opens| *opens));

    cell.at(3_000);
    writer.transact(erase(4, 2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let spent = cell.storage_with_options(|options| options.erase_audit_pages = 0);
    let unfinished = Collector::over(&erasure_storage(&spent), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(unfinished.code, "rtdb.multi/erase-audit-unfinished", "{unfinished:?}");
    assert!(!opening_pages(&cell, &patch).await[page.patch_page.unwrap() as usize],
        "a patch page whose read the budget left undone is patched again, not left holding the second erase's row");
}

#[tokio::test]
async fn an_adapter_erase_of_one_key_leaves_every_other_key_of_its_table_readable() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let strings = ["erased", "kept", "erasedx", "erase"].map(|id| EntityId::String(id.into()));
    writer.transact(put_ids(1, &strings)).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    cell.at(1_000);
    for (retry, key) in [(3, &b"erased"[..]), (4, b"kept"), (5, b"erasedx"), (6, b"erase")] {
        put_adapter_key(&mut writer, retry, key).await;
    }
    assert_eq!((visible_docs(&writer).await, visible_adapter_rows(&writer).await), (4, 4));

    let erased = rtdb_testkit::erase_rows(&writer, keys_erase(9, vec![rtdb_tx::adapter_erase::EraseKey::Bytes(b"erased".to_vec())])).await.unwrap();
    assert_eq!((erased.resolved, erased.unmatched.len()), (2, 0), "{erased:?}");
    assert_eq!((visible_docs(&writer).await, visible_adapter_rows(&writer).await), (3, 3),
        "only the String and Binary rows the erased bytes spell are erased");
    writer.retained_root(None).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    assert_eq!((visible_docs(&reader).await, visible_adapter_rows(&reader).await), (3, 3), "and so they read once published");
}

#[tokio::test]
async fn a_second_erase_reaching_a_page_an_earlier_erase_patched_patches_its_patch_page() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "erased first")).await.unwrap();
    writer.transact(put(2, 2, "erased second")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    cell.at(2_000);
    writer.transact(erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1, "the first erase's patch holds the second row");

    cell.at(3_000);
    writer.transact(erase(4, 2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let outcomes = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let outcome = outcomes.values().last().unwrap();
    assert!(outcome.patched > 0, "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 0);
}

/// A key-home bucket that holds the next update of one keyring until it is let go, so that another pass's swap lands
/// between a pass's read of that keyring and its write.
struct HoldingBucket {
    inner: keyhome::MemoryKeyBucket,
    hold: Arc<std::sync::Mutex<Option<String>>>,
    held: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl keyhome::KeyBucket for HoldingBucket {
    fn name(&self) -> &str { keyhome::KeyBucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, keyhome::Result<keyhome::Versioning>> { self.inner.versioning() }

    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<Option<(bytes::Bytes, keyhome::Tag)>>> {
        self.inner.get(path)
    }

    fn put<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Option<keyhome::Precondition>,
    ) -> futures::future::BoxFuture<'a, keyhome::Result<keyhome::Tag>> {
        let holding = matches!(condition, Some(keyhome::Precondition::Matches(_))) && {
            let mut hold = self.hold.lock().unwrap();
            let due = hold.as_deref().is_some_and(|ring| path.contains(ring));
            if due { hold.take(); }
            due
        };
        Box::pin(async move {
            if holding {
                self.held.notify_one();
                self.release.notified().await;
            }
            self.inner.put(path, bytes, condition).await
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<()>> { self.inner.delete(path) }
}

#[tokio::test]
async fn two_issuers_racing_on_one_leaf_leave_the_page_their_descendant_reads_holding_neither_entity() {
    let hold = Arc::new(std::sync::Mutex::new(None));
    let (held, release) = (Arc::new(tokio::sync::Notify::new()), Arc::new(tokio::sync::Notify::new()));
    let primary = Arc::new(HoldingBucket {
        inner: keyhome::MemoryKeyBucket::new("primary"), hold: Arc::clone(&hold), held: Arc::clone(&held), release: Arc::clone(&release),
    });
    let home = keyhome::KeyHome::open("test", primary, Arc::new(keyhome::MemoryKeyBucket::new("secondary"))).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
    let cell = Cell::with_keyrings(Arc::new(UnitKeyrings::new(Arc::new(keyhome::LineageSecrets::new(Arc::new(home), kms)))));
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased by the parent")).await.unwrap();
    parent.transact(put(2, 2, "erased by the child")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    let data = published_data(&parent).await.remove(0);
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    parent.transact(erase(3, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    child.transact(erase(4, 2)).await.unwrap();
    child.retained_root(None).await.unwrap();

    // The child's swap on the shared file's keyring is held after it read the leaf, while the parent's pass runs whole.
    *hold.lock().unwrap() = Some(ring_name(&data));
    let childs = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE));
    let parents = async {
        held.notified().await;
        let ran = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await;
        release.notify_one();
        ran
    };
    let (childs, parents) = tokio::join!(childs.run_erasures(CHILD), parents);
    parents.unwrap();
    childs.unwrap();

    let reader = cell.reader(CHILD).await;
    let slug = reader.applied_head().await.unwrap().catalog.table_catalog().entry(&table()).unwrap().slug.clone();
    let files = reader.applied_head().await.unwrap().catalog.clone().tries(&table()).await.unwrap().descriptors().to_vec();
    for issuer in [DATABASE, CHILD] {
        let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", issuer).await.unwrap()[0];
        let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", issuer, position).await.unwrap();
        for file in &files {
            assert!(!ErasureAudit::over(&erasure_storage(&cell.storage)).content_holds(&table(), &slug, file, &subjects).await.unwrap(),
                "the child's view of {} holds no version {issuer}'s erase hides", file.trie_key());
        }
    }
}

/// What a [`ContendingBucket`] races: every page of one object, recorded on through the cell's keyrings.
struct Rival {
    keyrings: Arc<UnitKeyrings>,
    ring: String,
    object: rtdb_blob::key::ObjectKey,
    seal: rtdb_budget::kernel::UnitSeal,
    pages: u32,
    position: u64,
}

/// A key-home bucket that, once armed with a [`Rival`], records a fresh successor on every page of its object, scoped
/// where no reader follows it, before each swap of that object's keyring, so every swap built before it is refused
/// `successor-moved`.
struct ContendingBucket {
    inner: keyhome::MemoryKeyBucket,
    rival: Arc<std::sync::Mutex<Option<Arc<Rival>>>>,
    rivalling: std::sync::atomic::AtomicBool,
    rivals: std::sync::atomic::AtomicU32,
}

impl keyhome::KeyBucket for ContendingBucket {
    fn name(&self) -> &str { keyhome::KeyBucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, keyhome::Result<keyhome::Versioning>> { self.inner.versioning() }

    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<Option<(bytes::Bytes, keyhome::Tag)>>> {
        self.inner.get(path)
    }

    fn put<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Option<keyhome::Precondition>,
    ) -> futures::future::BoxFuture<'a, keyhome::Result<keyhome::Tag>> {
        use std::sync::atomic::Ordering::SeqCst;
        let racing = if matches!(condition, Some(keyhome::Precondition::Matches(_))) && !self.rivalling.load(SeqCst) {
            self.rival.lock().unwrap().clone().filter(|rival| path.contains(&rival.ring))
        } else {
            None
        };
        Box::pin(async move {
            if let Some(rival) = racing {
                use rtdb_unit_store::keyrings::{NonEmptySuccessors, ObjectErasure, PageSuccessor, Successor};
                self.rivalling.store(true, SeqCst);
                let n = self.rivals.fetch_add(1, SeqCst);
                let mut successors = Vec::new();
                for page in 0..rival.pages {
                    let over = rival.keyrings.fresh_successors(&rival.object, rival.seal, page).await.unwrap().into_iter().collect();
                    let patch = format!("data/test/patches/{}/{:016x}-rival{n}p{page}", DATABASE.simple(), rival.position);
                    successors.push(PageSuccessor { page, successor: Successor { patch, page: 0, scope: [0xee; 16], segment: 1 }, over });
                }
                let edit = ObjectErasure::successors(rival.object.clone(), rival.seal, NonEmptySuccessors::from_vec(successors).unwrap(), None);
                rival.keyrings.erase(rival.seal.ring(), &[edit]).await.unwrap();
                self.rivalling.store(false, SeqCst);
            }
            self.inner.put(path, bytes, condition).await
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<()>> { self.inner.delete(path) }
}

/// A small file's erase whose every swap loses to a rival successor: the cell, and the erase's deadline.
async fn a_starved_erase() -> (Cell, Timestamp) {
    let rival = Arc::new(std::sync::Mutex::new(None));
    let primary = Arc::new(ContendingBucket {
        inner: keyhome::MemoryKeyBucket::new("primary"), rival: Arc::clone(&rival), rivalling: Default::default(), rivals: Default::default(),
    });
    let home = keyhome::KeyHome::open("test", primary, Arc::new(keyhome::MemoryKeyBucket::new("secondary"))).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
    let cell = Cell::with_keyrings(Arc::new(UnitKeyrings::new(Arc::new(keyhome::LineageSecrets::new(Arc::new(home), kms)))));
    let (writer, data) = erased_from_a_small_file(&cell).await;
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_budget::kernel::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    *rival.lock().unwrap() = Some(Arc::new(Rival {
        keyrings: Arc::clone(&cell.keyrings), ring: ring_name(&data), object: data.key, seal: data.seal, pages: data.pages, position,
    }));
    (cell, deadline)
}

#[tokio::test]
async fn a_pass_that_keeps_losing_its_swap_within_the_margin_of_the_deadline_raises_an_incident_and_fails() {
    let (cell, deadline) = a_starved_erase().await;
    let paging_from = deadline.0 - i64::try_from(crate::passes::erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    cell.set_keeper_interval(paging_from, paging_from + 1);
    let before = cell.storage.incidents().pass_contended();
    let refused = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, rtdb_blob::error::SUCCESSOR_MOVED, "{refused:?}");
    assert!(cell.storage.incidents().pass_contended() > before, "a starved pass within the margin pages");
}

#[tokio::test]
async fn a_pass_that_keeps_losing_its_swap_clear_of_the_margin_fails_without_an_incident() {
    let (cell, deadline) = a_starved_erase().await;
    let paging_from = deadline.0 - i64::try_from(crate::passes::erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    cell.set_keeper_interval(paging_from - 2, paging_from - 1);
    let before = cell.storage.incidents().pass_contended();
    let refused = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, rtdb_blob::error::SUCCESSOR_MOVED, "{refused:?}");
    assert_eq!(cell.storage.incidents().pass_contended(), before, "a starved pass clear of the margin waits for its timer's retry");
}

/// Counts the events logged on this thread under `metric`, so that a test sees only the incidents its own passes raise.
struct MetricEvents {
    metric: &'static str,
    seen: Arc<std::sync::atomic::AtomicUsize>,
}

impl tracing::Subscriber for MetricEvents {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool { true }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id { tracing::span::Id::from_u64(1) }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Metric<'a>(&'a str, bool);
        impl tracing::field::Visit for Metric<'_> {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) { self.1 |= field.name() == "metric" && value == self.0; }

            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        let mut metric = Metric(self.metric, false);
        event.record(&mut metric);
        if metric.1 {
            self.seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn a_pass_whose_audit_runs_out_of_budget_raises_an_incident_only_within_the_margin_of_the_deadline() {
    use rtdb_observe::reclaim::erasure_incidents;
    let cell = Cell::new();
    let (writer, _) = erased_from_a_small_file(&cell).await;
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_budget::kernel::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    let paging_from = deadline.0 - i64::try_from(crate::passes::erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    let spent = cell.storage_with_options(|options| options.erase_audit_pages = 0);
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _logged = tracing::subscriber::set_default(MetricEvents { metric: erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, seen: Arc::clone(&seen) });
    let raised = || seen.load(std::sync::atomic::Ordering::SeqCst);

    cell.set_keeper_interval(paging_from - 2, paging_from - 1);
    let unfinished = Collector::over(&erasure_storage(&spent), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(unfinished.code, "rtdb.multi/erase-audit-unfinished", "{unfinished:?}");
    assert_eq!(raised(), 0, "a busy pass clear of the margin waits for its timer's retry");

    cell.set_keeper_interval(paging_from, paging_from + 1);
    let before = spent.incidents().pass_failed_near_deadline();
    let unfinished = Collector::over(&erasure_storage(&spent), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(unfinished.code, "rtdb.multi/erase-audit-unfinished", "the incident leaves the error as it was: {unfinished:?}");
    assert_eq!(raised(), 1, "a busy pass within the margin pages once for the erase it owes");
    assert!(spent.incidents().pass_failed_near_deadline() > before, "and counts it");
}

#[tokio::test]
async fn a_pass_that_cannot_load_a_later_erase_still_pages_the_unfinished_one_before_it_and_the_one_it_could_not_load() {
    use rtdb_observe::reclaim::erasure_incidents;
    use rtdb_unit_store::ObjectStore as _;
    let cell = Cell::new();
    let (mut writer, _) = erased_from_a_small_file(&cell).await;
    cell.at(3_000);
    writer.transact(erase(3, 2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let positions = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    let [first, second] = positions.as_slice() else { panic!("two erases in the ledger: {positions:?}") };
    let rtdb_budget::kernel::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(*second) else {
        panic!("the issuer records its erase's deadline")
    };
    assert!(matches!(writer.applied_head().await.unwrap().meta.erase_by(*first), rtdb_budget::kernel::EraseBy::Due(earlier) if earlier <= deadline));
    let page = rtdb_fold_persisted::ledger::erase_ledger::page_key("test", DATABASE, *second, 0, 0).unwrap();
    cell.store.delete(&page).await.unwrap();
    let paging_from = deadline.0 - i64::try_from(crate::passes::erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    let spent = cell.storage_with_options(|options| options.erase_audit_pages = 0);
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _logged = tracing::subscriber::set_default(MetricEvents { metric: erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, seen: Arc::clone(&seen) });

    cell.set_keeper_interval(paging_from, paging_from + 1);
    let failed = Collector::over(&erasure_storage(&spent), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_ne!(failed.code, "rtdb.multi/erase-audit-unfinished", "the pass stops at the erase it cannot load: {failed:?}");
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 2,
        "the pass pages for the earlier erase whose audit did not finish and for the one whose subjects it could not read");
}

/// The pass the pool's `Erasure` timer runs for an awake, idle issuer (`NodeStorage::erase`, which drops the outcome)
/// raises its margin incident and fails, so the timer keeps its marker armed, and the writer appends nothing for it.
#[tokio::test]
async fn an_idle_writers_erase_pass_failing_within_the_margin_raises_its_incident_from_the_timers_act_and_appends_nothing() {
    use rtdb_observe::reclaim::erasure_incidents;
    let cell = Cell::new();
    let (writer, _) = erased_from_a_small_file(&cell).await;
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_budget::kernel::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    let paging_from = deadline.0 - i64::try_from(crate::passes::erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    let spent = cell.storage_with_options(|options| options.erase_audit_pages = 0);
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _logged = tracing::subscriber::set_default(MetricEvents { metric: erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, seen: Arc::clone(&seen) });
    let applied = writer.watch_applied().position();

    cell.set_keeper_interval(paging_from, paging_from + 1);
    let fired = Collector::over(&erasure_storage(&spent), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.map(drop);
    assert!(fired.is_err(), "the timer's act fails, so its marker stays armed and fires again");
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 1, "the failing pass within the margin pages for the erase it owes");
    assert_eq!(writer.watch_applied().position(), applied, "the idle writer appended nothing for the pass");

    let again = Collector::over(&erasure_storage(&spent), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.map(drop);
    assert!(again.is_err());
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 2, "each firing of the marker pages again while it fails");
}

#[tokio::test]
async fn an_acknowledged_erase_hides_its_rows_at_a_cut_older_than_itself() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let written = writer.transact(put_ids(1, &[EntityId::Integer(1), EntityId::Integer(2)])).await.unwrap();
    let written = rtdb_value::coord::TimedCut { basis: written.basis, system_time: written.system_time };
    writer.transact(request(2, Op::Erase { table: table(), ids: vec![EntityId::Integer(1)], permit_digest: None })).await.unwrap();
    assert_eq!(visible_docs_at(&writer, written).await, 1, "the erased row reads absent as of the write that put it");
}

#[tokio::test]
async fn collection_retires_the_original_and_its_patches_once_compaction_supersedes_it() {
    let (cell, mut writer, data) = one_row_of_many_erased().await;
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(patches(&cell, DATABASE).await > 0, "the erase wrote its patches");
    drain(&cell, DATABASE, &mut writer, 10).await;
    writer.retained_root(None).await.unwrap();
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert_eq!(patches(&cell, DATABASE).await, 0, "no root reaches the patched file, so nothing needs its successors");
    assert!(matches!(cell.store.head(&data.key).await, Err(rtdb_blob::error::Error::MissingObject(_))), "the original goes too");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 4095);
}

#[tokio::test]
async fn a_native_and_an_adapter_erase_reach_the_history_of_a_table_the_issuer_has_dropped() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_ids(1, &[EntityId::String("subject".into()), EntityId::Integer(2), EntityId::Integer(3)])).await.unwrap();
    writer.transact(erasable(2)).await.unwrap();
    let before_the_drop = writer.applied_head().await.unwrap().cut();
    writer.transact(request(3, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Drop })).await.unwrap();
    assert_eq!(visible_docs_at(&writer, before_the_drop).await, 3);

    writer.transact(request(4, Op::Erase { table: table(), ids: vec![EntityId::Integer(2)], permit_digest: None })).await
        .expect("a native erase reaches a dropped table");
    let erased = rtdb_testkit::erase_rows(&writer, keys_erase(9, vec![rtdb_tx::adapter_erase::EraseKey::Id(EntityId::String("subject".into()))])).await
        .expect("an adapter erase reaches a dropped erasable table");
    assert_eq!(erased.resolved, 1);
    assert_eq!(visible_docs_at(&writer, before_the_drop).await, 1, "neither erased row reads as of before the drop");
}

#[tokio::test]
async fn an_erase_punctures_a_file_only_an_unborn_forks_edge_still_pins() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    parent.flush().await.unwrap();
    let (at, root) = parent.job_root().await.map(|root| (root.through, root.digest)).unwrap();
    let mut pinned = published_data(&parent).await;
    assert_eq!(pinned.len(), 1, "one flush publishes one file");
    let pinned = pinned.remove(0);
    rtdb_unit_store::crypt::lineage::open_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Some((at, root))).await.unwrap();
    drain(&cell, DATABASE, &mut parent, 10).await;
    assert!(published_data(&parent).await.iter().all(|data| data.key != pinned.key), "compaction left the edge's root the only one naming it");

    cell.at(2_000);
    parent.transact(erase(20, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    rtdb_unit_store::collection::CollectionRecords::new(cell.store.as_ref()).delete_root_register(DATABASE).await.unwrap();
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    let opens = opening_pages(&cell, &pinned).await;
    assert!(opens.iter().all(|opens| !*opens), "the child the edge is opened for would be born on the erased row: {opens:?}");
}

/// A parent with row 1 under a root a fork child was born on, which erased that row and was then disposed.
async fn a_disposed_issuer_with_a_fork_child() -> Cell {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.at(2_000);
    parent.transact(erase(2, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    drop(parent);
    Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).dispose(cell.end(DATABASE).await).await.unwrap();
    cell
}

#[tokio::test]
async fn a_disposed_issuers_erase_reaches_the_fork_child_that_still_reads_its_files() {
    let cell = a_disposed_issuer_with_a_fork_child().await;
    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 0);
}

#[tokio::test]
async fn an_erase_of_a_disposed_issuer_with_no_root_left_that_a_fork_child_still_reads_is_refused_as_an_incident() {
    let cell = a_disposed_issuer_with_a_fork_child().await;
    let prefix = rtdb_fold_persisted::placed_roots::roots_prefix_key(DATABASE).unwrap();
    for object in cell.store.list(Some(&prefix)).await.unwrap() {
        cell.store.delete(&object.key).await.unwrap();
    }

    let before = cell.storage.incidents().issuer_unresolved();
    let refused = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, crate::passes::erasure::ERASURE_INCIDENT, "{refused:?}");
    assert!(cell.storage.incidents().issuer_unresolved() > before, "the incident is counted");
}

#[tokio::test]
async fn a_writer_stopped_between_an_erase_entry_and_its_masking_mark_leaves_its_successor_a_mark_covering_the_entry() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "erased")).await.unwrap();
    cell.marks.failing.store(true, Ordering::SeqCst);
    cell.at(2_000);
    writer.transact(erase(2, 1)).await.unwrap_err();
    let marks = cell.storage.masking_marks().unwrap();
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, None);
    let entries = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    assert!(!entries.is_empty(), "the entry was written before the mark");

    cell.marks.failing.store(false, Ordering::SeqCst);
    drop(writer);
    let _successor = cell.writer(DATABASE, 2).await;
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, entries.last().copied());
}

#[tokio::test]
async fn a_descendant_reads_an_ancestors_new_erase_within_l_key_and_reads_its_mark_once_per_l_key() {
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    let lists = || cell.ledger_lists();
    let reads = || cell.marks.reads.load(Ordering::SeqCst);
    cell.past_lease();
    child.refresh().await.unwrap();
    let (listed, read) = (lists(), reads());
    for _ in 0..10 {
        child.refresh().await.unwrap();
    }
    assert_eq!(lists() - listed, 0, "a steady read lists no ledger");
    assert_eq!(reads() - read, 10, "a steady read within L_KEY reads only the child's own mark");
    assert_eq!(visible_docs(&child).await, 1);

    cell.at(6_000);
    parent.transact(erase(6, 2)).await.unwrap();
    child.refresh().await.unwrap();
    assert_eq!(visible_docs(&child).await, 1, "within L_KEY the child may still read the row the parent erased");

    cell.past_lease();
    let (listed, read) = (lists(), reads());
    child.refresh().await.unwrap();
    assert_eq!((lists() - listed, reads() - read), (1, 2), "past L_KEY the parent's mark is read again, and its ledger listed once");
    assert_eq!(visible_docs(&child).await, 0, "past L_KEY the child reads the parent's erase");
}

/// A parent with rows 1 and 2, forked into `CHILD`, which flushes its own version of row 1, and the entity-history job
/// the child's root then offers, built: no erase has been recorded yet.
async fn a_childs_history_built_before_an_erase() -> (Cell, WriterHandle, WriterHandle, rtdb_maintenance::jobs::JobRequest, rtdb_format::PublishRecord) {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "inherited")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put(3, 1, "the child's own, before the erase")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let cancellation = tokio_util::sync::CancellationToken::new();
    let request = cell.storage.artefact_requests(CHILD, child.job_root().await.unwrap(), &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, .. } if kind == rtdb_fold_persisted::derived::entity_history::DESCRIPTOR.id.as_str()))
        .expect("the child's tries lack their entity history");
    let built = cell.storage.job_builder().build(&request, &cancellation).await.unwrap().expect("the root offers the artefact");
    (cell, parent, child, request, built)
}

/// The objects of the entity histories `db` reads of the table, through its successors.
async fn history_objects(db: &WriterHandle) -> BTreeSet<rtdb_blob::key::ObjectKey> {
    let catalog = db.applied_head().await.unwrap().catalog.clone();
    let tries = catalog.tries(&table()).await.unwrap();
    tries.descriptors().iter().flat_map(|descriptor| descriptor.artefacts.iter())
        .filter(|artefact| artefact.metadata.as_ref().is_some_and(|record| record.kind() == rtdb_fold_persisted::derived::entity_history::DESCRIPTOR.id.as_str()))
        .map(|artefact| {
            let name: rtdb_budget::kernel::ObjectName = artefact.object.as_ref().unwrap().name.clone().unwrap().try_into().unwrap();
            rtdb_blob::key::ObjectKey::new(rtdb_columnar::object_keys::published_object_key(name).unwrap()).unwrap()
        })
        .collect()
}

/// The parent erases row 1 and its pass patches every file of the subtree holding it: the erase's ledger position.
async fn erased_and_patched(cell: &Cell, parent: &WriterHandle) -> u64 {
    cell.at(3_000);
    parent.transact(erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let outcomes = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (position, first) = outcomes.into_iter().last().unwrap();
    assert!(first.patched > 0 && first.audit == Some(EraseAudit::default()), "{first:?}");
    position
}

#[tokio::test]
async fn a_history_planned_before_an_ancestors_erase_and_published_after_its_patch_fails_the_audit_until_the_next_pass_drops_and_punctures_it() {
    let (cell, mut parent, mut child, request, built) = a_childs_history_built_before_an_erase().await;
    let position = erased_and_patched(&cell, &mut parent).await;

    // The entry out of every listing while the child publishes, as an entry recorded after the publish's last ledger read is.
    let entry = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}/{position:016x}", DATABASE.simple())).unwrap();
    let recorded = cell.store.read_object(&entry, ObjectRead::Whole).await.unwrap();
    cell.store.delete(&entry).await.unwrap();
    let published = child.publish_job(built, request.ledger.clone()).await;
    let rooted = child.retained_root(None).await;
    cell.store.put(&entry, recorded).await.unwrap();
    assert_eq!(published.unwrap(), rtdb_fold_persisted::catalog::Decision::Applied);
    rooted.unwrap();
    let histories = history_objects(&cell.reader(CHILD).await).await;
    assert_eq!(histories.len(), 1, "the child reads the history past the patch of a file whose content now reads clean");

    let audit = ErasureAudit::over(&erasure_storage(&cell.storage)).audit_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!((audit.held_artefacts, audit.data_files), (1, 0),
        "no content read finds the history, and its mark below the erase fails the audit: {audit:?}");
    assert!(audit.failed());

    let second = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(second.audit, Some(EraseAudit::default()), "{second:?}");
    assert!(second.patched > 0 && second.punctured > 0, "{second:?}");
    assert!(history_objects(&cell.reader(CHILD).await).await.is_empty(), "the pass drops the history from the child's view");
    for history in &histories {
        assert!(cell.units().read_object(history, ObjectRead::Range(0..1)).await.is_err(), "and punctures it");
    }
}

#[tokio::test]
async fn a_history_planned_after_the_erase_is_left_in_the_view_and_open_by_its_next_pass() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let (cell, mut parent, mut child, _, _) = a_childs_history_built_before_an_erase().await;
    let position = erased_and_patched(&cell, &mut parent).await;

    child.retained_root(None).await.unwrap();
    let cancellation = tokio_util::sync::CancellationToken::new();
    let request = cell.storage.artefact_requests(CHILD, child.job_root().await.unwrap(), &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, .. } if kind == rtdb_fold_persisted::derived::entity_history::DESCRIPTOR.id.as_str()))
        .expect("the child's tries lack their entity history");
    assert_eq!(request.ledger.newest(*DATABASE.as_bytes()), Some(position), "the job is planned under the erase");
    let built = cell.storage.job_builder().build(&request, &cancellation).await.unwrap().expect("the root offers the artefact");
    assert_eq!(child.accept_job(request.clone(), JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::catalog::Decision::Applied));
    child.retained_root(None).await.unwrap();
    let histories = history_objects(&cell.reader(CHILD).await).await;
    assert_eq!(histories.len(), 1);

    let next = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(next.audit, Some(EraseAudit::default()), "{next:?}");
    assert_eq!(next.patched, 0, "{next:?}");
    assert_eq!(history_objects(&cell.reader(CHILD).await).await, histories);
    for history in &histories {
        assert!(cell.units().read_object(history, ObjectRead::Range(0..1)).await.is_ok(), "the history planned under the erase still opens");
    }
}

/// One transaction that erases row 1 and then puts it again, and puts row 2 and then erases it: row 1's erase is
/// ordered before its re-insert at the same system time, and row 2's after its put.
fn erase_then_reinsert(key: u8) -> Transact {
    let mut transact = erase(key, 1);
    transact.ops.extend(put(key, 1, "re-inserted after its erase").ops);
    transact.ops.extend(put(key, 2, "put before its erase").ops);
    transact.ops.extend(erase(key, 2).ops);
    transact
}

#[tokio::test]
async fn a_descendant_reads_a_put_ordered_after_an_ancestors_ledger_erase_at_its_time_and_not_one_ordered_before() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "before the erase")).await.unwrap();
    cell.at(2_000);
    parent.transact(erase_then_reinsert(2)).await.unwrap();
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let iids = parent.applied_head().await.unwrap().snapshot.iids(&table());
    let ordinals = subjects.of(&table()).unwrap();
    assert!(ordinals[&iids.of(&EntityId::Integer(1))] < ordinals[&iids.of(&EntityId::Integer(2))],
        "the entry records each erase's ordinal in its transaction: {ordinals:?}");
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;

    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1,
        "the descendant reads row 1's re-insert, ordered after the ledger erase, and not row 2's put, ordered before it");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1, "the issuer reads the same");
}

#[tokio::test]
async fn an_erase_pass_keeps_a_put_ordered_after_the_erase_at_its_time_and_patches_one_ordered_before() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "before the erase")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    cell.at(2_000);
    writer.transact(erase_then_reinsert(2)).await.unwrap();
    writer.retained_root(None).await.unwrap();

    let outcome = Collector::over(&erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "the audit finds no covered version left: {outcome:?}");
    let reader = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&reader).await, 1, "the pass patched row 1's earlier version and row 2's put, and kept row 1's re-insert");
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let catalog = reader.applied_head().await.unwrap().catalog.clone();
    let slug = catalog.table_catalog().entry(&table()).unwrap().slug.clone();
    for descriptor in catalog.tries(&table()).await.unwrap().descriptors() {
        assert!(!ErasureAudit::over(&erasure_storage(&cell.storage)).content_holds(&table(), &slug, descriptor, &subjects).await.unwrap(),
            "the re-insert is no version the erase covers");
    }
}

/// Pass D law 5, end to end: a dropped database whose range through its checked end has a generation that is neither
/// folded into a stored root nor sealed in its archive is kept whole, with no final retirement, tombstone or deletion,
/// until that generation is certified.
#[tokio::test]
async fn a_dropped_databases_uncertified_generation_gap_is_kept_until_it_is_certified() {
    use rtdb_fold_persisted::placed_roots::{self, ColdRoot};
    use rtdb_unit_store::collection::CollectionRecords;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "kept")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    writer.transact(put(2, 2, "kept too")).await.unwrap();
    drop(writer);
    let ended = cell.end(DATABASE).await;
    let end = ended.end().0;
    let storage = erasure_storage(&cell.storage);
    let store = cell.store.as_ref();

    // The root object folding the generations through the end is gone, and the archive seals nothing past the newest
    // root left, so the dropped range has an uncertified gap.
    for (key, root) in placed_roots::root_objects(store, DATABASE).await.unwrap() {
        if matches!(root, ColdRoot::Root(root) if root.through.0 == end) {
            store.delete(&key).await.unwrap();
        }
    }
    let rooted = match placed_roots::newest_cold(store, DATABASE).await.unwrap() {
        Some(ColdRoot::Root(root)) => root.through.0,
        Some(ColdRoot::Fork(fork)) => fork.at,
        Some(ColdRoot::Empty { .. }) | None => 0,
    };
    assert!(rooted < end, "the newest root left folds generations only through {rooted}, short of the end {end}");
    let manifest = rtdb_blob::key::ObjectKey::new(format!(
        "{}/manifest", rtdb_unit_store::receipt_seals::prefix(storage.domain_name(), DATABASE),
    )).unwrap();
    let sealing = |packs: &[(u64, u64)]| {
        let mut bytes = b"RTDB-SEAL-INDEX\x01".to_vec();
        bytes.extend_from_slice(&0_u64.to_be_bytes());
        for (segment, &(first, last)) in packs.iter().enumerate() {
            bytes.extend_from_slice(&first.to_be_bytes());
            bytes.extend_from_slice(&last.to_be_bytes());
            bytes.extend_from_slice(&(segment as u128 + 1).to_be_bytes());
            bytes.push(0);
        }
        bytes::Bytes::from(bytes)
    };
    store.put(&manifest, sealing(&[])).await.unwrap();
    async fn stored(store: &MemoryStore) -> BTreeSet<rtdb_blob::key::ObjectKey> {
        store.list(None).await.unwrap().into_iter().map(|object| object.key).collect()
    }
    let before = stored(store).await;

    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    assert_eq!(collector.dispose(ended).await.unwrap_err().code, "rtdb.reclaim/uncertified-coverage");
    assert!(!cell.storage.disposed(DATABASE).await.unwrap(), "no tombstone is written over an uncertified gap");
    assert!(!CollectionRecords::new(store).has_final_retirement(DATABASE).await.unwrap());
    assert_eq!(stored(store).await, before, "nothing of the dropped database is deleted");

    // Once the archive seals every generation past the newest root through the end, the disposal goes ahead.
    store.put(&manifest, sealing(&[(rooted + 1, end)])).await.unwrap();
    collector.dispose(ended).await.unwrap();
    assert!(
        cell.storage.disposed(DATABASE).await.unwrap() || placed_roots::newest_cold(store, DATABASE).await.unwrap().is_none(),
        "the certified drop is tombstoned, or already swept whole",
    );
}
