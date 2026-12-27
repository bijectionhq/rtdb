//! The erase job: successors and punctures across the issuer and its descendants, with no database woken.

use rtdb_log::unborn::ReservedFeedKey;
use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Tag, Versioning};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::collections::BTreeMap;

use rtdb_value::coord::{Version, WriterEpoch};

use rtdb_erasure::{EraseAudit, ErasePlan, ErasureAudit};

use super::*;

super::cases::erased_family_fixture!();

/// A child's erase of a row only a file it inherits holds: the file is tainted in the child's catalog, the child
/// rewrites it as a file of its own without the row, and the parent's copy stays as it was.
#[tokio::test]
async fn a_childs_erase_of_a_row_only_an_inherited_file_holds_is_rewritten_in_the_child_and_leaves_the_parent() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    cell.erase(&child, erase(3, 1)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let tainted = async |writer: &WriterHandle| {
        let catalog = Arc::clone(writer.applied_head().await.unwrap().catalog());
        catalog.tries(&table()).await.unwrap().files().iter().filter(|file| file.tainted).count()
    };
    assert_eq!(tainted(&child).await, 1, "the inherited file may hold the erased row");

    let worker = &cell.jobs;
    let cancellation = tokio_util::sync::CancellationToken::new();
    let mut applied = Vec::new();
    for _ in 0..8 {
        child.retained_root(None).await.unwrap();
        let requests = cell.jobs.compaction_requests(CHILD, child.job_root().await.unwrap().unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            let Some(built) = worker.build(&request, &cancellation).await.unwrap() else { continue };
            applied.push((request.job.clone(), child.accept_job(request.clone(), JobReply::Built(built)).await.unwrap()));
        }
    }
    assert!(cell.jobs.compaction_requests(CHILD, child.job_root().await.unwrap().unwrap()).await.unwrap().is_empty(), "no job is offered for ever: {applied:?}");
    assert!(applied.iter().all(|(_, decision)| *decision == Some(rtdb_catalog::Decision::Applied)), "{applied:?}");
    assert_eq!(tainted(&child).await, 0, "the child rewrote the inherited file as its own, without the row: {applied:?}");

    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap();
    let outcome = outcomes.values().next().expect("the child's erase has a ledger entry");
    assert_eq!(outcome.reached, BTreeSet::from([CHILD]), "the child's erase is scoped to the child: {outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the parent's copy is untouched");
}

#[tokio::test]
async fn physical_erasure_prunes_a_sibling_without_a_sharing_edge() {
    use rtdb_lineage::lineage;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "shared with parent")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;

    lineage::record_child(cell.store.as_ref(), DATABASE, SIBLING, lineage::Birth::Fork { at, as_of: None }, None, lineage::BornOn::default()).await.unwrap();
    let key = rtdb_fold_persisted::durable_roots::root_key(SIBLING, logkeeper_contract::Lsn(at), 1, [0; 32], b"fixture").unwrap();
    cell.plant(&key, bytes::Bytes::from_static(b"bad independent root")).await;

    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    cell.erase(&child, erase(2, 1)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.reached, BTreeSet::from([CHILD]));
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 0);
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1);
}

#[tokio::test]
async fn an_erase_reaches_the_issuer_and_a_fork_childs_inherited_and_own_versions_but_not_a_later_one() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let before_the_later_version = child.applied_head().await.unwrap().cut();
    cell.advance_by(1_000);
    child.transact(put(5, 1, "written after the erase")).await.unwrap();
    child.retained_root(None).await.unwrap();

    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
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

/// A fork that holds its parent's erase writes the row again while its own keepers still read below the erase's stamp.
/// Negative control: granted from its own clock alone, the acknowledged write is masked by the erase it followed.
#[tokio::test]
async fn a_fork_reads_its_acknowledged_write_after_an_erase_stamped_ahead_of_its_clock() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let t_e = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().0.t_e;
    cell.past_lease();
    child.refresh().await.unwrap();
    assert_eq!(visible_docs(&child).await, 1);

    cell.at(t_e.0 - 5);
    child.transact(put(5, 1, "written after the erase")).await.unwrap();
    assert!(child.applied_head().await.unwrap().cut().system_time > t_e);
    assert_eq!(visible_docs(&child).await, 2, "the write acknowledged after the erase is read");
}

/// A parked fork restores over an erase its parent stamped ahead of the keepers it reads.
/// Negative controls: a marker timed from the fork's own clocks orders below the erase it holds, and a census rebuilt
/// from the unmasked head counts the erased row again.
#[tokio::test]
async fn a_parked_fork_restores_after_an_inherited_erase_and_counts_no_erased_row() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "inherited, then erased")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put(3, 3, "the child's own")).await.unwrap();
    let kept = child.applied_head().await.unwrap().cut();
    child.transact(put(4, 4, "undone")).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    let parked = child.seal_parked(parked).await.unwrap();
    drop(child);
    cell.at(3_000);
    cell.erase(&parent, erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let t_e = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().0.t_e;

    cell.at(t_e.0 - 5);
    cell.reader(CHILD).await.restore_cold(&cell.logs.observer(CHILD), kept.system_time, parked.version).await.unwrap();
    let restored = cell.reader(CHILD).await;
    let meta = restored.applied_head().await.unwrap().meta.clone();
    assert!(meta.last_restore_commit().unwrap() > t_e, "the marker follows the erase the fork reads under");
    assert_eq!(visible_docs(&restored).await, 2, "the kept row and the child's own");
    assert_eq!(meta.census_aggregate().total().unwrap().live_keys, 2, "the census the marker names counts no erased row");
}

/// The erase's `erase_by − rate-adjusted key lease`, by which its punctures land.
async fn puncture_deadline(cell: &Cell) -> i64 {
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let erase_by = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().0.erase_by;
    erase_by.0 - key_lease_wait(cell).await
}

async fn key_lease_wait(cell: &Cell) -> i64 {
    let now = cell.keeper_time(DATABASE).witness_scope().await.unwrap();
    i64::try_from(now.key_lease_wait().as_micros()).unwrap()
}

#[tokio::test]
async fn a_puncture_is_late_by_keeper_witnessed_time_and_never_by_the_nodes_clock() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let deadline = puncture_deadline(&cell).await;
    cell.time.store(deadline + 1_000_000, Ordering::SeqCst);
    cell.set_keeper_interval(deadline - 10, deadline - 5);
    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect("a node clock past the deadline raises nothing");
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.punctured > 0 && outcome.late.is_none(), "{outcome:?}");

    let (cell, _parent, _child) = erased_in_a_family().await;
    let deadline = puncture_deadline(&cell).await;
    assert!(cell.time.load(Ordering::SeqCst) < deadline, "the node's clock stands before the deadline");
    cell.set_keeper_interval(deadline + 5, deadline + 10);
    let refused = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the keepers' time past the deadline raises it");
    assert_eq!(refused.code, rtdb_erasure::errors::ERASURE_INCIDENT);
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("PunctureLate")), "{refused:?}");
}

#[tokio::test]
async fn punctures_that_a_witness_could_not_judge_are_judged_late_by_the_next_pass() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let deadline = puncture_deadline(&cell).await;
    let unwitnessed = Collector::over(&cell.erasure(), cell.unwitnessed_keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("nothing is rewritten or dated without a witness");
    assert_eq!(unwitnessed.code, rtdb_log::errors::LOG_UNAVAILABLE);
    cell.set_keeper_interval(deadline - 10, deadline + 5);
    let unjudged = cell.incidents.count(rtdb_erasure::incidents::PUNCTURE_UNJUDGED_TOTAL);
    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect("an interval that spans the deadline raises nothing");
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.punctured > 0 && outcome.late.is_none(), "{outcome:?}");
    assert!(cell.incidents.count(rtdb_erasure::incidents::PUNCTURE_UNJUDGED_TOTAL) > unjudged, "the unjudged landing is counted");

    cell.set_keeper_interval(deadline + 5, deadline + 10);
    let refused = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the next witnessed pass judges the earlier landing");
    assert_eq!(refused.code, rtdb_erasure::errors::ERASURE_INCIDENT);
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("PunctureLate")), "{refused:?}");
    let judged = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect("a landing is judged once");
    assert!(judged.values().all(|outcome| outcome.late.is_none()), "{judged:?}");
}

#[tokio::test]
async fn a_descendant_keeps_the_issuers_erase_deadline_across_coverage_passes() {
    let (cell, parent, mut child) = erased_in_a_family().await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_value::coord::EraseBy::Due(issued) = parent.applied_head().await.unwrap().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    let applied = || async {
        rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().0.erase_by
    };

    let first = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(first[&position].reached.contains(&CHILD), "{first:?}");
    assert_eq!(applied().await, issued);

    cell.advance_by(1_000);
    child.transact(put(5, 3, "flushed after the first pass")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let second = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(second[&position].reached.contains(&CHILD), "the second pass covers the child's new root: {second:?}");
    assert!(second[&position].late.is_none());
    assert_eq!(applied().await, issued, "the child's coverage applies the issuer's deadline, never one of its own");
}

#[tokio::test]
async fn a_successor_serves_the_rows_its_file_kept() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let parent = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&parent).await, 1, "row 2 shared row 1's file and is read through its successor");
}

#[tokio::test]
async fn a_live_writer_transacts_through_the_successor_of_a_file_an_erase_pass_punctured_in_its_view() {
    let (cell, mut parent, _child) = erased_in_a_family().await;
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "the pass punctured a file the writer's view names: {outcome:?}");
    cell.advance_by(2_000);
    parent.transact(put(7, 2, "overwrites the kept row")).await.expect("the writer reads row 2 through the successor");
    assert_eq!(visible_docs(&parent).await, 1, "row 2 is read once, through its successor, and the erased row not at all");
}

#[tokio::test]
async fn a_copy_of_an_object_whose_leaf_is_punctured_does_not_open() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let objects: Vec<String> = unit_names(&cell).await.into_iter().filter(|name| name.starts_with("~objects/")).collect();
    let keys: Vec<rtdb_blob::key::ObjectKey> = objects.iter().map(|name| rtdb_blob::key::ObjectKey::new(name.clone()).unwrap()).collect();
    let backup = cell.copy_of(&keys).await;

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "the family alone reads the erased files");
    let copies = open_leaf(&backup, Arc::clone(&cell.keyrings));
    let mut refused = 0;
    for name in objects {
        if let Err(error) = copies.read_object(&rtdb_blob::key::ObjectKey::new(name).unwrap(), ObjectRead::Whole).await {
            assert_eq!(rtdb_value::error::Anomaly::from(error).code.name, "rtdb/unit-unreadable");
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

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "the job reached the child through its root alone");
    let child = cell.reader(CHILD).await;
    assert_eq!(visible_docs(&child).await, 1, "neither the inherited nor the child's own erased version is read");
}

#[tokio::test]
async fn parked_forks_share_one_physical_rewrite_of_the_ancestors_segment() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    for fork in [CHILD, SIBLING] {
        cell.child_for(fork, DATABASE, at, root).await;
    }
    cell.at(2_000);
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    drop(parent);

    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (position, outcome) = outcomes.into_iter().next().unwrap();
    assert_eq!(outcome.reached, BTreeSet::from([DATABASE, CHILD, SIBLING]));
    assert_eq!(outcome.patched, 1);
    assert_eq!(outcome.audit, Some(EraseAudit::default()));
    assert_eq!(patches(&cell, DATABASE).await, 2);
    let covered = rtdb_erasure::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").covered(DATABASE, position).await.unwrap();
    assert_eq!(covered.into_keys().collect::<BTreeSet<_>>(), outcome.reached);
    for database in [DATABASE, CHILD, SIBLING] {
        assert_eq!(visible_docs(&cell.reader(database).await).await, 1);
    }
}

#[tokio::test]
async fn an_erase_pass_reads_only_its_issuers_lineage_tree() {
    let (cell, parent, child) = erased_in_a_family().await;
    drop(child);
    drop(parent);
    // A root object no node could read, for each database outside the family: a domain-wide pass would refuse on it.
    for n in 0..32u128 {
        let root = rtdb_fold_persisted::durable_roots::root_key(Uuid::from_u128(0x9000 + n), logkeeper_contract::Lsn(1), 1, [0; 32], b"fixture").unwrap();
        cell.plant(&root, bytes::Bytes::from_static(b"not a root")).await;
    }

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "the pass still reaches the issuer's descendants");
    assert!(ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap().values().all(EraseAudit::passed));
}

async fn patches(cell: &Cell, issuer: Uuid) -> usize {
    cell.store.list(Some(&rtdb_blob::key::ObjectKey::new(format!("data/test/patches/{}", issuer.simple())).unwrap())).await.unwrap().len()
}

#[tokio::test]
async fn a_patch_is_collected_once_no_reachable_file_names_it() {
    let (cell, mut parent, child) = erased_in_a_family().await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(patches(&cell, DATABASE).await > 0, "the erase wrote its patches");
    collect_all(&cell).await;
    assert!(patches(&cell, DATABASE).await > 0, "a successor of a reachable file keeps its patch");

    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    parent.reclaim_keys().await.expect("the pass that releases the disposed child's fork pin");
    drain(&cell, DATABASE, &mut parent, 10).await;
    parent.retained_root(None).await.unwrap();
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 4, "the survivor and the three drain writes remain");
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
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.patched > 0, "{outcome:?}");
    let again = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(again.reached.is_empty(), "the covered roots are not walked again");
}

#[tokio::test]
async fn a_descendants_later_root_is_covered_by_the_next_pass() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    child.transact(put(6, 7, "unrelated")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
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
    cell.loss_successor(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    drop(parent);
    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    cell.erase(&successor, erase(2, 1)).await.unwrap();
    successor.retained_root(None).await.unwrap();

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap().into_values().next().unwrap();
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
        let catalog = Arc::clone(reader.applied_head().await.unwrap().catalog());
        catalog.tries(&table()).await.unwrap().files().iter().map(|file| &file.descriptor)
            .map(|descriptor| (descriptor.metadata.as_ref().and_then(|metadata| metadata.name.clone()), descriptor.artefacts.len()))
            .collect::<Vec<_>>()
    };
    let before: Vec<_> = metadata(&cell.reader(DATABASE).await).await.into_iter().map(|(name, _)| name).collect();
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    let patched: Vec<_> = metadata(&reader).await.into_iter().filter(|(name, _)| !before.contains(name)).collect();
    assert!(!patched.is_empty(), "the issuer reads its patched files' metadata through their successors");
    assert!(patched.iter().all(|(_, artefacts)| *artefacts == 0), "a patched file carries no artefact built over the erased rows");
    assert_eq!(visible_docs(&reader).await, 1, "a read of the issuer finds only the kept row");
}

#[tokio::test]
async fn a_descendants_unflushed_version_is_hidden_at_once_and_never_reaches_an_object() {
    let mut cell = Cell::new();
    cell.logs = cell.logs.with_storage(cell.storage.clone().with_flush_max_age(std::time::Duration::from_secs(1)));
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put_subject(2, 0)).await.unwrap();
    let prefix = child.applied_head().await.unwrap();
    assert_eq!(prefix.live().tables().get(&table()).unwrap().row_count(), 2);
    assert_eq!(visible_docs(&child).await, 3, "the inherited row, the child's kept row and its unflushed subject");

    cell.at(prefix.cut().system_time.0 + 1);
    parent.transact(request(3, RowEffect::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    cell.past_lease();
    child.refresh().await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the parent's erase hides the child's unflushed version before any job runs");

    let before = unit_names(&cell).await;
    child.retained_root(None).await.unwrap();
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
    cell.advance_by(2_000);
    child.transact(put(5, 7, "another flush")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let request = cell.jobs.compaction_requests(CHILD, child.job_root().await.unwrap().unwrap()).await.unwrap().into_iter().next()
        .expect("the child's files offer a compaction");
    let built = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap()
        .expect("the root offers the job");

    cell.advance_by(1_000);
    cell.erase(&parent, erase(6, 2)).await.unwrap();
    assert_eq!(child.accept_job(request.clone(), JobReply::Built(built)).await.unwrap(), None,
        "a job planned before the parent's newer ledger entry is not decided");
    let replanned = cell.jobs.compaction_requests(CHILD, child.job_root().await.unwrap().unwrap()).await.unwrap();
    assert!(replanned.iter().all(|planned| planned.ledger != request.ledger), "the next plan records the newer entry");
}

#[tokio::test]
async fn a_descendants_artefact_built_while_an_ancestor_erase_lands_is_refused_and_its_rebuild_applies() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    let cancellation = tokio_util::sync::CancellationToken::new();
    let artefact = |requests: Vec<rtdb_maintenance::jobs::JobRequest>| requests.into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, .. } if kind == rtdb_catalog::derived::entity_history::DESCRIPTOR.id.as_str()))
        .expect("the child's flushed trie lacks its entity history");
    let request = artefact(cell.jobs.artefact_requests(CHILD, child.job_root().await.unwrap().unwrap(), &cancellation).await.unwrap());
    let built = cell.jobs.build(&request, &cancellation).await.unwrap().expect("the root offers the artefact");
    assert!(built.is_derived());

    cell.advance_by(3_000);
    cell.erase(&parent, erase(6, 2)).await.unwrap();
    assert_eq!(child.accept_job(request.clone(), JobReply::Built(built)).await.unwrap(), None,
        "an artefact planned before the parent's newer ledger entry is not decided");

    child.retained_root(None).await.unwrap();
    let replanned = artefact(cell.jobs.artefact_requests(CHILD, child.job_root().await.unwrap().unwrap(), &cancellation).await.unwrap());
    assert_ne!(replanned.ledger, request.ledger, "the next plan records the newer entry");
    let rebuilt = cell.jobs.build(&replanned, &cancellation).await.unwrap().expect("the root offers it again");
    assert_eq!(child.accept_job(replanned.clone(), JobReply::Built(rebuilt)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
}

#[tokio::test]
async fn the_writer_refuses_at_publish_a_job_an_ancestor_erase_overtook_after_it_came_back() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    cell.advance_by(2_000);
    child.transact(put(5, 7, "another flush")).await.unwrap();
    child.retained_root(None).await.unwrap();
    let request = cell.jobs.compaction_requests(CHILD, child.job_root().await.unwrap().unwrap()).await.unwrap().into_iter().next()
        .expect("the child's files offer a compaction");
    let Some(JobReply::Built(built)) = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().map(JobReply::Built) else { panic!("the root offers the job") };
    assert!(!rtdb_erase_ledger::erase_ledger::overtaken(cell.store.as_ref(), "test", cell.storage.masking_marks(), &[CHILD, DATABASE], &request.ledger).await.unwrap(), "nothing overtook it when it came back");

    cell.advance_by(1_000);
    cell.erase(&parent, erase(6, 2)).await.unwrap();
    let before = child.applied_head().await.unwrap().cut();
    let refused = child.publish_job(built, request.ledger.clone()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_erase_ledger::errors::PUBLISH_LEDGER_OVERTAKEN, "the publish itself reads the ledgers again");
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
    cell.loss_successor(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    drop(parent);
    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    cell.erase(&successor, erase(3, 1)).await.unwrap();
    successor.retained_root(None).await.unwrap();

    let files = async |reader: &WriterHandle| {
        let catalog = Arc::clone(reader.applied_head().await.unwrap().catalog());
        catalog.tries(&table()).await.unwrap().files().iter().map(|file| &file.descriptor)
            .map(|descriptor| descriptor.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|sealed| sealed.overlay.clone()))
            .collect::<Vec<_>>()
    };
    let before = files(&cell.reader(SIBLING).await).await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap();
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
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    let subject = EntityId::String(SUBJECT.into());
    for table in [table(), TableRef::new("public", "registered_after_the_fork")] {
        assert_eq!(child.applied_head().await.unwrap().snapshot().iids(&table).of(&subject), parent.applied_head().await.unwrap().snapshot().iids(&table).of(&subject), "{table}");
    }
}

#[tokio::test]
async fn a_lost_marker_places_no_database_in_a_lineage() {
    use rtdb_blob::BlobStore;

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
    let bytes = bytes::Bytes::copy_from_slice(SIBLING.as_bytes());
    assert!(matches!(cell.store.put(&marker, bytes.clone()).await,
        Err(rtdb_blob::error::Error::UnsealedKeyFamily { .. })));
    let stored = rtdb_blob::key::ObjectKey::new(rtdb_blob::FamilySpace::Register.prefix()).unwrap().join(&marker).unwrap();
    assert!(matches!(cell.leaf.create(&stored, bytes).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
    cell.at(2_000);
    cell.erase(&writer, erase(2, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();

    assert!(rtdb_lineage::lineage::loss_links(cell.store.as_ref(), [DATABASE, SIBLING]).await.unwrap().is_empty(), "reads follow no lost/ marker");
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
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
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put_subject(2, 0)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let before_the_drop = child.applied_head().await.unwrap().cut();
    let held = visible_docs_at(&child, before_the_drop).await;
    child.transact(request(3, CatalogEffect::Declare { table: table(), change: rtdb_tx::transact::Declaration::Drop })).await.unwrap();
    child.retained_root(None).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    drop(child);

    cell.at(before_the_drop.system_time.0 + 1);
    parent.transact(request(4, RowEffect::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let parked_reader = cell.reader(CHILD).await;
    assert_eq!(visible_docs_at(&parked_reader, before_the_drop).await, held - 1,
        "the parked reader opens the dropped table's history under the committed erase before the rewrite");

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs_at(&cell.reader(CHILD).await, before_the_drop).await, held - 1, "nor after the job rewrote its file");
}

#[tokio::test]
async fn collection_keeps_an_outstanding_erase_upload_across_another_pass_and_writer_epoch() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, _parent, _child) = erased_in_a_family().await;
    let raw: Arc<UnitStore> = cell.store.clone();
    let key = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::from_u128(0xe4a5e).simple())).unwrap();
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let uploads = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&raw), DATABASE, position);
    let (_keys, sealing) = cell.storage.units().clone().confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(uploads.clone());
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(key.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"patch")).await.unwrap();
    // The interleaving the pass has to survive: a later writer epoch registers and collection runs between the upload and the
    // keyring compare-and-swap that would name it.
    let _later = cell.writer(DATABASE, 2).await;
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert!(cell.stored(&key).await, "a swap still in flight may yet name the upload");

    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert_eq!(outcomes[&position].audit, Some(EraseAudit::default()));
    for step in 4..7 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    let records = CollectionRecords::new(raw.as_ref());
    let outstanding: BTreeSet<_> = records.claims(DATABASE).await.unwrap().into_iter().filter_map(|(key, claims)| {
        claims.iter().any(|claim| claim.claimant == Claimant::EraseJob { issuer: DATABASE, position, expires: 0 }).then_some(key)
    }).collect();
    assert_eq!(outstanding, BTreeSet::from([key.clone()]));
    assert!(rtdb_erase_ledger::erase_ledger::listed(raw.as_ref(), "test", DATABASE).await.unwrap().contains(&position));
    assert!(cell.stored(&key).await);
}

#[tokio::test]
async fn family_erasure_survives_failover_collection_and_reopening_both_roots() {
    let (cell, parent, child) = erased_in_a_family().await;
    let before_rewrite = child.applied_head().await.unwrap().cut();
    cell.advance_by(1_000);
    child.transact(put(5, 1, "new subject version")).await.unwrap();
    child.retained_root(None).await.unwrap();
    drop(child);
    drop(parent);

    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let outcome = outcomes.values().next().expect("the family erase");
    assert!(outcome.reached.contains(&DATABASE) && outcome.reached.contains(&CHILD));
    assert_eq!(outcome.audit, Some(EraseAudit::default()));

    let parent = cell.writer(DATABASE, 2).await;
    let child = cell.writer(CHILD, 2).await;
    assert_eq!(visible_docs_at(&child, before_rewrite).await, 1);
    assert_eq!(visible_docs(&child).await, 2);
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    drop(parent);
    drop(child);
    let reopened_parent = cell.reader(DATABASE).await;
    let reopened_child = cell.reader(CHILD).await;
    assert_eq!(visible_docs(&reopened_parent).await, 1);
    assert_eq!(visible_docs(&reopened_child).await, 2);
    assert_eq!(visible_docs_at(&reopened_child, before_rewrite).await, 1);
}

#[tokio::test]
async fn the_audit_finds_what_an_erase_left_reachable_before_its_job_and_nothing_after() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let audit = || async { ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap().into_values().next().expect("the erase has a ledger entry") };

    let before = audit().await;
    assert!(before.data_files > 0, "the family's files still hold the erased row: {before:?}");
    assert!(before.sketch_pages > 0, "the child's own sketch page still holds the erased table's sketches: {before:?}");

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(audit().await, EraseAudit::default());
}

#[tokio::test]
async fn an_erase_whose_audit_finds_a_leftover_readable_page_does_not_complete() {
    use rtdb_erase_ledger::erase_ledger;
    use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};

    let (cell, _parent, _child) = erased_in_a_family().await;
    let position = erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (entry, subjects) = erase_ledger::subjects(cell.store.as_ref(), "test", DATABASE, position).await.unwrap();
    let mask = erase_ledger::family_mask_digest(DATABASE, &entry.units, &subjects);
    // The child recorded as covered, so the pass walks the parent alone and leaves the child's own erased version open.
    let keys = Arc::new(rtdb_keys::keyrings::PublicationKeys::new(Arc::clone(cell.storage.units().keys()), rtdb_keys::names::LineageId(*DATABASE.as_bytes())));
    let raw: Arc<UnitStore> = cell.store.clone();
    let sealing = cell.storage.units().sealing(Arc::clone(&keys),
        rtdb_unit_store::publication::UploadTag::erase_job(raw, DATABASE, position));
    let records = EraseProgressRecords::new(sealing.as_ref(), "test");
    records.write(DATABASE, position, &EraseProgress::Covered { db: *CHILD.as_bytes(), through: u64::MAX }).await.unwrap();
    records.write(DATABASE, position, &EraseProgress::Settled { at_micros: 1, family_mask_digest: Some(mask), answers: Default::default() }).await.unwrap();
    keys.publish().await.unwrap();

    let failed = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(failed.code.name, "rtdb.multi/erase-audit-failed", "{failed:?}");
    let audit = ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(audit.data_files > 0, "the child's own file still opens and holds the erased row: {audit:?}");
    let covered = rtdb_erasure::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").covered(DATABASE, position).await.unwrap();
    assert!(!covered.contains_key(&DATABASE), "the issuer's coverage waits for an audit that passes: {covered:?}");

    let evidence = async || EraseProgressRecords::new(cell.units().as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    assert!(evidence().await.audits.still_reached(), "the failure stays recorded until a later audit passes");
    let images = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE))
        .review_images(&cell.logs.observer(DATABASE), DATABASE, position).await.unwrap();
    assert!(matches!(images, rtdb_erasure::ImageStanding::Owed { held: rtdb_erasure::ImagesHeld::Unaudited, .. }),
        "the audit that passed before proves no image retired: {images:?}");
    // The recorded coverage of the child was wrong. While an audit is owed nothing counts as covered, so the child is walked.
    let healed = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert_eq!(healed[&position].audit, Some(EraseAudit::default()));
    let evidence = evidence().await;
    assert!(!evidence.audit_owed() && !evidence.audits.failures().is_empty(), "answered, and never withdrawn");
}

#[tokio::test]
async fn a_descendants_sketch_page_is_punctured_and_a_reader_installing_its_root_keeps_the_counts_and_reads_no_sketch() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.sketch_pages > 0, "the child's sketch page held the erased table's sketches: {outcome:?}");

    let child = cell.reader(CHILD).await;
    let meta = child.applied_head().await.unwrap().catalog().table_catalog().metadata(&table()).cloned().expect("the child counts the table");
    assert!(meta.hlls.is_empty(), "the punctured sketch page opens to no reader");
    assert!(meta.row_count > 0, "the stats page, which holds no value-derived byte, keeps the row count");
}

#[tokio::test]
async fn the_audit_reads_an_erased_version_in_a_file_whose_summary_says_it_holds_none() {
    use rtdb_erasure::footprint::{DataLocator, Locator as _, Site};
    let (cell, _parent, child) = erased_in_a_family().await;
    let ledger = rtdb_erase_ledger::erase_ledger::listed(child.erase_site().await.unwrap().store.as_ref(), "test", DATABASE).await.unwrap();
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(child.erase_site().await.unwrap().store.as_ref(), "test", DATABASE, ledger[0]).await.unwrap();
    let table = table();
    let catalog = child.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let slug = catalog.table_catalog().entry(&table).expect("the child holds the table").slug.clone();

    let mut caught = 0;
    for descriptor in catalog.tries(&table).await.unwrap().files().iter().map(|entry| &entry.descriptor) {
        if !ErasureAudit::over(&cell.erasure()).content_holds(&table, &slug, descriptor, &subjects).await.unwrap() { continue; }
        let mut misleading = descriptor.as_ref().clone();
        misleading.summary.get_or_insert_with(Default::default).metadata.get_or_insert_with(Default::default)
            .temporal_metadata.get_or_insert_with(Default::default).min_system_from = Some(i64::MAX);
        let site = Site::File { table: &table, file: &misleading };
        assert!(DataLocator.reach(&site, &subjects, &rtdb_erasure::Unrouted).await.unwrap().is_empty(),
            "the summary says the file holds no version at or below t_e");
        assert!(ErasureAudit::over(&cell.erasure()).content_holds(&table, &slug, &misleading, &subjects).await.unwrap(),
            "the audit finds the erased version in the file's pages whatever its summary says");
        caught += 1;
    }
    assert!(caught > 0, "before the job runs, the child reads files holding the erased row");
}

#[tokio::test]
async fn a_later_pass_reads_the_patches_an_earlier_one_wrote_and_patches_none_that_hold_no_erased_version() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let first = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(first.patched > 0, "{first:?}");
    let written = patches(&cell, DATABASE).await;
    child.transact(put(6, 7, "unrelated")).await.unwrap();
    child.retained_root(None).await.unwrap();

    let again = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(again.reached, [CHILD].into(), "the child's later root is walked");
    assert_eq!(again.patched, 0, "the child reads its erased files through patches that hold no erased version");
    assert_eq!(patches(&cell, DATABASE).await, written);
    assert_eq!(again.audit, Some(EraseAudit::default()));
}

async fn sketched(db: &WriterHandle) -> bool {
    db.applied_head().await.unwrap().catalog().table_catalog().metadata(&table()).is_some_and(|meta| !meta.hlls.is_empty())
}

async fn image_digest(db: &WriterHandle) -> [u8; 32] {
    let head = db.applied_head().await.unwrap();
    head.catalog().with_head_image_with(&head.meta, &rtdb_fold_persisted::BaseHead,
        &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap().top_digest(rtdb_value::coord::Lsn(0)).unwrap()
}

#[tokio::test]
async fn a_writer_and_followers_that_saw_the_erase_job_at_different_times_publish_one_image() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let (previous, _) = child.retained_root(None).await.unwrap();
    let mut before = cell.reader(CHILD).await;
    assert!(sketched(&child).await && sketched(&before).await, "both read the child's stats page before the job");

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.sketch_pages > 0 && outcome.punctured > 0, "{outcome:?}");
    let mut after = cell.reader(CHILD).await;
    assert!(!sketched(&after).await, "a replica installing the root after the job reads no sketch from the punctured page");
    assert!(sketched(&child).await, "the writer goes on from the page it installed");

    cell.advance_by(1_000);
    child.transact(put(6, 7, "unrelated")).await.unwrap();
    let (published, _) = child.retained_root(None).await.unwrap();
    assert!(published > previous);
    let dropped = child.applied_head().await.unwrap().catalog().table_catalog().metadata(&table()).and_then(|meta| meta.sketches_dropped);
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
    let (mut previous, _) = child.retained_root(None).await.unwrap();
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    cell.advance_by(1_000);
    for key in 6..9u8 {
        child.transact(put(key, i64::from(key) + 1, "after the job")).await.unwrap();
        let (published, _) = child.retained_root(None).await.unwrap();
        assert!(published > previous);
        previous = published;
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
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    child.transact(put(3, 1, "the child's own, before the erase")).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    let parked_head = child.seal_parked(parked).await.unwrap();
    drop(child);
    cell.at(3_000);
    cell.erase(&parent, erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(outcome.sketch_pages > 0 && outcome.punctured > 0, "the parked root's sketch page is punctured: {outcome:?}");

    let mut woken = cell.writer(CHILD, 2).await;
    assert!(!sketched(&woken).await, "the woken writer cannot read the punctured sketch page");
    cell.at(4_000);
    woken.transact(put(6, 7, "after waking")).await.unwrap();
    let (published, _) = woken.retained_root(None).await.unwrap();
    assert!(published > parked_head.value.recorded().0);
    let meta = woken.applied_head().await.unwrap().catalog().table_catalog().metadata(&table()).cloned().expect("the child counts the table");
    assert!(meta.sketches_dropped.is_some(), "the first root after waking follows the drop");
    assert!(meta.hlls.is_empty(), "a tail that began before the drop adds no sketch");
    assert_eq!(image_digest(&cell.reader(CHILD).await).await, image_digest(&woken).await);
    assert_eq!(ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap().into_values().next(), Some(EraseAudit::default()));
}

#[tokio::test]
async fn an_original_the_locators_reach_is_left_unrewritten_only_once_read_whole_and_found_clean() {
    let (cell, _parent, child) = erased_in_a_family().await;
    let ledger = rtdb_erase_ledger::erase_ledger::listed(child.erase_site().await.unwrap().store.as_ref(), "test", DATABASE).await.unwrap();
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(child.erase_site().await.unwrap().store.as_ref(), "test", DATABASE, ledger[0]).await.unwrap();
    let table = table();
    let catalog = child.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let slug = catalog.table_catalog().entry(&table).expect("the child holds the table").slug.clone();

    let mut holding = 0;
    for descriptor in catalog.tries(&table).await.unwrap().files().iter().map(|entry| &entry.descriptor) {
        let holds = ErasureAudit::over(&cell.erasure()).content_holds(&table, &slug, descriptor, &subjects).await.unwrap();
        let clean = ErasureAudit::over(&cell.erasure()).content_file_clean(&table, &slug, descriptor, &subjects, usize::MAX).await.unwrap();
        assert_eq!(clean, !holds, "a file read whole is clean exactly where its pages hold no erased version");
        assert!(!ErasureAudit::over(&cell.erasure()).content_file_clean(&table, &slug, descriptor, &subjects, 0).await.unwrap(),
            "a file the budget leaves unread is rewritten rather than trusted");
        holding += usize::from(holds);
    }
    assert!(holding > 0, "before the job runs, the child reads files holding the erased row");
}

#[tokio::test]
async fn an_erase_punctures_what_an_ended_ancestor_holds_that_only_its_subtree_reads() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    drop(parent);
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();

    let mut child = cell.writer(CHILD, 1).await;
    cell.at(3_000);
    cell.erase(&child, erase(2, 1)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap().into_values().next().unwrap();
    assert!(outcome.patched > 0 && outcome.punctured > 0,
        "the ended parent's file, which a root it keeps for the child pins, is punctured: {outcome:?}");
}

#[tokio::test]
async fn a_late_puncture_is_raised_as_an_incident_and_counted() {
    let (cell, _parent, _child) = erased_in_a_family().await;
    let before = cell.incidents.count(rtdb_erasure::incidents::PUNCTURE_LATE_TOTAL);
    let bound = i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    cell.set_keeper_interval(3_000 + bound, 3_000 + bound + 5);
    let raised = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(raised.code, rtdb_erasure::errors::ERASURE_INCIDENT, "the pass that found it fails with it");
    assert!(cell.incidents.count(rtdb_erasure::incidents::PUNCTURE_LATE_TOTAL) > before, "the incident is counted for rtdb-metrics");
    let again = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(again.reached.is_empty() && again.late.is_none(), "the work was done, so the timer's next fire clears it");
}

#[tokio::test]
async fn a_disposed_issuers_condemned_file_a_live_child_reaches_is_due_by_erase_by_and_raised_past_it() {
    let (cell, parent, child) = erased_in_a_family().await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let erase_by = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap().0.erase_by;
    drop(parent);
    drop(child);
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();

    match Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_disposed(&cell.logs.observer(DATABASE)).await.unwrap() {
        rtdb_erasure::DisposalProgress::Remaining { until } => assert!(until <= erase_by, "the next pass runs by the erase's deadline"),
        rtdb_erasure::DisposalProgress::Gone(_) => panic!("the live child still reaches the inherited files"),
    }

    let before = cell.incidents.count(rtdb_erasure::incidents::REACHED_PAST_DEADLINE_TOTAL);
    cell.time.store(erase_by.0 + 1, Ordering::SeqCst);
    cell.set_keeper_interval(erase_by.0 - 10, erase_by.0 - 5);
    assert!(Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_disposed(&cell.logs.observer(DATABASE)).await.is_ok(), "a node clock past erase_by raises nothing while the keepers' time is before it");
    cell.time.store(erase_by.0 - 1_000, Ordering::SeqCst);
    cell.set_keeper_interval(erase_by.0 + 1, erase_by.0 + 5);
    let raised = Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_disposed(&cell.logs.observer(DATABASE)).await.unwrap_err();
    assert_eq!(raised.code, rtdb_erasure::errors::ERASURE_INCIDENT);
    assert!(raised.message.as_deref().unwrap_or_default().contains(&CHILD.to_string()), "the incident names the live child: {raised:?}");
    assert!(cell.incidents.count(rtdb_erasure::incidents::REACHED_PAST_DEADLINE_TOTAL) > before, "and is counted");
}

fn put_many(key: u8, ids: std::ops::RangeInclusive<i64>) -> GuardedWrite {
    let rows = ids.map(|id| Row {
        id: EntityId::Integer(id),
        valid: None,
        cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(format!("row {id}"))))]),
    }).collect();
    request(key, RowEffect::Put { table: table(), rows, if_absent: false })
}

/// A sealed data object a root publishes, as stored: its key, its seal and its pages.
struct Stored {
    key: rtdb_blob::key::ObjectKey,
    seal: rtdb_keys::names::UnitSeal,
    pages: u32,
}

/// The data objects `db`'s root publishes for the table, as it published them, past any successor.
async fn published_data(db: &WriterHandle) -> Vec<Stored> {
    let catalog = db.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    catalog.tries(&table()).await.unwrap().files().iter().map(|file| &file.descriptor).map(|descriptor| stored(descriptor.data.as_ref().unwrap())).collect()
}

fn stored(object: &rtdb_catalog::proto::publication::PhysicalObject) -> Stored {
    let sealed = object.sealed.as_ref().unwrap();
    let name: rtdb_value::object::ObjectName = object.name.clone().unwrap().try_into().unwrap();
    let key = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap();
    Stored { key, seal: sealed.seal().unwrap(), pages: sealed.page_count() }
}

/// Of each page of `object`, whether it still opens to a reader of the raw store.
async fn opening_pages(cell: &Cell, object: &Stored) -> Vec<bool> {
    let units = cell.node(Arc::clone(&cell.keyrings));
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
    cell.erase(&writer, erase(2, 7)).await.unwrap();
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

async fn source_file(
    catalog: &rtdb_fold_persisted::catalog::BoundedCatalog, source: &Stored,
) -> Arc<rtdb_catalog::proto::publication::File> {
    let tries = catalog.tries(&table()).await.unwrap();
    let file = tries.files().iter().find(|file| {
        file.descriptor.data.as_ref().is_some_and(|data| stored(data).key == source.key)
    }).expect("the catalog names the original data object");
    Arc::clone(&file.descriptor)
}

/// The source file as the reader opens it through successors and the key its data is read under.
async fn followed_file(reader: &WriterHandle, source: &Stored) -> (Arc<rtdb_catalog::proto::publication::File>, rtdb_blob::key::ObjectKey) {
    let catalog = reader.applied_head().await.unwrap().catalog().clone();
    let descriptor = source_file(&catalog, source).await;
    let key = rtdb_catalog::CatalogTrie::published(&descriptor).unwrap().data_key();
    (descriptor, key)
}

#[tokio::test]
async fn an_erase_patches_only_the_pages_it_reached_and_every_other_page_is_byte_identical() {
    let (cell, writer, data) = one_row_of_many_erased().await;
    let units = cell.node(Arc::clone(&cell.keyrings));
    let before = page_bytes(&units, &data.key).await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let catalog = writer.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let original = source_file(&catalog, &data).await;
    let holding = ErasePlan::over(&cell.erasure()).erased_data_pages(&catalog, &table(), &original, &subjects).await.unwrap()
        .expect("the file has a page index");
    assert_eq!(holding.len(), 1, "one row is on one page: {holding:?}");

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    let opens = opening_pages(&cell, &data).await;
    let punctured: BTreeSet<u32> = (0..data.pages).filter(|page| !opens[*page as usize]).collect();
    assert_eq!(punctured, holding, "only the reached page is punctured: {opens:?}");
    let on: BTreeSet<u32> = cell.keyrings.primary_keyring(&data.key, data.seal).await.unwrap().object_successors(data.pages)
        .into_iter().map(|(page, _)| page).collect();
    assert_eq!(on, holding, "the successor is on the reached page alone");

    let (_, view) = followed_file(&cell.reader(DATABASE).await, &data).await;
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
    let (cell, _writer, data) = one_row_of_many_erased().await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&reader).await, 4095, "every other row, on every page, is read, and the erased one is not");
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let (followed, _) = followed_file(&reader, &data).await;
    let slug = reader.applied_head().await.unwrap().catalog().table_catalog().entry(&table()).unwrap().slug.clone();
    assert!(!ErasureAudit::over(&cell.erasure()).content_holds(&table(), &slug, &followed, &subjects).await.unwrap(),
        "no page of the view holds a version of the erased row");
}

/// The metadata `descriptor` names, opened.
async fn opened_metadata(cell: &Cell, descriptor: &rtdb_catalog::proto::publication::File) -> rtdb_format::metadata::MetadataFile {
    let name: rtdb_value::object::ObjectName = descriptor.metadata.as_ref().unwrap().name.clone().unwrap().try_into().unwrap();
    let key = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap();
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

/// A file's metadata as published and as its issuer reads it after the erase job, opened,
/// and the seed its statistics hash under.
async fn patched_metadata(cell: &Cell, writer: &WriterHandle, data: &Stored) -> (rtdb_format::metadata::MetadataFile, rtdb_format::metadata::MetadataFile, rtdb_value::id::StatsSeed) {
    let catalog = writer.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let original = source_file(&catalog, data).await;
    let before = opened_metadata(cell, &original).await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (followed, _) = followed_file(&cell.reader(DATABASE).await, data).await;
    assert_ne!(followed.metadata, original.metadata, "the issuer reads the file's metadata through its successor");
    let seed = cell.storage.lineage_keys(DATABASE).await.unwrap().stats_seed();
    (before, opened_metadata(cell, &followed).await, seed)
}

#[tokio::test]
async fn the_patched_leafs_bloom_no_longer_matches_the_erased_key() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let mut write = put_many(1, 1..=128);
    let RowEffect::Put { rows, .. } = &mut write.then.rows[0] else { unreachable!() };
    for (row, key) in rows.iter_mut().zip(1..=128) {
        row.id = EntityId::String(format!("key-{key}"));
    }
    writer.transact(write).await.unwrap();
    writer.retained_root(None).await.unwrap();
    compact_all(&cell, DATABASE, &writer).await;
    writer.retained_root(None).await.unwrap();
    let [data]: [Stored; 1] = published_data(&writer).await.try_into().ok().expect("one compacted data file");
    let key = "key-7".to_owned();
    cell.at(2_000);
    cell.erase(&writer, request(2, RowEffect::Erase { table: table(), ids: vec![EntityId::String(key.clone())], permit_digest: None })).await.unwrap();
    writer.retained_root(None).await.unwrap();

    let (original, patched, seed) = patched_metadata(&cell, &writer, &data).await;
    let erased = Value::Utf8(key);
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
    let (cell, writer, data) = one_row_of_many_erased().await;
    let (original, patched, _) = patched_metadata(&cell, &writer, &data).await;
    assert_eq!(patched.column_sketches().unwrap(), None, "a register cannot forget a value, so the distinct counts go");
    let (original, patched) = (leaves(&original), leaves(&patched));
    assert_eq!(original.keys().collect::<Vec<_>>(), patched.keys().collect::<Vec<_>>(), "every block keeps its leaf");
    let changed: Vec<usize> = original.keys().filter(|block| original[*block] != patched[*block]).copied().collect();
    assert_eq!(changed.len(), 1, "the patched page's leaf alone is rebuilt: {changed:?}");
}

#[tokio::test]
async fn the_issuers_view_follows_the_patch_and_the_completeness_gate_records_coverage() {
    let (cell, writer, data) = one_row_of_many_erased().await;
    let (through, _) = writer.retained_root(None).await.unwrap();
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (followed, view) = followed_file(&cell.reader(DATABASE).await, &data).await;
    let overlay = followed.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|sealed| sealed.overlay.as_ref())
        .expect("the issuer's catalog view reads the file through its patch");
    let patch = overlay.pages[0].patch.clone().unwrap();
    assert!(patch.starts_with(&format!("data/test/patches/{}/", DATABASE.simple())) && patch.ends_with(".pages"), "{patch}");
    let parsed = rtdb_unit_store::page_view::PageView::parse(&view).unwrap().expect("a page view");
    assert_eq!(parsed.base(), &data.key, "the catalog still names the original");
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let covered = rtdb_erasure::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").covered(DATABASE, position).await.unwrap();
    assert!(covered.get(&DATABASE).is_some_and(|covered| *covered >= through), "the patched root counts as covered: {covered:?}");
}

#[tokio::test]
async fn a_patched_files_metadata_is_punctured_whole_and_its_data_only_where_the_erase_reached() {
    let (cell, writer, data) = one_row_of_many_erased().await;
    let catalog = writer.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let descriptor = source_file(&catalog, &data).await;
    let metadata = stored(descriptor.metadata.as_ref().expect("a flushed file has a metadata object"));
    assert!(opening_pages(&cell, &metadata).await.iter().all(|opens| *opens));

    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let opens = opening_pages(&cell, &metadata).await;
    assert!(opens.iter().all(|opens| !*opens), "the metadata built over the erased row is punctured on every page: {opens:?}");
    let opens = opening_pages(&cell, &data).await;
    assert!(opens.iter().any(|opens| *opens) && opens.iter().any(|opens| !*opens), "the data object only on its reached page: {opens:?}");
}

#[tokio::test]
async fn the_audit_finds_erased_data_after_its_routing_metadata_is_punctured() {
    use rtdb_keys::keyrings::{LeafPuncture, ObjectErasure};
    use rtdb_value::error::{FaultKind, Kind};

    let (cell, writer, data) = one_row_of_many_erased().await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let catalog = writer.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let descriptor = source_file(&catalog, &data).await;
    let slug = catalog.table_catalog().entry(&table()).unwrap().slug.clone();
    let metadata = stored(descriptor.metadata.as_ref().unwrap());

    let edit = ObjectErasure::puncture(metadata.key.clone(), metadata.seal, LeafPuncture::Whole);
    cell.keyrings.erase(metadata.seal.ring(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap();
    assert!(opening_pages(&cell, &metadata).await.iter().all(|opens| !opens));
    assert!(opening_pages(&cell, &data).await.iter().all(|opens| *opens));

    let error = ErasePlan::over(&cell.erasure())
        .erased_data_pages(&catalog, &table(), &descriptor, &subjects).await.unwrap_err();
    assert!(error.is(&Kind::Fault(FaultKind::KeyLost)));
    assert!(ErasureAudit::over(&cell.erasure())
        .content_holds(&table(), &slug, &descriptor, &subjects).await.unwrap());
}

#[tokio::test]
async fn only_the_issuers_scope_follows_the_successor() {
    use rtdb_keys::keyrings::KeyringRead;
    let (cell, _writer, data) = one_row_of_many_erased().await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let lineage = [*DATABASE.as_bytes()];
    let followed = cell.keyrings.page_successors(&data.key, data.seal, data.pages, &lineage, KeyringRead::Fresh).await.unwrap();
    assert!(!followed.is_empty(), "the issuer follows a successor of the file");
    assert!(followed.values().all(|successor| successor.scope == *DATABASE.as_bytes()));
    assert!(cell.keyrings.page_successors(&data.key, data.seal, data.pages, &[[9; 16]], KeyringRead::Fresh).await.unwrap().is_empty(),
        "a database outside the scope reads the file itself");
}

#[tokio::test]
async fn a_sketch_page_is_found_through_its_locator() {
    use rtdb_erasure::footprint::{Locator as _, PageKind, Site, SketchLocator};
    let (cell, _parent, child) = erased_in_a_family().await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let table = table();
    let catalog = child.applied_head().await.unwrap().catalog().clone();
    let site = Site::Catalog { table: &table, catalog: catalog.as_ref(), issuer: rtdb_catalog::page_names::database_id(DATABASE), position: Version(position) };
    let reached = SketchLocator.reach(&site, &subjects, &rtdb_erasure::Unrouted).await.unwrap();
    let oid = catalog.table_catalog().entry(&table).unwrap().oid;
    assert_eq!(reached.iter().map(|object| (object.kind, Some(object.object.clone()))).collect::<Vec<_>>(),
        [(PageKind::Sketch, catalog.sketch_page_key(oid).unwrap())], "the child's sketch page may hold the erased row's values");

    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let reader = cell.reader(CHILD).await;
    let after = reader.applied_head().await.unwrap().catalog().clone();
    let site = Site::Catalog { table: &table, catalog: after.as_ref(), issuer: rtdb_catalog::page_names::database_id(DATABASE), position: Version(position) };
    assert!(SketchLocator.reach(&site, &subjects, &rtdb_erasure::Unrouted).await.unwrap().is_empty()
        || after.table_catalog().metadata(&table).is_some_and(|meta| meta.hlls.is_empty()),
        "once punctured, the child reads no sketch of the erased table");
}

#[tokio::test]
async fn the_audit_catches_a_leftover_page_that_still_opens_beside_punctured_ones_and_a_pass_patches_it() {
    use rtdb_keys::keyrings::{LeafPuncture, ObjectErasure};
    let (cell, writer, data) = one_row_of_many_erased().await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let catalog = writer.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let descriptor = catalog.tries(&table()).await.unwrap().files().iter().map(|file| &file.descriptor).find(|descriptor| stored(descriptor.data.as_ref().unwrap()).key == data.key).unwrap().clone();
    let holding = ErasePlan::over(&cell.erasure()).erased_data_pages(&catalog, &table(), &descriptor, &subjects).await.unwrap()
        .expect("the file has a page index");
    assert_eq!(holding.len(), 1, "one row is on one page: {holding:?}");

    // Every batch page but the one holding the erased row punctured, as a wrong locator would leave them.
    let wrong: BTreeSet<u32> = (1..data.pages - 1).filter(|page| !holding.contains(page)).collect();
    let edit = ObjectErasure::puncture(data.key.clone(), data.seal, LeafPuncture::pages(wrong).unwrap());
    cell.keyrings.erase(data.seal.ring(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap();
    let audit = ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(audit.data_files > 0, "the page holding the erased row still opens: {audit:?}");

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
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
    let receipt = cell.erase(&writer, erase(2, 1)).await.unwrap();
    let rtdb_value::coord::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(receipt.basis.position()) else {
        panic!("the erase records its deadline")
    };
    assert_eq!(receipt.erasure, Some(deadline));
    (writer, receipt)
}

#[tokio::test]
async fn an_erase_receipt_is_armed_and_its_retry_and_status_name_the_erases_position() {
    let cell = Cell::new();
    let (mut writer, receipt) = armed_erase(&cell).await;
    let withheld = rtdb_tx::ledger::retry_unverifiable(receipt.basis.position()).kind;
    assert_eq!(cell.erase(&writer, erase(2, 1)).await.unwrap_err().kind, withheld, "a receipt that names its row is withheld");
    let key = rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap();
    assert_eq!(writer.tx_status(&key).await.unwrap_err().kind, withheld);
    writer.transact(put(3, 2, "after")).await.expect("an armed erase fences no later write");
}

#[tokio::test]
async fn a_follower_folds_an_erase_receipt_armed_as_its_writer_does() {
    let cell = Cell::new();
    let (_writer, receipt) = armed_erase(&cell).await;
    let mut follower = cell.reader(DATABASE).await;
    assert_eq!(follower.tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.unwrap().erasure, receipt.erasure);
}

#[tokio::test]
async fn a_writers_head_follows_successors_across_its_own_flushes_and_roots() {
    use rtdb_catalog::Successors as _;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert!(!writer.applied_head().await.unwrap().catalog().successors().none_apply(), "the opened head follows successors");
    for key in 1..=3u8 {
        writer.transact(put(key, i64::from(key), "stepped")).await.unwrap();
        writer.retained_root(None).await.unwrap();
        assert!(!writer.applied_head().await.unwrap().catalog().successors().none_apply(), "the head after root {key} still follows successors");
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
    inner: rtdb_keys::register_media::RegisterMedia,
    crash: Arc<std::sync::Mutex<Crash>>,
    crashed: Arc<std::sync::atomic::AtomicBool>,
    /// Whether the key home writes this bucket second, so that a write here completes the key home's.
    last: bool,
}

impl Objects for CrashingBucket {
    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Condition,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        let crash = self.crash.lock().unwrap().clone();
        let refused = self.crashed.load(Ordering::SeqCst) || matches!(&crash, Crash::Before(ring) if path.contains(ring.as_str()));
        if refused {
            return Box::pin(async { Err(RegisterError::Failed("the pass crashed".into())) });
        }
        Box::pin(async move {
            let tag = self.inner.put_if(path, bytes, condition).await?;
            if self.last && matches!(&crash, Crash::After(ring) if path.contains(ring.as_str())) {
                self.crashed.store(true, Ordering::SeqCst);
            }
            Ok(tag)
        })
    }
}

impl Bucket for CrashingBucket {
    fn name(&self) -> &str { Bucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        self.inner.list(prefix)
    }
}

/// A cell whose key home crashes where the returned [`Crash`] says, and a way to recover it.
async fn crashing_cell() -> (Cell, Arc<std::sync::Mutex<Crash>>, Arc<std::sync::atomic::AtomicBool>) {
    let crash = Arc::new(std::sync::Mutex::new(Crash::Never));
    let crashed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let bucket = |name: &str| -> Arc<dyn Bucket> {
        Arc::new(CrashingBucket {
            inner: rtdb_keys::register_media::RegisterMedia::memory(name), crash: Arc::clone(&crash), crashed: Arc::clone(&crashed), last: name == "secondary",
        })
    };
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", bucket("primary"), bucket("secondary"), keyhome::KeyRuntime::host()).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
    let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
    (Cell::with_keyrings(Arc::new(UnitKeyrings::new(lineages))), crash, crashed)
}

/// A key-home bucket that holds its next write once armed, so that a test acts in the middle of a pass.
struct HeldBucket {
    inner: rtdb_keys::register_media::RegisterMedia,
    hold: Arc<Hold>,
}

#[derive(Default)]
struct Hold {
    armed: std::sync::atomic::AtomicBool,
    reached: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

impl Objects for HeldBucket {
    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Condition,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move {
            if self.hold.armed.swap(false, Ordering::SeqCst) {
                self.hold.reached.notify_one();
                self.hold.resume.notified().await;
            }
            self.inner.put_if(path, bytes, condition).await
        })
    }
}

impl Bucket for HeldBucket {
    fn name(&self) -> &str { Bucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        self.inner.list(prefix)
    }
}

/// `CHILD` is born on `DATABASE`'s root from before the erase, or else on its newest, while the pass holds its claim: after
/// the pass read its scope and before it walks. `found` is what earlier passes recorded. Answers what the pass did, with the
/// erase's position.
async fn fork_in_the_middle_of_a_pass(
    before_the_erase: bool, found: &[rtdb_erasure::progress::EraseProgress],
) -> (Cell, u64, Result<BTreeMap<u64, rtdb_erasure::EraseOutcome>>) {
    let hold = Arc::new(Hold::default());
    let bucket = |name: &str| -> Arc<dyn Bucket> {
        Arc::new(HeldBucket { inner: rtdb_keys::register_media::RegisterMedia::memory(name), hold: Arc::clone(&hold) })
    };
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", bucket("primary"), bucket("secondary"), keyhome::KeyRuntime::host()).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
    let cell = Cell::with_keyrings(Arc::new(UnitKeyrings::new(Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms)))));
    cell.at(1_000);
    cell.create(DATABASE).await;
    let parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let old = parent.retained_root(None).await.unwrap();
    // A member besides the issuer makes the pass record its claim before it walks.
    cell.child_for(SIBLING, DATABASE, old.0, old.1).await;
    let forked = async |root: (u64, [u8; 32])| {
        rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, Some(root)).await.unwrap();
    };
    if before_the_erase { forked(old).await; }
    cell.at(2_000);
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    let new = parent.retained_root(None).await.unwrap();
    if !before_the_erase { forked(new).await; }
    let (at, root) = if before_the_erase { old } else { new };

    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    if !found.is_empty() {
        let keys = Arc::new(rtdb_keys::keyrings::PublicationKeys::new(Arc::clone(cell.storage.units().keys()), rtdb_keys::names::LineageId(*DATABASE.as_bytes())));
        let raw: Arc<UnitStore> = cell.store.clone();
        let sealing = cell.storage.units().sealing(Arc::clone(&keys), rtdb_unit_store::publication::UploadTag::erase_job(raw, DATABASE, position));
        let records = rtdb_erasure::progress::EraseProgressRecords::new(sealing.as_ref(), "test");
        for fact in found { records.write(DATABASE, position, fact).await.unwrap(); }
        keys.publish().await.unwrap();
    }

    let storage = cell.erasure();
    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    hold.armed.store(true, Ordering::SeqCst);
    let (outcomes, ()) = tokio::join!(collector.run_erasures(DATABASE), async {
        hold.reached.notified().await;
        cell.child(DATABASE, at, root).await;
        hold.resume.notify_one();
    });
    (cell, position, outcomes)
}

#[tokio::test]
async fn a_fork_born_during_a_pass_on_a_root_from_before_the_erase_leaves_it_to_the_next_pass() {
    let (cell, position, outcomes) = fork_in_the_middle_of_a_pass(true, &[]).await;
    assert_eq!(outcomes.unwrap_err().code, rtdb_erasure::errors::ERASE_AUDIT_UNFINISHED);
    let units = cell.units();
    let progress = rtdb_erasure::progress::EraseProgressRecords::new(units.as_ref(), "test");
    let evidence = progress.evidence(DATABASE, position).await.unwrap();
    assert!(evidence.audits.passed_at().is_none() && evidence.covered.is_empty(), "no settlement while a member was never walked");
    assert!(evidence.walks.contains_key(&DATABASE) && !evidence.walks.contains_key(&CHILD));

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert!(progress.evidence(DATABASE, position).await.unwrap().covered.contains_key(&CHILD));
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
}

/// An earlier pass walked `DATABASE` while it had published nothing, so the walk names each later root clean. A failed audit
/// since then says that one of them was not.
#[tokio::test]
async fn a_fork_born_after_a_failed_audit_is_not_proved_by_a_walk_from_before_it() {
    use rtdb_erasure::progress::EraseProgress;

    let walked = EraseProgress::Walked {
        db: *DATABASE.as_bytes(), newest: None, held: BTreeSet::new(), knew: BTreeSet::new(), answers: BTreeSet::new(),
    };
    let failed = EraseProgress::AuditFailed { pass: [2; 16], family_mask_digest: [7; 32] };
    let (cell, position, outcomes) = fork_in_the_middle_of_a_pass(true, &[walked, failed]).await;
    assert_eq!(outcomes.unwrap_err().code, rtdb_erasure::errors::ERASE_AUDIT_UNFINISHED);
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
}

#[tokio::test]
async fn a_fork_born_during_a_pass_on_a_root_past_the_erase_does_not_delay_it() {
    let (cell, position, outcomes) = fork_in_the_middle_of_a_pass(false, &[]).await;
    let outcome = outcomes.unwrap().remove(&position).unwrap();
    assert!(!outcome.reached.contains(&CHILD), "the pass read its scope before the birth: {outcome:?}");
    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    assert!(evidence.covered.contains_key(&DATABASE), "the pass settled");
    assert!(evidence.walks[&CHILD].iter().all(|walk| walk.newest.is_none() && walk.held.is_empty()), "the fork's own forks need no walk either");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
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
    cell.erase(&writer, erase(2, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    (writer, data)
}

fn ring_name(object: &Stored) -> String {
    object.seal.ring().keyring.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Runs the erase of row 1, which `files` files of the database hold, while each patch takes `each` to store. Answers how long
/// the pass took by keeper time, and how much of its lease the attempt that swapped had left at the end.
async fn erased_through_a_slow_store(files: u8, each: std::time::Duration) -> (std::time::Duration, std::time::Duration) {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    for key in 1..=files {
        writer.transact(put(key, 1, "erased")).await.unwrap();
        writer.transact(put(key + files, i64::from(key) + 1, "kept")).await.unwrap();
        writer.retained_root(None).await.unwrap();
    }
    assert_eq!(published_data(&writer).await.len(), usize::from(files), "each flush wrote a file");
    cell.at(2_000);
    cell.erase(&writer, erase(2 * files + 1, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];

    let patches = rtdb_blob::key::ObjectKey::new(format!("data/test/patches/{}", DATABASE.simple())).unwrap();
    let slow = cell.slow_creates(rtdb_unit_store::unit_name::stored_key(&patches).unwrap().as_str(), each);
    let before = cell.time.load(Ordering::SeqCst);
    let outcome = Collector::over(&slow, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, u64::from(files), "the kept rows read through the successors");

    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    let after = cell.time.load(Ordering::SeqCst);
    let [intent] = evidence.attempts.values().collect::<Vec<_>>()[..] else { panic!("only the attempt that swapped announced its rings: {:?}", evidence.attempts) };
    let left = i64::try_from(intent.send_until.get()).unwrap() - after;
    (std::time::Duration::from_micros(u64::try_from(after - before).unwrap()), std::time::Duration::from_micros(u64::try_from(left).unwrap()))
}

#[tokio::test]
async fn a_rewrite_that_takes_longer_than_its_lease_moves_the_end_and_needs_one_attempt() {
    let minutes = |minutes: u64| std::time::Duration::from_secs(60 * minutes);
    let (took, left) = erased_through_a_slow_store(8, minutes(3)).await;
    assert!(took > minutes(15), "the rewrite outlasted its first end: {took:?}");
    assert!(left <= minutes(15), "a second attempt would have the long lease: {left:?}");
}

#[tokio::test]
async fn a_file_that_takes_longer_than_the_lease_goes_through_in_the_second_attempt() {
    let minutes = |minutes: u64| std::time::Duration::from_secs(60 * minutes);
    let (took, left) = erased_through_a_slow_store(1, minutes(16)).await;
    assert!(took >= minutes(32), "each attempt stored its own patch: {took:?}");
    assert!(left > minutes(180), "the second attempt has four hours: {left:?}");
}

#[tokio::test]
async fn a_pass_that_crashes_after_publishing_its_patch_and_before_its_swap_leaves_every_page_open_and_a_rerun_completes() {
    let (cell, crash, _) = crashing_cell().await;
    let (_writer, data) = erased_from_a_small_file(&cell).await;
    *crash.lock().unwrap() = Crash::Before(ring_name(&data));

    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the swap on the original's keyring does not land");
    assert!(opening_pages(&cell, &data).await.iter().all(|opens| *opens), "no page is punctured without its swap");
    assert!(cell.keyrings.primary_keyring(&data.key, data.seal).await.unwrap().object_successors(data.pages).is_empty(),
        "and no successor is named without its puncture");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the kept rows read from the original");

    *crash.lock().unwrap() = Crash::Never;
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(opening_pages(&cell, &data).await.iter().filter(|opens| !**opens).count(), 1, "the rerun punctured the reached page");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the kept rows read through the successor");
}

#[tokio::test]
async fn a_pass_that_crashes_after_its_swap_leaves_no_page_without_its_successor_and_a_rerun_completes() {
    let (cell, crash, crashed) = crashing_cell().await;
    let (_writer, data) = erased_from_a_small_file(&cell).await;
    *crash.lock().unwrap() = Crash::After(ring_name(&data));

    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the pass stops once its swap has landed");
    assert!(crashed.load(Ordering::SeqCst), "the swap on the original's keyring landed");
    assert_eq!(opening_pages(&cell, &data).await.iter().filter(|opens| !**opens).count(), 1, "the swap punctured the reached page");
    assert!(!cell.keyrings.primary_keyring(&data.key, data.seal).await.unwrap().object_successors(data.pages).is_empty(),
        "in the same swap that named its successor");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the kept rows read through the successor");

    *crash.lock().unwrap() = Crash::Never;
    crashed.store(false, Ordering::SeqCst);
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let audit = ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(audit, EraseAudit::default(), "nothing erased reads after the rerun");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2);
}

/// [`erase`] of row `id` by itself, under a request key of its own.
fn erase_alone(id: i64) -> GuardedWrite {
    let mut write = erase(1, id);
    write.key = rtdb_domain::retry_identity::RetryIdentity::perpetual((u128::MAX - u128::try_from(id).unwrap()).to_be_bytes()).unwrap();
    write
}

/// The metadata object of the only file that `db`'s root publishes for the table, as it published it.
async fn published_metadata(db: &WriterHandle) -> Stored {
    let catalog = db.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let tries = catalog.tries(&table()).await.unwrap();
    let [file] = tries.files() else { panic!("one file") };
    stored(file.descriptor.metadata.as_ref().unwrap())
}

/// Erases each row of `ids` by an erase of its own, all in one file, and runs one pass over them.
async fn erase_each(cell: &Cell, writer: &WriterHandle, database: Uuid, ids: std::ops::RangeInclusive<i64>) {
    for id in ids { cell.erase(writer, erase_alone(id)).await.unwrap(); }
    writer.retained_root(None).await.unwrap();
    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(database)).run_erasures(database).await.unwrap();
    assert!(outcomes.values().all(|outcome| outcome.audit.as_ref().is_none_or(|audit| *audit == EraseAudit::default())), "{outcomes:?}");
}

/// How many successors the metadata object `file` was published with holds now, in any scope.
async fn first_links(cell: &Cell, metadata: &Stored) -> usize {
    cell.keyrings.primary_keyring(&metadata.key, metadata.seal).await.unwrap().successors(0).count()
}

/// No job rewrites the file here, so only the erases' own path keeps its chain of successors short. The 65th erase is the
/// one that a reader refused before.
#[tokio::test]
async fn hundreds_of_erases_in_one_file_leave_it_readable_and_erasable_without_any_rewrite() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=400)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let metadata = published_metadata(&writer).await;
    cell.at(2_000);
    let mut erased = 0;
    for through in [31, 32, 33, 63, 64, 65, 66, 96, 128, 160, 192, 224, 256, 288, 320] {
        erase_each(&cell, &writer, DATABASE, erased + 1..=through).await;
        erased = through;
        assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, u64::try_from(400 - erased).unwrap(), "after {erased} erases");
        assert!(first_links(&cell, &metadata).await <= 2, "one link to the end and the first one");
    }
    let audits = ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap();
    assert!(audits.values().all(|audit| *audit == EraseAudit::default()), "every one of the {erased} erases holds: {audits:?}");
}

/// The child's chain takes a link from every erase of either database. Neither may end the other's view.
#[tokio::test]
async fn a_parent_and_its_fork_that_erase_in_turn_in_one_shared_file_both_keep_their_views() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=200)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    for round in 1..=40_i64 {
        erase_each(&cell, &parent, DATABASE, round..=round).await;
        erase_each(&cell, &child, CHILD, 100 + round..=100 + round).await;
    }
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 160, "the parent lost only its own rows");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 120, "the child lost its own and the parent's");
}

#[tokio::test]
async fn a_pass_that_crashes_before_or_after_its_fold_leaves_every_view_as_it_was_and_a_rerun_completes() {
    for landed in [false, true] {
        let (cell, crash, crashed) = crashing_cell().await;
        cell.at(1_000);
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        writer.transact(put_many(1, 1..=100)).await.unwrap();
        writer.retained_root(None).await.unwrap();
        let (metadata, data) = (published_metadata(&writer).await, published_data(&writer).await.remove(0));
        cell.at(2_000);
        erase_each(&cell, &writer, DATABASE, 1..=32).await;
        assert_eq!(first_links(&cell, &metadata).await, 1, "a chain of 32 links is not folded before the next erase");

        cell.erase(&writer, erase_alone(33)).await.unwrap();
        writer.retained_root(None).await.unwrap();
        // The erase itself links from the end of the chain, so the first write to this keyring is the fold. A flush seals the
        // data and the metadata of a file under one keyring, so that write folds both.
        let ring = ring_name(&metadata);
        assert_eq!(ring, ring_name(&data));
        *crash.lock().unwrap() = if landed { Crash::After(ring) } else { Crash::Before(ring) };
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.expect_err("the pass stops at its fold");
        assert_eq!(first_links(&cell, &metadata).await, if landed { 2 } else { 1 });
        assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 67, "every kept row still reads");

        *crash.lock().unwrap() = Crash::Never;
        crashed.store(false, Ordering::SeqCst);
        erase_each(&cell, &writer, DATABASE, 34..=70).await;
        assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 30);
        let audits = ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap();
        assert!(audits.values().all(|audit| *audit == EraseAudit::default()), "{audits:?}");
    }
}

/// A recovery-region key-home bucket that refuses every write to one keyring while `refusing` is set, as a recovery
/// region out of reach for that keyring's follow.
struct RecoveryRefusing {
    inner: rtdb_keys::register_media::RegisterMedia,
    ring: Arc<std::sync::Mutex<Option<String>>>,
}

impl Objects for RecoveryRefusing {
    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Condition,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        if self.ring.lock().unwrap().as_deref().is_some_and(|ring| path.contains(ring)) {
            return Box::pin(async { Err(RegisterError::Busy) });
        }
        self.inner.put_if(path, bytes, condition)
    }
}

impl Bucket for RecoveryRefusing {
    fn name(&self) -> &str { Bucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        self.inner.list(prefix)
    }
}

#[tokio::test]
async fn an_erase_whose_puncture_reached_only_the_serving_region_stays_pending_until_the_recovery_copy_holds_it() {
    let refused = Arc::new(std::sync::Mutex::new(None));
    let primary = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("primary"));
    let secondary = Arc::new(RecoveryRefusing { inner: rtdb_keys::register_media::RegisterMedia::memory("secondary"), ring: Arc::clone(&refused) });
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary.clone(), secondary.clone(), keyhome::KeyRuntime::host()).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
    let cell = Cell::with_keyrings(Arc::new(UnitKeyrings::new(Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms)))));
    let (_writer, data) = erased_from_a_small_file(&cell).await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let ring = ring_name(&data);
    let path = |ring: &str| format!("keys/test/keyrings/{}/{ring}", data.seal.ring().lineage.0.iter().map(|byte| format!("{byte:02x}")).collect::<String>());
    let copy = async |bucket: &dyn Bucket| bucket.get(&path(&ring)).await.unwrap().map(|(bytes, _)| bytes);
    let evidence = async || rtdb_erasure::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    *refused.lock().unwrap() = Some(ring.clone());

    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await
        .expect_err("the swap lands in the serving region and not in the recovery region");
    assert_eq!(opening_pages(&cell, &data).await.iter().filter(|opens| !**opens).count(), 1, "the serving region holds the puncture");
    assert_ne!(copy(primary.as_ref()).await, copy(&secondary.inner).await, "the recovery region still holds the keyring from before it");
    let first = evidence().await;
    assert!(first.keyrings.contains(&data.seal.ring()), "the pass recorded the keyring before its swap");
    assert!(!first.recovery_settled(), "the erase is pending");

    let behind = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await
        .expect_err("a rerun finds the puncture already made and the recovery region still out of reach");
    assert_eq!(behind.code.name, "rtdb.multi/erase-recovery-behind", "{behind:?}");
    let covered = evidence().await;
    assert!(covered.covered.contains_key(&DATABASE), "the serving region's purge is done");
    assert!(!covered.recovery_settled(), "and the erase is still pending, never purged early");
    assert_ne!(copy(primary.as_ref()).await, copy(&secondary.inner).await);

    *refused.lock().unwrap() = None;
    // Closing the old generation works even with time left on the upload lease.
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert_eq!(copy(primary.as_ref()).await, copy(&secondary.inner).await, "the recovery region holds the puncture");
    assert!(evidence().await.recovery_settled(), "and only now is the erase purged");
}

/// A serving-region key-home bucket that answers nothing while `out` is set, as a serving region out of reach.
struct ServingOutage {
    inner: rtdb_keys::register_media::RegisterMedia,
    out: std::sync::atomic::AtomicBool,
}

impl ServingOutage {
    fn reached(&self) -> std::result::Result<(), RegisterError> {
        if self.out.load(Ordering::SeqCst) { Err(RegisterError::Busy) } else { Ok(()) }
    }
}

impl Objects for ServingOutage {
    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        Box::pin(async move { self.reached()?; self.inner.get(path).await })
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Condition,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move { self.reached()?; self.inner.put_if(path, bytes, condition).await })
    }
}

impl Bucket for ServingOutage {
    fn name(&self) -> &str { Bucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        Box::pin(async move { self.reached()?; self.inner.list(prefix).await })
    }
}

/// An erase landed in the serving region alone, and then the serving region went out of reach. The recovery region's
/// keyring names no patch, so a pass that decided from it would take the live patch for unreachable. Collection and the
/// erase job wait instead, and the erase settles once both regions answer.
#[tokio::test]
async fn an_outage_over_a_lagging_recovery_copy_keeps_the_patch_and_the_erase_owed_until_the_serving_region_returns() {
    use rtdb_keys::keyrings::KeyringRead;
    use rtdb_value::error::{BusyKind, Kind};
    let refused = Arc::new(std::sync::Mutex::new(None));
    let primary = Arc::new(ServingOutage { inner: rtdb_keys::register_media::RegisterMedia::memory("primary"), out: Default::default() });
    let secondary = Arc::new(RecoveryRefusing { inner: rtdb_keys::register_media::RegisterMedia::memory("secondary"), ring: Arc::clone(&refused) });
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary.clone(), secondary, keyhome::KeyRuntime::host()).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
    let cell = Cell::with_keyrings(Arc::new(UnitKeyrings::new(Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms)))));
    let (_writer, data) = erased_from_a_small_file(&cell).await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let evidence = async || rtdb_erasure::progress::EraseProgressRecords::new(cell.units().as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    let collect = async || Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await;
    *refused.lock().unwrap() = Some(ring_name(&data));
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await
        .expect_err("the swap lands in the serving region and not in the recovery region");
    let written = patches(&cell, DATABASE).await;
    assert!(written > 0, "the erase wrote its patches");

    primary.out.store(true, Ordering::SeqCst);
    let lineage = [*DATABASE.as_bytes()];
    assert!(cell.keyrings.page_successors(&data.key, data.seal, data.pages, &lineage, KeyringRead::Fresh).await.unwrap().is_empty(),
        "a reader is served the copy that names no patch");
    assert!(collect().await.is_err(), "collection cannot tell what the erase reaches");
    let owed = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await
        .expect_err("the erase job cannot tell what it already patched");
    assert!(owed.is(&Kind::Busy(BusyKind::Busy)), "the pass is owed again, not failed for good: {owed:?}");
    assert_eq!(patches(&cell, DATABASE).await, written, "no patch left while the primary could not name it");
    assert!(!evidence().await.recovery_settled(), "the erase is pending");

    primary.out.store(false, Ordering::SeqCst);
    *refused.lock().unwrap() = None;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(evidence().await.recovery_settled(), "the same erase settles once both regions hold it");
    collect().await.unwrap();
    assert!(patches(&cell, DATABASE).await > 0, "a successor of a reachable file keeps its patch");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the kept rows read through it");
}

fn put_ids(key: u8, ids: &[EntityId]) -> GuardedWrite {
    let rows = ids.iter().map(|id| Row {
        id: id.clone(),
        valid: None,
        cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8("kept".into())))]),
    }).collect();
    request(key, RowEffect::Put { table: table(), rows, if_absent: false })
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
        writer.transact(request(2, RowEffect::Erase { table: table(), ids: matching.clone(), permit_digest: None })).await.unwrap();
        writer.retained_root(None).await.unwrap();
        assert_eq!(visible_docs(&writer).await, 1, "{kind}: only the row the erase left reads");

        let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
        assert_eq!(outcome.audit, Some(EraseAudit::default()), "{kind}: {outcome:?}");
        assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1, "{kind}: the kept row reads through the successor");
    }
}

#[tokio::test]
async fn unborn_fork_disposal_keeps_the_tag_and_refuses_a_late_staging_write() {
    use rtdb_log::{ended::LogEnded, unborn::RetireUnborn};
    use rtdb_store::register::Db;
    use rtdb_unit_store::publication::UploadTag;
    use rtdb_unit_store::publication::claims::Claimant;
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::unit_name::UnitName;

    use rtdb_erasure::DisposalProgress;

    let cell = Cell::new();
    let staged = cell.erasure().fork_staging(Db(CHILD)).unwrap();
    let attempt = Uuid::from_u128(42);
    let writer = staged.start(staged.prepare(attempt, 50).await.unwrap()).await.unwrap();
    let scope = rtdb_log::memory::named("cell", "pool");
    let retirement = RetireUnborn {
        child: scope.db(CHILD),
        feed_key: ReservedFeedKey::new(CHILD.as_bytes().to_vec()).unwrap(),
        reservation: [1; 32],
        decision: [2; 32],
    };
    let store = cell.storage.store().as_ref();
    let collection = CollectionRecords::new(store);
    let object = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/fork-staging-regression", CHILD.simple())).unwrap();
    collection.claim(CHILD, Claimant::WriterEpoch { epoch: WriterEpoch(0), projected: Version(0), expires: 0 }, None, object.clone()).await.unwrap();

    let erasure = cell.erasure();
    let collector = Collector::over(&erasure, cell.keeper_time(DATABASE));
    let reclamation = Reclamation::over(&erasure, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    collector.dispose(&cell.key_retirement, &cell.logs.observer(CHILD), LogEnded::retired_unborn(&retirement, &retirement.clone().receipt()).unwrap()).await.unwrap();
    assert!(matches!(reclamation.collect_disposed(&cell.logs.observer(CHILD)).await.unwrap(), DisposalProgress::Remaining { .. }));
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    let units = store.with_fork_staging(writer.clone());
    let uploads = UploadTag::writer(Arc::new(units.clone()), CHILD, WriterEpoch::GENESIS);
    let (keys, sealing) = units.confined_to(rtdb_keys::names::LineageId(CHILD.into_bytes())).publication(uploads);
    let refused = sealing.put_unit(&UnitName::new(object.clone()).unwrap(), &rtdb_value::page_layout::FIXED,
        bytes::Bytes::from_static(b"delayed staging object")).await.map(drop).unwrap_err();
    assert_eq!(rtdb_value::error::Anomaly::from(refused).code, rtdb_unit_store::errors::CLAIMS_CLOSED);
    drop(keys);
    assert!(matches!(reclamation.collect_disposed(&cell.logs.observer(CHILD)).await.unwrap(), DisposalProgress::Remaining { .. }));
    assert!(!cell.stored(&object).await);
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    drop(writer);
    staged.close_expired(attempt, 51).await.unwrap();
    staged.drain(attempt, store).await.unwrap();
    assert!(matches!(reclamation.collect_disposed(&cell.logs.observer(CHILD)).await.unwrap(), DisposalProgress::Gone(_)));
    assert!(collection.claims(CHILD).await.unwrap().is_empty());
    assert!(!cell.stored(&object).await);
}

const TERMINAL_RETENTION_SECONDS: u64 = 35 * 86_400;
const TERMINAL_RETENTION_UNTIL: Timestamp = Timestamp(35 * 86_400_000_000 + 3_000);

async fn retained_end(
    cell: &Cell, db: Uuid, until: Timestamp,
) -> (rtdb_log::PoolLog, rtdb_store::register::RegisterStore, rtdb_store::register::Cell, logkeeper_contract::Versioned<logkeeper_contract::Head>) {
    use logkeeper_contract::{Ending, Next};
    use rtdb_value::coord::TerminalCut;
    use rtdb_log::{ended::LogEnded, terminal_register::{ScopedTerminalRecord, TerminalDecision, TerminalRecord, TerminalRegisters, fixture_decisions}};
    use rtdb_store::register::{CasOutcome, Cell as CellName, Db, Pool};

    let scope = super::cell_logs::CellLogs::scope();
    let pool = rtdb_log::PoolLog::new(Arc::new(cell.logs.handle(1)), cell.logs.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone())
        .with_own_keepers(cell.logs.own_keepers());
    let log = pool.database(db);
    let parked = log.head().await.unwrap();
    let through = parked.value.recorded();
    let decision = TerminalDecision {
        retain_for: TERMINAL_RETENTION_SECONDS,
        ..TerminalDecision::successor(Db(OTHER), TerminalCut { position: through.0, time_micros: None }, [7; 32])
    };
    let end = Next::End(Ending::Closed { expected_end: through, memo: decision.memo().unwrap().encode().into_bytes() });
    let ended = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.log_ref(), parked.version, end)).await.unwrap().into_head();
    let registers = rtdb_store::register::RegisterStore::in_memory();
    let cell_name = CellName::new(scope.cell.as_str());
    let key = TerminalRegisters::terminal_key(&cell_name, Db(db)).unwrap();
    let sealed = ScopedTerminalRecord {
        pool: Pool::new(scope.pool.name.as_str()), name: "orders".to_owned(), record: TerminalRecord::Sealed(decision.clone()), retain_until: Some(until),
    };
    let CasOutcome::Applied(tag) = fixture_decisions(&registers).create(&key, &sealed).await.unwrap() else {
        panic!("the terminal record fixture must be vacant");
    };
    assert!(LogEnded::read(&registers, &cell_name, db, &ended).await.is_err());
    let dropped = ScopedTerminalRecord { record: TerminalRecord::Dropped(decision), ..sealed };
    assert!(matches!(fixture_decisions(&registers).cas(rtdb_store::register::Expected::held(&tag), &dropped).await.unwrap(), CasOutcome::Applied(_)));
    (pool, registers, cell_name, ended)
}

#[tokio::test]
async fn terminal_retention_preserves_a_new_forks_pages_after_the_parents_hold_expires() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_log::ended::LogEnded;

    #[derive(Default)]
    struct RewriteDues(std::sync::Mutex<Vec<rtdb_erasure::RewriteCondemned>>);

    #[async_trait::async_trait]
    impl rtdb_erasure::EraseFollowUpDues for RewriteDues {
        async fn arm_rewrite(&self, work: rtdb_erasure::RewriteCondemned) -> rtdb_value::error::Result<()> {
            self.0.lock().unwrap().push(work);
            Ok(())
        }

        async fn arm_frames(&self, _: rtdb_erasure::DestroyFrames) -> rtdb_value::error::Result<()> { Ok(()) }
    }

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let [original]: [Stored; 1] = published_data(&parent).await.try_into().ok().unwrap();
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    let parked = parent.park_cold().await.unwrap();
    parent.seal_parked(parked).await.unwrap();
    let until = TERMINAL_RETENTION_UNTIL;
    let (pool, registers, cell_name, head) = retained_end(&cell, DATABASE, until).await;
    let ended = LogEnded::read(&registers, &cell_name, DATABASE, &head).await.unwrap();
    let dues = Arc::new(RewriteDues::default());
    let collector = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_follow_ups(dues.clone());
    cell.set_keeper_interval(3_000, 3_001);
    let mut parent = cell.storage.reader_database(DATABASE).await.unwrap();
    let origin = parent.cold_fork_point(CHILD, ForkFrom::Head).await.unwrap();
    cell.child(DATABASE, origin.point.at, origin.point.root).await;
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge(&pool.database(DATABASE), CHILD).await.unwrap();
    let (position, erase) = collector.run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    assert!(erase.punctured > 0);
    assert!(erase.reached.contains(&CHILD));
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
    assert_eq!(LogEnded::read(&registers, &cell_name, DATABASE, &head).await.unwrap().retain_until(), Some(until));
    assert_eq!(collector.dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap_err().code.name, "rtdb.multi/disposal-retained");

    let [due]: [rtdb_erasure::RewriteCondemned; 1] = dues.0.lock().unwrap().clone().try_into().unwrap();
    assert_eq!((due.issuer, due.reader, due.position), (DATABASE, CHILD, position));
    let erase_by = rtdb_erase_ledger::erase_ledger::entry(cell.store.as_ref(), "test", DATABASE, position).await.unwrap().erase_by;
    assert_eq!(due.due.0, erase_by.0 - rtdb_erasure::DEADLINE_MARGIN.as_micros() as i64);
    let due_at = due.due;
    assert!(collector.rewrite_condemned_owed(DATABASE, position, CHILD).await.unwrap());
    let incidents = cell.incidents.count(rtdb_erasure::incidents::REACHED_PAST_DEADLINE_TOTAL);
    cell.set_keeper_interval(due_at.0, due_at.0 + 1);
    let child = cell.writer(CHILD, 1).await;
    child.rewrite_inherited_files(&cell.jobs).await.unwrap();
    assert!(!collector.rewrite_condemned_owed(DATABASE, position, CHILD).await.unwrap());
    assert!(published_data(&child).await.iter().all(|file| file.key != original.key));
    assert_eq!(visible_docs(&child).await, 1);
    assert!(opening_pages(&cell, &original).await.contains(&false));

    cell.set_keeper_interval(until.0, until.0 + 1);
    collector.dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    assert!(cell.storage.disposed(DATABASE).await.unwrap());
    assert!(!cell.stored(&original.key).await);
    assert_eq!(cell.incidents.count(rtdb_erasure::incidents::REACHED_PAST_DEADLINE_TOTAL), incidents);
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
}

/// The frames of an erase that reached no file are still held by the open segment, then by its drop, then destroyed.
/// A second collector stands for a restart: it reads the same journal and the same progress record.
#[tokio::test]
async fn an_erase_reports_its_log_frames_destroyed_only_after_their_segment_is_dropped() {
    use rtdb_erasure::{FrameStanding, FramesHeld, progress::EraseProgressRecords};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let entry = rtdb_erase_ledger::erase_ledger::entry(cell.store.as_ref(), "test", DATABASE, position).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let recorded = || async {
        EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(DATABASE, position).await.unwrap().frames_destroyed(DATABASE)
    };

    let FrameStanding::Owed { held, late, erase_by, .. } = collector().review_frames(&log, DATABASE, position).await.unwrap() else {
        panic!("the open segment still holds the erased frames");
    };
    assert_eq!((held, late, erase_by), (FramesHeld::OpenSegment, false, entry.erase_by));
    assert!(!recorded().await);
    let found = || async {
        EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(DATABASE, position).await.unwrap().frames_held(DATABASE)
    };
    let first = found().await.expect("the review records what holds the frames");
    assert_eq!(first.1, FramesHeld::OpenSegment);
    cell.advance_by(1_000_000);
    collector().review_frames(&log, DATABASE, position).await.unwrap();
    assert_eq!(found().await, Some(first), "an unchanged finding keeps its first time");

    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    cell.advance_by(100_000_000_000);
    assert_eq!(collector().review_frames(&log, DATABASE, position).await.unwrap(), FrameStanding::Settled);
    assert!(recorded().await);
    assert_eq!(found().await, None, "destruction ends the hold");
    assert_eq!(collector().review_frames(&log, DATABASE, position).await.unwrap(), FrameStanding::Settled);
}

/// Erases every version that carries `unit` from `database`, through the writer that serves it.
async fn erase_unit(cell: &Cell, writer: &mut WriterHandle, database: Uuid, unit: &[u8]) {
    erase_unit_as(cell, writer, database, unit, 9).await;
}

/// [`erase_unit`] under a retry key of its own, for a test that erases more than once.
async fn erase_unit_as(cell: &Cell, writer: &mut WriterHandle, database: Uuid, unit: &[u8], retry: u8) {
    let epoch = cell.logs.observer(database).observe_head().await.unwrap().writer_epoch.0;
    let submit = rtdb_typed::submit::Submit {
        database_id: rtdb_catalog::page_names::database_id(database).0,
        retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([retry; 16]).unwrap(),
        guards: vec![],
        ops: vec![rtdb_typed::submit::Mutation::Erase(rtdb_typed::submit::EraseUnits {
            units: BTreeSet::from([unit.to_vec()]),
            permit: [7; 32],
            hold: None,
            requested_at: None,
        })],
        alternative: None,
        within: None,
        fence_lineage: None, blinding: None,
    };
    loop {
        match writer.adapter_submit(epoch, [4; 32], submit.clone(), None, rtdb_domain::scope::DecisionScope::unrestricted()).await {
            Err(pending) if pending.code == rtdb_tx::errors::ERASE_STAMP_PENDING => cell.wait_out(&pending),
            answered => { answered.unwrap(); return; }
        }
    }
}

/// A member's clock can lead the issuer's, so it can publish a root past the erase's time, roll, and commit frames that
/// carry the closed unit before it learns of the erase. The drop of the segment below that root is no evidence for them.
#[tokio::test]
async fn a_member_that_wrote_before_it_resolved_a_unit_erase_keeps_its_log_line_owed() {
    use rtdb_erasure::{FrameStanding, FramesHeld, progress::EraseProgressRecords};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;

    // The child's clock leads: its first segment ends at a root past the erase's time and its second one is open.
    cell.at(5_000);
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(put(2, 2, "first segment")).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    drop(child);
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(put(3, 3, "second segment")).await.unwrap();

    cell.at(2_000);
    erase_unit(&cell, &mut parent, DATABASE, &[0x11; 16]).await;
    parent.retained_root(None).await.unwrap();
    let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, outcome) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    assert!(outcome.reached.contains(&CHILD));
    let entry = rtdb_erase_ledger::erase_ledger::entry(cell.store.as_ref(), "test", DATABASE, position).await.unwrap();
    assert!(entry.t_e.0 < 5_000, "the child's first root is past the erase");

    let log = cell.logs.observer(CHILD);
    cell.advance_by(60_000_000);
    let FrameStanding::Owed { held, .. } = collector().review_frames(&log, DATABASE, position).await.unwrap() else {
        panic!("the open segment was written before the child resolved the erase");
    };
    assert_eq!(held, FramesHeld::Unpublished);
    let evidence = EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    assert!(!evidence.frames_destroyed(CHILD));

    child.refresh().await.unwrap();
    child.transact(put(4, 4, "after the erase resolved")).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    cell.advance_by(100_000_000_000);
    assert_eq!(collector().review_frames(&log, DATABASE, position).await.unwrap(), FrameStanding::Settled);
}

/// The receipt waits for the record of the puncture in the member's log. Its writer finds that debt by the marker of the pass,
/// which is lost here before the writer parks. The review of the destroyed frames writes it again and asks for a wake.
#[tokio::test]
async fn a_lost_puncture_marker_is_written_again_and_one_wake_logs_the_puncture() {
    use rtdb_erase_ledger::erase_ledger::{LoggingDatabase, unlogged_punctures};
    use rtdb_erasure::{FrameStanding, FramesHeld};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, outcome) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    assert!(outcome.punctured > 0, "{outcome:?}");
    let owed = async || unlogged_punctures(cell.units().as_ref(), "test", DATABASE, LoggingDatabase(DATABASE)).await.unwrap();
    assert!(owed().await.contains(position));
    let marker = format!("data/test/erase-ledger/punctured/{}/{position:016x}", DATABASE.simple());
    cell.lose(&rtdb_blob::key::ObjectKey::new(marker).unwrap()).await;
    assert!(owed().await.is_empty(), "no writer can know of it");

    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    drop(writer);
    cell.advance_by(100_000_000_000);
    let log = cell.logs.observer(DATABASE);
    let review = async || collector().review_frames(&log, DATABASE, position).await.unwrap();
    assert!(matches!(review().await, FrameStanding::Owed { held: FramesHeld::Unlogged, .. }));
    assert!(owed().await.contains(position), "the marker is back");
    assert!(collector().owes_puncture_record(DATABASE, position, DATABASE).await.unwrap());

    let mut woken = cell.writer(DATABASE, 1).await;
    let parked = woken.park_cold().await.unwrap();
    woken.seal_parked(parked).await.unwrap();
    assert!(owed().await.is_empty());
    assert_eq!(review().await, FrameStanding::Settled);
}

/// A parked member owes two erases. The root that one wake leaves shows both, so no review asks for a second wake.
#[tokio::test]
async fn one_wake_serves_every_erase_that_a_parked_member_owes() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(put(2, 2, "written before the erases")).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    drop(child);

    cell.at(2_000);
    erase_unit(&cell, &mut parent, DATABASE, &[0x11; 16]).await;
    cell.at(3_000);
    erase_unit_as(&cell, &mut parent, DATABASE, &[0x12; 16], 10).await;
    parent.retained_root(None).await.unwrap();
    let collector = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let positions: Vec<_> = collector.run_erasures(DATABASE).await.unwrap().into_iter().map(|(position, _)| position).collect();
    assert_eq!(positions.len(), 2);
    for &position in &positions {
        assert!(collector.awaits_writer(DATABASE, position, CHILD).await.unwrap(), "the child sleeps since before erase {position}");
        assert!(!collector.awaits_writer(DATABASE, position, DATABASE).await.unwrap(), "the issuer published past erase {position}");
    }
    // What the pool of a suspended member asks before it wakes it, when the issuer sits in another one.
    assert!(!collector.writer_due(CHILD).await.unwrap(), "the child's share has not started");
    cell.advance_by(14 * 3_600_000_000);
    assert!(collector.writer_due(CHILD).await.unwrap(), "every member's share starts within 13 hours");

    let mut child = cell.writer(CHILD, 1).await;
    child.refresh().await.unwrap();
    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    for &position in &positions {
        assert!(!collector.awaits_writer(DATABASE, position, CHILD).await.unwrap(), "the wake resolved erase {position}");
    }
    assert!(!collector.writer_due(CHILD).await.unwrap(), "one wake paid both erases");
}

/// Unrun. The birth root of a filtered fork keeps the fork's selection, which names rows. A fork that never woke wrote no
/// frame, yet the erase waits for it and asks for a wake. A fork that ended before it woke has no writer to come, so the
/// review destroys the key. No erase is settled while the selection opens.
#[tokio::test]
async fn an_erase_waits_for_the_selection_of_a_sleeping_filtered_fork_and_destroys_that_of_an_ended_one() {
    use rtdb_erasure::{FrameStanding, FramesHeld};
    use rtdb_fold_persisted::durable_roots::{put_birth_root, staged_selection::StagedSelection};
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom};
    use rtdb_history::{fork_scope::ForkScopeFilter, lineage::{Audience, AudienceSalt, BirthStatement}};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "kept")).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"person-17/").unwrap();
    for child in [CHILD, SIBLING] {
        let origin = parent.fork_root(child, ForkFrom::Head).await.unwrap();
        let cut = parent.confirmed_head().await.unwrap().cut();
        let terms = BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]));
        let birth = parent.filtered_birth(child, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut, None, terms).await.unwrap();
        put_birth_root(cell.store.as_ref(), child, &birth, None).await.unwrap();
        cell.logs.observer(child).create(birth.root).await.unwrap();
    }
    cell.at(2_000);
    erase_unit(&cell, &mut parent, DATABASE, &[0x11; 16]).await;
    parent.retained_root(None).await.unwrap();
    let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let opens = async |child| {
        let units = cell.units();
        StagedSelection::of(units.as_ref(), units.keys(), child).await.unwrap().unwrap().opens().await.unwrap()
    };
    let review = async |child| collector().review_frames(&cell.logs.observer(child), DATABASE, position).await.unwrap();

    let FrameStanding::Owed { held, .. } = review(CHILD).await else { panic!("the sleeping fork still opens its selection") };
    assert_eq!(held, FramesHeld::Unpublished);
    assert!(opens(CHILD).await, "the first writer of the fork needs it");
    assert!(collector().awaits_writer(DATABASE, position, CHILD).await.unwrap(), "one wake turns it into a record");

    cell.end(SIBLING).await;
    assert_eq!(review(SIBLING).await, FrameStanding::Settled);
    assert!(!opens(SIBLING).await, "the ended fork settled with its selection destroyed");

    let mut child = cell.writer(CHILD, 1).await;
    child.refresh().await.unwrap();
    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    drop(child);
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(put(2, 2, "after the wake")).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    cell.advance_by(100_000_000_000);
    assert_eq!(review(CHILD).await, FrameStanding::Settled);
    assert!(!opens(CHILD).await, "the record of the birth and the selection share one key");
}

/// C10-1: at the deadline margin a held frame raises an incident that names what holds it, and records no destruction.
#[tokio::test]
async fn frames_still_held_at_the_deadline_margin_raise_an_incident_and_stay_owed() {
    use rtdb_erasure::{Drive, FrameStanding, FramesHeld, progress::EraseProgressRecords};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let collector = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, _) = collector.run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let entry = rtdb_erase_ledger::erase_ledger::entry(cell.store.as_ref(), "test", DATABASE, position).await.unwrap();
    let margin = entry.erase_by.0 - rtdb_erasure::DEADLINE_MARGIN.as_micros() as i64;
    let log = cell.logs.observer(DATABASE);
    // The work starts at the member's instant, within 13 hours of the erase. A day before the incident everything is tried
    // again, and a review waits past neither, nor past the incident.
    let hours = |hours: i64| hours * 60 * 60 * 1_000_000;
    let (started, pressing) = (entry.t_e.0 + hours(13), margin - hours(24));
    for (now, driven, stop) in [
        (entry.t_e.0 + 1, Drive::Waits, started), (started, Drive::Unresolved, pressing),
        (pressing - 2_000_000, Drive::Unresolved, pressing), (pressing, Drive::Pressing, margin),
        (margin - 2_000_000, Drive::Pressing, margin),
    ] {
        cell.set_keeper_interval(now, now + 1);
        let FrameStanding::Owed { drive, late: false, review, .. } =
            collector.review_frames(&log, DATABASE, position).await.unwrap()
        else {
            panic!("the open segment holds the frames, and nothing is late yet");
        };
        assert!(drive == driven && review.0 <= stop, "at {now}: {drive:?}, {review:?}");
    }
    cell.set_keeper_interval(margin, margin + 1);

    let FrameStanding::Owed { held: FramesHeld::OpenSegment, late: true, erase_by, .. } =
        collector.review_frames(&log, DATABASE, position).await.unwrap()
    else {
        panic!("the open segment holds the frames at the margin");
    };
    let metric = rtdb_erasure::incidents::FRAMES_HELD_LATE_TOTAL;
    let raised = cell.incidents.count(metric);
    collector.raise_frames_held(DATABASE, position, DATABASE, erase_by, FramesHeld::OpenSegment, None).await;
    assert_eq!(cell.incidents.count(metric), raised + 1);
    let evidence = EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    assert!(!evidence.frames_destroyed(DATABASE));
}

/// F01-7, X08-1, X08-6: a root from before the erase keeps its census page, so the receipt's stored state stays owed while a
/// fork edge holds that root, and settles once collection deleted the page. A second collector stands for a restart.
#[tokio::test]
async fn an_erase_reports_its_stored_images_retired_only_after_the_older_census_is_deleted() {
    use rtdb_erasure::{ImageStanding, ImagesHeld, RootHolder, progress::EraseProgressRecords};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = writer.retained_root(None).await.unwrap();
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, Some((at, root))).await.unwrap();
    let prefix = rtdb_blob::key::ObjectKey::new("catalog").unwrap();
    let older = cell.store.list(Some(&prefix)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let log = cell.logs.observer(DATABASE);
    let recorded = || async {
        EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(DATABASE, position).await.unwrap().images_retired(DATABASE)
    };

    let ImageStanding::Owed { held, late: false, erase_by, .. } = collector().review_images(&log, DATABASE, position).await.unwrap() else {
        panic!("the fork edge still pins a root from before the erase");
    };
    assert_eq!(held, ImagesHeld::Root);
    let holders = collector().root_holders(DATABASE, DATABASE, position).await.unwrap();
    assert!(holders.contains(&RootHolder::ForkEdge { child: CHILD.simple().to_string() }), "{holders:?}");
    let alert = collector().raise_images_held(DATABASE, position, DATABASE, erase_by, held, None).await;
    assert!(alert.to_string().contains(&CHILD.simple().to_string()), "the alert names the fork: {alert}");
    assert!(!recorded().await);

    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge_attempt(&log, CHILD, Uuid::from_u128(1), rtdb_domain::lapse::WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(i64::MAX))).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    }
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
    assert!(recorded().await);
    let mut deleted = 0;
    for page in &older { deleted += usize::from(!cell.stored(&page.key).await); }
    assert!(deleted > 0, "the evidence follows the deletion of the older root's pages");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1);
}

/// F01-3, X08-2, X08-7: an upload no root names holds the evidence when its content can predate the erase, and a live
/// writer's upload from after the erase neither holds it nor is deleted.
#[tokio::test]
async fn an_unrooted_upload_holds_the_evidence_only_if_its_content_can_predate_the_erase() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::claims::Claimant;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
        .into_iter().next().unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    }

    let records = CollectionRecords::new(cell.store.as_ref());
    let epoch = records.registered_epoch(DATABASE).await.unwrap();
    let object = |name: &str| rtdb_blob::key::ObjectKey::new(format!("~objects/{}/{name}", DATABASE.simple())).unwrap();
    let (dirty, clean) = (object("before-the-erase"), object("after-the-erase"));
    for (key, projected) in [(&dirty, position - 1), (&clean, position)] {
        cell.plant(key, bytes::Bytes::from_static(b"upload")).await;
        records.claim(DATABASE, Claimant::WriterEpoch { epoch: WriterEpoch(epoch), projected: Version(projected), expires: 0 }, None, key.clone()).await.unwrap();
    }
    let review = || async { Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&log, DATABASE, position).await.unwrap() };
    assert!(matches!(review().await, ImageStanding::Owed { held: ImagesHeld::Upload, .. }));
    assert!(cell.stored(&dirty).await, "the review reports the hold and deletes nothing");

    let claims = records.claims(DATABASE).await.unwrap();
    records.release_claims(DATABASE, &claims[&dirty]).await.unwrap();
    assert_eq!(review().await, ImageStanding::Settled);
    assert!(cell.stored(&clean).await, "a live upload from after the erase survives the evidence");
}

/// A catalog page that no root, claim or retirement record names has no owner that would delete it, so it is reported.
#[tokio::test]
async fn an_unregistered_catalog_page_holds_the_evidence_of_an_erase() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
        .into_iter().next().unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    }
    let space: String = rtdb_catalog::page_names::database_id(DATABASE).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let stray = rtdb_blob::key::ObjectKey::new(format!("catalog/{space}/census-stray")).unwrap();
    cell.plant(&stray, bytes::Bytes::from_static(b"stray")).await;
    let collector = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let ImageStanding::Owed { held: ImagesHeld::Unregistered, erase_by, .. } = collector.review_images(&log, DATABASE, position).await.unwrap() else {
        panic!("the stray page is reported");
    };
    let metric = rtdb_erasure::incidents::IMAGES_HELD_LATE_TOTAL;
    let raised = cell.incidents.count(metric);
    collector.raise_images_held(DATABASE, position, DATABASE, erase_by, ImagesHeld::Unregistered, None).await;
    assert_eq!(cell.incidents.count(metric), raised + 1);
}

/// A recovery region in memory. A test can let it refuse the arrival of some copies, as a pass that stops there. An
/// empty copy is the tombstone that a removal leaves.
#[derive(Clone, Default)]
struct RecoveryRegion {
    copies: Arc<std::sync::Mutex<BTreeMap<rtdb_blob::key::ObjectKey, bytes::Bytes>>>,
    stops: Arc<std::sync::Mutex<Option<fn(&rtdb_blob::key::ObjectKey) -> bool>>>,
}

impl RecoveryRegion {
    fn copies(&self) -> BTreeMap<rtdb_blob::key::ObjectKey, bytes::Bytes> {
        self.copies.lock().unwrap().iter().filter(|(_, copy)| !copy.is_empty()).map(|(key, copy)| (key.clone(), copy.clone())).collect()
    }

    fn stop(&self, stops: Option<fn(&rtdb_blob::key::ObjectKey) -> bool>) { *self.stops.lock().unwrap() = stops; }

    fn silent(key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Error {
        rtdb_blob::error::Error::Remote { key: key.to_string(), message: "The recovery region does not answer".into() }
    }
}

#[async_trait::async_trait]
impl rtdb_unit_store::unit_store::RecoveryCopies for RecoveryRegion {
    fn bucket_name(&self) -> &str { "recovery" }

    async fn ship(&self, key: &rtdb_blob::key::ObjectKey, sealed: bytes::Bytes) -> rtdb_blob::error::Result<()> {
        if self.stops.lock().unwrap().is_some_and(|stops| stops(key)) { return Err(Self::silent(key)); }
        let mut copies = self.copies.lock().unwrap();
        let copy = copies.entry(key.clone()).or_insert_with(|| sealed.clone());
        if copy.is_empty() { return Err(rtdb_blob::error::Error::ErasedUnderView); }
        if *copy == sealed { return Ok(()); }
        Err(rtdb_blob::error::Error::ConflictingObject(key.to_string()))
    }

    async fn read(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<Option<bytes::Bytes>> {
        match self.copies.lock().unwrap().get(key) {
            Some(copy) if copy.is_empty() => Err(rtdb_blob::error::Error::ErasedUnderView),
            copy => Ok(copy.cloned()),
        }
    }

    async fn retire(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<()> {
        self.copies.lock().unwrap().insert(key.clone(), bytes::Bytes::new());
        Ok(())
    }
}

fn is_root_object(key: &rtdb_blob::key::ObjectKey) -> bool {
    rtdb_fold_persisted::durable_roots::root_key_identity(DATABASE, key).is_some()
}

/// A file is damaged before its first shipment, so no later recovery point is complete. What the older point names can be the
/// last readable copy of rows under a retention hold, so an erase waits for the repair past its deadline, and is told as late.
#[tokio::test]
async fn a_damaged_file_holds_an_erase_past_its_deadline_until_the_file_is_repaired() {
    use rtdb_erasure::{ImageStanding, ImagesHeld, errors::RECOVERY_POINT_INCOMPLETE};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let region = RecoveryRegion::default();
    let passes = cell.erasure().shipping_to(region.clone());
    let log = cell.logs.observer(DATABASE);
    let pass = || async { Reclamation::over(&passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await };
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    pass().await.unwrap();
    let point = region.copies();
    assert!(point.keys().any(is_root_object), "the first point is complete");

    let files = async || -> BTreeSet<_> {
        let prefix = rtdb_blob::key::ObjectKey::new("~objects").unwrap();
        cell.store.list(Some(&prefix)).await.unwrap().into_iter().map(|object| object.key).collect()
    };
    let before = files().await;
    writer.transact(put_many(2, 5..=5)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let file = files().await.difference(&before).next().expect("the second flush wrote a file").clone();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let collector = || Collector::over(&passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let whole = cell.store.read_object(&file, ObjectRead::Fresh).await.unwrap();
    let mut damaged = whole.to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    cell.plant(&file, damaged.into()).await;

    let lost = rtdb_erasure::incidents::RECOVERY_POINT_LOST_TOTAL;
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        assert_eq!(pass().await.unwrap_err().code, RECOVERY_POINT_INCOMPLETE);
    }
    let kept = |copies: &BTreeMap<rtdb_blob::key::ObjectKey, bytes::Bytes>| point.keys().filter(|key| copies.contains_key(*key)).count();
    assert_eq!(kept(&region.copies()), point.len(), "the last complete point stays while there is time for a repair");
    let ImageStanding::Owed { held: ImagesHeld::Retired | ImagesHeld::Upload, late: false, erase_by, .. } =
        collector().review_images(&log, DATABASE, position).await.unwrap()
    else {
        panic!("superseded objects hold the erase");
    };

    for at in [erase_by.0 - rtdb_erasure::DEADLINE_MARGIN.as_micros() as i64 + 1, erase_by.0 + 1] {
        cell.at(at);
        for _ in 0..3 {
            cell.advance_by(60_000_000);
            assert_eq!(pass().await.unwrap_err().code, RECOVERY_POINT_INCOMPLETE);
        }
        assert_eq!(kept(&region.copies()), point.len(), "nobody decided about the holds, so neither the point nor an object goes");
        let standing = collector().review_images(&log, DATABASE, position).await.unwrap();
        assert!(matches!(standing, ImageStanding::Owed { late: true, .. }), "the erase is told as late: {standing:?}");
    }
    assert_eq!(cell.incidents.count(lost), 0);

    cell.plant(&file, whole).await;
    for _ in 0..4 {
        cell.advance_by(60_000_000);
        pass().await.unwrap();
    }
    assert!(region.copies().keys().any(is_root_object), "the repair gives a newer complete point");
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

fn root_copies(region: &RecoveryRegion, database: Uuid) -> BTreeSet<rtdb_blob::key::ObjectKey> {
    region.copies().into_keys().filter(|key| rtdb_fold_persisted::durable_roots::root_key_identity(database, key).is_some()).collect()
}

/// A parent and a fork that share the file of row 1.
async fn a_file_shared_with_a_fork(cell: &Cell) -> (WriterHandle, WriterHandle, rtdb_blob::key::ObjectKey) {
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    let [file]: [Stored; 1] = published_data(&parent).await.try_into().ok().expect("one flush publishes one file");
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(put(2, 2, "of the fork")).await.unwrap();
    child.retained_root(None).await.unwrap();
    (parent, child, file.key)
}

/// The same, where each has one complete recovery point that names the file.
async fn a_shared_file_in_the_points_of_a_family(
    cell: &Cell, region: &RecoveryRegion, passes: &rtdb_erasure::ErasureStorage,
) -> (WriterHandle, WriterHandle, rtdb_blob::key::ObjectKey) {
    let family = a_file_shared_with_a_fork(cell).await;
    for db in [DATABASE, CHILD] {
        Reclamation::over(passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(db)).await.unwrap();
        assert_eq!(root_copies(region, db).len(), 1, "the point is complete");
    }
    family
}

/// No current root names the shared file any more, but the last complete point of the fork does. The passes of the parent
/// keep it until the fork has a newer point.
#[tokio::test]
async fn a_parents_pass_keeps_what_the_last_complete_recovery_point_of_its_fork_names() {
    let cell = Cell::new();
    let region = RecoveryRegion::default();
    let passes = cell.erasure().shipping_to(region.clone());
    let (parent, child, file) = a_shared_file_in_the_points_of_a_family(&cell, &region, &passes).await;
    let pass = async |db: Uuid| {
        cell.advance_by(60_000_005);
        Reclamation::over(&passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(db)).await.unwrap();
    };
    drain(&cell, CHILD, &child, 20).await;
    drain(&cell, DATABASE, &parent, 30).await;
    for writer in [&parent, &child] {
        assert!(published_data(writer).await.iter().all(|data| data.key != file), "a merge took the row out of the file");
    }
    for _ in 0..3 { pass(DATABASE).await; }
    assert!(cell.stored(&file).await && region.copies().contains_key(&file), "the fork's point claims that the file is there");

    pass(CHILD).await;
    for _ in 0..3 {
        pass(DATABASE).await;
        pass(CHILD).await;
    }
    assert!(!cell.stored(&file).await && !region.copies().contains_key(&file), "nothing needs the file any more");
}

/// The pass of the fork announced its root object and stopped before the object arrived. The shipment may still arrive, so
/// the point counts as one that names the file until the fork has a newer point.
#[tokio::test]
async fn a_parents_pass_keeps_what_a_point_of_its_fork_names_that_may_still_arrive() {
    let cell = Cell::new();
    let region = RecoveryRegion::default();
    let passes = cell.erasure().shipping_to(region.clone());
    let (parent, child, file) = a_file_shared_with_a_fork(&cell).await;
    let pass = async |db: Uuid| {
        cell.advance_by(60_000_005);
        Reclamation::over(&passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(db)).await
    };
    region.stop(Some(|key| rtdb_fold_persisted::durable_roots::root_key_identity(CHILD, key).is_some()));
    pass(CHILD).await.unwrap_err();
    region.stop(None);
    assert!(root_copies(&region, CHILD).is_empty());
    drain(&cell, CHILD, &child, 20).await;
    drain(&cell, DATABASE, &parent, 30).await;
    for _ in 0..3 { pass(DATABASE).await.unwrap(); }
    assert!(cell.stored(&file).await && region.copies().contains_key(&file), "the point of the fork can still become complete");

    for _ in 0..4 {
        pass(CHILD).await.unwrap();
        pass(DATABASE).await.unwrap();
    }
    assert!(!cell.stored(&file).await && !region.copies().contains_key(&file), "a newer point is complete");
}

/// The same file holds a row that the parent erased. The erase waits for a newer point of the fork, also near its deadline,
/// because the fork can hold what its older point names. The fork's own next pass ends the wait.
#[tokio::test]
async fn an_erase_near_its_deadline_waits_for_a_newer_point_of_a_fork_before_it_takes_a_shared_file() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};

    let cell = Cell::new();
    let region = RecoveryRegion::default();
    let passes = cell.erasure().shipping_to(region.clone());
    let (mut parent, mut child, file) = a_shared_file_in_the_points_of_a_family(&cell, &region, &passes).await;
    let older = root_copies(&region, CHILD);
    let pass = async |db: Uuid| {
        cell.advance_by(60_000_005);
        Reclamation::over(&passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(db)).await
    };
    cell.at(2_000_000);
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    drain(&cell, CHILD, &child, 20).await;
    drain(&cell, DATABASE, &parent, 30).await;
    for (db, writer) in [(DATABASE, &mut parent), (CHILD, &mut child)] {
        writer.retained_root(None).await.unwrap();
        let parked = writer.park_cold().await.unwrap();
        writer.seal_parked(parked).await.unwrap();
        assert!(cell.stored(&file).await, "the file of {db} is still there");
    }
    let collector = || Collector::over(&passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    for _ in 0..3 { pass(DATABASE).await.unwrap(); }
    assert!(cell.stored(&file).await, "there is time for a newer point of the fork");
    let log = cell.logs.observer(DATABASE);
    let ImageStanding::Owed { held: ImagesHeld::Retired | ImagesHeld::Upload, late: false, erase_by, .. } =
        collector().review_images(&log, DATABASE, position).await.unwrap()
    else {
        panic!("the shared file holds the parent's erase");
    };

    let lost = rtdb_erasure::incidents::RECOVERY_POINT_LOST_TOTAL;
    cell.at(erase_by.0 - rtdb_erasure::DEADLINE_MARGIN.as_micros() as i64 + 1);
    for _ in 0..3 { pass(DATABASE).await.unwrap(); }
    assert_eq!(root_copies(&region, CHILD), older, "nobody decided about the holds, so the point of the fork stays");
    assert!(cell.stored(&file).await && region.copies().contains_key(&file), "and so does the file");
    assert_eq!(cell.incidents.count(lost), 0);
    assert!(matches!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Owed { late: true, .. }));

    for _ in 0..4 {
        pass(CHILD).await.unwrap();
        pass(DATABASE).await.unwrap();
    }
    assert!(root_copies(&region, CHILD).is_disjoint(&older), "the fork has a newer point");
    assert!(!cell.stored(&file).await && !region.copies().contains_key(&file), "and the file went after it");
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

/// The fork announced the point of a root and stopped. That root was replaced. The passes of the parent keep the shared
/// file for the announcement, also near the deadline of the erase, until the fork completes a newer point.
#[tokio::test]
async fn an_announcement_whose_sender_stopped_holds_an_erase_until_the_fork_has_a_newer_point() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};

    let cell = Cell::new();
    let region = RecoveryRegion::default();
    let passes = cell.erasure().shipping_to(region.clone());
    let (mut parent, mut child, file) = a_file_shared_with_a_fork(&cell).await;
    let pass = async |db: Uuid| {
        cell.advance_by(60_000_005);
        Reclamation::over(&passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(db)).await
    };
    region.stop(Some(|key| rtdb_fold_persisted::durable_roots::root_key_identity(CHILD, key).is_some()));
    pass(CHILD).await.unwrap_err();
    pass(DATABASE).await.unwrap();
    assert!(root_copies(&region, CHILD).is_empty());

    cell.at(2_000_000);
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    drain(&cell, CHILD, &child, 20).await;
    drain(&cell, DATABASE, &parent, 30).await;
    for writer in [&mut parent, &mut child] {
        writer.retained_root(None).await.unwrap();
        let parked = writer.park_cold().await.unwrap();
        writer.seal_parked(parked).await.unwrap();
    }
    let collector = || Collector::over(&passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    for _ in 0..3 { pass(DATABASE).await.unwrap(); }
    assert!(cell.stored(&file).await, "the announced point may still arrive");
    let log = cell.logs.observer(DATABASE);
    let ImageStanding::Owed { held: ImagesHeld::Retired | ImagesHeld::Upload, late: false, erase_by, .. } =
        collector().review_images(&log, DATABASE, position).await.unwrap()
    else {
        panic!("the shared file holds the parent's erase");
    };

    cell.at(erase_by.0 - rtdb_erasure::DEADLINE_MARGIN.as_micros() as i64 + 1);
    for _ in 0..3 { pass(DATABASE).await.unwrap(); }
    assert!(cell.stored(&file).await, "nobody decided about the holds, so the erase waits");
    assert!(matches!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Owed { late: true, .. }));

    region.stop(None);
    for _ in 0..4 {
        pass(CHILD).await.unwrap();
        pass(DATABASE).await.unwrap();
    }
    assert!(!cell.stored(&file).await && !region.copies().contains_key(&file), "a newer point is complete");
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

/// X08-4: a child's inherited root from before the parent's erase holds the child's evidence and not the parent's.
#[tokio::test]
async fn a_sleeping_child_on_an_older_root_owes_its_own_image_evidence() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let collector = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, outcome) = collector.run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    assert!(outcome.reached.contains(&CHILD));
    let child = cell.logs.observer(CHILD);
    assert!(matches!(collector.review_images(&child, DATABASE, position).await.unwrap(), ImageStanding::Owed { held: ImagesHeld::Root, .. }));
}

/// F13-4: a parent's erase job claims its patches of a child's files under the parent. One it left behind can hold a row
/// the child erased, so it holds the child's evidence and names the hold.
#[tokio::test]
async fn an_ancestors_stopped_erase_job_holds_a_childs_image_evidence() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::claims::Claimant;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    cell.erase(&child, erase(3, 1)).await.unwrap();
    child.retained_root(None).await.unwrap();
    let log = cell.logs.observer(CHILD);
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap()
        .into_iter().next().unwrap();
    child.rewrite_inherited_files(&cell.jobs).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    child.seal_parked(parked).await.unwrap();
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    }
    let review = || async { Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).review_images(&log, CHILD, position).await.unwrap() };

    let records = CollectionRecords::new(cell.store.as_ref());
    let patch = rtdb_blob::key::ObjectKey::new(format!("data/test/patches/{}/{:016x}-stopped", DATABASE.simple(), position + 9)).unwrap();
    cell.plant(&patch, bytes::Bytes::from_static(b"patch")).await;
    records.claim(DATABASE, Claimant::EraseJob { issuer: DATABASE, position: position + 9, expires: 0 }, None, patch.clone()).await.unwrap();
    assert!(matches!(review().await, ImageStanding::Owed { held: ImagesHeld::Upload, .. }));
    assert!(cell.stored(&patch).await, "the review deletes nothing");

    let claims = records.claims(DATABASE).await.unwrap();
    records.release_claims(DATABASE, &claims[&patch]).await.unwrap();
    assert_eq!(review().await, ImageStanding::Settled, "nothing else held the child's evidence");
}

/// F13-7: a parent's erase claims its patches of a fork's files under the parent. If the swap lands and the claims stay,
/// collecting the parent once the erase has left the ledger must keep what only the fork reads, and delete the rest.
#[tokio::test]
async fn collecting_a_parents_leftover_erase_claims_keeps_the_patches_a_fork_reads() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::claims::Claimant;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(put_many(3, 1..=2)).await.unwrap();
    child.retained_root(None).await.unwrap();
    cell.at(2_000);
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
        .into_iter().next().unwrap();

    let objects = |database| {
        let cell = &cell;
        async move {
            let head = cell.reader(database).await.applied_head().await.unwrap();
            let tries = head.catalog().clone().tries(&table()).await.unwrap();
            let mut names = BTreeSet::new();
            for file in tries.files() {
                for name in file.descriptor.object_names() {
                    names.insert(rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap());
                }
            }
            names
        }
    };
    let (parents, childs) = (objects(DATABASE).await, objects(CHILD).await);
    let only_child: Vec<_> = childs.difference(&parents).cloned().collect();
    assert!(!only_child.is_empty(), "the fork reads objects that the parent does not");
    let before = visible_docs(&cell.reader(CHILD).await).await;

    // The claims a failed release leaves, under an erase position the ledger no longer lists.
    let records = CollectionRecords::new(cell.store.as_ref());
    let retired = Claimant::EraseJob { issuer: DATABASE, position: position + 1, expires: 0 };
    let unread = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/unread", DATABASE.simple())).unwrap();
    cell.plant(&unread, bytes::Bytes::from_static(b"patch")).await;
    for key in only_child.iter().chain([&unread]) {
        records.claim(DATABASE, retired, None, key.clone()).await.unwrap();
    }
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    }

    assert!(!cell.stored(&unread).await, "collection ran and deleted the upload nothing reads");
    for key in &only_child { assert!(cell.stored(key).await, "the fork still reads {key}"); }
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, before);
    assert!(records.claims(DATABASE).await.unwrap().keys().all(|key| !only_child.contains(key)), "the fork's roots keep them now");
}

/// F13-8: a declared loss's successor patches a file that a fork taken before the loss wrote for itself. Dropping the
/// successor must keep the patch and the link through which the fork follows it, until the fork has ended.
#[tokio::test]
async fn a_dropped_loss_successor_keeps_the_patches_an_older_fork_reads() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    drop(parent);
    let mut fork = cell.writer(SIBLING, 1).await;
    fork.transact(put(3, 1, "the fork's own version")).await.unwrap();
    fork.transact(put(4, 3, "the fork's own row")).await.unwrap();
    fork.retained_root(None).await.unwrap();

    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    cell.erase(&successor, erase(5, 1)).await.unwrap();
    successor.retained_root(None).await.unwrap();
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap();
    drop(successor);
    let prefix = rtdb_blob::key::ObjectKey::new(format!("data/test/patches/{}", CHILD.simple())).unwrap();
    let patches = || async { cell.store.list(Some(&prefix)).await.unwrap().len() };
    assert!(patches().await > 0, "the successor's erase wrote patches");
    let before = visible_docs(&cell.reader(SIBLING).await).await;

    Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    for _ in 0..4 {
        cell.advance_by(60_000_000);
        let progress = Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_disposed(&cell.logs.observer(CHILD)).await.unwrap();
        assert!(matches!(progress, rtdb_erasure::DisposalProgress::Remaining { .. }), "the fork still reads the successor's patches");
    }
    assert!(patches().await > 0);
    assert!(rtdb_lineage::lineage::has_child(cell.store.as_ref(), DATABASE, CHILD).await.unwrap(), "the fork follows the patches through this link");
    cell.past_lease();
    assert_eq!(visible_docs(&cell.reader(SIBLING).await).await, before);
}

/// Unrun. A dropped loss successor has only retired erases, and an older fork beside the loss still reads a patch of it. A new
/// fork of that fork follows the successor's ledger as well and records there which punctures its log shows. So the mark that
/// ends the ledger waits for the reader. In the control the older fork reads no patch, and the mark stands after the first
/// sweep.
#[tokio::test]
async fn a_fork_of_a_fork_beside_a_loss_writes_into_the_ledger_until_nobody_reads_a_patch() {
    use rtdb_erase_ledger::erase_ledger::{LoggingDatabase, record_logged_puncture, unlogged_punctures};
    use rtdb_unit_store::publication::{UploadTag, ending::{WriterKind, require_open}};

    for read in [true, false] {
        let cell = Cell::new();
        cell.at(1_000);
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        parent.transact(put(1, 2, "the parent's row")).await.unwrap();
        let (at, root) = parent.retained_root(None).await.unwrap();
        cell.loss_successor(DATABASE, at, root).await;
        cell.child_for(SIBLING, DATABASE, at, root).await;
        drop(parent);
        let mut fork = cell.writer(SIBLING, 1).await;
        fork.transact(put(2, 3, "the fork's row")).await.unwrap();
        if read { fork.transact(put(3, 1, "erased")).await.unwrap(); }
        fork.retained_root(None).await.unwrap();

        let mut successor = cell.writer(CHILD, 1).await;
        cell.at(2_000);
        cell.erase(&successor, erase(4, 1)).await.unwrap();
        successor.retained_root(None).await.unwrap();
        let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap()
            .into_iter().next().unwrap();
        drop(successor);
        assert_eq!(patches(&cell, CHILD).await > 0, read);

        fork.transact(put(5, 4, "after the erase")).await.unwrap();
        let (at, root) = fork.retained_root(None).await.unwrap();
        cell.child_for(OTHER, SIBLING, at, root).await;
        drop(fork);
        // What an archived and retired erase leaves. Its patches and its puncture markers stay.
        let [entries, ..] = rtdb_erase_ledger::erase_ledger::prefixes(cell.storage.domain_name(), CHILD).unwrap();
        for entry in cell.store.list(Some(entries.key())).await.unwrap() { cell.lose(&entry.key).await; }

        let log = cell.logs.observer(CHILD);
        Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).dispose(&cell.key_retirement, &log, cell.end(CHILD).await).await.unwrap();
        for _ in 0..4 {
            cell.advance_by(60_000_000);
            Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_disposed(&log).await.unwrap();
        }
        assert_eq!(patches(&cell, CHILD).await > 0, read);
        assert_eq!(require_open(cell.store.as_ref(), CHILD, WriterKind::EraseLedger).await.is_ok(), read);

        let logging = LoggingDatabase(OTHER);
        let owed = async || unlogged_punctures(cell.units().as_ref(), "test", CHILD, logging).await.unwrap();
        assert_eq!(owed().await.contains(position), read, "the new fork owes the record exactly while the ledger stands");
        let uploads = UploadTag::writer(Arc::clone(&cell.store), OTHER, WriterEpoch(1));
        let (keys, sealing) = cell.storage.units().clone().confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(uploads);
        let recorded = record_logged_puncture(sealing.as_ref(), "test", CHILD, position, logging).await.map_err(|refused| refused.code);
        assert_eq!(recorded, if read { Ok(()) } else { Err(rtdb_unit_store::errors::CLAIMS_CLOSED) });
        if read {
            keys.publish().await.unwrap();
            assert!(!owed().await.contains(position));
        }
    }
}

/// Unrun. A fork logs a puncture of its parent once, however many roots follow. Under the mark that ends the parent's ledger it
/// logs none: the record would be refused, so each root would add the section to the log and to the head again.
#[tokio::test]
async fn a_puncture_is_logged_once_and_never_under_the_mark_of_its_issuer() {
    use rtdb_erase_ledger::erase_ledger::{LoggingDatabase, unlogged_punctures};
    use rtdb_unit_store::publication::ending::{EndMark, close};

    for ended in [true, false] {
        let cell = Cell::new();
        cell.at(1_000);
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        parent.transact(put_many(1, 1..=2)).await.unwrap();
        parent.retained_root(None).await.unwrap();
        cell.erase(&parent, erase(3, 1)).await.unwrap();
        parent.retained_root(None).await.unwrap();
        let (position, outcome) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
            .into_iter().next().unwrap();
        assert!(outcome.punctured > 0, "{outcome:?}");
        parent.transact(put(4, 3, "after the erase")).await.unwrap();
        let (at, root) = parent.retained_root(None).await.unwrap();
        cell.child(DATABASE, at, root).await;
        drop(parent);
        let unlogged = async || unlogged_punctures(cell.units().as_ref(), "test", DATABASE, LoggingDatabase(CHILD)).await.unwrap().contains(position);
        assert!(unlogged().await);

        let logged = async |fork: &WriterHandle| fork.applied_head().await.unwrap().meta.index().catalog().punctured().iter()
            .filter(|puncture| puncture.issuer == DATABASE.into()).count();
        let inherited = logged(&cell.reader(CHILD).await).await;
        if ended { close(cell.store.as_ref(), DATABASE, EndMark::Erases).await.unwrap(); }
        let mut fork = cell.writer(CHILD, 1).await;
        for retry in 5..8 {
            fork.transact(put(retry, i64::from(retry), "the fork's row")).await.unwrap();
            fork.retained_root(None).await.unwrap();
        }
        assert_eq!(logged(&fork).await - inherited, usize::from(!ended), "ended: {ended}");
        assert_eq!(unlogged().await, ended);
    }
}

/// Unrun. The disposal of a loss's successor finds no reader of a patch, and a fork beside the loss reads the patch again
/// before the disposal's probe of its name. The walk from the successor itself never arrives at that fork, so only the
/// walk of the erase's scope after the probe keeps the patch. In the control nothing comes between, and the patch goes.
/// The fork's roots stand in for the two orders: its register names the root before the patched file, then both.
#[tokio::test]
async fn a_patch_that_a_fork_beside_a_loss_takes_up_after_the_first_walk_stays() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    for taken_up in [true, false] {
        let cell = Cell::new();
        cell.at(1_000);
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        parent.transact(put(1, 2, "the parent's row")).await.unwrap();
        let (at, root) = parent.retained_root(None).await.unwrap();
        cell.loss_successor(DATABASE, at, root).await;
        cell.child_for(SIBLING, DATABASE, at, root).await;
        drop(parent);
        let mut fork = cell.writer(SIBLING, 1).await;
        fork.transact(put(2, 3, "the fork's first file")).await.unwrap();
        let before_the_file = fork.retained_root(None).await.unwrap();
        fork.transact(put(3, 1, "erased")).await.unwrap();
        let with_the_file = fork.retained_root(None).await.unwrap();
        drop(fork);

        let mut successor = cell.writer(CHILD, 1).await;
        cell.at(2_000);
        cell.erase(&successor, erase(4, 1)).await.unwrap();
        successor.retained_root(None).await.unwrap();
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(CHILD).await.unwrap();
        drop(successor);
        let stored = patches(&cell, CHILD).await;
        assert!(stored > 0, "the successor's erase patched the fork's file, and no other file holds the row");
        // What an archived and retired erase leaves. Its patches stay, and the ledger holds the disposal no more.
        for &position in rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), cell.storage.domain_name(), CHILD).await.unwrap().iter() {
            rtdb_erase_ledger::retirement::retire_for_test(cell.store.as_ref(), cell.storage.domain_name(), CHILD, position).await.unwrap();
        }
        let [entries, ..] = rtdb_erase_ledger::erase_ledger::prefixes(cell.storage.domain_name(), CHILD).unwrap();
        for entry in cell.store.list(Some(entries.key())).await.unwrap() {
            cell.lose(&entry.key).await;
        }

        let epoch = CollectionRecords::new(cell.store.as_ref()).registered_epoch(SIBLING).await.unwrap();
        CollectionRecords::new(cell.store.as_ref()).write_root_register(SIBLING, epoch, [before_the_file], []).await.unwrap();
        let store = Arc::clone(&cell.store);
        cell.before_next_create(&format!("object-admission/data/test/patches/{}", CHILD.simple()), async move {
            if taken_up {
                CollectionRecords::new(store.as_ref())
                    .write_root_register(SIBLING, epoch, [before_the_file, with_the_file], []).await.unwrap();
            }
        });

        let log = cell.logs.observer(CHILD);
        Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).dispose(&cell.key_retirement, &log, cell.end(CHILD).await).await.unwrap();
        for _ in 0..4 {
            cell.advance_by(60_000_000);
            Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_disposed(&log).await.unwrap();
        }
        assert!(!cell.awaits_create(), "the sweep found no reader of a patch and probed its name");
        assert_eq!(patches(&cell, CHILD).await, if taken_up { stored } else { 0 }, "taken up: {taken_up}");
    }
}

/// N13-13: a closed head bounds a member's frames only against a time witnessed before the head was read, so a witness that
/// may not be past the erase leaves the frames owed.
#[tokio::test]
async fn a_closed_head_settles_no_frames_until_the_witness_passes_the_erase() {
    use rtdb_erasure::{FrameStanding, FramesHeld, progress::EraseProgressRecords};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
        .into_iter().next().unwrap();
    let log = cell.logs.observer(DATABASE);
    let held = Collector::over(&cell.erasure(), cell.unwitnessed_keeper_time(DATABASE)).review_frames(&log, DATABASE, position).await;
    assert!(held.is_err(), "no witness, no bound: {held:?}");
    let evidence = EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    assert!(!evidence.frames_destroyed(DATABASE));
    let standing = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_frames(&log, DATABASE, position).await.unwrap();
    assert!(matches!(standing, FrameStanding::Owed { held: FramesHeld::OpenSegment, .. }));
}

#[tokio::test]
async fn terminal_retention_ends_early_only_for_a_whole_database_destroy() {
    use rtdb_log::ended::LogEnded;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let until = TERMINAL_RETENTION_UNTIL;
    let (_, registers, cell_name, head) = retained_end(&cell, DATABASE, until).await;
    let ended = LogEnded::read(&registers, &cell_name, DATABASE, &head).await.unwrap();
    let collector = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    cell.set_keeper_interval(3_000, 3_001);

    cell.keyrings.lineages().revoke_custody(rtdb_keys::names::LineageId(DATABASE.into_bytes()), DATABASE.into_bytes(), [1; 16]).await.unwrap();
    assert_eq!(collector.retained_disposal_until_for_test(ended).await, Some(until));
    cell.keyrings.lineages().delete(rtdb_keys::names::LineageId(DATABASE.into_bytes())).await.unwrap();
    assert_eq!(collector.retained_disposal_until_for_test(ended).await, None);
    collector.dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
}

#[tokio::test]
async fn terminal_retention_uses_a_monotone_keeper_lower_bound() {
    use rtdb_log::KeeperTime;

    let cell = Cell::new();
    let log = cell.logs.database_log(Arc::new(cell.logs.handle(1)), DATABASE);
    let clock = KeeperTime::new(&log);
    cell.at(10_000);
    let first = clock.witness().await.unwrap();
    cell.logs.replace_keeper(logkeeper_contract::KeeperId(1), 9_000);
    let second = clock.clone().witness().await;
    assert!(second.is_err() || second.unwrap().lower() >= first.lower());
}

#[tokio::test]
async fn an_erase_reaching_an_object_stored_unsealed_refuses_and_raises_an_incident_rather_than_skip_it() {
    let (cell, writer, data) = one_row_of_many_erased().await;
    let catalog = writer.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let descriptor = catalog.tries(&table()).await.unwrap().files().iter().map(|file| &file.descriptor).find(|descriptor| stored(descriptor.data.as_ref().unwrap()).key == data.key).unwrap().clone();
    let mut unsealed_data = descriptor.as_ref().clone();
    unsealed_data.data.as_mut().unwrap().sealed = None;
    let mut unsealed_metadata = descriptor.as_ref().clone();
    unsealed_metadata.metadata.as_mut().expect("a flushed file has a metadata object").sealed = None;
    let refusals = [
        ("its data object", rtdb_erasure::data_object(&unsealed_data, cell.storage.incidents().as_ref()).map(drop)),
        ("its metadata object", rtdb_erasure::derived_objects(&unsealed_metadata, cell.storage.incidents().as_ref()).map(drop)),
    ];
    for (what, refused) in refusals {
        let refused = refused.unwrap_err();
        assert_eq!(refused.code, rtdb_erasure::errors::ERASURE_INCIDENT, "{what}: {refused:?}");
    }
    assert!(cell.incidents.count(rtdb_erasure::incidents::UNSEALED_TOTAL) >= 2, "each incident is counted");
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
    cell.erase(&parent, erase(4, 3)).await.unwrap();
    parent.retained_root(None).await.unwrap();

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "the parent keeps its version above the child's cap");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1, "the child reads only its row below the cap");
}

#[tokio::test]
async fn the_audit_fails_while_an_object_of_an_original_whose_metadata_the_issuer_replaced_still_opens() {
    use rtdb_keys::keyrings::{NonEmptySuccessors, ObjectErasure, PageSuccessor, Successor};
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let catalog = writer.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let descriptors = catalog.tries(&table()).await.unwrap().files().iter().map(|file| Arc::clone(&file.descriptor)).collect::<Vec<_>>();
    assert_eq!(descriptors.len(), 1, "one flush publishes one file");
    let original = &descriptors[0];
    let metadata = stored(original.metadata.as_ref().unwrap());
    let others = original.metadata.iter().chain(original.artefacts.iter().filter_map(|artefact| artefact.object.as_ref())).count();
    cell.at(2_000);
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];

    // A successor of the issuer's erase on the metadata, scoped where no reader follows it, with nothing punctured.
    let patch = rtdb_blob::key::ObjectKey::new(format!("data/test/patches/{}/{position:016x}-unread.meta", DATABASE.simple())).unwrap();
    let raw: Arc<UnitStore> = cell.store.clone();
    let uploads = rtdb_unit_store::publication::UploadTag::erase_job(raw, DATABASE, position);
    let (keys, sealing) = cell.storage.units().clone().confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(uploads);
    let replacement = rtdb_catalog::proto::publication::File {
        metadata: original.metadata.clone(), run_index: original.run_index.clone(), ..Default::default()
    };
    rtdb_erasure::put_metadata_patch(sealing.as_ref(), patch.clone(), replacement).await.unwrap();
    keys.publish().await.unwrap();
    let successor = Successor { patch: patch.as_str().to_owned(), page: 0, scope: [9; 16], segment: position };
    let edit = ObjectErasure::successors(metadata.key.clone(), metadata.seal, NonEmptySuccessors::one(PageSuccessor { page: 0, successor, over: BTreeSet::new() }), None);
    cell.keyrings.erase(metadata.seal.ring(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap();
    let audit = ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(audit.replaced_objects, others, "{audit:?}");
    assert!(audit.failed(), "{audit:?}");
}

/// The entity-history job `writer`'s newest root offers for the table, if any.
async fn history_request(cell: &Cell, writer: &WriterHandle) -> Option<rtdb_maintenance::jobs::JobRequest> {
    use rtdb_maintenance::jobs::JobKind;
    let cancellation = tokio_util::sync::CancellationToken::new();
    cell.jobs.artefact_requests(DATABASE, writer.job_root().await.unwrap().unwrap(), &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, table: offered, .. }
            if kind == rtdb_catalog::derived::entity_history::DESCRIPTOR.id.as_str() && *offered == table()))
}

/// Publishes one missing entity history and returns its owner trie.
async fn build_history(cell: &Cell, writer: &WriterHandle) -> String {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let request = history_request(cell, writer).await.expect("the file lacks its entity history");
    let rtdb_maintenance::jobs::JobKind::Artefact { tries, .. } = &request.job else { unreachable!() };
    let [owner] = tries.as_slice() else { panic!("one history owner per job: {tries:?}") };
    let built = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap()
        .expect("the root offers the artefact");
    assert_eq!(writer.accept_job(request.clone(), JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
    writer.retained_root(None).await.unwrap();
    owner.clone()
}

/// The entity histories `file` carries.
fn histories(file: &rtdb_catalog::proto::publication::File) -> usize {
    file.artefacts.iter().filter(|artefact| artefact.metadata.as_ref().is_some_and(|record| record.kind() == rtdb_catalog::derived::entity_history::DESCRIPTOR.id.as_str())).count()
}

#[tokio::test]
async fn a_derived_file_published_after_a_patch_stays_in_the_view_is_built_once_and_a_later_erase_audits_clean_in_one_pass() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=3)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let [data]: [Stored; 1] = published_data(&writer).await.try_into().ok().expect("one source file before the erase");
    let original = build_history(&cell, &mut writer).await;
    assert_eq!(histories(&followed_file(&cell.reader(DATABASE).await, &data).await.0), 1);

    cell.at(2_000);
    cell.erase(&writer, erase(4, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let first = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().last().unwrap();
    assert_eq!(first.audit, Some(EraseAudit::default()),
        "the history built over the erased row is dropped and punctured in the pass that patches its file: {first:?}");
    assert_eq!(histories(&followed_file(&cell.reader(DATABASE).await, &data).await.0), 0);

    writer.retained_root(None).await.unwrap();
    // The erase flush adds its own trie alongside the patched source.
    let first_owner = build_history(&cell, &mut writer).await;
    let second_owner = build_history(&cell, &mut writer).await;
    assert_ne!(first_owner, second_owner);
    assert!(first_owner == original || second_owner == original);
    assert_eq!(histories(&followed_file(&cell.reader(DATABASE).await, &data).await.0), 1, "the history published after the patch is read");
    assert!(history_request(&cell, &writer).await.is_none(), "so it is not built again");

    cell.at(3_000);
    cell.erase(&writer, erase(5, 2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let second = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().last().unwrap();
    assert_eq!(second.audit, Some(EraseAudit::default()),
        "the second erase drops and punctures the history its view shows, which is all its audit reads: {second:?}");
    assert_eq!(histories(&followed_file(&cell.reader(DATABASE).await, &data).await.0), 0);
}

#[tokio::test]
async fn an_erase_pass_whose_audit_budget_is_spent_still_patches_a_patch_page_it_reaches() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let [data]: [Stored; 1] = published_data(&writer).await.try_into().ok().expect("one source file before the erase");
    cell.at(2_000);
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (followed, _) = followed_file(&cell.reader(DATABASE).await, &data).await;
    let overlay = followed.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|sealed| sealed.overlay.clone())
        .expect("the issuer reads the file holding both rows through a patch");
    let [page] = &overlay.pages[..] else { panic!("both rows are on one page: {overlay:?}") };
    let units = cell.node(Arc::clone(&cell.keyrings));
    let key = rtdb_blob::key::ObjectKey::new(page.patch.clone().unwrap()).unwrap();
    let header = units.header_of(&key).await.unwrap();
    let patch = Stored { key, seal: header.seal, pages: header.page_count() };
    assert!(opening_pages(&cell, &patch).await.iter().all(|opens| *opens));

    cell.at(3_000);
    cell.erase(&writer, erase(4, 2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let spent = cell.erasure_auditing(0);
    let unfinished = Collector::over(&spent, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(unfinished.code.name, "rtdb.multi/erase-audit-unfinished", "{unfinished:?}");
    assert!(!opening_pages(&cell, &patch).await[page.patch_page.unwrap() as usize],
        "a patch page whose read the budget left undone is patched again, not left holding the second erase's row");
}

/// The files, the objects that their patches replaced and the pages are more than one pass may read.
#[tokio::test]
async fn an_audit_larger_than_its_budget_ends_after_enough_passes() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for row in 1..=3u8 {
        writer.transact(put(row, i64::from(row), "row")).await.unwrap();
        writer.retained_root(None).await.unwrap();
    }
    cell.at(2_000);
    cell.erase(&writer, erase(4, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();

    let one = cell.erasure_auditing(1);
    let collector = Collector::over(&one, cell.keeper_time(DATABASE));
    let mut unfinished = 0;
    while let Err(error) = collector.run_erasures(DATABASE).await {
        assert_eq!(error.code, rtdb_erasure::errors::ERASE_AUDIT_UNFINISHED, "{error:?}");
        unfinished += 1;
        assert!(unfinished < 64, "each pass reads something that no pass before it read");
    }
    assert!(unfinished > 1, "one pass could not read it all");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2);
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
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1, "the first erase's patch holds the second row");

    cell.at(3_000);
    cell.erase(&writer, erase(4, 2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let outcome = outcomes.values().last().unwrap();
    assert!(outcome.patched > 0, "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 0);
}

/// A key-home bucket that holds the next update of one keyring until it is let go, so that another pass's swap lands
/// between a pass's read of that keyring and its write.
struct HoldingBucket {
    inner: rtdb_keys::register_media::RegisterMedia,
    hold: Arc<std::sync::Mutex<Option<String>>>,
    held: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl Objects for HoldingBucket {
    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Condition,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        let holding = matches!(condition, Condition::Matches(_)) && {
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
            self.inner.put_if(path, bytes, condition).await
        })
    }
}

impl Bucket for HoldingBucket {
    fn name(&self) -> &str { Bucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        self.inner.list(prefix)
    }
}

#[tokio::test]
async fn two_issuers_racing_on_one_leaf_leave_the_page_their_descendant_reads_holding_neither_entity() {
    let hold = Arc::new(std::sync::Mutex::new(None));
    let (held, release) = (Arc::new(tokio::sync::Notify::new()), Arc::new(tokio::sync::Notify::new()));
    let primary = Arc::new(HoldingBucket {
        inner: rtdb_keys::register_media::RegisterMedia::memory("primary"), hold: Arc::clone(&hold), held: Arc::clone(&held), release: Arc::clone(&release),
    });
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, Arc::new(rtdb_keys::register_media::RegisterMedia::memory("secondary")), keyhome::KeyRuntime::host()).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
    let secrets = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
    let cell = Cell::with_keyrings(Arc::new(UnitKeyrings::new(secrets.clone())));
    let other_node = cell.erasure_from_node(Arc::new(UnitKeyrings::new(secrets)));
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    let [data]: [Stored; 1] = published_data(&parent).await.try_into().ok().expect("both rows share one source file");
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    cell.erase(&child, erase(4, 2)).await.unwrap();
    child.retained_root(None).await.unwrap();

    let catalog = parent.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let descriptor = source_file(&catalog, &data).await;
    let storage = cell.erasure();
    let planner = ErasePlan::over(&storage);
    let mut reached = Vec::new();
    for issuer in [DATABASE, CHILD] {
        let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", issuer).await.unwrap()[0];
        let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", issuer, position).await.unwrap();
        reached.push(planner.erased_data_pages(&catalog, &table(), &descriptor, &subjects).await.unwrap().unwrap());
    }
    assert_eq!(reached[0].len(), 1);
    assert_eq!(reached[0], reached[1], "the two erases reach the same data page");

    // The child's swap on the shared file's keyring is held after it read the leaf, while the parent's pass runs whole.
    *hold.lock().unwrap() = Some(ring_name(&data));
    let collector = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let child_pass = collector.run_erasures(CHILD);
    tokio::pin!(child_pass);
    tokio::select! {
        () = held.notified() => {}
        result = &mut child_pass => panic!("the child erase finished before reaching the shared leaf: {result:?}"),
    }
    let parents = async {
        let ran = Collector::over(&other_node, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await;
        release.notify_one();
        ran
    };
    let (childs, parents) = logkeeper_effects::join2(child_pass, parents).await;
    parents.unwrap();
    childs.unwrap();

    let reader = cell.reader(CHILD).await;
    let slug = reader.applied_head().await.unwrap().catalog().table_catalog().entry(&table()).unwrap().slug.clone();
    let files = reader.applied_head().await.unwrap().catalog().clone().tries(&table()).await.unwrap().files().iter().map(|file| Arc::clone(&file.descriptor)).collect::<Vec<_>>();
    for issuer in [DATABASE, CHILD] {
        let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", issuer).await.unwrap()[0];
        let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", issuer, position).await.unwrap();
        for file in &files {
            assert!(!ErasureAudit::over(&cell.erasure()).content_holds(&table(), &slug, file, &subjects).await.unwrap(),
                "the child's view of {} holds no version {issuer}'s erase hides", file.trie_key());
        }
    }
}

/// What a [`ContendingBucket`] races: every page of one object, recorded on through the cell's keyrings.
struct Rival {
    keyrings: Arc<UnitKeyrings>,
    ring: String,
    object: rtdb_blob::key::ObjectKey,
    seal: rtdb_keys::names::UnitSeal,
    pages: u32,
    position: u64,
}

/// A key-home bucket that, once armed with a [`Rival`], records a fresh successor on every page of its object, scoped
/// where no reader follows it, before each swap of that object's keyring, so every swap built before it is refused
/// `successor-moved`.
struct ContendingBucket {
    inner: rtdb_keys::register_media::RegisterMedia,
    rival: Arc<std::sync::Mutex<Option<Arc<Rival>>>>,
    rivalling: std::sync::atomic::AtomicBool,
    rivals: std::sync::atomic::AtomicU32,
}

impl Objects for ContendingBucket {
    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Condition,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        use std::sync::atomic::Ordering::SeqCst;
        let racing = if matches!(condition, Condition::Matches(_)) && !self.rivalling.load(SeqCst) {
            self.rival.lock().unwrap().clone().filter(|rival| path.contains(&rival.ring))
        } else {
            None
        };
        Box::pin(async move {
            if let Some(rival) = racing {
                use rtdb_keys::keyrings::{NonEmptySuccessors, ObjectErasure, PageSuccessor, Successor};
                self.rivalling.store(true, SeqCst);
                let n = self.rivals.fetch_add(1, SeqCst);
                let mut successors = Vec::new();
                for page in 0..rival.pages {
                    let over = rival.keyrings.primary_keyring(&rival.object, rival.seal).await.unwrap().successors(page).cloned().collect();
                    let suffix = (u128::from(n) << 32) | u128::from(page);
                    let patch = format!("data/test/patches/{}/{:016x}-{suffix:032x}.pages", DATABASE.simple(), rival.position);
                    successors.push(PageSuccessor { page, successor: Successor { patch, page: 0, scope: [0xee; 16], segment: rival.position }, over });
                }
                let edit = ObjectErasure::successors(rival.object.clone(), rival.seal, NonEmptySuccessors::from_vec(successors).unwrap(), None);
                rival.keyrings.erase(rival.seal.ring(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap();
                self.rivalling.store(false, SeqCst);
            }
            self.inner.put_if(path, bytes, condition).await
        })
    }
}

impl Bucket for ContendingBucket {
    fn name(&self) -> &str { Bucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        self.inner.list(prefix)
    }
}

/// A small file's erase whose every swap loses to a rival successor: the cell, and the erase's deadline.
async fn a_starved_erase() -> (Cell, Timestamp) {
    let rival = Arc::new(std::sync::Mutex::new(None));
    let primary = Arc::new(ContendingBucket {
        inner: rtdb_keys::register_media::RegisterMedia::memory("primary"), rival: Arc::clone(&rival), rivalling: Default::default(), rivals: Default::default(),
    });
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, Arc::new(rtdb_keys::register_media::RegisterMedia::memory("secondary")), keyhome::KeyRuntime::host()).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
    let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
    let competing_node = Arc::new(UnitKeyrings::new(Arc::clone(&lineages)));
    let cell = Cell::with_keyrings(Arc::new(UnitKeyrings::new(lineages)));
    let (writer, data) = erased_from_a_small_file(&cell).await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_value::coord::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    *rival.lock().unwrap() = Some(Arc::new(Rival {
        keyrings: competing_node, ring: ring_name(&data), object: data.key, seal: data.seal, pages: data.pages, position,
    }));
    (cell, deadline)
}

#[tokio::test]
async fn a_pass_that_keeps_losing_its_swap_within_the_margin_of_the_deadline_raises_an_incident_and_fails() {
    let (cell, deadline) = a_starved_erase().await;
    let paging_from = deadline.0 - i64::try_from(rtdb_erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    cell.set_keeper_interval(paging_from, paging_from + 1);
    let before = cell.incidents.count(rtdb_erasure::incidents::PASS_CONTENDED_TOTAL);
    let refused = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, rtdb_blob::error::SUCCESSOR_MOVED, "{refused:?}");
    assert!(cell.incidents.count(rtdb_erasure::incidents::PASS_CONTENDED_TOTAL) > before, "a starved pass within the margin pages");
}

#[tokio::test]
async fn a_pass_that_keeps_losing_its_swap_clear_of_the_margin_fails_without_an_incident() {
    let (cell, deadline) = a_starved_erase().await;
    let paging_from = deadline.0 - i64::try_from(rtdb_erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    cell.set_keeper_interval(paging_from - 2, paging_from - 1);
    let before = cell.incidents.count(rtdb_erasure::incidents::PASS_CONTENDED_TOTAL);
    let refused = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, rtdb_blob::error::SUCCESSOR_MOVED, "{refused:?}");
    assert_eq!(cell.incidents.count(rtdb_erasure::incidents::PASS_CONTENDED_TOTAL), before, "a starved pass clear of the margin waits for its timer's retry");
    // F13-5: no swap of any attempt landed, so nothing names what they uploaded and no later attempt would release it.
    let claims = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).claims(DATABASE).await.unwrap();
    let left: Vec<_> = claims.iter().filter(|(_, claims)| claims.iter().any(|claim| matches!(claim.claimant,
        rtdb_unit_store::publication::claims::Claimant::EraseJob { position, .. } if position > 0))).map(|(key, _)| key).collect();
    assert!(left.is_empty(), "a refused attempt leaves no claim: {left:?}");
    let patches = rtdb_blob::key::ObjectKey::new("data/test/patches").unwrap();
    assert!(cell.store.list(Some(&patches)).await.unwrap().is_empty(), "a refused attempt leaves no patch");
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
    use rtdb_erasure::incidents as erasure_incidents;
    let cell = Cell::new();
    let (writer, _) = erased_from_a_small_file(&cell).await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_value::coord::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    let paging_from = deadline.0 - i64::try_from(rtdb_erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    let spent = cell.erasure_auditing(0);
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _logged = tracing::subscriber::set_default(MetricEvents { metric: erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, seen: Arc::clone(&seen) });
    let raised = || seen.load(std::sync::atomic::Ordering::SeqCst);

    cell.set_keeper_interval(paging_from - 2, paging_from - 1);
    let unfinished = Collector::over(&spent, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(unfinished.code.name, "rtdb.multi/erase-audit-unfinished", "{unfinished:?}");
    assert_eq!(raised(), 0, "a busy pass clear of the margin waits for its timer's retry");

    cell.set_keeper_interval(paging_from, paging_from + 1);
    let before = cell.incidents.count(rtdb_erasure::incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL);
    let unfinished = Collector::over(&spent, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(unfinished.code.name, "rtdb.multi/erase-audit-unfinished", "the incident leaves the error as it was: {unfinished:?}");
    assert_eq!(raised(), 1, "a busy pass within the margin pages once for the erase it owes");
    assert!(cell.incidents.count(rtdb_erasure::incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL) > before, "and counts it");
}

#[tokio::test]
async fn a_pass_that_cannot_load_a_later_erase_still_pages_the_unfinished_one_before_it_and_the_one_it_could_not_load() {
    use rtdb_erasure::incidents as erasure_incidents;
    let cell = Cell::new();
    let (mut writer, _) = erased_from_a_small_file(&cell).await;
    cell.at(3_000);
    cell.erase(&writer, erase(3, 2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let positions = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    let [first, second] = positions.as_slice() else { panic!("two erases in the ledger: {positions:?}") };
    let rtdb_value::coord::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(*second) else {
        panic!("the issuer records its erase's deadline")
    };
    assert!(matches!(writer.applied_head().await.unwrap().meta.erase_by(*first), rtdb_value::coord::EraseBy::Due(earlier) if earlier <= deadline));
    let page = rtdb_erase_ledger::erase_ledger::page_key("test", DATABASE, *second, 0, 0, 0).unwrap();
    cell.lose(&page).await;
    let paging_from = deadline.0 - i64::try_from(rtdb_erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    let spent = cell.erasure_auditing(0);
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _logged = tracing::subscriber::set_default(MetricEvents { metric: erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, seen: Arc::clone(&seen) });

    cell.set_keeper_interval(paging_from, paging_from + 1);
    let failed = Collector::over(&spent, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_ne!(failed.code.name, "rtdb.multi/erase-audit-unfinished", "the pass stops at the erase it cannot load: {failed:?}");
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 2,
        "the pass pages for the earlier erase whose audit did not finish and for the one whose subjects it could not read");
}

/// The pass the pool's `Erasure` timer runs for an awake, idle issuer (`NodeStorage::erase`, which drops the outcome)
/// raises its margin incident and fails, so the timer keeps its marker armed, and the writer appends nothing for it.
#[tokio::test]
async fn an_idle_writers_erase_pass_failing_within_the_margin_raises_its_incident_from_the_timers_act_and_appends_nothing() {
    use rtdb_erasure::incidents as erasure_incidents;
    let cell = Cell::new();
    let (writer, _) = erased_from_a_small_file(&cell).await;
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let rtdb_value::coord::EraseBy::Due(deadline) = writer.applied_head().await.unwrap().meta.erase_by(position) else {
        panic!("the issuer records its erase's deadline")
    };
    let paging_from = deadline.0 - i64::try_from(rtdb_erasure::DEADLINE_MARGIN.as_micros()).unwrap();
    let spent = cell.erasure_auditing(0);
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _logged = tracing::subscriber::set_default(MetricEvents { metric: erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, seen: Arc::clone(&seen) });
    let applied = writer.watch_applied().position();

    cell.set_keeper_interval(paging_from, paging_from + 1);
    let fired = Collector::over(&spent, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.map(drop);
    assert!(fired.is_err(), "the timer's act fails, so its marker stays armed and fires again");
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 1, "the failing pass within the margin pages for the erase it owes");
    assert_eq!(writer.watch_applied().position(), applied, "the idle writer appended nothing for the pass");

    let again = Collector::over(&spent, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.map(drop);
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
    cell.erase(&writer, request(2, RowEffect::Erase { table: table(), ids: vec![EntityId::Integer(1)], permit_digest: None })).await.unwrap();
    assert_eq!(visible_docs_at(&writer, written).await, 1, "the erased row reads absent as of the write that put it");
}

#[tokio::test]
async fn collection_retires_the_original_and_its_patches_once_compaction_supersedes_it() {
    let (cell, mut writer, data) = one_row_of_many_erased().await;
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(patches(&cell, DATABASE).await > 0, "the erase wrote its patches");
    drain(&cell, DATABASE, &mut writer, 10).await;
    writer.retained_root(None).await.unwrap();
    for step in 1..4 {
        cell.at(10_000 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert_eq!(patches(&cell, DATABASE).await, 0, "no root reaches the patched file, so nothing needs its successors");
    assert!(matches!(cell.raw(&data.key).await, Err(rtdb_blob::error::Error::MissingObject(_))), "the original goes too");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 4095);
}

#[tokio::test]
async fn an_erase_punctures_a_file_only_an_unborn_forks_edge_still_pins() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    parent.flush().await.unwrap();
    let (at, root) = parent.job_root().await.unwrap().map(|root| (root.through, root.digest)).unwrap();
    let mut pinned = published_data(&parent).await;
    assert_eq!(pinned.len(), 1, "one flush publishes one file");
    let pinned = pinned.remove(0);
    let catalog = parent.applied_head().await.unwrap().catalog().with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let descriptor = source_file(&catalog, &pinned).await;
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, Some((at, root))).await.unwrap();
    drain(&cell, DATABASE, &mut parent, 10).await;
    assert!(published_data(&parent).await.iter().all(|data| data.key != pinned.key), "compaction left the edge's root the only one naming it");

    cell.at(2_000);
    cell.erase(&parent, erase(20, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).withdraw_root_register(DATABASE).await.unwrap();
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let reached = ErasePlan::over(&cell.erasure()).erased_data_pages(&catalog, &table(), &descriptor, &subjects)
        .await.unwrap().expect("the pinned file has a page index");
    assert_eq!(reached.len(), 1);
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    let opens = opening_pages(&cell, &pinned).await;
    let punctured: BTreeSet<u32> = (0..pinned.pages).filter(|page| !opens[*page as usize]).collect();
    assert_eq!(punctured, reached, "the unborn child cannot read the erased row from the pinned file");
}

/// `length` bytes that do not compress, others for each `seed`.
fn noise(seed: u64, length: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut bytes = Vec::with_capacity(length + 8);
    while bytes.len() < length {
        state ^= state << 13; state ^= state >> 7; state ^= state << 17;
        bytes.extend_from_slice(&state.to_le_bytes());
    }
    bytes.truncate(length);
    bytes
}

fn place(row: u64) -> EntityId { EntityId::Binary(format!("place/{row:04}").into_bytes()) }

fn put_noise(key: u8, rows: impl IntoIterator<Item = (u64, usize)>) -> GuardedWrite {
    let rows = rows.into_iter().map(|(row, length)| Row {
        id: place(row),
        valid: None,
        cells: StructFields::from([("body".into(), TxCell::Value(Value::Binary(noise(row + 1, length))))]),
    }).collect();
    request(key, RowEffect::Put { table: table(), rows, if_absent: false })
}

fn erase_place(key: u8, row: u64) -> GuardedWrite {
    request(key, RowEffect::Erase { table: table(), ids: vec![place(row)], permit_digest: None })
}

/// The ids that stand in the table, read in pages of `limit` keys that each have `bytes` of memory. At most `pages` are read.
async fn ids_in_pages(writer: &WriterHandle, limit: usize, bytes: usize, pages: usize) -> Vec<EntityId> {
    use rtdb_fold_persisted::persisted::{RowWindowAllowance, seek_row_window};
    use rtdb_value::id::TypedRange;
    let head = writer.applied_head().await.unwrap().make_resident(&[table()]).await.unwrap();
    let limit = std::num::NonZeroUsize::new(limit).unwrap();
    let (mut found, mut from) = (Vec::new(), Vec::new());
    for _ in 0..pages {
        let memory = rtdb_budget::memory::MemoryBudget::new(bytes);
        let mut admission = rtdb_catalog::Admission::read(&memory).unwrap();
        let range = TypedRange::between(&EntityId::Binary(from.clone()), None).unwrap();
        let page = seek_row_window(
            &head, &writer.buffers(), &table(), head.cut(), &range, false, limit, &mut RowWindowAllowance::new(limit), &mut admission,
        ).await.unwrap();
        let entries: Vec<_> = page.entries.into_iter().flatten().collect();
        if let Some((EntityId::Binary(last), _)) = entries.last() {
            from.clone_from(last);
            from.push(0);
        }
        found.extend(entries.into_iter().filter(|(_, versions)| !versions.is_empty()).map(|(id, _)| id));
        if page.exhausted { break; }
    }
    found
}

const LARGE_ROWS: [(u64, usize); 6] = [
    (40, (2 << 20) - 1_024), (41, (2 << 20) - 1_024), (120, 1 << 20), (121, 1 << 20), (200, 256 << 10), (201, 256 << 10),
];
const MIXED_ROWS: u64 = 300;

async fn flushed_mixed_rows() -> (Cell, WriterHandle) {
    let cell = Cell::with_memory(256 << 20);
    cell.at(1_000);
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let large = |row: &u64| LARGE_ROWS.iter().any(|(at, _)| at == row);
    writer.transact(put_noise(1, (0..MIXED_ROWS).filter(|row| !large(row)).map(|row| (row, 200 + row as usize * 2)))).await.unwrap();
    for (key, row) in (2..).zip(LARGE_ROWS) { writer.transact(put_noise(key, [row])).await.unwrap(); }
    writer.flush().await.unwrap().expect("live rows are due");
    (cell, writer)
}

/// Files of just under 2 MiB, program parts of 1 MiB and results of 256 KiB lie between small rows of one place, each large
/// one with a copy.
#[tokio::test]
async fn large_rows_among_small_ones_are_read_erased_and_merged_within_the_smallest_budgets() {
    let (cell, writer) = flushed_mixed_rows().await;
    let bounded = async |writer: &WriterHandle| {
        for data in published_data(writer).await {
            let pages = page_bytes(&cell.node(Arc::clone(&cell.keyrings)), &data.key).await;
            assert!(pages.len() > 2, "the rows are more than one page holds");
            // The estimate leaves out the padding and the footer.
            let most = rtdb_format::page_limit::PAGE_BYTES + rtdb_format::page_limit::PAGE_BYTES / 4;
            assert!(pages.iter().all(|page| page.len() <= most), "{:?}", pages.iter().map(|page| page.len()).collect::<Vec<_>>());
        }
    };
    let expect = async |writer: &WriterHandle, gone: &[u64]| {
        let standing: Vec<_> = (0..MIXED_ROWS).filter(|row| !gone.contains(row)).map(place).collect();
        for bytes in [rtdb_format::page_limit::SMALLEST_READ_BUDGET, 256 << 20] {
            assert_eq!(ids_in_pages(writer, 256, bytes, 64).await, standing);
            assert_eq!(ids_in_pages(writer, 1, bytes, 1).await, standing[..1]);
        }
    };
    bounded(&writer).await;
    expect(&writer, &[]).await;

    cell.at(2_000);
    cell.erase(&writer, erase_place(20, 7)).await.unwrap();
    cell.erase(&writer, erase_place(21, 40)).await.unwrap();
    expect(&writer, &[7, 40]).await;

    writer.retained_root(None).await.unwrap();
    let before: Vec<_> = published_data(&writer).await.into_iter().map(|data| data.key).collect();
    compact_all(&cell, DATABASE, &writer).await;
    writer.retained_root(None).await.unwrap();
    assert!(published_data(&writer).await.iter().all(|data| !before.contains(&data.key)), "the merge replaced the flushed file");
    bounded(&writer).await;
    expect(&writer, &[7, 40]).await;
}

/// A worker with its own 64 MiB allowance must merge overlapping versions of the large rows.
#[tokio::test]
async fn a_worker_of_64_mib_merges_large_rows_with_their_new_versions() {
    let (cell, writer) = flushed_mixed_rows().await;
    cell.at(2_000);
    for (key, row) in (10..).zip(LARGE_ROWS.into_iter().step_by(2)) { writer.transact(put_noise(key, [row])).await.unwrap(); }
    writer.flush().await.unwrap().expect("live rows are due");
    writer.retained_root(None).await.unwrap();
    let before: Vec<_> = published_data(&writer).await.into_iter().map(|data| data.key).collect();

    assert!(before.len() >= 2, "both flushes must supply input files");
    compact_all_on(&cell.jobs_within(64 << 20), &cell, DATABASE, &writer).await;
    writer.retained_root(None).await.unwrap();
    let after = published_data(&writer).await;
    assert!(!after.is_empty());
    assert!(after.iter().all(|data| !before.contains(&data.key)), "the merge replaced every input file");
    let standing: Vec<_> = (0..MIXED_ROWS).map(place).collect();
    assert_eq!(ids_in_pages(&writer, 256, rtdb_format::page_limit::SMALLEST_READ_BUDGET, 64).await, standing);
}

/// A parent with row 1 under a root a fork child was born on, which erased that row and was then disposed.
async fn a_disposed_issuer_with_a_fork_child() -> (Cell, u64, [u8; 32]) {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.at(2_000);
    cell.erase(&parent, erase(2, 1)).await.unwrap();
    let (private_at, private_digest) = parent.retained_root(None).await.unwrap();
    assert!(at < private_at);
    drop(parent);
    Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    (cell, private_at, private_digest)
}

#[tokio::test]
async fn a_disposed_issuers_erase_reaches_the_fork_child_that_still_reads_its_files() {
    let (cell, at, digest) = a_disposed_issuer_with_a_fork_child().await;
    let catalog = rtdb_catalog::page_names::root_ref(DATABASE, rtdb_value::coord::Lsn(at), digest);
    let names = cell.erasure().object_names(DATABASE).await.unwrap();
    let private_top = rtdb_catalog::page_names::root_key(&catalog, &names).unwrap();
    cell.lose(&private_top).await;
    assert!(rtdb_fold_persisted::durable_roots::object_at(cell.store.as_ref(), DATABASE, logkeeper_contract::Lsn(at), rtdb_fold_persisted::durable_roots::RootNamed::Catalog(digest)).await.is_ok());
    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD), "{outcome:?}");
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "{outcome:?}");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 0);
}

#[tokio::test]
async fn an_erase_of_a_disposed_issuer_with_no_root_left_that_a_fork_child_still_reads_is_refused_as_an_incident() {
    let (cell, _, _) = a_disposed_issuer_with_a_fork_child().await;
    let prefix = rtdb_fold_persisted::durable_roots::roots_prefix_key(DATABASE).unwrap();
    for object in cell.store.list(Some(&prefix)).await.unwrap() {
        cell.lose(&object.key).await;
    }

    let before = cell.incidents.count(rtdb_erasure::incidents::ISSUER_UNRESOLVED_TOTAL);
    let refused = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, rtdb_erasure::errors::ERASURE_INCIDENT, "{refused:?}");
    assert!(cell.incidents.count(rtdb_erasure::incidents::ISSUER_UNRESOLVED_TOTAL) > before, "the incident is counted");
}

/// Unrun. The issuer erases a unit and is dropped without a root past the erase, as a lost database is. Its fork lives, so the
/// disposal does not settle. The search ends only once the last root is gone and the fork's own entry was searched.
#[tokio::test]
async fn the_search_of_an_ended_issuer_waits_for_its_roots_and_for_its_forks_own_search() {
    use rtdb_erasure::progress::EraseProgressRecords;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.at(2_000);
    erase_unit(&cell, &mut parent, DATABASE, &[0x11; 16]).await;
    let position = *rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap().last().unwrap();
    drop(parent);
    let evidence = async || EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(DATABASE, position).await.unwrap();
    let pass = async |issuer| Collector::over(&cell.erasure(), cell.keeper_time(issuer)).run_erasures(issuer).await;
    assert!(pass(DATABASE).await.unwrap()[&position].unsearched, "the only root is older than the erase");

    let ended = cell.end(DATABASE).await;
    let dispose = async || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE))
        .dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), ended).await.unwrap();
    dispose().await;
    let _pinned = pass(DATABASE).await;
    assert!(!evidence().await.nothing_left_to_search, "the fork still pins a root of the issuer");

    let mut child = cell.writer(CHILD, 1).await;
    child.retained_root(None).await.unwrap();
    rtdb_lineage::lineage::close_edge(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();
    dispose().await;
    let roots = rtdb_fold_persisted::durable_roots::roots_prefix_key(DATABASE).unwrap();
    assert!(cell.store.list(Some(&roots)).await.unwrap().is_empty(), "nothing pins a root of the issuer any more");
    let _refused = pass(DATABASE).await.unwrap_err();
    assert!(!evidence().await.nothing_left_to_search, "the fork's own entry was not searched");

    pass(CHILD).await.unwrap();
    let _refused = pass(DATABASE).await.unwrap_err();
    let ended = evidence().await;
    assert!(ended.nothing_left_to_search && ended.searched.is_none());
    assert!(ended.disposed.is_empty(), "the disposal still waits for the fork");

    // The fork publishes one more root over files whose mask may lack the erase. Only a pass for the ended issuer settles that.
    child.transact(put(2, 2, "later")).await.unwrap();
    let root = child.retained_root(None).await.unwrap();
    cell.erasure().owe_root(DATABASE, CHILD, root, None).await.unwrap();
    assert!(evidence().await.owes_a_root());
    let _refused = pass(DATABASE).await.unwrap_err();
    assert!(!evidence().await.owes_a_root(), "the pass audited what the fork reads");
}

#[tokio::test]
async fn a_writer_stopped_between_an_erase_entry_and_its_masking_mark_leaves_its_successor_a_mark_covering_the_entry() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "erased")).await.unwrap();
    let marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
        rtdb_store::register::RegisterStore::new(cell.marks_space()),
        "test".to_owned(),
        cell.lease.clone(),
    );
    marks.open(cell.store.as_ref(), DATABASE, u64::MAX, None).await.unwrap();
    cell.marks.failing.store(true, Ordering::SeqCst);
    cell.at(2_000);
    cell.erase(&writer, erase(2, 1)).await.unwrap_err();
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, None);
    let entries = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();
    assert!(!entries.is_empty(), "the entry was written before the mark");

    cell.marks.failing.store(false, Ordering::SeqCst);
    drop(writer);
    let _successor = cell.writer(DATABASE, 2).await;
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, entries.last().copied());
}

/// Publishes through the opener of the test's cell, as a node's disposal does.
struct OpenerPublisher<'a>(&'a rtdb_writer::DatabaseOpener);

impl rtdb_erasure::OwedErases for OpenerPublisher<'_> {
    fn publish<'a>(&'a self, log: &'a rtdb_log::DatabaseLog, _: rtdb_log::ended::LogEnded)
        -> logkeeper_contract::BoxFuture<'a, rtdb_value::error::Result<()>>
    {
        Box::pin(async move {
            let head = log.head().await.map_err(rtdb_log::log_error)?;
            self.0.finish_ended_erasure(log.clone(), head).await
        })
    }
}

/// A parent commits an erase, its writer stops before the mark rises, and the parent is dropped while a fork lives.
///
/// `quarantined` ends the log as the drop of a quarantined database does: nobody installs a segment first, and the End names
/// the held batch of the last one, which is the batch of the erase.
async fn dropped_with_an_owed_erase(quarantined: bool) -> (Cell, rtdb_log::DatabaseLog, rtdb_log::ended::LogEnded) {
    let (cell, log, ended, _) = dropped_with_an_owed_erase_above_a_root(quarantined, true).await;
    (cell, log, ended)
}

/// [`dropped_with_an_owed_erase`], with the root below the erase. Without `forked` no fork of it was born yet.
async fn dropped_with_an_owed_erase_above_a_root(quarantined: bool, forked: bool)
    -> (Cell, rtdb_log::DatabaseLog, rtdb_log::ended::LogEnded, (u64, [u8; 32]))
{
    use logkeeper_contract::{Ending, Next, SealEnvelope};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    rtdb_lineage::birth_records::write_birth(cell.store.as_ref(), DATABASE, DATABASE).await.unwrap();
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    if forked {
        cell.child(DATABASE, at, root).await;
        assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1);
    }
    cell.marks.failing.store(true, Ordering::SeqCst);
    cell.at(2_000);
    cell.erase(&parent, erase(2, 1)).await.unwrap_err();
    cell.marks.failing.store(false, Ordering::SeqCst);
    drop(parent);

    let log = cell.logs.observer(DATABASE);
    let hot = log.head().await.unwrap();
    let ending = |end| Next::End(Ending::Closed { expected_end: end, memo: bytes::Bytes::new() });
    let dropped = if quarantined {
        let held = log.segments().latest_seal(&hot.value.segment().unwrap()).await.unwrap().expect("the batch of the erase");
        let drop = SealEnvelope::new(&log.log_ref(), hot.version, ending(held.last)).recovering(held);
        let dropped = log.heads().seal(drop).await.unwrap().into_head();
        assert!(dropped.value.matches_held_terminal(&log.log_ref(), &held));
        dropped
    } else {
        let fenced = log.heads().seal(SealEnvelope::new(&log.log_ref(), hot.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await.unwrap().into_head();
        let end = fenced.value.segment().unwrap().genesis.predecessor_end();
        log.heads().seal(SealEnvelope::new(&log.log_ref(), fenced.version, ending(end))).await.unwrap().into_head()
    };
    let ended = rtdb_log::ended::LogEnded::checked(DATABASE, rtdb_log::ended::EndWitness::Drop(&dropped)).unwrap();

    (cell, log, ended, (at, root))
}

/// The fork is born, and closes its edge, while the disposal is under way.
struct BirthDuringPublication<'a> {
    cell: &'a Cell,
    at: u64,
    root: [u8; 32],
}

impl rtdb_erasure::OwedErases for BirthDuringPublication<'_> {
    fn publish<'a>(&'a self, _: &'a rtdb_log::DatabaseLog, _: rtdb_log::ended::LogEnded)
        -> logkeeper_contract::BoxFuture<'a, rtdb_value::error::Result<()>>
    {
        Box::pin(async {
            self.cell.child(DATABASE, self.at, self.root).await;
            rtdb_lineage::lineage::close_edge(self.cell.store.as_ref(), DATABASE, CHILD).await?;
            Err(Anomaly::gone("This member cannot open the database"))
        })
    }
}

/// Unrun. A fork that was under way when the disposal began is born during it. The mark stays open over the erase that the
/// fork lacks, and the next pass publishes it.
#[tokio::test]
async fn a_fork_born_during_the_disposal_of_its_parent_gets_the_owed_erase() {
    use rtdb_erasure::DropOrder;
    use rtdb_erase_ledger::masking_mark::MarkStanding;
    use rtdb_lineage::lineage;

    for quarantined in [false, true] {
        let (cell, log, ended, (at, root)) = dropped_with_an_owed_erase_above_a_root(quarantined, false).await;
        let (store, storage) = (cell.store.as_ref(), cell.erasure());
        let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
        let marks = cell.storage.masking_marks().cloned().unwrap();
        lineage::open_birth_edge(store, DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, Some((at, root))).await.unwrap();

        let birth = BirthDuringPublication { cell: &cell, at, root };
        let kept = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder { owed: &birth, ..DropOrder::unknown() }).await.unwrap_err();
        assert_eq!(kept.code, rtdb_erasure::errors::UNCERTIFIED_COVERAGE);
        assert!(matches!(marks.standing(store, ended).await.unwrap(), MarkStanding::Open(mark) if mark.erase.is_none()));

        let publisher = OpenerPublisher(&cell.storage);
        let _uncertified = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder { owed: &publisher, ..DropOrder::unknown() }).await;
        assert!(matches!(marks.standing(store, ended).await.unwrap(), MarkStanding::Closed(mark) if mark.erase().is_some()));
        cell.past_lease();
        assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 0, "the fork inherits the erase");
    }
}

/// Unrun. The disposal finds nobody and closes the mark over the owed erase. A fork that was prepared before it is refused
/// at its edge, and so is an attempt whose edge expired and was pruned, at its birth. Neither ever reads the erased row.
#[tokio::test]
async fn a_fork_prepared_before_the_disposal_is_not_born_after_its_mark_closed() {
    use rtdb_erasure::DropOrder;
    use rtdb_erase_ledger::masking_mark::MarkStanding;
    use rtdb_fold_persisted::durable_roots::ForkCut;
    use rtdb_lineage::{errors::LINEAGE_UNLINKED, lineage};

    let (cell, log, ended, (at, root)) = dropped_with_an_owed_erase_above_a_root(true, false).await;
    let (store, storage) = (cell.store.as_ref(), cell.erasure());
    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    let marks = cell.storage.masking_marks().cloned().unwrap();
    let attempt = Uuid::from_u128(1);
    lineage::open_birth_edge(store, DATABASE, CHILD, 0, attempt, 2_500, Some((at, root))).await.unwrap();
    cell.at(3_000);
    lineage::settle_expired_edges(store, DATABASE, rtdb_domain::lapse::WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(3_000))).await.unwrap();

    let _uncertified = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder::unknown()).await;
    assert!(matches!(marks.standing(store, ended).await.unwrap(), MarkStanding::Closed(mark) if mark.erase().is_none()));

    let edge = lineage::open_birth_edge(store, DATABASE, SIBLING, 3_000, attempt, i64::MAX, Some((at, root))).await.unwrap_err();
    assert_eq!(edge.code, LINEAGE_UNLINKED);
    let window = rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW;
    let birth = cell.logs.bear_fork(CHILD, DATABASE, at, root, ForkCut::Head, window).await.unwrap_err();
    assert_eq!(birth.code, LINEAGE_UNLINKED);
    assert!(lineage::children(store, DATABASE).await.unwrap().is_empty());
}

/// The disposal keeps the mark open until somebody publishes the erase. Then the fork loses the row and the mark closes.
async fn the_owed_erase_is_published_before_the_mark_closes(quarantined: bool) {
    use rtdb_erasure::DropOrder;
    use rtdb_erase_ledger::masking_mark::MarkStanding;

    let (cell, log, ended) = dropped_with_an_owed_erase(quarantined).await;
    let marks = cell.storage.masking_marks().cloned().unwrap();
    let storage = cell.erasure();
    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    let kept = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder::unknown()).await.unwrap_err();
    assert_eq!(kept.code, rtdb_erasure::errors::UNCERTIFIED_COVERAGE);
    let standing = || async { marks.standing(cell.store.as_ref(), ended).await.unwrap() };
    assert!(matches!(standing().await, MarkStanding::Open(mark) if mark.erase.is_none()), "the mark cannot close over an owed erase");

    let publisher = OpenerPublisher(&cell.storage);
    let _uncertified = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder { owed: &publisher, ..DropOrder::unknown() }).await;
    let MarkStanding::Closed(mark) = standing().await else { panic!("nothing is owed, so the mark closes") };
    assert!(mark.erase().is_some(), "the closed mark covers the erase");
    assert_eq!(rtdb_lineage::lineage::owed_erase::OwedErase::of(cell.store.as_ref(), DATABASE).await.unwrap(), None);
    cell.past_lease();
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 0, "the fork inherits the erase");
}

#[tokio::test]
async fn a_dropped_parent_publishes_its_owed_erase_to_a_living_fork_before_its_mark_closes() {
    the_owed_erase_is_published_before_the_mark_closes(false).await;
}

#[tokio::test]
async fn a_quarantined_drop_publishes_the_owed_erase_of_its_held_batch_before_its_mark_closes() {
    the_owed_erase_is_published_before_the_mark_closes(true).await;
}

/// Refuses every publication, with a code that calls a retry useless.
struct RefusingPublisher;

impl rtdb_erasure::OwedErases for RefusingPublisher {
    fn publish<'a>(&'a self, _: &'a rtdb_log::DatabaseLog, _: rtdb_log::ended::LogEnded)
        -> logkeeper_contract::BoxFuture<'a, rtdb_value::error::Result<()>>
    {
        Box::pin(async { Err(Anomaly::gone("This member cannot open the database")) })
    }
}

/// An operator's statement about every keeper store that does not answer for itself.
struct EveryStoreDestroyed;

impl rtdb_log::unread::DestroyedStores for EveryStoreDestroyed {
    fn statement<'a>(&'a self, _: &'a logkeeper_contract::Member)
        -> logkeeper_contract::BoxFuture<'a, rtdb_value::error::Result<Option<String>>>
    {
        Box::pin(async { Ok(Some("shredded".to_owned())) })
    }
    fn answered(&self, _: &logkeeper_contract::Member, _: &str) {}
}

/// A refusal over a log that opens whole proves no loss, whatever its code says about a retry. The mark stays open, no
/// erase is recorded as lost, and a later pass that can publish still does.
#[tokio::test]
async fn a_refused_publication_over_a_whole_log_only_makes_the_disposal_wait() {
    use rtdb_erasure::{DropOrder, incidents::{DISPOSAL_WAITS_TOTAL, OWED_ERASE_TOTAL}};
    use rtdb_erase_ledger::masking_mark::MarkStanding;
    use rtdb_lineage::lineage::owed_erase::OwedErase;

    let (cell, log, ended) = dropped_with_an_owed_erase(false).await;
    let (store, storage) = (cell.store.as_ref(), cell.erasure());
    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    let marks = cell.storage.masking_marks().cloned().unwrap();
    for pass in 1..=2 {
        // The statement about the keepers changes nothing while they answer and the log opens.
        let order = DropOrder { owed: &RefusingPublisher, destroyed: &EveryStoreDestroyed, ..DropOrder::unknown() };
        let kept = collector.dispose_ordered(&cell.key_retirement, &log, ended, order).await.unwrap_err();
        assert_eq!(kept.code, rtdb_erasure::errors::UNCERTIFIED_COVERAGE);
        assert!(matches!(marks.standing(store, ended).await.unwrap(), MarkStanding::Open(mark) if mark.erase.is_none()));
        assert_eq!(OwedErase::of(store, DATABASE).await.unwrap(), None);
        assert!(OwedErase::flagged(store, CHILD).await.unwrap().is_empty());
        assert_eq!((cell.incidents.count(DISPOSAL_WAITS_TOTAL), cell.incidents.count(OWED_ERASE_TOTAL)), (pass, 0));
    }

    let publisher = OpenerPublisher(&cell.storage);
    let _uncertified = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder { owed: &publisher, ..DropOrder::unknown() }).await;
    assert!(matches!(marks.standing(store, ended).await.unwrap(), MarkStanding::Closed(mark) if mark.erase().is_some()));
}

/// Every keeper lost the segment of the owed erase, which lies above the newest stored root. Without a statement about the
/// stores the disposal waits. With one, the fork is flagged with the lost range and with the erase as its ledger entry
/// describes it, and only then does the mark close.
#[tokio::test]
async fn an_owed_erase_in_a_lost_range_above_the_root_is_named_on_the_living_fork() {
    use rtdb_erasure::{DropOrder, incidents::OWED_ERASE_TOTAL};
    use rtdb_erase_ledger::{erase_ledger, masking_mark::MarkStanding};
    use rtdb_fold_persisted::durable_roots::{self, ColdRoot};
    use rtdb_lineage::lineage::{owed_erase::OwedErase, unread::UnreadableProof};
    use rtdb_value::{coord::Version, ordered_hex::hex_bytes};

    let (cell, log, ended) = dropped_with_an_owed_erase(false).await;
    let (store, storage) = (cell.store.as_ref(), cell.erasure());
    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    let marks = cell.storage.masking_marks().cloned().unwrap();
    let rooted = durable_roots::root_objects(store, DATABASE).await.unwrap().into_iter()
        .filter_map(|(_, root)| match root.unwrap() { ColdRoot::Root(root) => Some(root.through.0), _ => None })
        .max().expect("the root the fork was cut from");
    let position = *erase_ledger::listed(store, "test", DATABASE).await.unwrap().last().expect("the entry precedes the mark");
    assert!(position > rooted, "the owed erase stands above the root");
    cell.logs.replace_keepers(2_000);

    let publisher = OpenerPublisher(&cell.storage);
    let kept = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder { owed: &publisher, ..DropOrder::unknown() }).await.unwrap_err();
    assert_eq!(kept.code, rtdb_erasure::errors::UNCERTIFIED_COVERAGE);
    assert!(matches!(marks.standing(store, ended).await.unwrap(), MarkStanding::Open(_)), "a store that may return proves no loss");
    assert_eq!(OwedErase::of(store, DATABASE).await.unwrap(), None);

    let order = DropOrder { owed: &publisher, destroyed: &EveryStoreDestroyed, ..DropOrder::unknown() };
    // The order says nothing about retention holds, so the disposal goes no further than the mark.
    let _uncertified = collector.dispose_ordered(&cell.key_retirement, &log, ended, order).await;
    let owed = OwedErase::of(store, DATABASE).await.unwrap().expect("the erase can never be published");
    assert_eq!(OwedErase::flagged(store, CHILD).await.unwrap(), std::slice::from_ref(&owed));
    assert_eq!((owed.end, owed.erased_through, &owed.relatives), (ended.end().0, None, &BTreeSet::from([CHILD])));
    let lost = owed.unreadable.first().expect("the lost range is named");
    assert_eq!(lost.from, rooted + 1, "everything above the root was asked for");
    assert!(owed.unreadable.iter().any(|range| (range.from..=range.through).contains(&position)));
    assert!(matches!(&lost.proof, UnreadableProof::StoredNowhere { destroyed, .. }
        if !destroyed.is_empty() && destroyed.iter().all(|store| store.statement == "shredded")));
    let [named] = owed.named.as_slice() else { panic!("one erase is owed: {:?}", owed.named) };
    assert_eq!(named.position, position);
    assert_eq!(named.erase_ids, [hex_bytes(&rtdb_typed::submit::erasure_id(Version(position), 0))], "the id its caller would have got");
    let (_, subjects) = erase_ledger::subjects(store, "test", DATABASE, position).await.unwrap();
    let iids: BTreeSet<String> = subjects.tables[&table()].keys().map(|iid| hex_bytes(&iid.0)).collect();
    assert_eq!(iids.len(), 1, "the erase names one row");
    assert_eq!(named.rows, std::collections::BTreeMap::from([(format!("{}.{}", table().schema, table().table), iids)]));
    assert_eq!(cell.incidents.count(OWED_ERASE_TOTAL), 1);
    let MarkStanding::Closed(mark) = marks.standing(store, ended).await.unwrap() else { panic!("the fork is flagged, so the mark closes") };
    assert_eq!(mark.erase(), None, "the mark claims no erase that nobody published");
}

/// A stored record ends the review of a lost erase. So a pass that cannot store it has raised the alert already.
#[tokio::test]
async fn an_operator_is_told_of_a_lost_erase_before_its_record_is_stored() {
    use rtdb_erasure::{DropOrder, incidents::OWED_ERASE_TOTAL};
    use rtdb_erase_ledger::masking_mark::MarkStanding;
    use rtdb_lineage::lineage::owed_erase::OwedErase;
    use rtdb_unit_store::passthrough::{Passthrough, Register};

    let (cell, log, ended) = dropped_with_an_owed_erase(false).await;
    let (store, storage) = (cell.store.as_ref(), cell.erasure());
    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    cell.logs.replace_keepers(2_000);
    let flag = Passthrough::register_entry(Register::Lineage, &format!("{}/owed-erases/{}", CHILD.simple(), DATABASE.simple())).unwrap();
    store.create(flag.key(), bytes::Bytes::from_static(b"damaged")).await.unwrap();

    let publisher = OpenerPublisher(&cell.storage);
    let order = DropOrder { owed: &publisher, destroyed: &EveryStoreDestroyed, ..DropOrder::unknown() };
    collector.dispose_ordered(&cell.key_retirement, &log, ended, order).await.unwrap_err();
    assert_eq!(OwedErase::of(store, DATABASE).await.unwrap(), None);
    let marks = cell.storage.masking_marks().cloned().unwrap();
    assert!(matches!(marks.standing(store, ended).await.unwrap(), MarkStanding::Open(_)));
    assert_eq!(cell.incidents.count(OWED_ERASE_TOTAL), 1);
}

/// While one pass publishes, another pass publishes first and closes the mark, and then the log goes. What the first pass
/// reads after that is a refusal over a lost range, which on its own means a lost erase.
struct RacedPublisher<'a> {
    collector: &'a Collector,
    retirement: &'a rtdb_keys::KeyRetirement,
    winner: OpenerPublisher<'a>,
    logs: &'a cell_logs::CellLogs,
}

impl rtdb_erasure::OwedErases for RacedPublisher<'_> {
    fn publish<'a>(&'a self, log: &'a rtdb_log::DatabaseLog, ended: rtdb_log::ended::LogEnded)
        -> logkeeper_contract::BoxFuture<'a, rtdb_value::error::Result<()>>
    {
        Box::pin(async move {
            let order = rtdb_erasure::DropOrder { owed: &self.winner, ..rtdb_erasure::DropOrder::unknown() };
            let _uncertified = self.collector.dispose_ordered(self.retirement, log, ended, order).await;
            self.logs.replace_keepers(2_000);
            Err(Anomaly::gone("The log is gone"))
        })
    }
}

#[tokio::test]
async fn a_pass_that_loses_the_race_for_the_mark_records_no_lost_erase() {
    use rtdb_erasure::{DropOrder, incidents::OWED_ERASE_TOTAL};
    use rtdb_erase_ledger::masking_mark::MarkStanding;
    use rtdb_lineage::lineage::owed_erase::OwedErase;

    let (cell, log, ended) = dropped_with_an_owed_erase(false).await;
    let (store, storage) = (cell.store.as_ref(), cell.erasure());
    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    let raced = RacedPublisher { collector: &collector, retirement: &cell.key_retirement, winner: OpenerPublisher(&cell.storage), logs: &cell.logs };
    let order = DropOrder { owed: &raced, destroyed: &EveryStoreDestroyed, ..DropOrder::unknown() };
    let kept = collector.dispose_ordered(&cell.key_retirement, &log, ended, order).await.unwrap_err();
    assert_eq!(kept.code, rtdb_erasure::errors::UNCERTIFIED_COVERAGE);
    assert!(kept.message.as_deref().is_some_and(|message| message.contains("Another disposal pass closed it meanwhile")), "{kept:?}");

    let marks = cell.storage.masking_marks().cloned().unwrap();
    let MarkStanding::Closed(mark) = marks.standing(store, ended).await.unwrap() else { panic!("the winner closed the mark") };
    assert!(mark.erase().is_some(), "the winner published the erase");
    assert_eq!(OwedErase::of(store, DATABASE).await.unwrap(), None);
    assert!(OwedErase::flagged(store, CHILD).await.unwrap().is_empty());
    assert_eq!(cell.incidents.count(OWED_ERASE_TOTAL), 0);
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

    cell.advance_by(3_000);
    cell.erase(&parent, erase(6, 2)).await.unwrap();
    parent.retained_root(None).await.unwrap();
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
async fn a_childs_history_built_before_an_erase(barrier: Option<Arc<super::cell_logs::AppendBarrier>>) -> (Cell, WriterHandle, WriterHandle, rtdb_maintenance::jobs::JobRequest, rtdb_catalog::PublishRecord) {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "inherited")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.logs.with_append_barrier(barrier).writer(CHILD, 1).await.unwrap();
    cell.at(2_000);
    child.transact(put(3, 1, "the child's own, before the erase")).await.unwrap();
    child.retained_root(None).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        use rtdb_lineage::{lineage::fork_fence::FenceLease, lineage::fork_fence::FenceLeaseState};
        loop {
            let held = FenceLease::read(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();
            if held.is_none_or(|(lease, _)| matches!(lease.state, FenceLeaseState::Ended { .. })) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    let cancellation = tokio_util::sync::CancellationToken::new();
    let request = cell.jobs.artefact_requests(CHILD, child.job_root().await.unwrap().unwrap(), &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, .. } if kind == rtdb_catalog::derived::entity_history::DESCRIPTOR.id.as_str()))
        .expect("the child's tries lack their entity history");
    let built = cell.jobs.build(&request, &cancellation).await.unwrap().expect("the root offers the artefact");
    (cell, parent, child, request, built)
}

/// The objects of the entity histories `db` reads of the table, through its successors.
async fn history_objects(db: &WriterHandle) -> BTreeSet<rtdb_blob::key::ObjectKey> {
    let catalog = db.applied_head().await.unwrap().catalog().clone();
    let tries = catalog.tries(&table()).await.unwrap();
    tries.files().iter().map(|file| &file.descriptor).flat_map(|descriptor| descriptor.artefacts.iter())
        .filter(|artefact| artefact.metadata.as_ref().is_some_and(|record| record.kind() == rtdb_catalog::derived::entity_history::DESCRIPTOR.id.as_str()))
        .map(|artefact| {
            let name: rtdb_value::object::ObjectName = artefact.object.as_ref().unwrap().name.clone().unwrap().try_into().unwrap();
            rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap()
        })
        .collect()
}

/// The parent erases row 1 and its pass patches every file of the subtree holding it: the erase's ledger position.
async fn erased_and_patched(cell: &Cell, parent: &WriterHandle) -> u64 {
    cell.at(3_000);
    cell.erase(parent, erase(4, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let outcomes = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (position, first) = outcomes.into_iter().last().unwrap();
    assert!(first.patched > 0 && first.audit == Some(EraseAudit::default()), "{first:?}");
    position
}

#[tokio::test]
async fn a_late_history_stays_hidden_and_is_punctured_when_its_publication_is_rooted() {
    let barrier = Arc::new(super::cell_logs::AppendBarrier::default());
    let (cell, parent, child, request, built) = a_childs_history_built_before_an_erase(Some(Arc::clone(&barrier))).await;
    let artefacts: Vec<_> = built.derivations().iter()
        .flat_map(|derivation| derivation.artefacts().iter().map(|(name, _)| *name))
        .collect();
    let [history] = artefacts.as_slice() else { panic!("expected one entity history") };
    let history = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(*history).unwrap()).unwrap();
    barrier.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let publish = child.publish_job(built, request.ledger);
    let erase = async {
        tokio::time::timeout(std::time::Duration::from_secs(10), barrier.entered.notified()).await.unwrap();
        let position = erased_and_patched(&cell, &parent).await;
        barrier.release.notify_one();
        position
    };
    let (published, position) = logkeeper_effects::join2(publish, erase).await;
    assert_eq!(published.unwrap(), rtdb_catalog::Decision::Applied);
    child.retained_root(None).await.unwrap();
    assert!(history_objects(&cell.reader(CHILD).await).await.is_empty());
    assert!(matches!(cell.units().read_object(&history, ObjectRead::Range(0..1)).await,
        Err(rtdb_blob::error::Error::KeyPunctured { .. })));
    let audit = ErasureAudit::over(&cell.erasure()).audit_erasures(DATABASE).await.unwrap();
    assert_eq!(audit.get(&position), Some(&EraseAudit::default()));

    let second = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert!(second.reached.is_empty());
    assert!(second.audit.is_none());
    assert_eq!(second.punctured, 0);
}

#[tokio::test]
async fn a_history_planned_after_the_erase_is_left_in_the_view_and_open_by_its_next_pass() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let (cell, mut parent, mut child, _, _) = a_childs_history_built_before_an_erase(None).await;
    let position = erased_and_patched(&cell, &mut parent).await;

    child.retained_root(None).await.unwrap();
    let cancellation = tokio_util::sync::CancellationToken::new();
    let request = cell.jobs.artefact_requests(CHILD, child.job_root().await.unwrap().unwrap(), &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, .. } if kind == rtdb_catalog::derived::entity_history::DESCRIPTOR.id.as_str()))
        .expect("the child's tries lack their entity history");
    assert_eq!(request.ledger.newest(*DATABASE.as_bytes()), Some(position), "the job is planned under the erase");
    let built = cell.jobs.build(&request, &cancellation).await.unwrap().expect("the root offers the artefact");
    assert_eq!(child.accept_job(request.clone(), JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
    child.retained_root(None).await.unwrap();
    let histories = history_objects(&cell.reader(CHILD).await).await;
    assert_eq!(histories.len(), 1);

    let next = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(next.audit, Some(EraseAudit::default()), "{next:?}");
    assert_eq!(next.patched, 0, "{next:?}");
    assert_eq!(history_objects(&cell.reader(CHILD).await).await, histories);
    for history in &histories {
        assert!(cell.units().read_object(history, ObjectRead::Range(0..1)).await.is_ok(), "the history planned under the erase still opens");
    }
}

/// One transaction that erases row 1 and then puts it again, and puts row 2 and then erases it: row 1's erase is
/// ordered before its re-insert at the same system time, and row 2's after its put.
fn erase_then_reinsert(key: u8) -> GuardedWrite {
    let mut transact = erase(key, 1);
    transact.then.rows.extend(put(key, 1, "re-inserted after its erase").then.rows);
    transact.then.rows.extend(put(key, 2, "put before its erase").then.rows);
    transact.then.rows.extend(erase(key, 2).then.rows);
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
    cell.erase(&parent, erase_then_reinsert(2)).await.unwrap();
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let iids = parent.applied_head().await.unwrap().snapshot().iids(&table());
    let ordinals = subjects.of(&table()).unwrap();
    assert!(ordinals[&iids.of(&EntityId::Integer(1))] < ordinals[&iids.of(&EntityId::Integer(2))],
        "the entry records each erase's ordinal in its transaction: {ordinals:?}");
    let (at, root) = parent.retained_root(None).await.unwrap();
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
    cell.erase(&writer, erase_then_reinsert(2)).await.unwrap();
    writer.retained_root(None).await.unwrap();

    let outcome = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert_eq!(outcome.audit, Some(EraseAudit::default()), "the audit finds no covered version left: {outcome:?}");
    let reader = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&reader).await, 1, "the pass patched row 1's earlier version and row 2's put, and kept row 1's re-insert");
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.units().as_ref(), "test", DATABASE, position).await.unwrap();
    let catalog = reader.applied_head().await.unwrap().catalog().clone();
    let slug = catalog.table_catalog().entry(&table()).unwrap().slug.clone();
    for descriptor in catalog.tries(&table()).await.unwrap().files().iter().map(|entry| &entry.descriptor) {
        assert!(!ErasureAudit::over(&cell.erasure()).content_holds(&table(), &slug, descriptor, &subjects).await.unwrap(),
            "the re-insert is no version the erase covers");
    }
}

/// The same gap in a database without relatives. An unknown order counts as a retention hold and keeps it. An order with a hold
/// decision destroys it, and the incident that names the lost range outlives it.
#[tokio::test]
async fn a_lone_dropped_database_with_a_gap_goes_only_on_a_statement_and_leaves_its_incident() {
    use rtdb_erasure::{DropOrder, OrderedHolds};
    use rtdb_fold_persisted::durable_roots::{self, ColdRoot};
    use rtdb_lineage::lineage::unread::DisposedUnread;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    rtdb_lineage::birth_records::write_birth(cell.store.as_ref(), DATABASE, DATABASE).await.unwrap();
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "kept")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    writer.transact(put(2, 2, "kept too")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let ended = cell.end(DATABASE).await;
    let end = ended.end().0;
    let storage = cell.erasure();
    let store = cell.store.as_ref();
    for (key, root) in durable_roots::root_objects(store, DATABASE).await.unwrap() {
        if matches!(root, Ok(ColdRoot::Root(root)) if root.through.0 == end) { cell.lose(&key).await; }
    }
    let manifest = rtdb_blob::key::ObjectKey::new(format!(
        "{}/manifest", rtdb_reclaim_ledger::receipt_seals::prefix(storage.domain_name(), DATABASE).unwrap(),
    )).unwrap();
    let mut empty = b"RTDB-SEAL-INDEX\x03".to_vec();
    empty.extend_from_slice(&[0_u64.to_be_bytes(); 2].concat());
    cell.plant(&manifest, bytes::Bytes::from(empty)).await;

    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    let log = cell.logs.observer(DATABASE);
    let kept = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder::unknown()).await.unwrap_err();
    assert_eq!(kept.code.name, "rtdb.reclaim/uncertified-coverage");
    assert!(kept.message.as_deref().is_some_and(|message| message.contains("retention holds")), "the wait names its cause: {kept:?}");
    assert_eq!(DisposedUnread::of(store, DATABASE).await.unwrap(), None);
    assert!(!cell.storage.disposed(DATABASE).await.unwrap());

    // The owner reads "none stands", the live writer commits a hold, and an order that names no writer would still arrive. The desk
    // refuses such an order, and the collector keeps waiting for one that is stored.
    let order = |writer_epoch| DropOrder {
        holds: OrderedHolds::Clear { decision: "none stands".into(), listed: Some(DATABASE.as_u128()), ended: None, writer_epoch, ruling: None }, ..DropOrder::unknown()
    };
    let kept = collector.dispose_ordered(&cell.key_retirement, &log, ended, order(None)).await.unwrap_err();
    assert_eq!(kept.code.name, "rtdb.reclaim/uncertified-coverage");
    assert!(kept.message.as_deref().is_some_and(|message| message.contains("writer epoch")), "the wait names its cause: {kept:?}");
    assert_eq!(DisposedUnread::of(store, DATABASE).await.unwrap(), None);
    assert!(!cell.storage.disposed(DATABASE).await.unwrap());

    collector.dispose_ordered(&cell.key_retirement, &log, ended, order(Some(1))).await.unwrap();
    let incident = DisposedUnread::of(store, DATABASE).await.unwrap().expect("the lost range is on record");
    assert_eq!((incident.end, incident.holds.as_str()), (end, "none stands"));
    assert_eq!(incident.uncertified.last().map(|range| range.1), Some(end));
    assert!(incident.relatives.is_empty() && incident.unreadable.is_empty(), "nobody else can miss an erase");
    assert_eq!(incident.not_asked, incident.uncertified, "the incident does not claim a loss that nobody looked for");
    assert!(
        cell.storage.disposed(DATABASE).await.unwrap() || durable_roots::newest_cold(store, DATABASE).await.unwrap().is_none(),
        "the drop is tombstoned, or already swept whole",
    );
}

/// Unrun. A database is dropped with a gap in its log while an instance of a retention hold of it stands in the slot. Part of its
/// tail is lost for good, so the hold may have been told. It leaves the slot and stays on record through every pass
/// without a ruling, and nothing is destroyed. The ruling releases it and lets the disposal go on.
#[tokio::test]
async fn a_told_hold_of_a_dropped_database_with_a_lost_tail_stays_until_the_ruling() {
    use rtdb_erasure::{DropOrder, OrderedHolds};
    use rtdb_format::log_record::scope::FreezeAttempt;
    use rtdb_lineage::lineage::{
        fork_fence::{ForkFence, HoldOpen}, unconfirmed_holds::UnconfirmedHolds, owed_erase::OwedErase, unread::{UnreadableProof, UnreadableRange},
    };

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let store = cell.store.as_ref();
    rtdb_lineage::birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "kept")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    writer.transact(put(2, 2, "kept too")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let attempt = FreezeAttempt { coordinator: rtdb_value::coord::HOME_OWNER, epoch: 1, h: 0 };
    let hold = ForkFence::hold(DATABASE, DATABASE, [1; 32], attempt, [(vec![1], [[7; 32]].into())].into());
    assert!(matches!(hold.open_hold(store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Opened(_)));
    let ended = cell.end(DATABASE).await;
    let end = ended.end().0;
    let storage = cell.erasure();
    for (key, root) in rtdb_fold_persisted::durable_roots::root_objects(store, DATABASE).await.unwrap() {
        if matches!(root, Ok(rtdb_fold_persisted::durable_roots::ColdRoot::Root(root)) if root.through.0 == end) { cell.lose(&key).await; }
    }
    let manifest = rtdb_blob::key::ObjectKey::new(format!(
        "{}/manifest", rtdb_reclaim_ledger::receipt_seals::prefix(storage.domain_name(), DATABASE).unwrap(),
    )).unwrap();
    cell.plant(&manifest, sealing(&[])).await;
    // No log of this suite loses a part for good, so the record that a pass writes about one is planted.
    OwedErase {
        database: DATABASE, end, erased_through: None, last_masking: end, named: Vec::new(), refusal: "planted".into(), relatives: Default::default(),
        unreadable: vec![UnreadableRange { from: end, through: end, proof: UnreadableProof::KeyRetired { segment: Uuid::from_u128(9) } }],
    }.record(store).await.unwrap();

    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    let log = cell.logs.observer(DATABASE);
    for pass in 0..2 {
        let kept = collector.dispose_ordered(&cell.key_retirement, &log, ended, DropOrder::unknown()).await.unwrap_err();
        assert_eq!(kept.code.name, "rtdb.reclaim/uncertified-coverage", "pass {pass}");
        assert!(!ForkFence::stands(store, DATABASE, DATABASE).await.unwrap(), "the slot is free for the family");
        let record = UnconfirmedHolds::of(store, DATABASE).await.unwrap().unwrap();
        assert!(record.told && !record.decided);
        assert_eq!(record.waiting(), (1, 1), "pass {pass}");
        assert!(!cell.storage.disposed(DATABASE).await.unwrap());
    }

    let ruled = DropOrder {
        holds: OrderedHolds::Clear { decision: "none stands".into(), listed: Some(DATABASE.as_u128()), ended: None, writer_epoch: Some(1), ruling: None },
        ..DropOrder::unknown()
    };
    collector.dispose_ordered(&cell.key_retirement, &log, ended, ruled).await.unwrap();
    assert!(UnconfirmedHolds::of(store, DATABASE).await.unwrap().is_none_or(|record| record.kept().next().is_none()));
}

/// An archive manifest that seals the inclusive generation ranges `packs`.
fn sealing(packs: &[(u64, u64)]) -> bytes::Bytes {
    let mut bytes = b"RTDB-SEAL-INDEX\x03".to_vec();
    bytes.extend_from_slice(&0_u64.to_be_bytes());
    bytes.extend_from_slice(&(packs.len() as u64).to_be_bytes());
    for (segment, &(first, last)) in packs.iter().enumerate() {
        bytes.extend_from_slice(&first.to_be_bytes());
        bytes.extend_from_slice(&last.to_be_bytes());
        bytes.extend_from_slice(&(segment as u128 + 1).to_be_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&1_u64.to_be_bytes());
    }
    bytes::Bytes::from(bytes)
}

/// A dropped database's root object is damaged: the newest one, or every one. A damaged object certifies nothing, so the
/// disposal waits and deletes nothing. It is not absent either: once the archive certifies the range, the disposal ends with
/// each damaged object retired by its name.
#[tokio::test]
async fn a_disposal_over_damaged_root_objects_waits_for_certification_and_then_retires_them() {
    use rtdb_fold_persisted::durable_roots;
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    for every in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.transact(put(1, 1, "kept")).await.unwrap();
        writer.retained_root(None).await.unwrap();
        writer.transact(put(2, 2, "kept too")).await.unwrap();
        let parked = writer.park_cold().await.unwrap();
        writer.seal_parked(parked).await.unwrap();
        let ended = cell.end(DATABASE).await;
        let end = ended.end().0;
        let storage = cell.erasure();
        let store = cell.store.as_ref();
        let keys = durable_roots::root_keys(store, DATABASE).await.unwrap();
        let damaged: Vec<_> = keys.into_iter()
            .filter(|key| every || durable_roots::root_key_position(DATABASE, key).is_some_and(|at| at.0 == end)).collect();
        assert!(!damaged.is_empty());
        for key in &damaged { cell.plant(key, bytes::Bytes::from_static(b"damaged")).await; }
        let rooted = match durable_roots::newest_readable(store, DATABASE).await.unwrap() {
            Some(Ok(durable_roots::ColdRoot::Root(root))) => root.through.0,
            Some(Ok(_)) => 0,
            Some(Err(_)) => { assert!(every); 0 }
            None => panic!("a damaged object is not absent"),
        };
        assert!(rooted < end);
        let manifest = rtdb_blob::key::ObjectKey::new(format!(
            "{}/manifest", rtdb_reclaim_ledger::receipt_seals::prefix(storage.domain_name(), DATABASE).unwrap(),
        )).unwrap();
        cell.plant(&manifest, sealing(&[])).await;

        let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
        let log = cell.logs.observer(DATABASE);
        assert_eq!(collector.dispose(&cell.key_retirement, &log, ended).await.unwrap_err().code.name, "rtdb.reclaim/uncertified-coverage");
        assert!(!cell.storage.disposed(DATABASE).await.unwrap());
        for key in &damaged { assert!(cell.stored(key).await, "a damaged object certifies nothing and stays: {key}"); }

        cell.plant(&manifest, sealing(&[(rooted + 1, end)])).await;
        collector.dispose(&cell.key_retirement, &log, ended).await.unwrap();
        let record = CollectionRecords::new(store).final_retirement(DATABASE).await.unwrap();
        for key in &damaged {
            let named = record.as_ref().is_some_and(|record| record.retired_keys().contains(key));
            assert!(named || !cell.stored(key).await, "the disposal owes or has done the deletion of {key}");
        }
    }
}

/// The object of an older root is damaged before an erase is purged. It stops no collection pass, and the erase settles
/// from the roots past it.
#[tokio::test]
async fn an_erase_does_not_wait_for_a_damaged_root_object_that_a_later_root_replaced() {
    use rtdb_erasure::ImageStanding;
    use rtdb_fold_persisted::durable_roots;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    let (older, _) = writer.retained_root(None).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let mut damaged = 0;
    for key in durable_roots::root_keys(cell.store.as_ref(), DATABASE).await.unwrap() {
        if durable_roots::root_key_identity(DATABASE, &key).is_some_and(|(at, _)| at == older) {
            cell.plant(&key, bytes::Bytes::from_static(b"damaged")).await;
            damaged += 1;
        }
    }
    assert!(damaged > 0);

    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    }
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

/// Every root object of a parked database with an open erase is damaged. The erase waits, the alert names each object, and the
/// collection pass stays owed instead of failing. The wake that this asks for stores the root of the head again, the park after
/// it cuts the next one, and the erase settles with the live row intact.
#[tokio::test]
async fn an_erase_over_a_parked_database_with_every_root_object_damaged_ends_with_a_wake() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_fold_persisted::durable_roots;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let keys = durable_roots::root_keys(cell.store.as_ref(), DATABASE).await.unwrap();
    for key in &keys { cell.plant(key, bytes::Bytes::from_static(b"damaged")).await; }

    let log = cell.logs.observer(DATABASE);
    cell.advance_by(60_000_000);
    let collected = Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    assert_eq!(collected.deleted, 0);
    assert!(collected.pending > 0, "the pass stays owed");
    let ImageStanding::Owed { held: held @ ImagesHeld::Root, erase_by, .. } = collector().review_images(&log, DATABASE, position).await.unwrap() else {
        panic!("a root that does not open proves nothing for the erase");
    };
    let alert = collector().raise_images_held(DATABASE, position, DATABASE, erase_by, held, None).await.to_string();
    for key in &keys { assert!(alert.contains(key.as_str()), "the alert names {key}: {alert}"); }

    let mut woken = cell.writer(DATABASE, 2).await;
    let parked = woken.park_cold().await.unwrap();
    woken.seal_parked(parked).await.unwrap();
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    }
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1);
}

/// The same damage under a database that stays awake and takes no write. The owed collection names the damaged root, and the
/// writer, told that name, cuts one new root in its place. A second request for the same root cuts nothing.
#[tokio::test]
async fn an_erase_over_an_awake_database_with_every_root_object_damaged_ends_without_a_write() {
    use rtdb_erasure::{ByReachability, HistoryWriter, ImageStanding};
    use rtdb_fold_persisted::durable_roots;
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    writer.flush().await.unwrap();
    writer.reclaim_keys().await.unwrap();
    for key in durable_roots::root_keys(cell.store.as_ref(), DATABASE).await.unwrap() {
        cell.plant(&key, bytes::Bytes::from_static(b"damaged")).await;
    }
    let newest = || async {
        let register = CollectionRecords::new(cell.store.as_ref()).read_root_register(DATABASE).await.unwrap().unwrap();
        register.root_published().max().unwrap()
    };
    let damaged = newest().await;

    let log = cell.logs.observer(DATABASE);
    cell.advance_by(60_000_000);
    let collected = Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    assert!(collected.pending > 0, "the pass stays owed");
    let head = log.head().await.unwrap();
    let needed = || async {
        ByReachability::without_retirement().history_writer_needed(&cell.erasure(), &log, &head, &rtdb_log::unread::NoneDestroyed).await.unwrap()
    };
    assert_eq!(needed().await, HistoryWriter::ReplaceRoot(Some(damaged)));
    writer.reclaim_keys().await.unwrap();
    assert_eq!(newest().await, damaged, "a visit that is told nothing reads no root object and cuts no root");

    writer.replace_damaged_root(Some(damaged)).await.unwrap();
    let replaced = newest().await;
    assert!(replaced.0 > damaged.0, "the new root is a later one");
    assert_eq!(needed().await, HistoryWriter::NotNeeded);
    writer.replace_damaged_root(Some(damaged)).await.unwrap();
    assert_eq!(newest().await, replaced, "a late request names a root that is no longer the newest");

    for _ in 0..3 {
        cell.advance_by(60_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    }
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1);
}

/// A writer stops over a damaged newest root object. The next one opens from the root below it and the whole log above that,
/// loses no acknowledged write, tells of the damage and cuts a new root, from which the writer after it opens.
#[tokio::test]
async fn a_writer_recovers_below_a_damaged_newest_root_from_the_whole_log() {
    use rtdb_fold_persisted::durable_roots;
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    writer.flush().await.unwrap();
    writer.transact(put_many(2, 3..=4)).await.unwrap();
    let newest = || async {
        let register = CollectionRecords::new(cell.store.as_ref()).read_root_register(DATABASE).await.unwrap().unwrap();
        register.root_published().max().unwrap()
    };
    let damaged = newest().await;
    for key in durable_roots::root_keys(cell.store.as_ref(), DATABASE).await.unwrap() {
        if durable_roots::root_key_identity(DATABASE, &key).is_some() {
            cell.plant(&key, bytes::Bytes::from_static(b"damaged")).await;
        }
    }
    drop(writer);

    let metric = rtdb_writer::incidents::ROOT_OBJECT_DAMAGED_TOTAL;
    let successor = cell.writer(DATABASE, 2).await;
    assert_eq!(cell.incidents.count(metric), 1);
    successor.flush().await.unwrap();
    successor.reclaim_keys().await.unwrap();
    assert!(newest().await.0 > damaged.0, "the new root is a later one");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 4, "every acknowledged write is there");
    drop(successor);

    let _third = cell.writer(DATABASE, 3).await;
    assert_eq!(cell.incidents.count(metric), 1, "the replaced root stops nothing");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 4);
}

/// The object of the root that a wake continued is damaged after the wake. The log below that root can be gone, so the next
/// open is refused, names the object and says that a person must act. The whole object put back ends it. The same holds for
/// a birth object.
#[tokio::test]
async fn a_damaged_root_that_nothing_answers_for_is_refused_until_its_object_is_put_back() {
    use rtdb_fold_persisted::durable_roots;

    for rooted in [true, false] {
        let cell = Cell::new();
        cell.at(1_000);
        cell.create(DATABASE).await;
        if rooted {
            let mut writer = cell.writer(DATABASE, 1).await;
            writer.transact(put_many(1, 1..=2)).await.unwrap();
            let parked = writer.park_cold().await.unwrap();
            writer.seal_parked(parked).await.unwrap();
        }
        let woken = cell.writer(DATABASE, 2).await;
        let keys = durable_roots::root_keys(cell.store.as_ref(), DATABASE).await.unwrap();
        let mut whole = Vec::new();
        for key in keys {
            whole.push((key.clone(), cell.store.read_object(&key, rtdb_store::ObjectRead::Fresh).await.unwrap()));
            cell.plant(&key, bytes::Bytes::from_static(b"damaged")).await;
        }
        drop(woken);

        let refused = cell.logs.writer(DATABASE, 3).await.err().expect("nothing answers for the damaged root");
        assert_eq!(refused.code, rtdb_writer::errors::ROOT_DAMAGED);
        assert!(whole.iter().any(|(key, _)| refused.to_string().contains(key.as_str())), "the refusal names the object: {refused}");
        for (key, bytes) in whole { cell.plant(&key, bytes).await; }
        cell.writer(DATABASE, 4).await;
        assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, if rooted { 2 } else { 0 });
    }
}

/// The birth object of a fork that has published no root is damaged, and its parent erases a row that the fork inherits. The
/// pass names the damage. While the fork is parked, its own collection stores a copy from its head and wakes nothing. While it
/// is awake, its writer is asked for its first root.
#[tokio::test]
async fn an_erase_over_a_fork_with_a_damaged_birth_root_ends_parked_and_awake() {
    use rtdb_erasure::{ByReachability, HistoryWriter};
    use rtdb_fold_persisted::durable_roots;
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    for awake in [false, true] {
        let cell = Cell::new();
        cell.at(1_000);
        cell.create(DATABASE).await;
        let parent = cell.writer(DATABASE, 1).await;
        parent.transact(put_many(1, 1..=2)).await.unwrap();
        let (at, root) = parent.retained_root(None).await.unwrap();
        cell.child(DATABASE, at, root).await;
        let child = if awake { Some(cell.writer(CHILD, 1).await) } else { None };
        cell.erase(&parent, erase(3, 1)).await.unwrap();
        parent.retained_root(None).await.unwrap();
        let birth = durable_roots::birth_object_path(CHILD).unwrap().key().clone();
        cell.plant(&birth, bytes::Bytes::from_static(b"damaged")).await;

        let collector = || Collector::over(&cell.erasure(), cell.keeper_time(DATABASE));
        assert_eq!(collector().run_erasures(DATABASE).await.unwrap_err().code, rtdb_erasure::errors::ROOT_DAMAGED);
        let reach = ByReachability::without_retirement();
        assert_eq!(reach.damaged_members(&cell.erasure(), DATABASE).await.unwrap(), vec![CHILD]);

        let log = cell.logs.observer(CHILD);
        let head = log.head().await.unwrap();
        let collected = Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
        if let Some(child) = &child {
            assert!(collected.pending > 0, "the pass stays owed");
            assert_eq!(reach.history_writer_needed(&cell.erasure(), &log, &head, &rtdb_log::unread::NoneDestroyed).await.unwrap(), HistoryWriter::ReplaceRoot(None));
            child.replace_damaged_root(None).await.unwrap();
            assert!(CollectionRecords::new(cell.store.as_ref()).has_published_root(CHILD).await.unwrap());
        } else {
            assert_eq!(log.head().await.unwrap().version, head.version, "nothing wakes the fork");
            assert!(durable_roots::birth_object(cell.store.as_ref(), CHILD).await.unwrap().is_some());
        }
        assert!(reach.damaged_members(&cell.erasure(), DATABASE).await.unwrap().is_empty());
        collector().run_erasures(DATABASE).await.unwrap();
        assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 1, "the live row stays");
    }
}

/// Pass D law 5, end to end: a dropped database whose range through its checked end has a generation that is neither
/// folded into a stored root nor sealed in its archive is kept whole, with no final retirement, tombstone or deletion,
/// until that generation is certified.
#[tokio::test]
async fn a_dropped_databases_uncertified_generation_gap_is_kept_until_it_is_certified() {
    use rtdb_fold_persisted::durable_roots::{self, ColdRoot};
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, "kept")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    writer.transact(put(2, 2, "kept too")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let ended = cell.end(DATABASE).await;
    let end = ended.end().0;
    let storage = cell.erasure();
    let store = cell.store.as_ref();

    // The root object folding the generations through the end is gone, and the archive seals nothing past the newest
    // root left, so the dropped range has an uncertified gap.
    for (key, root) in durable_roots::root_objects(store, DATABASE).await.unwrap() {
        if matches!(root, Ok(ColdRoot::Root(root)) if root.through.0 == end) {
            cell.lose(&key).await;
        }
    }
    let rooted = match durable_roots::newest_cold(store, DATABASE).await.unwrap() {
        Some(ColdRoot::Root(root)) => root.through.0,
        Some(ColdRoot::Fork(fork)) => fork.at,
        Some(ColdRoot::Empty { .. } | ColdRoot::Imported(_)) | None => 0,
    };
    assert!(rooted < end, "the newest root left folds generations only through {rooted}, short of the end {end}");
    let manifest = rtdb_blob::key::ObjectKey::new(format!(
        "{}/manifest", rtdb_reclaim_ledger::receipt_seals::prefix(storage.domain_name(), DATABASE).unwrap(),
    )).unwrap();
    cell.plant(&manifest, sealing(&[])).await;
    async fn stored(store: &UnitStore) -> BTreeSet<rtdb_blob::key::ObjectKey> {
        store.list(None).await.unwrap().into_iter().map(|object| object.key).collect()
    }
    let before = stored(store).await;

    let collector = Collector::over(&storage, cell.keeper_time(DATABASE));
    assert_eq!(collector.dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap_err().code.name, "rtdb.reclaim/uncertified-coverage");
    assert!(!cell.storage.disposed(DATABASE).await.unwrap(), "no tombstone is written over an uncertified gap");
    assert!(!CollectionRecords::new(store).has_final_retirement(DATABASE).await.unwrap());
    assert_eq!(stored(store).await, before, "nothing of the dropped database is deleted");

    // Once the archive seals every generation past the newest root through the end, the disposal goes ahead.
    cell.plant(&manifest, sealing(&[(rooted + 1, end)])).await;
    collector.dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    assert!(
        cell.storage.disposed(DATABASE).await.unwrap() || durable_roots::newest_cold(store, DATABASE).await.unwrap().is_none(),
        "the certified drop is tombstoned, or already swept whole",
    );
}

#[tokio::test]
async fn disposal_collects_retired_objects_for_a_dropped_database() {
    use rtdb_blob::key::ObjectKey;
    use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::Retirement};

    let cell = Cell::new();
    cell.set_keeper_interval(10, 10);
    cell.create(CHILD).await;
    let collection = CollectionRecords::new(cell.store.as_ref());
    let object = ObjectKey::new(format!("~objects/{}/disposal-retired", CHILD.simple())).unwrap();
    let writer = cell.writer(CHILD, 1).await;
    let epoch = cell.logs.observer(CHILD).observe_head().await.unwrap().writer_epoch;
    let uploads = rtdb_unit_store::publication::UploadTag::writer(
        cell.store.clone(), CHILD, epoch,
    );
    let domain = cell.storage.units().clone().confined_to(rtdb_keys::names::LineageId(CHILD.into_bytes()));
    let (keys, sealing) = domain.publication(uploads);
    let name = rtdb_unit_store::unit_name::UnitName::new(object.clone()).unwrap();
    sealing.put_unit(&name, &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"pending")).await.unwrap();
    keys.publish().await.unwrap();
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();

    drop(writer);
    let ended = cell.end(CHILD).await;
    Collector::over(&cell.erasure(), cell.keeper_time(Uuid::from_u128(1))).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    assert!(!cell.stored(&object).await);
}

#[tokio::test]
async fn a_disposal_takes_the_answers_that_the_database_still_held() {
    use rtdb_index::read_token::AnswerHandle;
    use rtdb_reclaim_ledger::{collection::CollectionRecords, held_answers::HeldAnswers};

    let cell = Cell::new();
    cell.set_keeper_interval(10, 10);
    cell.create(CHILD).await;
    let erasure = cell.erasure();
    let held = HeldAnswers::new(cell.store.ephemeral_custody(), CHILD, erasure.object_names(CHILD).await.unwrap());
    let body = b"an answer".to_vec();
    let handle = AnswerHandle::from_body(1, &body);
    let mut batch = held.reserve(held.admit().await.unwrap(), [handle].into()).await.unwrap();
    held.hold(&mut batch, handle, body).await.unwrap();
    assert!(held.get(handle).await.is_ok());

    let ended = cell.end(CHILD).await;
    Collector::over(&erasure, cell.keeper_time(Uuid::from_u128(1))).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    let answers = HeldAnswers::prefix(CHILD).unwrap();
    assert!(cell.store.list(Some(answers.key())).await.unwrap().is_empty());
    assert!(CollectionRecords::new(cell.store.as_ref()).disposal_settled(CHILD).await.unwrap().is_some());
}

/// RG-833: a regional replacement roots, in its partner Cell, a fork family founded in the lost Cell. Disposing it
/// disposes the family's last member here, so the lineage key the partner adopted is destroyed with it.
#[tokio::test]
async fn disposing_an_inherited_family_root_retires_the_adopted_lineage_key() {
    use rtdb_keys::{keyrings::{Key32, LineageKey}, names::LineageId};
    use rtdb_lineage::birth_records;
    const FOUNDER: Uuid = Uuid::from_u128(0xf0);

    let cell = Cell::new();
    cell.set_keeper_interval(10, 10);
    cell.create(CHILD).await;
    let erasure = cell.erasure();
    let families = erasure.families();
    let store = cell.store.as_ref();
    // The production imported birth root belongs to the replacement-root lane; until it lands, the empty-born database
    // is re-recorded into the inherited family before anything is sealed under it, as `ImportedHistory::bear` records it.
    birth_records::forget_birth(store, CHILD).await.unwrap();
    families.adopt(&LineageKey::new(FOUNDER, Key32::new([6; 32]))).await.unwrap();
    let lost = birth_records::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(10), Timestamp(10)).unwrap();
    let region = birth_records::ReplacedRegions::default().followed_by(lost).unwrap();
    birth_records::inherit_birth(store, CHILD, FOUNDER, &region).await.unwrap();
    assert_eq!(birth_records::family_root(store, CHILD).await.unwrap(), Some(FOUNDER));
    assert!(families.holds(FOUNDER).await.unwrap());
    assert!(!birth_records::has_birth(store, FOUNDER).await.unwrap(), "the founder was never born in this domain");

    let ended = cell.end(CHILD).await;
    let end = ended.end().0;
    Collector::over(&erasure, cell.keeper_time(Uuid::from_u128(1))).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    let settlement = rtdb_reclaim_ledger::collection::CollectionRecords::new(store)
        .disposal_settled(CHILD).await.unwrap().expect("disposal settled");
    assert_eq!(settlement.end, end);
    assert!(!families.holds(FOUNDER).await.unwrap(), "the adopted key goes with the family's last member here");
    assert!(erasure.units().keys().lineages().retired(LineageId(FOUNDER.into_bytes())).await.unwrap());
    assert!(!birth_records::has_birth(store, CHILD).await.unwrap(), "the root's birth record goes after the key");
}

/// Unrun. Two databases of one lost region share the lineage key that the partner Cell adopted. The first one that ends
/// leaves it for the other, and the last one takes it along.
#[tokio::test]
async fn the_adopted_lineage_key_goes_with_the_last_import_of_the_family() {
    use rtdb_keys::keyrings::{Key32, LineageKey};
    use rtdb_lineage::birth_records;
    const FOUNDER: Uuid = Uuid::from_u128(0xf0);

    let cell = Cell::new();
    cell.set_keeper_interval(10, 10);
    let erasure = cell.erasure();
    let families = erasure.families();
    let store = cell.store.as_ref();
    families.adopt(&LineageKey::new(FOUNDER, Key32::new([6; 32]))).await.unwrap();
    let lost = birth_records::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(10), Timestamp(10)).unwrap();
    let region = birth_records::ReplacedRegions::default().followed_by(lost).unwrap();
    for import in [CHILD, SIBLING] {
        cell.create(import).await;
        birth_records::forget_birth(store, import).await.unwrap();
        birth_records::inherit_birth(store, import, FOUNDER, &region).await.unwrap();
    }
    // A branch can still join a member whose disposal has begun, until its id is spent.
    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(store);
    records.write_tombstone(SIBLING, None, rtdb_reclaim_ledger::collection::DisposalEnd::Unborn).await.unwrap();
    assert!(records.disposal_admitted(SIBLING).await.unwrap() && !rtdb_lineage::lineage::lineage(store, SIBLING).await.unwrap().is_spent());
    let ended = cell.end(CHILD).await;
    Collector::over(&erasure, cell.keeper_time(Uuid::from_u128(1))).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    assert!(families.holds(FOUNDER).await.unwrap(), "a disposal that has begun still needs the key");
    records.forget_tombstones(records.tombstones(SIBLING).await.unwrap()).await.unwrap();
    let ended = cell.end(SIBLING).await;
    Collector::over(&erasure, cell.keeper_time(Uuid::from_u128(1))).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    assert!(!families.holds(FOUNDER).await.unwrap(), "the last import takes the key along");
}

/// Unrun. The sibling lost its birth record and lives on. Its root says that it was born, so the key that opens its files stays.
#[tokio::test]
async fn the_adopted_lineage_key_stays_for_a_sibling_that_lost_its_birth_record() {
    use rtdb_keys::keyrings::{Key32, LineageKey};
    use rtdb_lineage::{lineage, birth_records};
    const FOUNDER: Uuid = Uuid::from_u128(0xf0);

    let cell = Cell::new();
    cell.set_keeper_interval(10, 10);
    let erasure = cell.erasure();
    let families = erasure.families();
    let store = cell.store.as_ref();
    families.adopt(&LineageKey::new(FOUNDER, Key32::new([6; 32]))).await.unwrap();
    let lost = birth_records::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(10), Timestamp(10)).unwrap();
    let region = birth_records::ReplacedRegions::default().followed_by(lost).unwrap();
    for import in [CHILD, SIBLING] {
        cell.create(import).await;
        birth_records::forget_birth(store, import).await.unwrap();
        birth_records::inherit_birth(store, import, FOUNDER, &region).await.unwrap();
    }
    birth_records::forget_birth(store, SIBLING).await.unwrap();
    let seen = lineage::member_seen(store, SIBLING).await.unwrap();
    assert!(!seen.spent && !seen.recorded && seen.rooted, "{seen:?}");
    let ended = cell.end(CHILD).await;
    // The pass may stop at the missing record. It may not take the key.
    let _ = Collector::over(&erasure, cell.keeper_time(Uuid::from_u128(1))).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await;
    assert!(families.holds(FOUNDER).await.unwrap(), "the sibling still reads under the key");
}

/// Unrun. A family has two databases in the lost region. The first import is dropped before the second one arrives, and the
/// adopted key waits for it until the images have ended.
#[tokio::test]
async fn the_adopted_lineage_key_waits_for_a_sibling_that_can_still_be_imported() {
    use rtdb_keys::keyrings::{Key32, LineageKey};
    use rtdb_lineage::birth_records;
    const FOUNDER: Uuid = Uuid::from_u128(0xf0);

    for arrives in [false, true] {
        let cell = Cell::new();
        cell.set_keeper_interval(10, 10);
        let erasure = cell.erasure();
        let families = erasure.families();
        let store = cell.store.as_ref();
        families.adopt(&LineageKey::new(FOUNDER, Key32::new([6; 32]))).await.unwrap();
        let lost = birth_records::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(10), Timestamp(1_000)).unwrap();
        let region = birth_records::ReplacedRegions::default().followed_by(lost).unwrap();
        let import = async |database: Uuid| {
            cell.create(database).await;
            birth_records::forget_birth(store, database).await.unwrap();
            birth_records::inherit_birth(store, database, FOUNDER, &region).await.unwrap();
        };
        import(CHILD).await;
        let ended = cell.end(CHILD).await;
        let dispose = async || Collector::over(&erasure, cell.keeper_time(Uuid::from_u128(1)))
            .dispose(&cell.key_retirement, &cell.logs.observer(CHILD), ended).await.unwrap();
        dispose().await;
        assert!(families.holds(FOUNDER).await.unwrap(), "an image of the family can still be imported");
        assert!(birth_records::has_birth(store, CHILD).await.unwrap(), "a later pass finds the key by the birth record");

        if arrives { import(SIBLING).await; }
        cell.set_keeper_interval(1_000, 1_000);
        dispose().await;
        assert_eq!(families.holds(FOUNDER).await.unwrap(), arrives, "the key stays exactly for the sibling that came");
        assert!(!birth_records::has_birth(store, CHILD).await.unwrap());
    }
}

/// P6-07 (unrun). A birth that referenced a root and stopped before its manifest named the parent is refused once nothing
/// else keeps that root. Control: one whose root is still registered is left to finish, and can.
#[tokio::test]
async fn a_collection_pass_refuses_only_an_interrupted_birth_whose_root_nothing_else_keeps() {
    use rtdb_lineage::{lineage, birth_records};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    let store = cell.store.as_ref();
    for (child, digest) in [(SIBLING, root), (OTHER, [9; 32])] {
        birth_records::write_birth(store, child, DATABASE).await.unwrap();
        lineage::reference_birth_root(store, DATABASE, child, at, digest).await.unwrap();
    }

    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert_eq!(lineage::birth_root_reference(store, DATABASE, SIBLING).await.unwrap(), Some((at, root)));
    assert_eq!(lineage::birth_root_reference(store, DATABASE, OTHER).await.unwrap(), None);
    let birth = lineage::Birth::fork(at, None, None);
    lineage::record_child(store, DATABASE, SIBLING, birth, None, lineage::BornOn::default()).await.unwrap();
    let late = lineage::record_child(store, DATABASE, OTHER, birth, None, lineage::BornOn::default()).await.unwrap_err();
    assert_eq!(late.code, rtdb_lineage::errors::LINEAGE_UNLINKED);
}

/// F13-9 (unrun): a dropped declared-loss successor whose disposal waits on an older fork's patch reads still
/// retires its own dropped log segments immediately, settles its frame and image evidence, and refuses read entry
/// points, while keeping the patches until the fork ends and reaching `Gone` afterward.
#[tokio::test]
async fn a_dropped_loss_successor_retires_its_log_segments_early_and_blocks_reads_while_keeping_fork_patches() {
    use rtdb_erasure::{FrameStanding, ImageStanding};
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    parent.transact(put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    drop(parent);
    let mut fork = cell.writer(SIBLING, 1).await;
    fork.transact(put(3, 1, "the fork's own version")).await.unwrap();
    fork.transact(put(4, 3, "the fork's own row")).await.unwrap();
    fork.retained_root(None).await.unwrap();

    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    cell.erase(&successor, erase(5, 1)).await.unwrap();
    successor.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap()
        .into_iter().next().unwrap();
    drop(successor);
    let before = visible_docs(&cell.reader(SIBLING).await).await;

    let child_log = cell.logs.observer(CHILD);
    Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).dispose(&cell.key_retirement, &child_log, cell.end(CHILD).await).await.unwrap();
    for _ in 0..3 {
        cell.advance_by(60_000_000);
        let progress = Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_disposed(&child_log).await.unwrap();
        assert!(matches!(progress, rtdb_erasure::DisposalProgress::Remaining { .. }),
            "disposal stays in Sweep while the older fork still reads its patches");
    }
    // Dropped log segments were retired early without waiting for Gone, settling frame and image reviews.
    let records = CollectionRecords::new(cell.store.as_ref());
    assert!(
        records.log_keys_retired(CHILD).await.unwrap().is_some()
            || !records.segment_retirements(CHILD).await.unwrap().is_empty(),
        "dropped successor must retire its log segments during Sweep",
    );
    cell.past_lease();
    assert_eq!(Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).review_frames(&child_log, CHILD, position).await.unwrap(), FrameStanding::Settled);
    assert_eq!(Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).review_images(&child_log, CHILD, position).await.unwrap(), ImageStanding::Settled);
    // Read entry points into a disposal-admitted database fail closed with Gone.
    let child_head = child_log.head().await.unwrap();
    assert!(cell.storage.sealed_reader_at_head(child_log.clone(), child_head.clone()).await.is_err());
    assert!(cell.storage.ended_member_reader(child_log.clone(), child_head).await.is_err());
    assert_eq!(visible_docs(&cell.reader(SIBLING).await).await, before, "live fork keeps reading its patches");

    // Full completion history: once the older fork ends and settles, the dropped successor reaches Gone.
    drop(fork);
    let sibling_log = cell.logs.observer(SIBLING);
    Collector::over(&cell.erasure(), cell.keeper_time(SIBLING)).dispose(&cell.key_retirement, &sibling_log, cell.end(SIBLING).await).await.unwrap();
    for _ in 0..4 {
        cell.advance_by(100_000_000_000);
        let _ = Reclamation::over(&cell.erasure(), cell.keeper_time(SIBLING)).with_retirement(&cell.key_retirement).collect_disposed(&sibling_log).await;
        let _ = Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_disposed(&child_log).await;
    }
    cell.past_lease();
    let final_progress = Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_disposed(&child_log).await.unwrap();
    assert!(matches!(final_progress, rtdb_erasure::DisposalProgress::Gone(_)),
        "successor completes disposal once the last fork reading its patches is gone");
}

/// F13-6 (unrun): an interrupted or ambiguous erase-job attempt carrying a keeper-witnessed lease holds while the
/// lease is live (or unwitnessed); once the keeper lower bound passes `expires`, collection keeps a landed live
/// patch (releasing its claim) and punctures/deletes an unlanded upload, allowing image evidence to settle.
#[tokio::test]
async fn a_lapsed_erase_job_claim_keeps_a_landed_patch_and_reclaims_an_unlanded_upload() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::{UploadTag, claims::Claimant};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(put_many(3, 1..=2)).await.unwrap();
    child.retained_root(None).await.unwrap();
    cell.at(2_000);
    cell.erase(&parent, erase(3, 1)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
        .into_iter().next().unwrap();

    // Identify an object only the fork reads (simulating a landed ambiguous swap) and plant an unlanded patch.
    let head = cell.reader(CHILD).await.applied_head().await.unwrap();
    let live_object = head.catalog().clone().tries(&table()).await.unwrap().files().iter()
        .flat_map(|file| file.descriptor.object_names())
        .map(|name| rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap())
        .next().expect("child holds at least one published object");
    let before = visible_docs(&cell.reader(CHILD).await).await;

    let lease_expires = 100_000_000u64;
    let unlanded = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/aborted-patch", DATABASE.simple())).unwrap();
    let uploads = UploadTag::erase_job_leased(Arc::clone(&cell.store), DATABASE, position, lease_expires);
    let (_keys, sealing) = cell.storage.units().clone()
        .confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes()))
        .publication(uploads);
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(unlanded.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"aborted")).await.unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    records.claim(DATABASE, Claimant::EraseJob { issuer: DATABASE, position, expires: lease_expires }, None, live_object.clone()).await.unwrap();

    // Control 1: before lease expires (and with unwitnessed keeper time), both claims and objects stay intact.
    cell.at(50_000_000);
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    Reclamation::over(&cell.erasure(), cell.unwitnessed_keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(cell.stored(&unlanded).await, "live attempt lease must not be collected early");
    assert!(records.claims(DATABASE).await.unwrap().contains_key(&live_object));

    // Once keeper lower bound passes expires, collection reconciles both claims without operator intervention.
    cell.at(120_000_000);
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(!cell.stored(&unlanded).await, "unlanded patch is punctured and deleted once attempt lease lapses");
    assert!(cell.stored(&live_object).await, "landed patch read by the fork is preserved");
    assert!(!records.claims(DATABASE).await.unwrap().contains_key(&live_object), "claim on live patch is released");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, before);

    // Immediately after reclaiming the unlanded patch's keyring, L_KEY holds review_images until past lease.
    let db_log = cell.logs.observer(DATABASE);
    let parked = parent.park_cold().await.unwrap();
    parent.seal_parked(parked).await.unwrap();
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&db_log).await.unwrap();
    assert!(matches!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Owed { held: ImagesHeld::KeyLease, .. },
    ));
    cell.advance_by(key_lease_wait(&cell).await + 1_000);
    assert_eq!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Settled,
    );
}

/// X08-3 (unrun): closes all three late-fenced-upload windows:
/// (1) an absent upload-claim keyring is tombstoned in both buckets before its claim leaves;
/// (2) a missing upload sharing a live keyring retains its claim and holds ImagesHeld::Upload;
/// (3) retiring an upload keyring records a witnessed L_KEY deadline that holds ImagesHeld::KeyLease until past.
#[tokio::test]
async fn late_fenced_upload_blocked_by_absent_keyring_tombstone_live_ring_hold_and_key_lease() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_keys::names::{KeyringId, LineageId};
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::{UploadTag, claims::Claimant};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
        .into_iter().next().unwrap();
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    // Advance writer epoch so epoch 1's claims are ended.
    let writer2 = cell.writer(DATABASE, 2).await;
    let parked2 = writer2.park_cold().await.unwrap();
    writer2.seal_parked(parked2).await.unwrap();

    let records = CollectionRecords::new(cell.store.as_ref());
    let lineage = LineageId(*DATABASE.as_bytes());
    let db_log = cell.logs.observer(DATABASE);

    // (1) Absent keyring: fenced epoch 1 claimed an object before creating its keyring.
    let absent_ring = KeyringId { lineage, keyring: [0xaa; 16] };
    let late_absent = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/late-absent", DATABASE.simple())).unwrap();
    records.claim(DATABASE, Claimant::WriterEpoch { epoch: WriterEpoch(1), projected: Version(0), expires: 0 }, Some(absent_ring), late_absent.clone()).await.unwrap();

    // (2) Missing object sharing a live keyring that still holds a live object.
    let live_key = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/still-live", DATABASE.simple())).unwrap();
    let live_tag = UploadTag::writer(Arc::clone(&cell.store), DATABASE, WriterEpoch(99));
    let (live_pub, sealing) = cell.storage.units().clone().confined_to(lineage).publication(live_tag);
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(live_key.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"live")).await.unwrap();
    live_pub.publish().await.unwrap();
    let live_ring = cell.storage.units().seal_of(&live_key).await.unwrap().ring();
    let missing_on_live = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/missing-on-live", DATABASE.simple())).unwrap();
    records.claim(DATABASE, Claimant::WriterEpoch { epoch: WriterEpoch(1), projected: Version(0), expires: 0 }, Some(live_ring), missing_on_live.clone()).await.unwrap();

    cell.at(10_000);
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&db_log).await.unwrap();

    // Absent keyring was tombstoned in both buckets so a late writer can never create it.
    assert_eq!(cell.storage.units().keys().settle(absent_ring).await.unwrap(), rtdb_keys::keyrings::KeyringRegions::Retired);
    assert!(!records.claims(DATABASE).await.unwrap().contains_key(&late_absent));
    // Missing object on live keyring kept its claim so review_images fails closed with ImagesHeld::Upload.
    assert!(records.claims(DATABASE).await.unwrap().contains_key(&missing_on_live));
    assert!(matches!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Owed { held: ImagesHeld::Upload, .. },
    ));

    // Once the live-ring missing claim is cleared, review_images still holds on KeyLease until L_KEY elapses.
    let remaining = records.claims(DATABASE).await.unwrap();
    records.release_claims(DATABASE, &remaining[&missing_on_live]).await.unwrap();
    records.release_claims(DATABASE, &remaining[&live_key]).await.unwrap();
    assert!(matches!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Owed { held: ImagesHeld::KeyLease, .. },
    ));
    cell.advance_by(key_lease_wait(&cell).await + 1_000);
    assert_eq!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Settled,
    );
}

/// The head of `lost` as a declared loss above its root at `at` leaves it, continued by `successor`. Nothing seals it.
async fn lost_after(
    cell: &Cell, lost: Uuid, at: u64, successor: Uuid,
) -> logkeeper_contract::Versioned<logkeeper_contract::Head> {
    use logkeeper_contract::{DurablePoint, EndCause, FenceCertificate, Head, LossCertificate, LossEvidence, Lsn};
    use rtdb_log::{head_annex::HeadAnnex, succession::{Succession, Successor}};

    let image = rtdb_fold_persisted::durable_roots::newest_object_through(cell.store.as_ref(), lost, Some(Lsn(at))).await.unwrap().unwrap();
    let checkpoint = image.basis.own_checkpoint().unwrap().clone();
    let mut head = cell.logs.head(lost).await.unwrap();
    let segment = head.value.segment().unwrap();
    let evidence = LossEvidence {
        keepers: segment.genesis.members.iter().map(|member| member.keeper).collect(), statement: bytes::Bytes::from_static(b"lost quorum"),
    };
    let mut annex = HeadAnnex::default();
    annex.succession = Some(Succession::Lost { successor: Some(Successor { pool: super::cell_logs::CellLogs::scope().pool, db: successor }) });
    head.annex = annex.encode().unwrap();
    head.value = Head::Ended {
        cut: image.cut(),
        cause: EndCause::Lost {
            durable: DurablePoint::Checkpoint(Box::new(checkpoint)),
            certificate: LossCertificate {
                segment: segment.id, round: head.version.0, members: segment.genesis.members.clone(), evidence,
                fences: FenceCertificate { replies: Vec::new() },
            },
        },
    };
    head
}

/// Hot-epoch staging (unrun): after a declared loss whose successor is live (`is_disposed(L) == false`), an unheld
/// hot-epoch `StagedPayloadKey` carrying a closed unit blocks erasure settlement (`ERASE_STAGING_HELD`) until
/// collection retires it without waiting for the successor to end. Collection does so only after the cut of the loss is
/// recorded, and the erase stays blocked until then.
#[tokio::test]
async fn declared_loss_retires_unheld_hot_epoch_staged_payloads_and_unblocks_erasure() {
    use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd, FinalRetirement, StagedPayloadKey};
    use rtdb_unit_store::publication::UploadTag;
    use rtdb_value::{object::PhysicalObjectName, key_id::{ProtectedUnits, KeyId}};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    drop(parent);

    // Plant an unheld hot-epoch staged payload key on the lost database carrying unit 1.
    let lineage = rtdb_keys::names::LineageId(*DATABASE.as_bytes());
    let address = PhysicalObjectName { database_id: DATABASE, sequence: 77 };
    let payload_key = rtdb_blob::key::ObjectKey::new(address.to_string()).unwrap();
    let tag = UploadTag::writer(Arc::clone(&cell.store), DATABASE, WriterEpoch(1));
    let (pub_keys, sealing) = cell.storage.units().clone().confined_to(lineage).publication(tag);
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(payload_key.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"staged")).await.unwrap();
    pub_keys.publish().await.unwrap();
    let seal = cell.storage.units().seal_of(&payload_key).await.unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    let raw_unit = [0x11u8; 16];
    let unit = KeyId::of(&raw_unit);
    records.claim_staged_payload(DATABASE, StagedPayloadKey {
        address, epoch: 1, seal, units: ProtectedUnits::new(BTreeSet::from([unit])).unwrap(),
    }).await.unwrap();
    records.write_final_retirement(&FinalRetirement::from_keys(DATABASE, DisposalEnd::DeclaredLoss, rtdb_log::WitnessedDeadline::from_micros(0), std::iter::empty()).unwrap()).await.unwrap();

    // Successor issues an erase of raw_unit: blocked by ERASE_STAGING_HELD while the lost DB holds the payload key.
    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    erase_unit(&cell, &mut successor, CHILD, &raw_unit).await;
    successor.retained_root(None).await.unwrap();
    let blocked = Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap_err();
    assert_eq!(blocked.code, rtdb_erasure::errors::ERASE_STAGING_HELD);

    // The cut of the loss is not recorded yet, so the payload key and the erase wait.
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert_eq!(records.staged_payload_page(DATABASE, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().len(), 1);
    let blocked = Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap_err();
    assert_eq!(blocked.code, rtdb_erasure::errors::ERASE_STAGING_HELD);

    // Once it is, collecting the lost database retires its unheld hot-epoch staged payload while CHILD stays live.
    let end = lost_after(&cell, DATABASE, at, CHILD).await;
    cell.logs.record_loss(rtdb_log::lost_end::LostEnd::checked(DATABASE, &end).unwrap()).await.unwrap();
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(records.staged_payload_page(DATABASE, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().is_empty());
    assert!(records.retired_key_leases(DATABASE).await.unwrap().max_deadline().is_some());

    // Erasure now settles cleanly on CHILD.
    Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap();
}

/// No claim of a pass names a lost predecessor, so [`rtdb_erasure::receipt::settle`] says nothing of what it still stages.
/// The pass that finds the payload key refuses, and the review of the predecessor's images stays owed: its upload was claimed
/// for the log tail before the key was recorded. The erase is not told purged by either.
#[tokio::test]
async fn an_erase_is_not_purged_while_a_lost_predecessor_stages_an_erased_unit() {
    use rtdb_erasure::{ImageStanding, progress::EraseProgressRecords, settlement::ErasureRecords};
    use rtdb_reclaim_ledger::collection::{CollectionRecords, StagedPayloadKey};
    use rtdb_unit_store::publication::UploadTag;
    use rtdb_value::{object::PhysicalObjectName, key_id::{ProtectedUnits, KeyId}};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    drop(parent);

    let address = PhysicalObjectName { database_id: DATABASE, sequence: 77 };
    let payload_key = rtdb_blob::key::ObjectKey::new(address.to_string()).unwrap();
    let tag = UploadTag::writer(Arc::clone(&cell.store), DATABASE, WriterEpoch(1));
    let (keys, sealing) = cell.storage.units().clone().confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(tag);
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(payload_key.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"staged")).await.unwrap();
    keys.publish().await.unwrap();
    let seal = cell.storage.units().seal_of(&payload_key).await.unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    let raw_unit = [0x11u8; 16];
    records.claim_staged_payload(DATABASE, StagedPayloadKey {
        address, epoch: 1, seal, units: ProtectedUnits::new(BTreeSet::from([KeyId::of(&raw_unit)])).unwrap(),
    }).await.unwrap();

    let mut successor = cell.writer(CHILD, 1).await;
    cell.at(2_000);
    erase_unit(&cell, &mut successor, CHILD, &raw_unit).await;
    successor.retained_root(None).await.unwrap();
    let position = rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", CHILD).await.unwrap()[0];
    let blocked = Collector::over(&cell.erasure(), cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap_err();
    assert_eq!(blocked.code, rtdb_erasure::errors::ERASE_STAGING_HELD);

    records.claim_log_tail(DATABASE, logkeeper_contract::Lsn(at + 1), std::slice::from_ref(&payload_key)).await.unwrap();
    let standing = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE))
        .review_images(&cell.logs.observer(DATABASE), CHILD, position).await.unwrap();
    assert!(matches!(standing, ImageStanding::Owed { .. }), "{standing:?}");
    let evidence = EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(CHILD, position).await.unwrap();
    assert!(!evidence.images_retired(DATABASE));
    let erased = ErasureRecords::new(cell.store.as_ref(), "test", CHILD, cell.storage.masking_marks());
    assert!(!erased.purge_landed(position).await.unwrap());
}

/// P7-07 (unrun): collection prunes expired BirthAttempt edges and disjoint-owner loser birth references
/// while never pruning an unexpired BirthAttempt edge, or a born child's winning reference.
#[tokio::test]
async fn collection_prunes_expired_birth_edges_and_disjoint_loser_references_without_releasing_a_born_child() {
    use rtdb_lineage::{lineage, birth_records};

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    cell.create(OTHER).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=2)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    let store = cell.store.as_ref();

    // 1. BirthAttempt edge survives before keeper expiry and is pruned once keeper time passes expiry,
    // while an attempt of another child, not expired, survives.
    let expired_attempt = Uuid::from_u128(0x701);
    let live_attempt = Uuid::from_u128(0x702);
    lineage::open_birth_edge(store, DATABASE, CHILD, 1_000, expired_attempt, 5_000, None).await.unwrap();
    lineage::open_birth_edge(store, DATABASE, SIBLING, 1_000, live_attempt, 50_000, None).await.unwrap();
    lineage::open_birth_edge(store, DATABASE, OTHER, 1_000, Uuid::from_u128(1), i64::MAX, None).await.unwrap();

    // 2. A losing reference on DATABASE for a child admitted under OTHER is released, while a legitimate
    // child admitted under DATABASE keeps its reference.
    let won_elsewhere = Uuid::from_u128(0x703);
    let won_here = Uuid::from_u128(0x704);
    birth_records::write_birth(store, won_elsewhere, OTHER).await.unwrap();
    birth_records::write_birth(store, won_here, DATABASE).await.unwrap();
    lineage::reference_birth_root(store, DATABASE, won_elsewhere, at, root).await.unwrap();
    lineage::reference_birth_root(store, OTHER, won_elsewhere, at, root).await.unwrap();
    lineage::reference_birth_root(store, DATABASE, won_here, at, root).await.unwrap();
    let birth = lineage::Birth::fork(at, None, None);
    lineage::record_child(store, OTHER, won_elsewhere, birth, None, lineage::BornOn::default()).await.unwrap();
    lineage::record_child(store, DATABASE, won_here, birth, None, lineage::BornOn::default()).await.unwrap();

    cell.at(6_000);
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement)
        .collect_db(&cell.logs.observer(DATABASE))
        .await
        .unwrap();

    let edges = lineage::edges(store, DATABASE).await.unwrap();
    assert!(!edges.contains_key(&lineage::edge_key(CHILD)), "expired BirthAttempt edge is pruned by parent collection");
    assert!(edges.contains_key(&lineage::edge_key(SIBLING)), "unexpired BirthAttempt edge is kept");
    assert!(edges.contains_key(&lineage::edge_key(OTHER)), "another unexpired edge is kept");
    assert_eq!(lineage::birth_root_reference(store, DATABASE, won_elsewhere).await.unwrap(), None);
    assert_eq!(lineage::birth_root_reference(store, OTHER, won_elsewhere).await.unwrap(), Some((at, root)));
    assert!(birth_records::has_birth(store, won_elsewhere).await.unwrap());
    assert_eq!(lineage::birth_root_reference(store, DATABASE, won_here).await.unwrap(), Some((at, root)));
}

/// C14-1 (lane 14, unrun): an abandoned leased upload in a live writer epoch is reclaimed once its keeper-witnessed
/// lease lapses without ending the writer epoch, recording `RetiredKeyLease` (`F13-Q13`) and unblocking
/// `review_images` after `L_KEY`, while an active leased upload in the same epoch survives untouched.
#[tokio::test]
async fn c14_1_abandoned_live_epoch_upload_reclaims_and_unblocks_review_without_ending_epoch() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_keys::names::LineageId;
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::UploadTag;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
        .into_iter().next().unwrap();

    let records = CollectionRecords::new(cell.store.as_ref());
    let epoch = records.registered_epoch(DATABASE).await.unwrap();
    let lineage = LineageId(*DATABASE.as_bytes());
    let abandoned = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/c14-abandoned", DATABASE.simple())).unwrap();
    let active = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/c14-active", DATABASE.simple())).unwrap();

    // Abandoned upload projected before the erase, with lease expiring at 50_000.
    let abandoned_tag = UploadTag::writer_leased(Arc::clone(&cell.store), DATABASE, WriterEpoch(epoch), 50_000)
        .projected_at(Version(position - 1));
    let (abandoned_keys, abandoned_store) = cell.storage.units().clone().confined_to(lineage).publication(abandoned_tag);
    abandoned_store.put_unit(
        &rtdb_unit_store::unit_name::UnitName::new(abandoned.clone()).unwrap(),
        &rtdb_value::page_layout::FIXED,
        bytes::Bytes::from_static(b"abandoned-pre-erase"),
    ).await.unwrap();
    abandoned_keys.publish().await.unwrap();

    // Active upload projected at the erase, with lease expiring far in the future.
    let active_tag = UploadTag::writer_leased(Arc::clone(&cell.store), DATABASE, WriterEpoch(epoch), 500_000_000_000)
        .projected_at(Version(position));
    let (active_keys, active_store) = cell.storage.units().clone().confined_to(lineage).publication(active_tag);
    active_store.put_unit(
        &rtdb_unit_store::unit_name::UnitName::new(active.clone()).unwrap(),
        &rtdb_value::page_layout::FIXED,
        bytes::Bytes::from_static(b"active-post-erase"),
    ).await.unwrap();
    active_keys.publish().await.unwrap();

    let db_log = cell.logs.observer(DATABASE);
    // Before lease lapse: abandoned upload holds ImagesHeld::Upload and survives collection.
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&db_log).await.unwrap();
    assert!(cell.stored(&abandoned).await);
    assert!(matches!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Owed { held: ImagesHeld::Upload, .. },
    ));

    // After keeper time passes abandoned lease expiry (still in the SAME live writer epoch):
    cell.at(5_000_000);
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&db_log).await.unwrap();
    assert!(!cell.stored(&abandoned).await, "abandoned live-epoch upload must be reclaimed once its lease lapses");
    assert!(cell.stored(&active).await, "active leased upload in the same live epoch must stay");
    assert!(matches!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Owed { held: ImagesHeld::KeyLease, .. },
    ));

    cell.advance_by(key_lease_wait(&cell).await + 1_000);
    assert_eq!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Settled,
    );
    drop(writer);
}

/// How an upload can stay unanswered: its writer died before the upload or after it, or the provider answered an upload that
/// it stored with an error.
#[derive(Clone, Copy, PartialEq)]
enum Unanswered { DiedBefore, DiedAfter, ReplyLost }

impl Unanswered {
    const ALL: [Self; 3] = [Self::DiedBefore, Self::DiedAfter, Self::ReplyLost];

    fn arm(self, cell: &Cell, object: &rtdb_blob::key::ObjectKey) {
        match self {
            Self::DiedBefore => cell.lose_upload(object),
            Self::DiedAfter | Self::ReplyLost => cell.lose_reply(object),
        }
    }
}

fn unit_named(database: Uuid, name: &str) -> rtdb_unit_store::unit_name::UnitName {
    rtdb_unit_store::unit_name::UnitName::new(rtdb_blob::key::ObjectKey::new(format!("~objects/{}/{name}", database.simple())).unwrap()).unwrap()
}

/// Unrun. A later erase waits for the upload's lease and for the leases of its keyring, and then it settles. The other unit
/// of the same keyring still opens.
#[tokio::test]
async fn an_unanswered_upload_does_not_keep_a_later_erase_open() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::{UploadTag, claims::Claimant};

    for cause in Unanswered::ALL {
        let cell = Cell::new();
        cell.at(1_000);
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.transact(put_many(1, 1..=2)).await.unwrap();
        writer.transact(erase(3, 1)).await.unwrap();
        writer.retained_root(None).await.unwrap();
        let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
            .into_iter().next().unwrap();

        let records = CollectionRecords::new(cell.store.as_ref());
        let epoch = WriterEpoch(records.registered_epoch(DATABASE).await.unwrap());
        let tag = UploadTag::writer_leased(Arc::clone(&cell.store), DATABASE, epoch, 50_000).projected_at(Version(position - 1));
        let (keys, uploads) = cell.storage.units().clone()
            .confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(tag.clone());
        let (kept, lost) = (unit_named(DATABASE, "kept"), unit_named(DATABASE, "lost"));
        uploads.put_unit(&kept, &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"kept")).await.unwrap();
        keys.publish().await.unwrap();
        // A claim that names no keyring holds this one, so the keyring stays.
        let holder = Claimant::WriterEpoch { epoch, projected: Version(position), expires: 500_000_000_000 };
        records.claim(DATABASE, holder, None, kept.key().clone()).await.unwrap();
        tag.release_objects(&BTreeSet::from([kept.key().clone()])).await.unwrap();
        cause.arm(&cell, lost.key());
        assert!(uploads.put_unit(&lost, &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"lost")).await.is_err());
        assert_eq!(cell.stored(lost.key()).await, cause != Unanswered::DiedBefore);
        if cause == Unanswered::ReplyLost { keys.publish().await.unwrap(); }

        let log = cell.logs.observer(DATABASE);
        let standing = || async {
            Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&log, DATABASE, position).await.unwrap()
        };
        assert!(matches!(standing().await, ImageStanding::Owed { held: ImagesHeld::Upload, .. }));
        cell.at(5_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
        assert!(!cell.stored(lost.key()).await);
        assert!(!records.claims(DATABASE).await.unwrap().contains_key(lost.key()));
        assert!(cell.store.read_for_recovery(&kept).await.is_ok(), "the keyring opens what it still names");
        assert!(matches!(standing().await, ImageStanding::Owed { held: ImagesHeld::KeyLease, .. }));
        cell.advance_by(key_lease_wait(&cell).await + 1_000);
        assert_eq!(standing().await, ImageStanding::Settled);
        drop(writer);
    }
}

/// Unrun.
#[tokio::test]
async fn an_unanswered_upload_does_not_keep_a_disposal_open() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::UploadTag;

    for cause in Unanswered::ALL {
        let cell = Cell::new();
        cell.set_keeper_interval(10, 10);
        cell.create(CHILD).await;
        let writer = cell.writer(CHILD, 1).await;
        let epoch = cell.logs.observer(CHILD).observe_head().await.unwrap().writer_epoch;
        let (keys, uploads) = cell.storage.units().clone().confined_to(rtdb_keys::names::LineageId(CHILD.into_bytes()))
            .publication(UploadTag::writer(Arc::clone(&cell.store), CHILD, epoch));
        let lost = unit_named(CHILD, "lost");
        cause.arm(&cell, lost.key());
        assert!(uploads.put_unit(&lost, &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"lost")).await.is_err());
        if cause == Unanswered::ReplyLost { keys.publish().await.unwrap(); }
        drop(writer);

        let ended = cell.end(CHILD).await;
        let log = cell.logs.observer(CHILD);
        Collector::over(&cell.erasure(), cell.keeper_time(Uuid::from_u128(1))).dispose(&cell.key_retirement, &log, ended).await.unwrap();
        for _ in 0..4 {
            cell.advance_by(60_000_000);
            Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_disposed(&log).await.unwrap();
        }
        assert!(!cell.stored(lost.key()).await);
        assert!(CollectionRecords::new(cell.store.as_ref()).disposal_settled(CHILD).await.unwrap().is_some());
    }
}

/// Unrun. While the head names a writer, the keepers can already have lost the end of the log. So an ended upload that a
/// published root does not cover can be the only copy of commits, and it waits for the root that covers it. One that names
/// no version waits as well, and goes once a later writer has published a root over the whole tenure of its writer.
#[tokio::test]
async fn an_ended_upload_goes_only_after_a_root_that_covers_it() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::UploadTag;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    let register = records.read_root_register(DATABASE).await.unwrap().unwrap();
    let rooted = register.root_published().max().unwrap().0;
    let upload = async |name: &str, projected: u64| {
        let unit = unit_named(DATABASE, name);
        let tag = UploadTag::writer_leased(Arc::clone(&cell.store), DATABASE, WriterEpoch(register.epoch), 50_000).projected_at(Version(projected));
        let (keys, uploads) = cell.storage.units().clone()
            .confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(tag);
        uploads.put_unit(&unit, &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"file")).await.unwrap();
        keys.publish().await.unwrap();
        unit
    };
    let (covered, above, unnamed) = (upload("covered", rooted).await, upload("above", rooted + 1).await, upload("unnamed", 0).await);

    let log = cell.logs.observer(DATABASE);
    let collect = async || {
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap()
    };
    cell.at(5_000_000);
    collect().await;
    assert!(!cell.stored(covered.key()).await, "the newest root holds what it holds");
    assert!(cell.stored(above.key()).await && cell.stored(unnamed.key()).await, "no root covers them");

    writer.transact(put_many(5, 3..=4)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    collect().await;
    assert!(!cell.stored(above.key()).await, "the next root covers it");

    drop(writer);
    let mut successor = cell.writer(DATABASE, 2).await;
    successor.transact(put_many(6, 5..=6)).await.unwrap();
    successor.retained_root(None).await.unwrap();
    collect().await;
    assert!(!cell.stored(unnamed.key()).await, "a root covers the whole tenure of its writer");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 6);
}

/// Unrun. The writer is slow, not dead. Its name closes while the send is open, and the bytes arrive afterwards. The upload has
/// no receipt then, and the publication of the whole keyring is refused, also for a unit whose send was answered before
/// the close. A root names a unit only after both.
#[tokio::test]
async fn a_send_that_outlives_the_close_of_its_name_is_not_published() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::UploadTag;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    let epoch = WriterEpoch(records.registered_epoch(DATABASE).await.unwrap());
    let tag = UploadTag::writer_leased(Arc::clone(&cell.store), DATABASE, epoch, 50_000).projected_at(Version(1));
    let (keys, uploads) = cell.storage.units().clone()
        .confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(tag);
    let (answered, slow) = (unit_named(DATABASE, "answered"), unit_named(DATABASE, "slow"));
    uploads.put_unit(&answered, &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"answered")).await.unwrap();

    let (sending, sent) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    cell.before_next_create(rtdb_unit_store::unit_name::stored_key(slow.key()).unwrap().as_str(), async move {
        sending.send(()).unwrap();
        resumed.await.unwrap();
    });
    let collected = async {
        sent.await.unwrap();
        cell.at(5_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement)
            .collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
        assert_eq!(cell.store.retirement_state(slow.key()).await.unwrap(), rtdb_unit_store::retirement::RetirementState::Settled);
        assert!(!records.claims(DATABASE).await.unwrap().contains_key(slow.key()));
        resume.send(()).unwrap();
    };
    let (upload, ()) = tokio::join!(uploads.put_unit(&slow, &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"slow")), collected);
    assert_eq!(Anomaly::from(upload.unwrap_err()).code, rtdb_unit_store::retirement::ADMISSION_CLOSED);
    assert!(cell.stored(slow.key()).await, "the late bytes arrived");
    assert!(keys.publish().await.is_err());
    assert!(cell.store.read_for_recovery(&slow).await.is_err(), "no key opens them");
    drop(writer);
}

/// Sends a root object at position 1 of `database` that no register knows, and gets no answer. It has the claim that the
/// writer of `epoch` makes for a root.
async fn unanswered_root(cell: &Cell, database: Uuid, epoch: u64, cause: Unanswered) -> rtdb_blob::key::ObjectKey {
    use rtdb_unit_store::publication::claims::Claimant;

    let lost = rtdb_fold_persisted::durable_roots::root_key(database, logkeeper_contract::Lsn(1), epoch, [7; 32], b"lost").unwrap();
    let claimant = Claimant::WriterEpoch { epoch: WriterEpoch(epoch), projected: Version(0), expires: 50_000 };
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .claim(database, claimant, None, lost.clone()).await.unwrap();
    cause.arm(cell, &lost);
    assert!(cell.store.put(&lost, bytes::Bytes::from_static(b"lost")).await.is_err());
    assert_eq!(cell.stored(&lost).await, cause != Unanswered::DiedBefore);
    lost
}

/// Unrun. A root that nobody can read may name every file, so its send must not hold the collection for ever.
#[tokio::test]
async fn a_database_collects_again_after_an_unanswered_root() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::UploadTag;

    for cause in Unanswered::ALL {
        let cell = Cell::new();
        cell.at(1_000);
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.transact(put_many(1, 1..=2)).await.unwrap();
        writer.retained_root(None).await.unwrap();
        let records = CollectionRecords::new(cell.store.as_ref());
        let epoch = records.registered_epoch(DATABASE).await.unwrap();
        let lost = unanswered_root(&cell, DATABASE, epoch, cause).await;
        let tag = UploadTag::writer_leased(Arc::clone(&cell.store), DATABASE, WriterEpoch(epoch), 50_000).projected_at(Version(1));
        let (keys, uploads) = cell.storage.units().clone()
            .confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(tag);
        let litter = unit_named(DATABASE, "litter");
        uploads.put_unit(&litter, &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"litter")).await.unwrap();
        keys.publish().await.unwrap();

        cell.at(5_000_000);
        let log = cell.logs.observer(DATABASE);
        let collect = async || {
            Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap()
        };
        collect().await;
        assert!(!cell.stored(&lost).await && !records.claims(DATABASE).await.unwrap().contains_key(&lost));
        collect().await;
        assert!(!cell.stored(litter.key()).await, "the send of the root holds no file back");

        // The provider stores the bytes only now.
        cell.plant(&lost, bytes::Bytes::from_static(b"lost")).await;
        collect().await;
        assert!(!cell.stored(&lost).await);
        assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2);
        drop(writer);
    }
}

/// Unrun.
#[tokio::test]
async fn an_unanswered_root_does_not_keep_a_disposal_open() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    for cause in Unanswered::ALL {
        let cell = Cell::new();
        cell.set_keeper_interval(10, 10);
        cell.create(CHILD).await;
        let mut writer = cell.writer(CHILD, 1).await;
        writer.transact(put_many(1, 1..=2)).await.unwrap();
        let epoch = cell.logs.observer(CHILD).observe_head().await.unwrap().writer_epoch;
        let lost = unanswered_root(&cell, CHILD, epoch.0, cause).await;
        drop(writer);

        let ended = cell.end(CHILD).await;
        let log = cell.logs.observer(CHILD);
        Collector::over(&cell.erasure(), cell.keeper_time(Uuid::from_u128(1))).dispose(&cell.key_retirement, &log, ended).await.unwrap();
        for _ in 0..4 {
            cell.advance_by(60_000_000);
            Reclamation::over(&cell.erasure(), cell.keeper_time(CHILD)).with_retirement(&cell.key_retirement).collect_disposed(&log).await.unwrap();
        }
        assert!(!cell.stored(&lost).await);
        assert!(CollectionRecords::new(cell.store.as_ref()).disposal_settled(CHILD).await.unwrap().is_some());
    }
}

/// Unrun. The writer is slow, not dead. A later writer takes over and collection closes the name of the root while it is being
/// sent. The slow writer publishes no such root, and every row that it had acknowledged is still read.
#[tokio::test]
async fn a_root_that_outlives_the_close_of_its_name_is_not_published_and_loses_no_row() {
    use rtdb_fold_persisted::durable_roots;
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut slow = cell.writer(DATABASE, 1).await;
    slow.transact(put_many(1, 1..=2)).await.unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    let directory = durable_roots::roots_prefix_key(DATABASE).unwrap();

    let (sending, sent) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    cell.before_next_create(directory.as_str(), async move {
        sending.send(()).unwrap();
        resumed.await.unwrap();
    });
    let taken_over = async {
        sent.await.unwrap();
        let claimed: Vec<_> = records.claims(DATABASE).await.unwrap().into_keys().filter(|key| key.is_under(&directory)).collect();
        let [late] = claimed.as_slice() else { panic!("one root is being sent: {claimed:?}") };
        let later = cell.writer(DATABASE, 2).await;
        cell.advance_by(3_600_000_000);
        Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement)
            .collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
        assert!(cell.store.name_is_closed(late).await.unwrap());
        resume.send(()).unwrap();
        (late.clone(), later)
    };
    let (published, (late, later)) = tokio::join!(slow.retained_root(None), taken_over);
    assert!(published.is_err());
    let root = durable_roots::root_key_identity(DATABASE, &late).unwrap();
    assert!(!records.read_root_register(DATABASE).await.unwrap().is_some_and(|register| register.supplies(root)));
    assert!(durable_roots::root_images(cell.store.as_ref(), DATABASE).await.unwrap().iter().all(|(key, image)| key != &late || image.is_err()));
    drop(slow);
    drop(later);
    assert_eq!(visible_docs(&cell.writer(DATABASE, 3).await).await, 2, "the log still holds what was acknowledged");
}

/// C14-2 (lane 14, unrun): (a) a census snapshot committed in a live writer epoch hands off to a projected `LogTail`
/// claim that does not block post-erase `review_images` and is reclaimed once a root covers its log position;
/// (b) a late-completed ciphertext catalog page whose upload keyring is already `Retired` does not deadlock
/// `review_images` on `ImagesHeld::Unregistered` and is swept by collection.
#[tokio::test]
async fn c14_2_live_epoch_census_and_late_retired_catalog_page_reclaim_without_deadlock() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_keys::names::LineageId;
    use rtdb_reclaim_ledger::collection::{CollectionRecords, LeaseScope, RetiredKeyLease};
    use rtdb_unit_store::publication::UploadTag;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(put_many(1, 1..=2)).await.unwrap();
    cell.erase(&writer, erase(3, 1)).await.unwrap();
    let (through, _) = writer.retained_root(None).await.unwrap();
    let (position, _) = Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap()
        .into_iter().next().unwrap();

    let records = CollectionRecords::new(cell.store.as_ref());
    let db_log = cell.logs.observer(DATABASE);
    let lineage = LineageId(*DATABASE.as_bytes());

    // (a) Projected LogTail claim representing a post-erase committed census snapshot at `through`.
    let census_page = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/c14-census", DATABASE.simple())).unwrap();
    let census_tag = UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, position + 1);
    let (census_keys, census_store) = cell.storage.units().clone().confined_to(lineage).publication(census_tag.clone());
    census_store.put_unit(
        &rtdb_unit_store::unit_name::UnitName::new(census_page.clone()).unwrap(),
        &rtdb_value::page_layout::FIXED,
        bytes::Bytes::from_static(b"census-snapshot"),
    ).await.unwrap();
    let census_ring = census_keys.ring().unwrap();
    census_keys.publish().await.unwrap();
    records.claim_projected_log_tail(DATABASE, logkeeper_contract::Lsn(through), rtdb_value::coord::Version(position), Some(census_ring), &[census_page.clone()]).await.unwrap();
    census_tag.release_all().await.unwrap();

    // (b) Late-completed ciphertext catalog page whose upload keyring is already retired in both regions.
    let db_hex: String = rtdb_catalog::page_names::database_id(DATABASE).0.iter()
        .map(|byte| format!("{byte:02x}")).collect();
    let late_page = rtdb_blob::key::ObjectKey::new(format!("catalog/{db_hex}/c14-late-page")).unwrap();
    let late_tag = UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, position + 2);
    let (late_keys, late_store) = cell.storage.units().clone().confined_to(lineage).publication(late_tag.clone());
    late_store.put_unit(
        &rtdb_unit_store::unit_name::UnitName::new(late_page.clone()).unwrap(),
        &rtdb_value::page_layout::FIXED,
        bytes::Bytes::from_static(b"late-catalog-page"),
    ).await.unwrap();
    let late_ring = late_keys.ring().unwrap();
    late_keys.publish().await.unwrap();
    late_tag.release_all().await.unwrap();
    cell.storage.units().keys().retire(late_ring).await.unwrap();
    let now = cell.keeper_time(DATABASE).witness_scope().await.unwrap();
    let lease_deadline = rtdb_log::WitnessedDeadline::after_key_lease(now).unwrap();
    records.record_retired_key_leases(DATABASE, &[RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline }], Some(now)).await.unwrap();

    // Before L_KEY expires: review_images holds on KeyLease (NOT Unregistered and NOT Upload).
    assert!(matches!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Owed { held: ImagesHeld::KeyLease, .. },
    ));

    // Collection in the SAME live writer epoch reclaims both the superseded census snapshot and the dead late catalog page.
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&db_log).await.unwrap();
    assert!(!cell.stored(&census_page).await, "superseded census snapshot reclaimed in live writer epoch");
    assert!(!cell.stored(&late_page).await, "late-completed retired-keyring catalog page swept by collection");

    cell.advance_by(key_lease_wait(&cell).await + 1_000);
    assert_eq!(
        Collector::over(&cell.erasure(), cell.keeper_time(DATABASE)).review_images(&db_log, DATABASE, position).await.unwrap(),
        ImageStanding::Settled,
    );
    drop(writer);
}

/// C14-4 (lane 14, unrun): wide fork fan-out sharing an ancestor file preserves reachable ancestor data across
/// collection and paginated lineage enumeration without silent truncation.
#[tokio::test]
async fn c14_4_wide_fork_lineage_preserves_shared_ancestor_data_without_truncation() {
    use rtdb_lineage::lineage;

    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(put_many(1, 1..=3)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    let names = cell.erasure().object_names(DATABASE).await.unwrap();
    let birth_top = rtdb_catalog::page_names::root_key(
        &rtdb_catalog::page_names::root_ref(DATABASE, rtdb_value::coord::Lsn(at), root),
        &names,
    ).unwrap();

    // Create multiple fork children referencing the same parent birth catalog, then supersede the parent's root.
    let store = cell.store.as_ref();
    let mut children = Vec::new();
    for index in 1..=16u128 {
        let fork = Uuid::from_u128(0xc1400 + index);
        cell.child_for(fork, DATABASE, at, root).await;
        children.push(fork);
    }

    // Supersede parent's root; collection must keep the birth catalog pages and shared data for live children.
    parent.transact(put_many(10, 4..=6)).await.unwrap();
    parent.retained_root(None).await.unwrap();
    Reclamation::over(&cell.erasure(), cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement)
        .collect_db(&cell.logs.observer(DATABASE))
        .await
        .unwrap();

    assert!(cell.stored(&birth_top).await, "the birth catalog stays while a fork child still reads through it");
    let mut enumerated = Vec::new();
    let mut walk = rtdb_blob::ListingWalk::begin();
    while let Some(children) = lineage::children_page(store, DATABASE, &mut walk).await.unwrap() {
        enumerated.extend(children);
    }
    for fork in &children {
        assert!(enumerated.contains(fork), "paginated lineage::children_page must include every child fork");
    }
    drop(parent);
}
