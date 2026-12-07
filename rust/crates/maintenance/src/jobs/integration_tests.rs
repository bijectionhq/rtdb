use std::sync::Arc;

use rtdb_format::{PublishRecord, log::proto::publication};
use rtdb_columnar::object_keys::TrieKey;
use rtdb_fold_persisted::pages::{BoundedCatalog, CatalogEvent, PageCache, Taint};
use rtdb_fold_persisted::table_catalog::TableCatalog;
use rtdb_fold_core::erase_mask::{ErasedSource, NoErasures};
use crate::{RecencyMode, available_jobs, available_jobs_erasing};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_unit_store::{ObjectStore};
use {rtdb_budget::kernel::{Edge, Name}, rtdb_columnar::object_keys::legacy_database_id};
use {rtdb_value::{id::TableRef, timestamp::Timestamp, coord::Version}, rtdb_budget::kernel::{DatabaseId, ObjectName, ObjectRef, Publication}};

fn name(seq: u64) -> ObjectName {
    ObjectName { database_id: legacy_database_id(uuid::Uuid::from_bytes([0x17, 7, 7, 7, 7, 7, 0x47, 7, 0x87, 7, 7, 7, 7, 7, 7, 7])), seq }
}

fn object(seq: u64) -> publication::PhysicalObject {
    let name = name(seq);
    publication::PhysicalObject { sealed: None, name: Some(name.into()), sha256: Some(vec![seq as u8; 32]), length: Some(10), version: None }
}

/// The descriptor of a current file at `level` (level 0 being L0) under `part`.
fn file(seq: u64, level: i64, part: &[u8]) -> publication::File {
    let key = if level == 0 { TrieKey::l0(Version(seq)) } else { TrieKey::new(level, None, part.to_vec(), Version(seq)) }.unwrap();
    publication::File { data: Some(object(seq)), metadata: Some(object(seq + 10_000)), trie_key: Some(key.to_string()), ..Default::default() }
}

/// A catalog whose table holds `files`, each published by its own flush at successive positions.
fn catalog(files: Vec<publication::File>) -> BoundedCatalog {
    let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let table = TableRef::new("public", "foo");
    let mut catalog = BoundedCatalog::empty(DatabaseId([1; 32]), TableCatalog::default().with_entries_for([table.clone()]).unwrap(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)));
    for (index, file) in files.into_iter().enumerate() {
        let flushed = Version(index as u64);
        let publication = Publication { table_oid: catalog.table_catalog().entry(&table).unwrap().oid, base: rtdb_value::coord::Lsn(flushed.0), inputs: Vec::new(), tail: Some((flushed, Version(flushed.0 + 1))),
            outputs: vec![ObjectRef::try_from(&file).unwrap()], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let record = PublishRecord::new(&publication, vec![file]).unwrap();
        catalog = catalog.step(Version(flushed.0 + 2), &CatalogEvent::Publish(record)).unwrap();
    }
    catalog
}

#[tokio::test]
async fn level_zero_files_roll_up_with_the_root_level_one_file() {
    let jobs = available_jobs(&catalog(vec![file(1, 1, &[]), file(2, 0, &[]), file(3, 0, &[]), file(4, 2, &[0])])).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().map(|name| name.seq).collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(jobs[0].output().level(), 1);
    assert_eq!(jobs[0].output().through(), Version(3), "the output's through is the highest of its inputs'");
    assert_eq!(jobs[0].recency_mode(), RecencyMode::Partition);
}

#[tokio::test]
async fn four_current_files_of_one_partition_split_into_the_next_level() {
    let mut files: Vec<_> = (1..=4).map(|seq| file(seq, 2, &[3])).collect();
    files.push(file(5, 2, &[1]));
    let jobs = available_jobs(&catalog(files)).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().map(|name| name.seq).collect::<Vec<_>>(), [1, 2, 3, 4]);
    assert_eq!((jobs[0].output().level(), jobs[0].part()), (3, &[3u8][..]));
    assert_eq!(jobs[0].output().through(), Version(4));
}

#[tokio::test]
async fn a_job_reads_its_inputs_through_the_names_they_were_published_under() {
    let jobs = available_jobs(&catalog(vec![file(1, 0, &[])])).await.unwrap();
    let slug = rtdb_columnar::object_keys::TableSlug::recorded("public$foo").unwrap();
    let input = jobs[0].inputs()[0].trie();
    assert_eq!(input.data_key(&slug).unwrap().as_str(), rtdb_columnar::object_keys::published_object_key(name(1)).unwrap());
}

#[tokio::test]
async fn a_job_is_planned_at_the_catalog_position_it_read() {
    let catalog = catalog(vec![file(1, 0, &[])]);
    let jobs = available_jobs(&catalog).await.unwrap();
    assert_eq!(jobs[0].base(), catalog.at());
    assert_eq!(jobs[0].output().through(), Version(1), "the output is named by its rows, not by the planning position");
}

#[tokio::test]
async fn a_horizon_requires_every_live_file_and_a_complete_flush() {
    let source: Arc<dyn ErasedSource> = Arc::new(NoErasures);
    let horizon = Some(Timestamp(25));
    let complete = catalog(vec![file(1, 0, &[])]);
    let jobs = available_jobs_erasing(&complete, &source, horizon).await.unwrap();
    assert_eq!(jobs[0].horizon(), horizon);

    let untouched = catalog(vec![file(1, 0, &[]), file(2, 2, &[1])]);
    let jobs = available_jobs_erasing(&untouched, &source, horizon).await.unwrap();
    assert_eq!(jobs[0].horizon(), None);

    let touched = CatalogEvent::BatchTouch { tables: vec![TableRef::new("public", "foo")], at: Version(3) };
    let unflushed = complete.step(Version(3), &touched).unwrap();
    let jobs = available_jobs_erasing(&unflushed, &source, horizon).await.unwrap();
    assert_eq!(jobs[0].horizon(), None);
}

#[tokio::test]
async fn a_horizon_does_not_schedule_a_file_by_its_historical_partition() {
    let source: Arc<dyn ErasedSource> = Arc::new(NoErasures);
    let mut historical = file(1, 1, &[]);
    let date = rtdb_value::calendar::CivilDate::from_ymd(1970, 1, 1).unwrap();
    historical.trie_key = Some(TrieKey::new(1, Some(date), Vec::new(), Version(1)).unwrap().to_string());
    let jobs = available_jobs_erasing(&catalog(vec![historical]), &source, Some(Timestamp(25))).await.unwrap();
    assert!(jobs.is_empty());
}

#[tokio::test]
async fn compact_jobs_leave_tainted_inputs_for_a_masked_rewrite() {
    let catalog = catalog(vec![file(1, 0, &[]), file(2, 1, &[]), file(3, 2, &[1])]);
    let table = TableRef::new("public", "foo");
    let (taints, _notice) = Taint::erased(Version(5), rtdb_value::timestamp::Timestamp(0), vec![(table.clone(), rtdb_value::id::Iid([0; 16]), 0)]);
    let erased = catalog.step(Version(5), &taints[0]).unwrap();
    assert!(available_jobs(&erased).await.unwrap().is_empty());

    let recent = file(4, 0, &[]);
    let publication = Publication {
        table_oid: erased.table_catalog().entry(&table).unwrap().oid, base: rtdb_value::coord::Lsn(5), inputs: Vec::new(), tail: Some((Version(3), Version(6))),
        outputs: vec![ObjectRef::try_from(&recent).unwrap()], drop_markers_below: None, absorbs_erase: None, horizon: None,
    };
    let publish = PublishRecord::new(&publication, vec![recent]).unwrap();
    let current = erased.step(Version(7), &CatalogEvent::Publish(publish)).unwrap();

    let jobs = available_jobs(&current).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().collect::<Vec<_>>(), [name(4)]);
    let empty_store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let cancellation = tokio_util::sync::CancellationToken::new();
    let rewrite = crate::rewrite::rewrite(&current, &empty_store, &table, &[name(4), name(1)], current.at(), &cancellation).await;
    assert!(rewrite.unwrap().is_none());
}

#[tokio::test]
async fn a_revocation_rewrites_alone_only_the_files_that_may_hold_its_group() {
    use rtdb_log::applied_cut::Cut;
    use rtdb_fold_persisted::meta::{FoldMeta, FoldMetaEffect};
    use rtdb_value::position::WireBasis as Basis;
    let group = [5; 16];
    let unprotected = publication::File {
        summary: Some(publication::Summary::default().with_custody(&rtdb_format::CustodyIndex::none())), ..file(2, 2, &[2])
    };
    let listed = publication::File {
        summary: Some(publication::Summary::default().with_custody(&rtdb_format::CustodyIndex::of([group]))), ..file(3, 2, &[3])
    };
    let flushed = catalog(vec![file(1, 2, &[1]), unprotected, listed]);
    assert!(available_jobs(&flushed).await.unwrap().is_empty());

    let cut = |position, time| Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(time) };
    let meta = FoldMeta::new([1; 16]).advance(cut(1, 10)).unwrap()
        .apply(FoldMetaEffect::CreateCustodyGroup { group }).unwrap()
        .advance(cut(5, 50)).unwrap()
        .apply(FoldMetaEffect::RevokeCustodyGroup { group }).unwrap();
    let revoke = rtdb_fold_persisted::pages::Revocation::of(&meta, group, Version(5)).unwrap().unwrap();
    let revoked = flushed.step(Version(5), &revoke).unwrap().with_fold_meta(&meta).unwrap();
    let jobs = available_jobs(&revoked).await.unwrap();
    assert_eq!(jobs.iter().map(|job| job.names().map(|name| name.seq).collect::<Vec<_>>()).collect::<Vec<_>>(), [vec![1], vec![3]],
        "the file of any group and the file listing the group are rewritten; the file listing none is not");
    for job in &jobs {
        assert_eq!(job.output().epoch(), job.inputs()[0].trie().key.epoch() + 1, "the rewrite replaces the file in place");
        assert_eq!(job.recency_mode(), RecencyMode::Preserve);
        assert_eq!(job.filtered_custody(), &std::collections::BTreeSet::from([group]),
            "the rewrite records the group it masks, so that an output past its bound may exclude it");
    }
}

#[tokio::test]
async fn job_edges_preserve_both_authenticated_objects_and_full_database_ids() {
    let mut descriptor = file(1, 0, &[]);
    let data = ObjectName { database_id: DatabaseId([0x12; 32]), seq: 1 };
    let metadata = ObjectName { database_id: DatabaseId([0x71; 32]), seq: 1 };
    descriptor.data.as_mut().unwrap().name = Some(data.into());
    let metadata_object = descriptor.metadata.as_mut().unwrap();
    metadata_object.name = Some(metadata.into());
    metadata_object.sha256 = Some(vec![2; 32]);

    let jobs = available_jobs(&catalog(vec![descriptor])).await.unwrap();
    assert_eq!(jobs[0].job_edges().unwrap(), [
        Edge { name: Name::Obj(data), digest: [1; 32] },
        Edge { name: Name::Obj(metadata), digest: [2; 32] },
    ]);
}

#[tokio::test]
async fn job_edges_refuse_conflicting_digests_for_one_object() {
    let mut first = file(1, 0, &[]);
    let mut second = file(2, 0, &[]);
    first.metadata.as_mut().unwrap().name = Some(name(9).into());
    second.metadata.as_mut().unwrap().name = Some(name(9).into());
    let jobs = available_jobs(&catalog(vec![first, second])).await.unwrap();
    assert!(jobs[0].job_edges().is_err());
}

/// A child forked at the parent's position `at` of a root whose head is at system time 200, capped at the parent's
/// cut at position 1, system time 100.
fn capped_fold(at: u64) -> rtdb_fold_persisted::meta::FoldMeta {
    use rtdb_log::applied_cut::Cut;
    use rtdb_fold_persisted::meta::{FoldMeta, FoldMetaLimits};
    use {rtdb_value::{timestamp::Timestamp, position::WireBasis as Basis}, rtdb_budget::kernel::{Cut as KernelCut, ForkEdge}};
    const PARENT: [u8; 16] = [3; 16];
    let parent = FoldMeta::new(PARENT).advance(Cut { basis: Basis::new(PARENT, at), system_time: Timestamp(200) }).unwrap();
    let cut = Cut { basis: Basis::new(PARENT, 1), system_time: Timestamp(100) };
    let lineage = ForkEdge { predecessor: KernelCut { database_id: DatabaseId([3; 32]), through: Version(at) }, evidence: [7; 32] };
    FoldMeta::fork_child(&parent, PARENT, [4; 16], at, Some(cut), lineage, FoldMetaLimits::default()).unwrap()
}

#[tokio::test]
async fn a_forks_inherited_files_above_level_zero_are_rewritten_alone_under_its_cap() {
    let inherited = catalog(vec![file(1, 2, &[1]), file(2, 2, &[2])]);
    assert!(available_jobs(&inherited).await.unwrap().is_empty(), "an uncapped catalog has nothing to do");

    let capped = inherited.with_fold_meta(&capped_fold(4)).unwrap();
    assert!(crate::capped_files_remain(&capped, 4).await.unwrap());
    let jobs = available_jobs(&capped).await.unwrap();
    assert_eq!(jobs.iter().map(|job| job.names().map(|name| name.seq).collect::<Vec<_>>()).collect::<Vec<_>>(), [vec![1], vec![2]]);
    for job in &jobs {
        assert_eq!(job.inputs()[0].cap(), Some(rtdb_value::timestamp::Timestamp(100)), "the input is read under the fork's cap");
        assert_eq!(job.output().epoch(), job.inputs()[0].trie().key.epoch() + 1, "the rewrite replaces the file in place");
        assert_eq!(job.recency_mode(), RecencyMode::Preserve);
    }
}

#[tokio::test]
async fn a_tainted_fork_input_requires_the_masked_route() {
    let capped = catalog(vec![file(1, 2, &[1])]).with_fold_meta(&capped_fold(2)).unwrap();
    assert_eq!(available_jobs(&capped).await.unwrap().len(), 1);

    let table = TableRef::new("public", "foo");
    let (taints, _notice) = Taint::erased(Version(3), rtdb_value::timestamp::Timestamp(0), vec![(table, rtdb_value::id::Iid([0; 16]), 0)]);
    let tainted = capped.step(Version(3), &taints[0]).unwrap();
    assert!(available_jobs(&tainted).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_forks_own_files_are_never_capped() {
    // Admitted at positions 2 and 3: only the first is at or below the fork's position 2.
    let capped = catalog(vec![file(1, 2, &[1]), file(2, 2, &[2])]).with_fold_meta(&capped_fold(2)).unwrap();
    let jobs = available_jobs(&capped).await.unwrap();
    assert_eq!(jobs.iter().map(|job| job.names().map(|name| name.seq).collect::<Vec<_>>()).collect::<Vec<_>>(), [vec![1]]);
    assert!(crate::capped_files_remain(&capped, 2).await.unwrap());
}
