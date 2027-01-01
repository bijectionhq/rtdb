use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use rtdb_catalog::{PublishRecord, proto::publication};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_fold_persisted::catalog::{BoundedCatalog, BoundedCatalogDecision, PageCache};
use rtdb_catalog::{CatalogEvent, CatalogTrie, Decision, Taint, derived_publication};
use rtdb_fold_persisted::index::{FileSection, file_section};
use rtdb_index::section::SectionKey;
use rtdb_catalog::TableCatalog;
use crate::{RecencyMode, available_jobs, available_jobs_erasing};
use rtdb_storage_encoding::object::PhysicalObjectName;
use {
    rtdb_storage_encoding::coord::Version,
    rtdb_storage_encoding::id::TableRef,
    rtdb_value::timestamp::Timestamp,
    rtdb_storage_encoding::object::{ObjectName, ObjectRef},
    rtdb_storage_encoding::coord::SpaceId,
    rtdb_catalog::publish::Publication,
};

fn name(seq: u64) -> ObjectName {
    PhysicalObjectName { database_id: uuid::Uuid::from_bytes([0x17, 7, 7, 7, 7, 7, 0x47, 7, 0x87, 7, 7, 7, 7, 7, 7, 7]), sequence: seq }.history_name()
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
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let table = TableRef::new("public", "foo");
    let catalog = BoundedCatalog::empty(SpaceId([1; 32]), TableCatalog::default().with_entries_for([table.clone()]).unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)));
    publish_files(catalog, files)
}

fn publish_files(mut catalog: BoundedCatalog, files: Vec<publication::File>) -> BoundedCatalog {
    let table = TableRef::new("public", "foo");
    for (index, file) in files.into_iter().enumerate() {
        let flushed = Version(index as u64);
        let publication = Publication { table_oid: catalog.table_catalog().entry(&table).unwrap().oid, base: rtdb_storage_encoding::coord::Lsn(flushed.0), inputs: Vec::new(), tail: Some((flushed, Version(flushed.0 + 1))),
            outputs: vec![ObjectRef::try_from(&file).unwrap()], absorbs_erase: None, horizon: None };
        let record = PublishRecord::fixture(&publication, vec![file]).unwrap();
        catalog = catalog.step(Version(flushed.0 + 2), &CatalogEvent::Publish(record)).unwrap();
    }
    catalog
}

#[tokio::test]
async fn a_sidecar_publishes_all_runs_once_and_clears_the_file_failure() {
    let mut input = file(1, 0, &[]);
    input.summary = Some(publication::Summary {
        positions: Some(publication::PositionRange { first: Some(1), last: Some(1) }),
        ..Default::default()
    });
    input.sections.extend([
        publication::IndexSection { identity: Some(vec![6; 32]), generation: Some(1), object: Some(object(47)) },
        publication::IndexSection { identity: Some(vec![5; 32]), generation: Some(0), object: Some(object(48)) },
    ]);
    let before = catalog(vec![input]);
    let table = TableRef::new("public", "foo");
    let oid = before.table_catalog().entry(&table).unwrap().oid;
    let key = SectionKey { table: table.clone(), identity: [5; 32], generation: 1 };
    use publication::index_backfill::Outcome;
    let error = rtdb_value::error::Anomaly::from_code(rtdb_fold_persisted::errors::SECTION_ROW_BUDGET, "oversized row");
    let failure = Outcome::Failure(publication::IndexBuildFailure {
        marker: Some(object(49)), error_code: Some(error.code.name.to_owned()), row: None,
    });
    let marker = rtdb_catalog::index_backfill(oid, Version(2), name(1), key.identity, key.generation, failure).unwrap();
    let failed = before.step(Version(3), &CatalogEvent::Publish(marker)).unwrap();
    let tries = failed.tries(&table).await.unwrap();
    let failed_view = CatalogTrie::published(&tries.files()[0].descriptor).unwrap();
    assert_eq!(failed_view.index_sections().failure(&key).map(|failure| &*failure.code), Some(error.code.name));
    assert!(matches!(file_section(&failed_view, &key), FileSection::Missing));
    assert!(matches!(
        file_section(&failed_view, &SectionKey { generation: 2, ..key.clone() }),
        FileSection::Predates,
    ));

    let sidecar = |first| rtdb_catalog::index_backfill(oid, Version(3), name(1), key.identity, key.generation,
        Outcome::Runs(publication::IndexRuns { objects: vec![object(first), object(first + 1)] }),
    ).unwrap();
    let ready = failed.step(Version(4), &CatalogEvent::Publish(sidecar(50))).unwrap();
    let written = ready.tries(&table).await.unwrap();
    assert_eq!(written.files()[0].meta, tries.files()[0].meta);
    assert_eq!(written.files()[0].first, tries.files()[0].first);
    assert_eq!(written.files()[0].descriptor.data, tries.files()[0].descriptor.data);
    assert_eq!(written.files()[0].descriptor.metadata, tries.files()[0].descriptor.metadata);
    assert_eq!(ready.decide(Version(5), &sidecar(60)), BoundedCatalogDecision::Table(Decision::AlreadyApplied));
    let ready_view = CatalogTrie::published(&written.files()[0].descriptor).unwrap();
    assert!(ready_view.index_sections().failure(&key).is_none());
    let FileSection::Advertised(runs) = file_section(&ready_view, &key) else {
        panic!("the published projection must advertise both runs");
    };
    assert_eq!(runs.map(|run| run.name).collect::<Vec<_>>(), [name(50), name(51)]);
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

#[derive(Debug)]
struct BadMetadataDigest(ObjectName);

#[async_trait::async_trait]
impl rtdb_catalog::Successors for BadMetadataDigest {
    async fn follow(&self, file: &Arc<publication::File>) -> rtdb_value::error::Result<rtdb_catalog::FollowedFile> {
        let mut followed = rtdb_catalog::FollowedFile::unpatched(file);
        if ObjectRef::try_from(file.as_ref())?.name == self.0 {
            Arc::make_mut(&mut followed.file).metadata.as_mut().unwrap().sha256 = None;
        }
        Ok(followed)
    }
}

#[tokio::test]
async fn a_roll_up_orders_only_its_inputs_but_accounts_for_every_root_and_checks_unrelated_files() {
    let table = TableRef::new("public", "foo");
    let root = |seq, ordinal| publication::File {
        trie_key: Some(TrieKey::new(1, None, vec![], Version(4)).unwrap().at_ordinal(ordinal).to_string()),
        ..file(seq, 1, &[])
    };
    let before = catalog(vec![
        file(4, 0, &[]), root(7, 9), file(3, 0, &[]), root(1, 2), slot_file(5, 1, Some(2), 4),
        slot_file(6, 1, None, 2), file(8, 2, &[2]),
    ]);
    let holds = [name(1), name(8)].into();
    let tries = before.tries(&table).await.unwrap();
    let plan = |tries: &rtdb_fold_persisted::catalog::TableTries| {
        crate::plan_compaction_jobs(tries, before.at(), false, None, &holds, 0, TARGET)
    };
    let jobs = plan(&tries).unwrap();
    assert_eq!(taken(&jobs), [vec![6, 7, 3, 4]]);
    assert_eq!((jobs[0].output().epoch(), jobs[0].output().ordinal()), (before.at().0 + 1, 3));
    for bad in [1, 5, 7, 8] {
        let followed = before.with_successors(Arc::new(BadMetadataDigest(name(bad))));
        assert!(plan(&followed.tries(&table).await.unwrap()).is_err());
    }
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
async fn splits_use_the_first_destination_and_exclude_it_from_the_next_levels_four_names() {
    let target = |seq, level, bucket, through, ordinal| publication::File {
        trie_key: Some(TrieKey::new(level, None, vec![bucket], Version(through)).unwrap().at_ordinal(ordinal).to_string()),
        ..file(seq, level, &[bucket])
    };
    let mut files: Vec<_> = (1..=7).rev().map(|seq| file(seq, 2, &[1])).collect();
    files.extend([target(8, 3, 1, 5, 3), target(9, 3, 1, 5, 6)]);
    files.extend((10..=13).map(|seq| file(seq, 3, &[1])));
    files.push(target(14, 4, 1, 12, 4));
    files.extend((20..=23).map(|seq| file(seq, 2, &[2])));
    files.extend([target(24, 3, 2, 23, 0), file(25, 3, &[2])]);
    files.extend((30..=33).map(|seq| file(seq, 2, &[3])));
    let before = catalog(files);
    let table = TableRef::new("public", "foo");
    let held = [name(1), name(6), name(24)].into();
    let plan = |tries: &rtdb_fold_persisted::catalog::TableTries| {
        crate::plan_compaction_jobs(tries, before.at(), false, None, &held, 0, TARGET)
    };
    let jobs = plan(&before.tries(&table).await.unwrap()).unwrap();
    assert_eq!(taken(&jobs), [vec![2, 3, 4, 5, 8], vec![30, 31, 32, 33], vec![9, 10, 11, 12, 14]]);
    let outputs = jobs.iter().map(|job| (job.output().level(), job.output().ordinal(), job.output().epoch())).collect::<Vec<_>>();
    assert_eq!(outputs, [(3, 3, 1), (3, 0, 0), (4, 4, 1)]);
    for bad in [1, 5, 8, 13, 25] {
        let followed = before.with_successors(Arc::new(BadMetadataDigest(name(bad))));
        assert!(plan(&followed.tries(&table).await.unwrap()).is_err());
    }
}

#[tokio::test]
async fn a_job_reads_its_inputs_through_the_names_they_were_published_under() {
    let jobs = available_jobs(&catalog(vec![file(1, 0, &[])])).await.unwrap();
    let input = jobs[0].inputs()[0].trie();
    assert_eq!(input.data_key().as_str(), rtdb_storage_encoding::object::published_object_key(name(1)).unwrap());
}

#[tokio::test]
async fn a_job_is_planned_at_the_catalog_position_it_read() {
    let catalog = catalog(vec![file(1, 0, &[])]);
    let jobs = available_jobs(&catalog).await.unwrap();
    assert_eq!(jobs[0].base(), catalog.at());
    assert_eq!(jobs[0].output().through(), Version(1), "the output is named by its rows, not by the planning position");
}

#[tokio::test]
async fn a_horizon_requires_every_live_file() {
    let horizon = Some(Timestamp(25));
    let complete = catalog(vec![file(1, 0, &[])]);
    let jobs = available_jobs_erasing(&complete, None, horizon).await.unwrap();
    assert_eq!(jobs[0].horizon(), horizon);

    let untouched = catalog(vec![file(1, 0, &[]), file(2, 2, &[1])]);
    let jobs = available_jobs_erasing(&untouched, None, horizon).await.unwrap();
    assert_eq!(jobs[0].horizon(), None);
}

fn historical_file(seq: u64, day: u32) -> publication::File {
    let mut historical = file(seq, 1, &[]);
    let date = rtdb_storage_encoding::calendar::CivilDate::from_ymd(1970, 1, day).unwrap();
    historical.trie_key = Some(TrieKey::new(1, Some(date), Vec::new(), Version(seq)).unwrap().to_string());
    historical
}

#[tokio::test]
async fn historical_consolidation_replans_until_published_without_certifying_a_partial_horizon() {
    let table = TableRef::new("public", "foo");
    let before = catalog(vec![historical_file(3, 2), historical_file(1, 2), historical_file(4, 2),
        historical_file(2, 2), file(5, 1, &[])]);
    let jobs = available_jobs_erasing(&before, None, Some(Timestamp(25))).await.unwrap();
    let [job] = jobs.as_slice() else { panic!("expected one historical merge") };
    assert_eq!(job.names().collect::<Vec<_>>(), [name(1), name(2), name(3), name(4)]);
    assert_eq!(job.recency_mode(), RecencyMode::Preserve);
    assert_eq!(job.horizon(), None);
    assert_eq!(job.output(), &job.inputs()[3].trie().key.clone().after_epoch(0).unwrap());
    assert_eq!(available_jobs(&before).await.unwrap()[0].key(), job.key());

    let mut output = file(6, 1, &[]);
    output.trie_key = Some(job.output().to_string());
    let publication = Publication {
        table_oid: before.table_catalog().entry(&table).unwrap().oid,
        base: rtdb_storage_encoding::coord::Lsn(before.at().0), inputs: job.names().collect(), tail: None,
        outputs: vec![ObjectRef::try_from(&output).unwrap()],
        absorbs_erase: None, horizon: None,
    };
    let record = PublishRecord::fixture(&publication, vec![output]).unwrap();
    let (taints, _) = Taint::erased(Version(7), Timestamp(0),
        vec![(table.clone(), rtdb_storage_encoding::id::Iid([0; 16]), 0)]);
    let raced = before.step(Version(7), &taints[0]).unwrap();
    assert_eq!(raced.decide(Version(8), &record), BoundedCatalogDecision::Table(Decision::ErasedSincePlan(Version(7))));

    let after = before.step(Version(7), &CatalogEvent::Publish(record.clone())).unwrap();
    assert_eq!(after.decide(Version(8), &record), BoundedCatalogDecision::Table(Decision::AlreadyApplied));
    assert_eq!(after.pruned_through(&table), None);
    assert!(available_jobs(&after).await.unwrap().is_empty());
}

#[tokio::test]
async fn historical_consolidation_minimizes_rewrite_bytes_then_keeps_scan_order() {
    let mut files: Vec<_> = (1..=6).map(|seq| historical_file(seq, 2)).collect();
    files[0].metadata.as_mut().unwrap().length = Some(100);
    let jobs = available_jobs(&catalog(files.clone())).await.unwrap();
    assert_eq!(jobs[0].names().collect::<Vec<_>>(), [name(2), name(3), name(4), name(5)]);
    files[1].data.as_mut().unwrap().length = Some(11);
    let jobs = available_jobs(&catalog(files)).await.unwrap();
    assert_eq!(jobs[0].names().collect::<Vec<_>>(), [name(3), name(4), name(5), name(6)]);
    assert_eq!(jobs[0].output().through(), Version(6));
}

const TARGET: u64 = crate::compact::cold_tier::DEFAULT_TARGET_COLD_FILE_BYTES;

fn historical_file_of(seq: u64, bytes: u64) -> publication::File {
    let mut full = historical_file(seq, 2);
    full.data.as_mut().unwrap().length = Some(bytes);
    full
}

#[tokio::test]
async fn neighbours_merge_until_one_of_them_is_full() {
    let below = (1..=4).map(|seq| historical_file_of(seq, TARGET - 1)).collect();
    assert_eq!(taken(&available_jobs(&catalog(below)).await.unwrap()), [vec![1, 2, 3, 4]]);
    let full = (1..=4).map(|seq| historical_file_of(seq, if seq == 3 { TARGET } else { TARGET - 1 })).collect();
    assert!(available_jobs(&catalog(full)).await.unwrap().is_empty());
    let later = (1..=8).map(|seq| historical_file_of(seq, if seq <= 4 { TARGET } else { 10 })).collect();
    assert_eq!(taken(&available_jobs(&catalog(later)).await.unwrap()), [vec![5, 6, 7, 8]], "small files after full ones still merge");
}

/// The followed view in which the erase at 7 patched the files of these names.
#[derive(Debug)]
struct PatchedAtSeven(Vec<ObjectName>);

#[async_trait::async_trait]
impl rtdb_catalog::Successors for PatchedAtSeven {
    async fn follow(&self, file: &Arc<publication::File>) -> rtdb_value::error::Result<rtdb_catalog::FollowedFile> {
        let mut followed = rtdb_catalog::FollowedFile::unpatched(file);
        if self.0.contains(&ObjectRef::try_from(file.as_ref())?.name) { followed.patched_by.insert(([1; 16], Version(7))); }
        Ok(followed)
    }
}

#[tokio::test]
async fn only_a_full_cold_file_that_an_erase_patched_is_rewritten_alone() {
    let table = TableRef::new("public", "foo");
    let files: Vec<_> = (1..=4).map(|seq| historical_file_of(seq, if seq == 4 { 10 } else { TARGET })).collect();
    let (taints, _) = Taint::erased(Version(7), Timestamp(0), vec![(table.clone(), rtdb_storage_encoding::id::Iid([0; 16]), 0)]);
    let erased = catalog(files).step(Version(7), &taints[0]).unwrap();
    let patched = async |files: &[u64]| {
        let files = files.iter().map(|seq| name(*seq)).collect();
        erased.with_successors(Arc::new(PatchedAtSeven(files))).tries(&table).await.unwrap()
    };
    let plan = |tries: &rtdb_fold_persisted::catalog::TableTries| {
        crate::job::plan_full_file_jobs(tries, erased.at(), Version(7), None, &Default::default(), None, TARGET, 0).unwrap()
    };
    assert!(plan(patched(&[]).await.as_ref()).is_empty(), "an erase with rows in no full file has none written again");
    let jobs = plan(patched(&[2, 4]).await.as_ref());
    assert_eq!(taken(&jobs), [vec![2]], "a small file waits for a merge");
    assert_eq!((jobs[0].output().epoch(), jobs[0].absorbs_erase), (1, Some(Version(7))));

    let clean = catalog((1..=4).map(|seq| historical_file_of(seq, TARGET)).collect()).with_successors(Arc::new(PatchedAtSeven(vec![name(2)])));
    assert!(plan(&clean.tries(&table).await.unwrap()).is_empty(), "a file without an erase after it is not offered");
}

#[tokio::test]
async fn historical_consolidation_respects_intervening_sources_size_and_erase_fences() {
    let mut files: Vec<_> = (1..=5).map(|seq| historical_file(seq, 2)).collect();
    files[2] = historical_file(3, 3);
    assert!(available_jobs(&catalog(files.clone())).await.unwrap().is_empty());
    files[2] = file(3, 1, &[]);
    assert!(available_jobs(&catalog(files.clone())).await.unwrap().is_empty());
    files[2] = historical_file(3, 2);
    files[2].data.as_mut().unwrap().length = Some(21);
    assert!(available_jobs(&catalog(files.clone())).await.unwrap().is_empty());
    files[2].data.as_mut().unwrap().length = Some(20);
    let before = catalog(files);
    assert_eq!(available_jobs(&before).await.unwrap().len(), 1);
    let (taints, _) = Taint::erased(Version(7), Timestamp(0),
        vec![(TableRef::new("public", "foo"), rtdb_storage_encoding::id::Iid([0; 16]), 0)]);
    let erased = before.step(Version(7), &taints[0]).unwrap();
    assert!(available_jobs(&erased).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_horizon_does_not_schedule_a_file_by_its_historical_partition() {
    let mut historical = file(1, 1, &[]);
    let date = rtdb_storage_encoding::calendar::CivilDate::from_ymd(1970, 1, 1).unwrap();
    historical.trie_key = Some(TrieKey::new(1, Some(date), Vec::new(), Version(1)).unwrap().to_string());
    let jobs = available_jobs_erasing(&catalog(vec![historical]), None, Some(Timestamp(25))).await.unwrap();
    assert!(jobs.is_empty());
}

#[tokio::test]
async fn an_explicit_raise_prunes_even_disjoint_partitions_and_stops_offering_the_job_after_publication() {
    let table = TableRef::new("public", "foo");
    let time = Timestamp(25);
    let control = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryFloorRaised {
        position: Version(2), time: time.0,
    }).unwrap();
    let head = rtdb_fold_persisted::history::DbHead::genesis([1; 16]).fold_control(&control, 3).unwrap();
    let before = catalog(vec![file(1, 2, &[1]), file(2, 2, &[2])])
        .with_floor_raised(time).with_head_image_with(&head, &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
    let offered = available_jobs_erasing(&before, None, Some(time)).await.unwrap();
    let [pruning] = offered.as_slice() else { panic!("expected a complete-table pruning job") };
    assert_eq!(pruning.names().collect::<Vec<_>>(), [name(1), name(2)]);
    assert_eq!(pruning.horizon(), Some(time));
    assert!(pruning.certifies_pruning);

    let output = file(3, 1, &[]);
    let publication = Publication {
        table_oid: before.table_catalog().entry(&table).unwrap().oid,
        base: rtdb_storage_encoding::coord::Lsn(before.at().0), inputs: pruning.names().collect(), tail: None,
        outputs: vec![ObjectRef::try_from(&output).unwrap()],
        absorbs_erase: None, horizon: pruning.horizon(),
    };
    let record = PublishRecord::fixture(&publication, vec![output]).unwrap().certify_pruning().unwrap();
    let after = before.step(Version(4), &CatalogEvent::Publish(record)).unwrap();
    assert_eq!(after.pruned_through(&table), Some(time));
    assert!(available_jobs_erasing(&after, None, Some(time)).await.unwrap().is_empty());
}

#[tokio::test]
async fn compact_jobs_leave_tainted_inputs_for_a_masked_rewrite() {
    let catalog = catalog(vec![file(1, 0, &[]), file(2, 1, &[]), file(3, 2, &[1])]);
    let table = TableRef::new("public", "foo");
    let (taints, _notice) = Taint::erased(Version(5), rtdb_value::timestamp::Timestamp(0), vec![(table.clone(), rtdb_storage_encoding::id::Iid([0; 16]), 0)]);
    let erased = catalog.step(Version(5), &taints[0]).unwrap();
    assert!(available_jobs(&erased).await.unwrap().is_empty());

    let recent = file(4, 0, &[]);
    let publication = Publication {
        table_oid: erased.table_catalog().entry(&table).unwrap().oid, base: rtdb_storage_encoding::coord::Lsn(5), inputs: Vec::new(), tail: Some((Version(3), Version(6))),
        outputs: vec![ObjectRef::try_from(&recent).unwrap()], absorbs_erase: None, horizon: None,
    };
    let publish = PublishRecord::fixture(&publication, vec![recent]).unwrap();
    let current = erased.step(Version(7), &CatalogEvent::Publish(publish)).unwrap();

    let jobs = available_jobs(&current).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().collect::<Vec<_>>(), [name(4)]);
    let bad_root = current.with_successors(Arc::new(BadMetadataDigest(name(2))));
    assert!(available_jobs(&bad_root).await.is_err());
    let bad_partition = current.with_successors(Arc::new(BadMetadataDigest(name(3))));
    assert_eq!(available_jobs(&bad_partition).await.unwrap(), jobs);
    let record = rtdb_catalog::index_backfill(
        current.table_catalog().entry(&table).unwrap().oid, current.at(), name(1), [1; 32], 0,
        publication::index_backfill::Outcome::Runs(publication::IndexRuns { objects: vec![object(9)] }),
    ).unwrap();
    assert_eq!(current.decide(Version(8), &record), BoundedCatalogDecision::Table(Decision::TaintedInput { name: name(1), erase: Version(5) }));
}

#[tokio::test]
async fn per_reason_planners_do_not_schedule_erasure_alone_rewrites_above_level_zero() {
    let catalog = catalog(vec![file(1, 2, &[1]), file(2, 2, &[2])]);
    let table = TableRef::new("public", "foo");
    let (taints, _notice) = Taint::erased(Version(5), rtdb_value::timestamp::Timestamp(0), vec![(table.clone(), rtdb_storage_encoding::id::Iid([0; 16]), 0)]);
    let erased = catalog.step(Version(5), &taints[0]).unwrap();
    assert!(available_jobs_erasing(&erased, None, None).await.unwrap().is_empty(),
        "tainted files above level 0 wait for ordinary merges or fork-cap rewrites rather than erasure-alone jobs");
}

#[tokio::test]
async fn job_edges_preserve_both_authenticated_objects_and_full_database_ids() {
    let mut descriptor = file(1, 0, &[]);
    let data = PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x1212_1212_1212_4212_8212_1212_1212_1212), sequence: 1 }.history_name();
    let metadata = PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x7171_7171_7171_4171_8171_7171_7171_7171), sequence: 1 }.history_name();
    descriptor.data.as_mut().unwrap().name = Some(data.into());
    let metadata_object = descriptor.metadata.as_mut().unwrap();
    metadata_object.name = Some(metadata.into());
    metadata_object.sha256 = Some(vec![2; 32]);

    let jobs = available_jobs(&catalog(vec![descriptor])).await.unwrap();
    assert_eq!(jobs[0].job_edges().unwrap(), [
        ObjectRef { name: data, digest: [1; 32] },
        ObjectRef { name: metadata, digest: [2; 32] },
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
fn capped_fold(at: u64) -> rtdb_fold_persisted::history::DbHead {
    use rtdb_storage_encoding::coord::TimedCut as Cut;
    use rtdb_fold_persisted::{history::DbHead, meta::HeadLimits};
    use {rtdb_storage_encoding::coord::Cut as Basis, rtdb_value::timestamp::Timestamp, rtdb_catalog::publish::ForkEdge};
    const PARENT: [u8; 16] = [3; 16];
    let parent = DbHead::genesis(PARENT).advance(Cut { basis: Basis::new(PARENT, at), system_time: Timestamp(200) }).unwrap();
    let cut = Cut { basis: Basis::new(PARENT, 1), system_time: Timestamp(100) };
    let lineage = ForkEdge { predecessor: SpaceId([3; 32]), through: rtdb_storage_encoding::coord::Lsn(at), frontier: rtdb_storage_encoding::coord::Version(at), evidence: [7; 32] };
    DbHead::fork_child(&parent, PARENT, [4; 16], at, Some(cut), lineage, HeadLimits::default()).unwrap()
}

#[tokio::test]
async fn a_forks_inherited_files_above_level_zero_are_rewritten_alone_under_its_cap() {
    let inherited = catalog(vec![file(1, 2, &[1]), file(2, 2, &[2])]);
    assert!(available_jobs(&inherited).await.unwrap().is_empty(), "an uncapped catalog has nothing to do");

    let capped = inherited.with_head_image_with(&capped_fold(4), &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
    let jobs = available_jobs(&capped).await.unwrap();
    assert_eq!(jobs.iter().map(|job| job.names().map(|name| name.seq).collect::<Vec<_>>()).collect::<Vec<_>>(), [vec![1], vec![2]]);
    for job in &jobs {
        assert_eq!(job.inputs()[0].trie().fork_cap, job.inputs()[0].cap());
        assert_eq!(job.inputs()[0].cap().map(|cap| cap.system_time), Some(rtdb_value::timestamp::Timestamp(100)),
            "the input is read under the fork's cap");
        assert_eq!(job.output().epoch(), job.inputs()[0].trie().key.epoch() + 1, "the rewrite replaces the file in place");
        assert_eq!(job.recency_mode(), RecencyMode::Preserve);
    }
}

/// A file at `level` named for the last version `through`, dated `day` or undated.
fn slot_file(seq: u64, level: i64, day: Option<u32>, through: u64) -> publication::File {
    let date = day.map(|day| rtdb_storage_encoding::calendar::CivilDate::from_ymd(1970, 1, day).unwrap());
    let key = TrieKey::new(level, date, Vec::new(), Version(through)).unwrap();
    publication::File { trie_key: Some(key.to_string()), ..file(seq, 1, &[]) }
}

/// A version that closed a row can lie above the cap. The row is then current in the child, so the file that held it
/// under an old date must not keep that date once its cap is gone.
#[tokio::test]
async fn a_capped_historical_file_is_rewritten_with_its_slot_and_dated_again() {
    let inherited = catalog(vec![slot_file(1, 1, None, 3), slot_file(2, 1, Some(2), 3), slot_file(3, 1, Some(9), 3), slot_file(4, 1, Some(2), 4)]);
    // The last file is admitted at position 5.
    let capped = inherited.with_head_image_with(&capped_fold(5), &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
    let jobs = available_jobs(&capped).await.unwrap();
    let slots: Vec<Vec<u64>> = jobs.iter().map(|job| job.names().map(|name| name.seq).collect()).collect();
    assert_eq!(slots, [vec![1, 2, 3], vec![4]], "each slot is rewritten once and whole");
    for job in &jobs {
        assert_eq!(job.recency_mode(), RecencyMode::Partition);
        assert_eq!((job.output().recency(), job.output().epoch()), (None, job.base().0 + 1), "no archived run of the slot has this key");
        assert!(job.is_cap_rewrite());
    }
}

/// The writer admits a slot's rewrite in the class the planner offers it in, and an ordinary merge of capped files is not one.
#[tokio::test]
async fn the_publication_of_a_slots_rewrite_is_a_cap_rewrite() {
    let inherited = catalog(vec![slot_file(1, 1, None, 3), slot_file(2, 1, Some(2), 3), slot_file(3, 1, Some(9), 3)]);
    let fold = capped_fold(4);
    let capped = inherited.with_head_image_with(&fold, &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
    let jobs = available_jobs(&capped).await.unwrap();
    let [job] = jobs.as_slice() else { panic!("expected one rewrite of the slot") };
    let published = |key: TrieKey| {
        let output = publication::File { trie_key: Some(key.to_string()), ..file(50, 1, &[]) };
        let publication = Publication { table_oid: capped.table_catalog().entry(job.table()).unwrap().oid, base: rtdb_storage_encoding::coord::Lsn(job.base().0),
            inputs: job.names().collect(), tail: None, outputs: vec![ObjectRef::try_from(&output).unwrap()],
            absorbs_erase: None, horizon: None };
        PublishRecord::fixture(&publication, vec![output]).unwrap()
    };
    assert_eq!(crate::cap_rewrite(&capped, &fold, &published(job.output().clone())).await.unwrap(), Some(crate::CapRewrite::Last));
    let above = TrieKey::new(2, None, Vec::new(), Version(3)).unwrap();
    assert_eq!(crate::cap_rewrite(&capped, &fold, &published(above)).await.unwrap(), None);
}

#[tokio::test]
async fn a_merge_takes_the_live_file_its_output_key_would_meet() {
    let files = vec![slot_file(1, 1, None, 1), slot_file(2, 1, None, 2), slot_file(3, 1, None, 3), slot_file(4, 1, None, 4), slot_file(5, 2, None, 4)];
    let jobs = available_jobs(&catalog(files)).await.unwrap();
    let [job] = jobs.as_slice() else { panic!("expected one merge") };
    assert_eq!(job.names().map(|name| name.seq).collect::<Vec<_>>(), [1, 2, 3, 4, 5]);
    assert_eq!((job.output().level(), job.output().through(), job.output().epoch()), (2, Version(4), 1));
}

#[tokio::test]
async fn a_tainted_fork_input_requires_the_masked_route() {
    let capped = catalog(vec![file(1, 2, &[1])]).with_head_image_with(&capped_fold(2), &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
    assert_eq!(available_jobs(&capped).await.unwrap().len(), 1);

    let table = TableRef::new("public", "foo");
    let (taints, _notice) = Taint::erased(Version(3), rtdb_value::timestamp::Timestamp(0), vec![(table, rtdb_storage_encoding::id::Iid([0; 16]), 0)]);
    let tainted = capped.step(Version(3), &taints[0]).unwrap();
    assert!(available_jobs(&tainted).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_forks_own_files_are_never_capped() {
    // Admitted at positions 2 and 3: only the first is at or below the fork's position 2.
    let capped = catalog(vec![file(1, 2, &[1]), file(2, 2, &[2])]).with_head_image_with(&capped_fold(2), &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
    let jobs = available_jobs(&capped).await.unwrap();
    assert_eq!(jobs.iter().map(|job| job.names().map(|name| name.seq).collect::<Vec<_>>()).collect::<Vec<_>>(), [vec![1]]);
}

/// The files each job takes, by sequence.
fn taken(jobs: &[crate::CompactionJob]) -> Vec<Vec<u64>> {
    jobs.iter().map(|job| job.names().map(|name| name.seq).collect()).collect()
}

#[tokio::test]
async fn a_table_rolls_up_and_splits_past_a_file_no_rewrite_accounts_for() {
    let table = TableRef::new("public", "foo");
    let plan = async |files, withheld: &[u64]| {
        let catalog = catalog(files);
        let tries = catalog.tries(&table).await.unwrap();
        let withheld = withheld.iter().map(|seq| name(*seq)).collect();
        crate::plan_compaction_jobs(&tries, catalog.at(), false, None, &withheld, 0, TARGET).unwrap()
    };
    let level_zero = || vec![file(1, 1, &[]), file(2, 0, &[]), file(3, 0, &[]), file(4, 0, &[])];
    assert_eq!(taken(&plan(level_zero(), &[]).await), [vec![1, 2, 3, 4]]);
    assert_eq!(taken(&plan(level_zero(), &[3]).await), [vec![1, 2, 4]], "the refused file waits alone");
    assert_eq!(taken(&plan(level_zero(), &[1]).await), [vec![2, 3, 4]], "a refused root file does not hold level 0");
    assert!(plan(level_zero(), &[2, 3, 4]).await.is_empty());

    let split = || (1..=5).map(|seq| file(seq, 2, &[0])).chain([file(6, 0, &[])]).collect::<Vec<_>>();
    assert_eq!(taken(&plan(split(), &[6]).await), [vec![1, 2, 3, 4]], "a refused level-0 file does not hold a split");
    assert_eq!(taken(&plan(split(), &[2, 6]).await), [vec![1, 3, 4, 5]]);
}

#[tokio::test]
async fn a_file_a_roll_up_went_past_is_later_merged_under_a_key_of_its_own() {
    let catalog = catalog(vec![file(3, 0, &[]), file(4, 1, &[])]);
    let tries = catalog.tries(&TableRef::new("public", "foo")).await.unwrap();
    let jobs = crate::plan_compaction_jobs(&tries, catalog.at(), false, None, &Default::default(), 0, TARGET).unwrap();
    let [job] = jobs.as_slice() else { panic!("one roll-up") };
    assert_eq!(job.output().through(), Version(4));
    assert!(job.output().epoch() > catalog.at().0, "the earlier outputs of the same positions keep their keys");
}

/// Level 0 held files 1 and 4. File 1 was refused, so file 4 rolled up alone into a current file and a dated one, both through 4.
/// Now file 1 rolls up too, and its merge has rows of the same date. The dated file is no input, so it stays live.
#[tokio::test]
async fn a_later_roll_up_of_a_slot_leaves_a_table_that_every_head_can_open() {
    use rtdb_fold_persisted::{head::HeadState, history::DbHead, live::LiveIndex};

    let table = TableRef::new("public", "foo");
    let before = catalog(vec![file(1, 0, &[]), slot_file(2, 1, None, 4), slot_file(3, 1, Some(2), 4)]);
    let tries = before.tries(&table).await.unwrap();
    let jobs = crate::plan_compaction_jobs(&tries, before.at(), false, None, &Default::default(), 0, TARGET).unwrap();
    let [job] = jobs.as_slice() else { panic!("one roll-up") };
    assert_eq!(taken(&jobs), [vec![1, 2]]);
    let next = Version(before.at().0 + 1);
    let publish = |planned: &TrieKey| {
        let date = rtdb_storage_encoding::calendar::CivilDate::from_ymd(1970, 1, 2).unwrap();
        let outputs: Vec<_> = [(7, None), (8, Some(date))].into_iter().map(|(seq, date)| {
            let key = TrieKey::new(1, date, Vec::new(), planned.through()).unwrap().beside(planned, 0).unwrap();
            publication::File { trie_key: Some(key.to_string()), ..file(seq, 1, &[]) }
        }).collect();
        let publication = Publication {
            table_oid: before.table_catalog().entry(&table).unwrap().oid, base: rtdb_storage_encoding::coord::Lsn(before.at().0),
            inputs: job.names().collect(), tail: None, outputs: outputs.iter().map(|file| ObjectRef::try_from(file).unwrap()).collect(),
            absorbs_erase: None, horizon: None,
        };
        PublishRecord::fixture(&publication, outputs).unwrap()
    };

    let after = before.step(next, &CatalogEvent::Publish(publish(job.output()))).unwrap();
    let live = LiveIndex::new(None, rtdb_format::trie::TrieConfig::default());
    let head = HeadState::from_parts(after, Arc::new(DbHead::genesis([1; 16])), live, rtdb_keys::memory::lineage_keys()).unwrap()
        .make_resident(std::slice::from_ref(&table)).await.unwrap();
    let dated: Vec<_> = head.snapshot().trie_catalog().current_tries(&table).into_iter()
        .filter(|trie| trie.key.recency().is_some()).map(|trie| trie.key.ordinal()).collect();
    assert_eq!(dated, [0, 1], "the older file of the date and the new one");

    // By its epoch alone the new dated file would stand where the older one does. That is refused before it is logged, also where
    // the head holds no view because its reader follows successors.
    let same = publish(&job.output().clone().at_ordinal(0));
    assert_eq!(before.decide(next, &same), BoundedCatalogDecision::Table(Decision::PositionTaken(name(3))));
    let follows = before.with_successors(Arc::new(PatchedAtSeven(Vec::new())));
    assert_eq!(follows.decide(next, &same), BoundedCatalogDecision::Table(Decision::PositionTaken(name(3))));
}

/// The jobs of `catalog` planned around `held` on `turn`.
async fn planned_around(catalog: &BoundedCatalog, held: &crate::job::HeldFiles, turn: u64) -> Vec<crate::CompactionJob> {
    let table = TableRef::new("public", "foo");
    let hits = crate::unit_purge::UnitHits::none();
    crate::job::plan_catalog_tables(
        catalog, &rtdb_fold_persisted::BaseHead, None, None, &hits, false, None, held, turn, std::iter::once(&table),
    ).await.unwrap().whole().unwrap()
}

fn refused_files(withheld: impl IntoIterator<Item = u64>, due: impl IntoIterator<Item = u64>) -> crate::job::HeldFiles {
    crate::job::HeldFiles { withheld: withheld.into_iter().map(name).collect(), due: due.into_iter().map(name).collect(), ..Default::default() }
}

#[tokio::test]
async fn separate_roll_ups_seek_only_their_root_slot_and_skip_duplicate_outputs_without_spending_a_trial() {
    let shard = |seq, bucket| publication::File {
        trie_key: Some(TrieKey::l0_in(vec![bucket], Version(3)).unwrap().to_string()), ..file(seq, 0, &[])
    };
    let dated = TrieKey::new(1, Some(rtdb_storage_encoding::calendar::CivilDate::from_epoch_day(2).unwrap()), vec![], Version(3))
        .unwrap().at_ordinal(7);
    let before = catalog(vec![
        shard(1, 0), shard(2, 1), file(3, 0, &[]), file(4, 0, &[]), file(5, 0, &[]), file(6, 0, &[]),
        slot_file(7, 1, None, 3), publication::File { trie_key: Some(dated.to_string()), ..file(8, 1, &[]) },
        slot_file(9, 1, None, 5), slot_file(10, 2, None, 4),
    ]);
    let mut held = refused_files([], 1..=6);
    let trials = planned_around(&before, &held, 0).await;
    let slots = |jobs: &[crate::CompactionJob]| jobs.iter().map(|job| {
        let key = job.output();
        (key.through().0, key.epoch(), key.ordinal())
    }).collect::<Vec<_>>();
    let raised = before.at().0 + 1;
    assert_eq!(slots(&trials), [(3, raised, 8), (4, 0, 0), (5, raised, 1), (6, 0, 0)]);
    held.apart.insert(TableRef::new("public", "foo"));
    held.due.clear();
    assert_eq!(planned_around(&before, &held, 0).await, trials);
    held.due.extend([name(1), name(2), name(6)]);
    let mixed = planned_around(&before, &held, 0).await;
    assert_eq!(taken(&mixed), [vec![3], vec![4], vec![5], vec![6]]);
    assert_eq!(slots(&mixed), slots(&trials));
}

#[tokio::test]
async fn refused_files_are_tried_alone_after_the_roll_up_of_the_good_ones() {
    let files = (1..=4).map(|seq| file(seq, 2, &[0])).chain((5..=9).map(|seq| file(seq, 0, &[]))).collect();
    let catalog = catalog(files);
    let jobs = planned_around(&catalog, &refused_files([1, 5], [2, 6, 7]), 0).await;
    let mut trials = taken(&jobs);
    assert_eq!(trials.remove(0), [8, 9], "no trial is in the way of the good files, however many are refused");
    trials.sort();
    assert_eq!(trials, [vec![2], vec![6], vec![7]]);
    for job in &jobs[1..] {
        let seq = job.names().next().unwrap().seq;
        assert_eq!((job.output().level(), job.output().through(), job.output().epoch()), if seq == 2 { (2, Version(2), 1) } else { (1, Version(seq), 0) });
    }
}

#[tokio::test]
async fn capped_slots_keep_catalog_order_and_a_blocked_slot_spends_no_trial() {
    let files = (1..=20).map(|seq| slot_file(seq, 1, (seq > 2).then_some(seq as u32), 4 - seq % 2))
        .chain((21..=24).map(|seq| slot_file(seq, 1, None, seq))).collect();
    let capped = catalog(files).with_head_image_with(
        &capped_fold(25), &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory(),
    ).unwrap();
    let mut held = refused_files([], []);
    held.apart.insert(TableRef::new("public", "foo"));
    let odd = (1u64..=19).step_by(2).collect::<Vec<_>>();
    let even = (2u64..=20).step_by(2).collect::<Vec<_>>();
    let jobs = planned_around(&capped, &held, 1).await;
    assert_eq!(taken(&jobs), [even.clone(), odd]);
    assert!(jobs.iter().all(|job| job.recency_mode() == RecencyMode::Partition && job.output().epoch() == 26));

    held.withheld.insert(name(19));
    held.due.extend((1..=24).filter(|seq| *seq != 19).map(name));
    let jobs = planned_around(&capped, &held, 0).await;
    assert_eq!(taken(&jobs), [vec![21], vec![22], vec![23], even]);
    assert!(jobs.iter().take(3).all(|job| job.recency_mode() == RecencyMode::Preserve));
}

#[tokio::test]
async fn slot_planning_validates_the_requested_partition_including_other_through_versions() {
    let files = vec![slot_file(1, 1, Some(2), 3), slot_file(2, 1, Some(3), 4), file(3, 2, &[1])];
    let capped = catalog(files).with_head_image_with(
        &capped_fold(4), &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory(),
    ).unwrap();
    let table = TableRef::new("public", "foo");
    let hits = crate::unit_purge::UnitHits::none();
    for due in [vec![], vec![1]] {
        let mut held = refused_files([2, 3], due);
        held.apart.insert(table.clone());
        for bad in [2, 3] {
            let followed = capped.with_successors(Arc::new(BadMetadataDigest(name(bad))));
            let plan = crate::job::plan_catalog_tables(
                &followed, &rtdb_fold_persisted::BaseHead, None, None, &hits, false, None, &held, 0, std::iter::once(&table),
            ).await.unwrap();
            assert_eq!(plan.whole().is_err(), bad == 2);
        }
    }
}

#[tokio::test]
async fn a_plan_makes_four_trials_of_a_table_and_the_next_plans_reach_the_others() {
    let catalog = catalog((1..=6).map(|seq| file(seq, 2, &[(seq % 4) as u8])).collect());
    let held = refused_files([], 1..=6);
    let mut tried = std::collections::BTreeSet::new();
    for turn in 0..6 {
        let jobs = taken(&planned_around(&catalog, &held, turn).await);
        assert_eq!(jobs.len(), crate::job::TRIALS_PER_PLAN);
        tried.extend(jobs.into_iter().flatten());
    }
    assert_eq!(tried.into_iter().collect::<Vec<_>>(), [1, 2, 3, 4, 5, 6]);
}

/// The files are admitted at positions 2 to 7, so the fork at 7 caps them all.
#[tokio::test]
async fn a_refused_slot_of_more_files_than_a_plan_has_trials_is_tried_whole() {
    let slot = (1..=6).map(|seq| slot_file(seq, 1, Some(seq as u32), 3)).collect();
    let capped = catalog(slot).with_head_image_with(&capped_fold(7), &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
    for turn in 0..6 {
        let jobs = planned_around(&capped, &refused_files([], 1..=6), turn).await;
        let [job] = jobs.as_slice() else { panic!("expected one trial of the slot") };
        assert_eq!(job.names().map(|name| name.seq).collect::<std::collections::BTreeSet<_>>(), (1..=6).collect());
        assert_eq!((job.recency_mode(), job.output().recency()), (RecencyMode::Partition, None));
    }
    assert!(planned_around(&capped, &refused_files([6], 1..=5), 0).await.is_empty(), "a slot is rewritten whole or not at all");
}

#[tokio::test]
async fn a_table_whose_files_are_refused_together_rolls_each_level_zero_file_up_alone() {
    let level_two = || (1..=4).map(|seq| file(seq, 2, &[0]));
    let apart = crate::job::HeldFiles { apart: [TableRef::new("public", "foo")].into(), ..Default::default() };
    let rolling = catalog(level_two().chain([file(5, 1, &[]), file(6, 0, &[]), file(7, 0, &[])]).collect());
    let jobs = planned_around(&rolling, &apart, 0).await;
    let mut alone = taken(&jobs);
    alone.sort();
    assert_eq!(alone, [vec![6], vec![7]]);
    assert_ne!(jobs[0].output(), jobs[1].output());
    let settled = catalog(level_two().collect());
    assert!(planned_around(&settled, &apart, 0).await.is_empty(), "no split");
    assert_eq!(taken(&planned_around(&settled, &Default::default(), 0).await), [vec![1, 2, 3, 4]]);
}
