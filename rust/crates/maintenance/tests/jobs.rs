use std::sync::Arc;

use rtdb_format::{PublishRecord, keys::TrieKey, log::proto::publication};
use rtdb_index::{TableCatalog, catalog::{BoundedCatalog, CatalogEvent, PageCache, Taint}};
use rtdb_maintenance::{RecencyMode, available_jobs};
use rtdb_storage::{MemoryStore, ObjectStore, reclaim::{kernel::{Edge, Name}, names::legacy_incarnation}};
use rtdb_types::{TableRef, kernel::{Incarnation, ObjectName, ObjectRef, Pos, Publication}};

fn name(seq: u64) -> ObjectName {
    ObjectName { incarnation: legacy_incarnation(uuid::Uuid::from_bytes([0x17, 7, 7, 7, 7, 7, 0x47, 7, 0x87, 7, 7, 7, 7, 7, 7, 7])), seq }
}

fn object(seq: u64) -> publication::PhysicalObject {
    let name = name(seq);
    publication::PhysicalObject { sealed: None, name: Some(name.into()), sha256: Some(vec![seq as u8; 32]), length: Some(10), version: None }
}

/// The descriptor of a current file at `level` (level 0 being L0) under `part`.
fn file(seq: u64, level: i64, part: &[u8]) -> publication::File {
    let key = if level == 0 { TrieKey::l0(Pos(seq)) } else { TrieKey::new(level, None, part.to_vec(), Pos(seq)) }.unwrap();
    publication::File { data: Some(object(seq)), metadata: Some(object(seq + 10_000)), trie_key: Some(key.to_string()), ..Default::default() }
}

/// A catalog whose table holds `files`, each published by its own flush at successive positions.
fn catalog(files: Vec<publication::File>) -> BoundedCatalog {
    let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let table = TableRef::new("public", "foo");
    let mut catalog = BoundedCatalog::empty(Incarnation([1; 32]), TableCatalog::default(), &store, PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)));
    for (index, file) in files.into_iter().enumerate() {
        let flushed = Pos(index as u64);
        let publication = Publication { table: table.clone(), base: flushed, inputs: Vec::new(), tail: Some((flushed, Pos(flushed.0 + 1))),
            outputs: vec![ObjectRef::try_from(&file).unwrap()], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let record = PublishRecord::new(&publication, vec![file]).unwrap();
        catalog = catalog.step(Pos(flushed.0 + 2), &CatalogEvent::Publish(record)).unwrap();
    }
    catalog
}

#[tokio::test]
async fn level_zero_files_roll_up_with_the_root_level_one_file() {
    let jobs = available_jobs(&catalog(vec![file(1, 1, &[]), file(2, 0, &[]), file(3, 0, &[]), file(4, 2, &[0])])).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().map(|name| name.seq).collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(jobs[0].output.level(), 1);
    assert_eq!(jobs[0].output.through(), Pos(3), "the output's through is the highest of its inputs'");
    assert_eq!(jobs[0].recency_mode, RecencyMode::Partition);
}

#[tokio::test]
async fn four_current_files_of_one_partition_split_into_the_next_level() {
    let mut files: Vec<_> = (1..=4).map(|seq| file(seq, 2, &[3])).collect();
    files.push(file(5, 2, &[1]));
    let jobs = available_jobs(&catalog(files)).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().map(|name| name.seq).collect::<Vec<_>>(), [1, 2, 3, 4]);
    assert_eq!((jobs[0].output.level(), jobs[0].part.as_slice()), (3, &[3u8][..]));
    assert_eq!(jobs[0].output.through(), Pos(4));
}

#[tokio::test]
async fn a_job_reads_its_inputs_through_the_names_they_were_published_under() {
    let jobs = available_jobs(&catalog(vec![file(1, 0, &[])])).await.unwrap();
    let slug = rtdb_format::keys::TableSlug::recorded("public$foo").unwrap();
    let input = jobs[0].inputs[0].trie();
    assert_eq!(input.data_key(&slug).unwrap().as_str(), rtdb_format::keys::published_object_key(name(1)).unwrap());
}

#[tokio::test]
async fn a_job_is_planned_at_the_catalog_position_it_read() {
    let catalog = catalog(vec![file(1, 0, &[])]);
    let jobs = available_jobs(&catalog).await.unwrap();
    assert_eq!(jobs[0].base, catalog.at());
    assert_eq!(jobs[0].output.through(), Pos(1), "the output is named by its rows, not by the planning position");
}

#[tokio::test]
async fn compact_jobs_leave_tainted_inputs_for_a_masked_rewrite() {
    let catalog = catalog(vec![file(1, 0, &[]), file(2, 1, &[]), file(3, 2, &[1])]);
    let table = TableRef::new("public", "foo");
    let (taints, _notice) = Taint::erased(Pos(5), vec![(table.clone(), rtdb_types::EntityId::Integer(0))]);
    let erased = catalog.step(Pos(5), &taints[0]).unwrap();
    assert!(available_jobs(&erased).await.unwrap().is_empty());

    let recent = file(4, 0, &[]);
    let publication = Publication {
        table: table.clone(), base: Pos(5), inputs: Vec::new(), tail: Some((Pos(3), Pos(6))),
        outputs: vec![ObjectRef::try_from(&recent).unwrap()], drop_markers_below: None, absorbs_erase: None, horizon: None,
    };
    let publish = PublishRecord::new(&publication, vec![recent]).unwrap();
    let current = erased.step(Pos(7), &CatalogEvent::Publish(publish)).unwrap();

    let jobs = available_jobs(&current).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().collect::<Vec<_>>(), [name(4)]);
    let empty_store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let cancellation = tokio_util::sync::CancellationToken::new();
    let rewrite = rtdb_maintenance::rewrite::rewrite(&current, &empty_store, &table, &[name(4), name(1)], current.at(), &cancellation).await;
    assert!(rewrite.unwrap().is_none());
}

#[tokio::test]
async fn job_edges_preserve_both_authenticated_objects_and_full_incarnations() {
    let mut descriptor = file(1, 0, &[]);
    let data = ObjectName { incarnation: Incarnation([0x12; 32]), seq: 1 };
    let metadata = ObjectName { incarnation: Incarnation([0x71; 32]), seq: 1 };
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
