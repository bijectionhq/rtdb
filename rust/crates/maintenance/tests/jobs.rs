use std::sync::Arc;

use rtdb_index::{TableCatalog, catalog::{BoundedCatalog, CatalogEvent, PageCache}};
use rtdb_maintenance::{RecencyMode, available_jobs};
use rtdb_storage::{MemoryStore, ObjectStore};
use rtdb_trie::metadata::{FileClass, FileMeta};
use rtdb_types::{TableRef, kernel::{Incarnation, ObjectName, ObjectRef, Pos, Publication}};

fn file(seq: u64, level: u32, part: &[u8], class: FileClass) -> FileMeta {
    FileMeta { object: ObjectRef { name: ObjectName { incarnation: Incarnation([7; 32]), seq }, digest: [seq as u8; 32] },
        level, part: part.to_vec(), class }
}

/// A catalog whose table holds `files`, each published by its own flush at successive positions.
fn catalog(files: Vec<FileMeta>) -> BoundedCatalog {
    let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let table = TableRef::new("public", "foo");
    let mut catalog = BoundedCatalog::empty(Incarnation([1; 32]), TableCatalog::default(), &store, PageCache::new(1 << 20));
    for (index, file) in files.into_iter().enumerate() {
        let flushed = Pos(index as u64);
        let publication = Publication { table: table.clone(), base: flushed, inputs: Vec::new(), tail: Some((flushed, Pos(flushed.0 + 1))),
            outputs: vec![file.object], drop_markers_below: None, absorbs_erase: None };
        catalog = catalog.step(Pos(flushed.0 + 2), &CatalogEvent::Publish(publication, vec![file])).unwrap();
    }
    catalog
}

#[tokio::test]
async fn level_zero_files_roll_up_with_the_root_level_one_file() {
    let jobs = available_jobs(&catalog(vec![file(1, 1, &[], FileClass::Current), file(2, 0, &[], FileClass::L0),
        file(3, 0, &[], FileClass::L0), file(4, 2, &[0], FileClass::Current)])).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().map(|name| name.seq).collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(jobs[0].output.level(), 1);
    assert_eq!(jobs[0].recency_mode, RecencyMode::Partition);
}

#[tokio::test]
async fn four_current_files_of_one_partition_split_into_the_next_level() {
    let mut files: Vec<_> = (1..=4).map(|seq| file(seq, 2, &[3], FileClass::Current)).collect();
    files.push(file(5, 2, &[1], FileClass::Current));
    let jobs = available_jobs(&catalog(files)).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].names().map(|name| name.seq).collect::<Vec<_>>(), [1, 2, 3, 4]);
    assert_eq!((jobs[0].output.level(), jobs[0].part.as_slice()), (3, &[3u8][..]));
}

#[tokio::test]
async fn a_job_is_planned_at_the_catalog_position_it_read() {
    let catalog = catalog(vec![file(1, 0, &[], FileClass::L0)]);
    assert_eq!(available_jobs(&catalog).await.unwrap()[0].base, catalog.at());
}
