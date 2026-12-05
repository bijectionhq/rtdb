use rtdb_store::ObjectStore as _;
use rtdb_store_fs::LocalStore;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::{ObjectStore, catalog_authority::CatalogAuthority};
use rtdb_budget::position::{CatalogCut, ReplicaPosition, StorageEpoch, StorageVersion};

#[tokio::test]
async fn a_newer_local_log_retires_without_waiting_for_the_prior_log() -> rtdb_value::error::Result<()> {
    let location = tempfile::tempdir().unwrap();
    let open = |epoch| LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap().with_catalog_ledger(epoch, rtdb_columnar::object_keys::is_compacted_primary_file);
    let old = CatalogCut {
        storage_version: StorageVersion(6), storage_epoch: StorageEpoch(0), replica_epoch: StorageEpoch(0),
        through: ReplicaPosition(1),
    };
    let replica_epoch = StorageEpoch(1);
    let current = CatalogCut {
        replica_epoch, through: ReplicaPosition::from_epoch_offset(replica_epoch, 1)?, ..old
    };
    let predecessor = open(old.replica_epoch);
    assert!(predecessor.advance_catalog_floor(old).await?);
    let successor = open(replica_epoch);
    assert!(successor.advance_catalog_floor(current).await?);
    assert!(predecessor.advance_catalog_floor(current).await.is_err(), "a ledger refuses a cut of another log");
    Ok(())
}

fn reader_tickets(root: &std::path::Path) -> usize {
    std::fs::read_dir(root.join(".tmp/catalog-ledger")).map_or(0, |entries| {
        entries.filter(|entry| entry.as_ref().is_ok_and(|entry| entry.file_name().to_string_lossy().starts_with("reader-"))).count()
    })
}

#[tokio::test]
async fn reading_a_catalog_registers_nothing_and_never_blocks_the_floor() -> rtdb_value::error::Result<()> {
    let location = tempfile::tempdir().unwrap();
    let open = || LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap().with_catalog_ledger(StorageEpoch(0), rtdb_columnar::object_keys::is_compacted_primary_file);
    let reader: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(open());
    let collector = open();
    let pool = rtdb_unit_store::cache::BufferPool::new(reader, 1 << 20, &rtdb_testkit::TestHostClock);
    let key = ObjectKey::new("ordered-index/page")?;
    let contents = bytes::Bytes::from_static(b"page");
    collector.put(&key, contents.clone()).await?;
    let selected = CatalogCut {
        storage_version: StorageVersion(6), storage_epoch: StorageEpoch(0), replica_epoch: StorageEpoch(0),
        through: ReplicaPosition(1),
    };
    let installed = CatalogCut { through: ReplicaPosition(2), ..selected };
    for _ in 0..100 {
        assert_eq!(pool.get(&key).await?.as_slice(), contents.as_ref());
    }
    assert_eq!(reader_tickets(location.path()), 0, "no reader ticket is written on the read path");
    assert!(collector.advance_catalog_floor(installed).await?, "an older reader never holds the floor back");
    assert_eq!(pool.get(&key).await?.as_slice(), contents.as_ref());
    Ok(())
}
