use super::*;
use crate::nvme_cache::{MemoryDisk, NvmeCache, NvmeFault};
use rtdb_storage_encoding::page_layout::FIXED;

fn mount(store: UnitStore) -> (UnitStore, Arc<NvmeCache>, Arc<MemoryDisk>) {
    let disk = Arc::new(MemoryDisk::default());
    let cache = NvmeCache::simulated(1 << 20, disk.clone());
    (store.with_nvme_cache(cache.clone(), ObjectKey::new("domain/a").unwrap()), cache, disk)
}

#[tokio::test]
async fn catalog_hits_recheck_the_opened_digest_and_fresh_reads_bypass_the_ring() {
    let (raw, units, _) = store().await;
    let (units, cache, disk) = mount(units);
    let key = ObjectKey::new("catalog/page").unwrap();
    let body = Bytes::from_static(b"catalog plaintext must never reach the disk");
    let digest = sha256(&body);
    let stored = units.untagged_publication(LINEAGE).put_unit(&name(&key), &FIXED, body.clone()).await.unwrap();
    let sealed = raw.read_object(&key, ObjectRead::Whole).await.unwrap();
    assert!(disk.holds(&sealed));
    assert!(!disk.holds(&body));
    raw.delete(&key).await.unwrap();
    assert_eq!(units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
    let expected = ExpectedObject { sha256: stored.sha256, length: Some(stored.length) };
    assert_eq!(units.read_object(&key, ObjectRead::Sealed(&expected)).await.unwrap(), body);
    assert_eq!(cache.counters().hits(), 2);
    assert!(matches!(units.read_object(&key, ObjectRead::Fresh).await, Err(Error::MissingObject(_))));
    assert!(units.read_object(&key, ObjectRead::Expecting(&[0; 32])).await.is_err());
    let control = ObjectKey::new("collection/roots/x").unwrap();
    units.put(&control, body.clone()).await.unwrap();
    assert_eq!(units.read_object(&control, ObjectRead::Whole).await.unwrap(), body);
    assert!(!disk.holds(&body));
}

#[tokio::test]
async fn damaged_or_unreadable_copies_refill_only_from_the_provider() {
    let (raw, units, _) = store().await;
    let key = ObjectKey::new("catalog/page").unwrap();
    let body = Bytes::from_static(b"catalog leaf");
    let digest = sha256(&body);
    units.untagged_publication(LINEAGE).put_unit(&name(&key), &FIXED, body.clone()).await.unwrap();
    let (units, cache, disk) = mount(units);
    for fault in [NvmeFault::NoSpace, NvmeFault::Healthy, NvmeFault::Torn, NvmeFault::Corrupt, NvmeFault::ReadError] {
        disk.inject(fault);
        assert_eq!(units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
    }
    assert_eq!(cache.counters().misses(), 5);
    assert_eq!(cache.counters().checksum_mismatches(), 2);
    assert_eq!(cache.counters().errors(), 2);
    disk.inject(NvmeFault::Healthy);
    raw.delete(&key).await.unwrap();
    assert_eq!(units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
    disk.inject(NvmeFault::Torn);
    assert!(matches!(units.read_object(&key, ObjectRead::Whole).await, Err(Error::MissingObject(_))));
}

#[tokio::test]
async fn a_cold_pool_cannot_open_another_nodes_punctured_ciphertext_after_the_lease() {
    let (raw, units, clock) = store().await;
    let (units, cache, disk) = mount(units);
    let key = ObjectKey::new("~objects/e/0").unwrap();
    let body = Bytes::from_static(b"forgettable");
    units.untagged_publication(LINEAGE).put_unit(&name(&key), &FIXED, body).await.unwrap();
    let sealed = raw.read_object(&key, ObjectRead::Whole).await.unwrap();
    assert_eq!(units.read_range(&key, 0..4).await.unwrap().as_ref(), b"forg");
    puncture_elsewhere(&units, &raw, &key, &clock).await;
    clock.advance(rtdb_keys::keyrings::L_KEY);
    let hits = cache.counters().hits();
    let pool = crate::cache::BufferPool::new(Arc::new(units), 1 << 20, rtdb_effects::system::monotonic());
    assert!(disk.holds(&sealed));
    assert!(matches!(pool.get_range(&key, 0..4).await, Err(Error::KeyPunctured { .. })));
    assert!(cache.counters().hits() > hits);
}
