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

#[tokio::test]
async fn stale_nvme_objects_on_an_empty_provider_still_require_the_current_keyring() {
    let (raw, units, clock) = store().await;
    let (units, cache, disk) = mount(units);
    let lineages = Arc::clone(units.keys().lineages().unwrap());
    let mut objects = Vec::new();
    for index in 0..8 {
        let key = page(index);
        let body = Bytes::from(vec![index; 4096]);
        let stored = units.untagged_publication(LINEAGE).put_unit(&name(&key), &FIXED, body.clone()).await.unwrap();
        let expected = ExpectedObject { sha256: stored.sha256, length: Some(stored.length) };
        assert_eq!(units.read_object(&key, ObjectRead::Sealed(&expected)).await.unwrap(), body);
        let sealed = raw.read_object(&key, ObjectRead::Whole).await.unwrap();
        objects.push((key, expected, body, sealed));
    }
    for (key, _, _, _) in objects.iter().step_by(2) {
        puncture_elsewhere(&units, &raw, key, &clock).await;
    }
    drop((units, raw));
    clock.advance(rtdb_keys::keyrings::L_KEY);
    let keys = Arc::new(UnitKeyrings::with_clock(lineages, clock));
    let (_, cold) = open_at_root(keys, PlaintextTier::Off);
    let cold = cold.with_nvme_cache(cache.clone(), ObjectKey::new("domain/a").unwrap());
    for (index, (key, expected, body, sealed)) in objects.iter().enumerate().rev() {
        assert!(disk.holds(sealed));
        let hits = cache.counters().hits();
        let read = cold.read_object(key, ObjectRead::Sealed(expected)).await;
        assert_eq!(cache.counters().hits(), hits + 1);
        if index % 2 == 0 {
            assert!(matches!(read, Err(Error::KeyPunctured { .. })), "{key}");
        } else {
            assert_eq!(&read.unwrap(), body);
        }
    }
}

fn page(index: u8) -> ObjectKey {
    ObjectKey::new(format!("catalog/page-{index:02}")).unwrap()
}

async fn ten_page_cache() -> (Raw, UnitStore, Arc<NvmeCache>) {
    let (raw, units, _) = store().await;
    let writer = units.untagged_publication(LINEAGE);
    for index in 0..32 {
        writer.put_unit(&name(&page(index)), &FIXED, Bytes::from(vec![index; 64])).await.unwrap();
    }
    let size = raw.read_object(&page(0), ObjectRead::Whole).await.unwrap().len();
    let cache = NvmeCache::simulated(10 * size as u64, Arc::new(MemoryDisk::default()));
    (raw, units.with_nvme_cache(cache.clone(), ObjectKey::new("domain/a").unwrap()), cache)
}

async fn read_page(store: &UnitStore, index: u8) {
    let body = Bytes::from(vec![index; 64]);
    assert_eq!(store.read_object(&page(index), ObjectRead::Expecting(&sha256(&body))).await.unwrap(), body);
}

#[tokio::test]
async fn one_hit_scan_larger_than_the_device_preserves_hot_main_pages() {
    let (raw, units, cache) = ten_page_cache().await;
    for index in 0..9 {
        read_page(&units, index).await;
        read_page(&units, index).await;
        raw.delete(&page(index)).await.unwrap();
    }
    for index in 9..32 { read_page(&units, index).await; }
    assert_eq!(cache.counters().misses(), 32);
    for index in 0..9 { read_page(&units, index).await; }
    assert_eq!(cache.counters().hits(), 18);
    read_page(&units, 30).await;
    assert_eq!(cache.counters().misses(), 33);
}

#[tokio::test]
async fn ghost_reread_enters_main_without_a_resident_hit() {
    let (raw, units, cache) = ten_page_cache().await;
    for index in [0, 1, 0] { read_page(&units, index).await; }
    assert_eq!(cache.counters().misses(), 3);
    raw.delete(&page(0)).await.unwrap();
    for index in 2..32 { read_page(&units, index).await; }
    read_page(&units, 0).await;
    assert_eq!(cache.counters().hits(), 1);
}

#[tokio::test]
async fn bypass_hits_resident_pages_and_never_submits_cold_or_ghost_fills() {
    let (raw, units, cache) = ten_page_cache().await;
    let scan = units.clone().with_cache_hint(CacheHint::Bypass);
    read_page(&units, 0).await;
    read_page(&units, 1).await;
    raw.delete(&page(1)).await.unwrap();
    for index in [0, 2, 0, 2] { read_page(&scan, index).await; }
    assert_eq!(cache.counters().misses(), 6);
    read_page(&scan, 1).await;
    assert_eq!(cache.counters().hits(), 1);
    read_page(&units, 2).await;
    assert_eq!(cache.counters().misses(), 7);
    read_page(&scan, 2).await;
    assert_eq!(cache.counters().hits(), 2);
}
