use crate::{NvmeFault, SimConfig, SimDatabase};

#[tokio::test]
async fn sealed_ranges_survive_fault_disk_damage_but_never_key_erasure() {
    let database = SimDatabase::open(SimConfig::new(731)).unwrap();
    let faults = database.faults();
    let cache = faults.nvme_cache(1 << 20);
    let body = b"private row in a deterministic storage simulation";
    let (pool, key, pages) = rtdb_embedded::sealed_fixture(&database.machine.config.effects, cache.clone(), body).await.unwrap();
    assert!(!database.disk_holds(body));
    assert_eq!(pool.get_range(&key, 0..7).await.unwrap().as_slice(), b"private");
    assert!(cache.counters().hits() > 0);
    for fault in [NvmeFault::Torn, NvmeFault::Corrupt, NvmeFault::ReadError] {
        let before = cache.counters().checksum_mismatches() + cache.counters().errors();
        faults.inject_nvme(fault);
        assert_eq!(pool.get_range(&key, 0..7).await.unwrap().as_slice(), b"private");
        assert!(cache.counters().checksum_mismatches() + cache.counters().errors() > before);
    }
    faults.inject_nvme(NvmeFault::Healthy);
    pool.invalidate(&key).await.unwrap();
    faults.limit_disk(Some(0));
    let before = cache.counters().errors();
    assert_eq!(pool.get_range(&key, 0..7).await.unwrap().as_slice(), b"private");
    assert!(cache.counters().errors() > before);
    faults.limit_disk(None);
    assert_eq!(pool.get_range(&key, 0..7).await.unwrap().as_slice(), b"private");
    pool.object_store().puncture_object(&key, pages.seal).await.unwrap();
    assert!(pool.get_range(&key, 0..7).await.is_err());
}
