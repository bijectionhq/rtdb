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

#[tokio::test]
async fn nvme_chaos_restarts_discard_the_index_and_refuse_erased_refills() {
    use rtdb_store::ObjectRead;

    let body = b"private row across power cuts";
    let damage = [NvmeFault::Torn, NvmeFault::Corrupt, NvmeFault::ReadError];
    for (offset, seed) in [731, 732, 733].into_iter().enumerate() {
        let database = SimDatabase::open(SimConfig::new(seed)).unwrap();
        let faults = database.faults();
        let (pool, key, pages) = rtdb_embedded::sealed_fixture(
            &database.machine.config.effects, faults.nvme_cache(1 << 20), body,
        ).await.unwrap();
        let mut units = pool.object_store().as_ref().clone();
        drop(pool);
        let head = faults.head().unwrap();
        for fault in damage.iter().cycle().skip(offset).take(damage.len()) {
            faults.crash();
            assert!(!faults.is_running());
            faults.restart().unwrap();
            assert_eq!(faults.head(), Some(head));
            let cache = faults.nvme_cache(1 << 20);
            units = units.with_nvme_cache(cache.clone(), key.clone());
            faults.limit_disk(Some(0));
            assert_eq!(units.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), body);
            assert_eq!(cache.counters().hits(), 0);
            assert!(cache.counters().errors() > 0);
            faults.limit_disk(None);
            assert_eq!(units.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), body);
            let errors = cache.counters().errors();
            faults.inject_nvme(*fault);
            assert_eq!(units.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), body);
            assert_eq!(cache.counters().errors() - errors + cache.counters().checksum_mismatches(), 1);
            faults.inject_nvme(NvmeFault::Healthy);
            assert_eq!(units.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), body);
            assert_eq!(cache.counters().hits(), 1);
            assert!(!database.disk_holds(body));
        }
        let other = units.clone().with_nvme_cache(faults.nvme_cache(1 << 20), key.clone());
        other.puncture_object(&key, pages.seal).await.unwrap();
        assert!(units.read_object(&key, ObjectRead::Whole).await.is_err());
        faults.crash();
        faults.restart().unwrap();
        let cache = faults.nvme_cache(1 << 20);
        let units = units.with_nvme_cache(cache.clone(), key.clone());
        assert!(units.read_object(&key, ObjectRead::Whole).await.is_err());
        assert!(units.read_object(&key, ObjectRead::Range(0..7)).await.is_err());
        assert!(cache.counters().misses() > 0);
    }
}
