use rtdb_store::ObjectStore as _;
use rtdb_store::ObjectRead;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_store::{error::Error, key::ObjectKey};
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::{cache::BufferPool, disk_cache::DiskCache};
use serde_json::{Value, json};

fn record(case: &str, observation: Value) {
    println!("\nVE-11 {}", json!({
        "case": case,
        "revision": env!("RTDB_CONFORMANCE_REVISION"),
        "source_dirty": env!("RTDB_CONFORMANCE_DIRTY") != "false",
        "observation": observation,
    }));
}

async fn cache_inputs() -> (Arc<MemoryStore>, [ObjectKey; 3]) {
    let store = Arc::new(MemoryStore::default());
    let keys = ["a", "b", "c"].map(|name| ObjectKey::new(name).unwrap());
    for (key, body) in keys.iter().zip([b"aaaa", b"bbbb", b"cccc"]) {
        store.put(key, Bytes::from_static(body)).await.unwrap();
    }
    (store, keys)
}

#[tokio::test]
async fn native_disk_cache_serves_kept_objects_without_the_provider_within_its_capacity() {
    let directory = tempfile::tempdir().unwrap();
    let (store, keys) = cache_inputs().await;
    let cache = DiskCache::open(directory.path(), 64 << 10, MemoryBudget::new(4 << 20), &rtdb_metrics::ProcessClock).unwrap();
    let cached = cache.scope(ObjectKey::new("db").unwrap(), store).unwrap();
    let mut bodies = Vec::new();
    for key in &keys { bodies.push(cached.read_object(key, ObjectRead::Whole).await.unwrap()); }
    let cold_misses = cache.traffic().misses;
    for key in &keys { cached.read_object(key, ObjectRead::Whole).await.unwrap(); }
    let warm_misses = cache.traffic().misses - cold_misses;
    cache.wait_for_writes().await;
    let stats = cache.stats();
    cache.close_and_wait().await;

    record("disk-cache", json!({
        "cold_misses": cold_misses, "warm_misses": warm_misses, "used_bytes": stats.used_bytes, "maximum_bytes": stats.maximum_bytes,
    }));
    assert_eq!(bodies.iter().map(|body| body.as_ref()).collect::<Vec<_>>(), [b"aaaa", b"bbbb", b"cccc"]);
    assert_eq!((cold_misses, warm_misses), (3, 0), "one request per cold object answers its size and bytes, and a warm read needs none");
    assert!(stats.used_bytes <= stats.maximum_bytes);
}

#[tokio::test]
async fn native_memory_cache_enforces_its_ceiling_and_evicts_the_oldest_idle_object() {
    let (store, keys) = cache_inputs().await;
    let [a, b, c] = &keys;
    let pool = BufferPool::new(store, 10, &rtdb_testkit::TestHostClock);
    let first = pool.get(a).await.unwrap();
    let second = pool.get(b).await.unwrap();
    let denied = pool.get(c).await;
    let denial = match &denied {
        Err(Error::MemoryLimit { requested, limit, retained }) => json!({
            "kind": "memory_limit", "requested": requested, "limit": limit, "retained": retained,
        }),
        Err(error) => json!({"kind": "unexpected_error", "detail": error.to_string()}),
        Ok(_) => Value::Null,
    };
    let admitted_three_while_pinned = denied.is_ok();
    drop(denied);
    let residents = || keys.iter().filter(|key| pool.holds(key)).map(ObjectKey::as_str).collect::<Vec<_>>();
    let after_denial = residents();
    let retained_after_denial = pool.retained_bytes();

    let slice = first.slice(1..2).unwrap();
    drop(first);
    drop(second);
    let recovered = pool.get(c).await.unwrap();
    let while_slice_pinned = residents();
    assert_eq!(recovered.as_slice(), b"cccc");
    assert_eq!(slice.as_slice(), b"a");
    drop(recovered);
    drop(slice);
    assert_eq!(pool.get(a).await.unwrap().as_slice(), b"aaaa");
    assert_eq!(pool.get(b).await.unwrap().as_slice(), b"bbbb");
    let after_reload = residents();
    let final_bytes = pool.retained_bytes();

    record("memory-cache", json!({
        "admitted_three_while_pinned": admitted_three_while_pinned, "admission_error": denial,
        "after_denial": after_denial, "retained_after_denial": retained_after_denial,
        "while_slice_pinned": while_slice_pinned, "after_reload": after_reload, "final_bytes": final_bytes,
    }));
    assert_eq!(denial, json!({"kind": "memory_limit", "requested": 4, "limit": 10, "retained": 8}));
    assert_eq!(after_denial, ["a", "b"]);
    assert_eq!(retained_after_denial, 8);
    assert_eq!(while_slice_pinned, ["a", "c"]);
    assert_eq!(after_reload, ["a", "b"]);
    assert_eq!(final_bytes, 8);
}
