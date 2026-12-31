//! Deterministic heap-allocation and storage I/O budget gates for hot RTDB
//! point lookups and single-row commits across 10x dataset growth.
//!
//! This binary installs its own zero-dependency [`CountingAlloc`] global
//! allocator wrapping [`std::alloc::System`] and runs its measurements inside
//! a single serialized entrypoint so counters remain exact and deterministic
//! even when invoked under default parallel `cargo test --workspace`.
#![recursion_limit = "256"]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use rtdb_catalog::{Limits, UnpublishedBudget};
use rtdb_fold_persisted::persisted::{ReadKey, prefetch};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_session::node_runtime::NodeServices;
use {rtdb_value::error::Result, rtdb_storage_encoding::{
    id::{EntityId, TableRef},
    ordered::StructFields,
    value::Value,
}};

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

struct CountingAlloc;

static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[derive(Clone, Copy, Debug)]
struct AllocSnapshot {
    alloc_count: u64,
    alloc_bytes: u64,
}

fn reset_alloc_counters() {
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    ALLOC_BYTES.store(0, Ordering::SeqCst);
}

fn snapshot_alloc_counters() -> AllocSnapshot {
    AllocSnapshot {
        alloc_count: ALLOC_COUNT.load(Ordering::SeqCst),
        alloc_bytes: ALLOC_BYTES.load(Ordering::SeqCst),
    }
}

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        Ok(CatalogRows::new(Vec::new(), Arc::new(())))
    }
}

fn local_services() -> NodeServices {
    rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures))
}

fn doc(id: i64, payload: &str) -> StructFields<Value> {
    [
        ("_id".to_owned(), Value::I64(id)),
        ("v".to_owned(), Value::Utf8(payload.into())),
    ]
    .into_iter()
    .collect()
}

#[derive(Clone, Copy, Debug)]
struct PointLookupMeasurement {
    allocs: AllocSnapshot,
    prefetch_ns: u128,
    routed_files: u64,
    visited_pages: u64,
    sql_allocs: AllocSnapshot,
    sql_ns: u128,
}

#[derive(Clone, Copy, Debug)]
struct CommitMeasurement {
    allocs: AllocSnapshot,
    commit_ns: u128,
}

async fn measure_dataset(table_rows: i64, read_ops: usize, write_ops: usize) -> (PointLookupMeasurement, CommitMeasurement) {
    let placed = Placed::start(local_services()).await;
    let table_name = "items";
    let table_ref = TableRef::new("public", table_name);

    // Seed table in batches, then flush & compact to persisted trie runs so point
    // lookups exercise real persisted page/file routing and buffer-pool caching.
    let mut start = 0i64;
    while start < table_rows {
        let end = (start + 100).min(table_rows);
        let batch = (start..end).map(|id| doc(id, &format!("item-{id}"))).collect();
        placed.put("rtdb", table_name, batch).await;
        start = end;
    }
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;

    let head = placed.head_with_table("rtdb", &table_ref).await;
    let at = head.cut();
    let budget = UnpublishedBudget::new(Limits {
        unpublished_bytes: 64 << 20,
        l0_files_per_table: u32::MAX,
    })
    .unwrap();

    // Warm up buffer pool and IID map with one point lookup before measuring.
    let warmup_iid = head.snapshot().iids(&table_ref).of(&EntityId::Integer(0));
    let _ = prefetch(
        &head,
        &placed.cell.buffers,
        &BTreeSet::from([ReadKey::Point { table: table_ref.clone(), iid: warmup_iid }]),
        at,
        &mut budget.admit(0, 0).unwrap(),
    )
    .await
    .unwrap();

    let (observed_buffers, io) = placed.cell.buffers.observe_io();
    let visible = |events: &[StoredEvent]| {
        events
            .iter()
            .find(|event| event.valid_time.contains(at.system_time))
            .is_some_and(|event| matches!(event.operation, StoredOperation::Put(_)))
    };

    reset_alloc_counters();
    let prefetch_start = std::time::Instant::now();
    for op in 0..read_ops {
        let id = ((op as i64 + 1) * 37) % table_rows;
        let iid = head.snapshot().iids(&table_ref).of(&EntityId::Integer(id));
        let keys = BTreeSet::from([ReadKey::Point { table: table_ref.clone(), iid }]);
        let reads = prefetch(&head, &observed_buffers, &keys, at, &mut budget.admit(0, 0).unwrap())
            .await
            .unwrap();
        assert!(visible(reads.point(&table_ref, iid).unwrap()));
    }
    let prefetch_ns = prefetch_start.elapsed().as_nanos();
    let point_allocs = snapshot_alloc_counters();
    let routed_files = io.routed_files();
    let visited_pages = io.visited_pages();

    // Also measure warm SQL point lookups through a live session.
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    {
        let mut cursor = session
            .query_sql("SELECT _id, v FROM items WHERE _id = 0", vec![])
            .await
            .unwrap();
        let mut count = 0usize;
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            count += batch.as_record_batch().num_rows();
        }
        assert_eq!(count, 1);
    }

    reset_alloc_counters();
    let sql_start = std::time::Instant::now();
    for op in 0..read_ops {
        let id = ((op as i64 + 1) * 37) % table_rows;
        let mut cursor = session
            .query_sql(&format!("SELECT _id, v FROM items WHERE _id = {id}"), vec![])
            .await
            .unwrap();
        let mut count = 0usize;
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            count += batch.as_record_batch().num_rows();
        }
        assert_eq!(count, 1);
    }
    let sql_ns = sql_start.elapsed().as_nanos();
    let sql_allocs = snapshot_alloc_counters();

    // Warm up single-row commit path, then measure `write_ops` single-row commits.
    let base_id = table_rows + 10_000;
    placed.put("rtdb", table_name, vec![doc(base_id, "warmup")]).await;

    reset_alloc_counters();
    let commit_start = std::time::Instant::now();
    for op in 0..write_ops {
        let id = base_id + 1 + op as i64;
        placed.put("rtdb", table_name, vec![doc(id, "commit")]).await;
    }
    let commit_ns = commit_start.elapsed().as_nanos();
    let commit_allocs = snapshot_alloc_counters();

    drop(session);
    placed.stop().await;

    (
        PointLookupMeasurement {
            allocs: point_allocs,
            prefetch_ns,
            routed_files,
            visited_pages,
            sql_allocs,
            sql_ns,
        },
        CommitMeasurement { allocs: commit_allocs, commit_ns },
    )
}

/// Deterministic per-op heap-allocation and storage I/O ceilings verified on
/// `N = 50` and `N = 500` persisted/compacted rows (2026-12-19):
/// - Warm point prefetch: measured 277–278 allocs/op, 197–262 KB/op, 1 routed file/op, 1 visited page/op.
/// - Warm SQL point lookup: measured 3,599–3,602 allocs/op, 1.14–1.44 MB/op.
/// - Single-row commit: measured 3,708–3,722 allocs/op, 0.93–1.01 MB/op.
const MAX_PREFETCH_ALLOCS_PER_OP: u64 = 360;
const MAX_PREFETCH_BYTES_PER_OP: u64 = 384 * 1024;
const MAX_SQL_POINT_ALLOCS_PER_OP: u64 = 4_500;
const MAX_SQL_POINT_BYTES_PER_OP: u64 = 1_920 * 1024;
const MAX_COMMIT_ALLOCS_PER_OP: u64 = 4_600;
const MAX_COMMIT_BYTES_PER_OP: u64 = 1_408 * 1024;

#[tokio::test(flavor = "current_thread")]
async fn warm_point_lookup_and_single_row_commit_stay_within_alloc_and_io_budgets() {
    const READ_OPS: usize = 40;
    const WRITE_OPS: usize = 20;

    let (small_read, small_commit) = measure_dataset(50, READ_OPS, WRITE_OPS).await;
    let (large_read, large_commit) = measure_dataset(500, READ_OPS, WRITE_OPS).await;

    let small_prefetch_allocs = small_read.allocs.alloc_count / READ_OPS as u64;
    let small_prefetch_bytes = small_read.allocs.alloc_bytes / READ_OPS as u64;
    let large_prefetch_allocs = large_read.allocs.alloc_count / READ_OPS as u64;
    let large_prefetch_bytes = large_read.allocs.alloc_bytes / READ_OPS as u64;

    let small_sql_allocs = small_read.sql_allocs.alloc_count / READ_OPS as u64;
    let small_sql_bytes = small_read.sql_allocs.alloc_bytes / READ_OPS as u64;
    let large_sql_allocs = large_read.sql_allocs.alloc_count / READ_OPS as u64;
    let large_sql_bytes = large_read.sql_allocs.alloc_bytes / READ_OPS as u64;

    let small_commit_allocs = small_commit.allocs.alloc_count / WRITE_OPS as u64;
    let small_commit_bytes = small_commit.allocs.alloc_bytes / WRITE_OPS as u64;
    let large_commit_allocs = large_commit.allocs.alloc_count / WRITE_OPS as u64;
    let large_commit_bytes = large_commit.allocs.alloc_bytes / WRITE_OPS as u64;

    eprintln!(
        "RTDB_BUDGET small(50): prefetch={small_prefetch_allocs} allocs/op {small_prefetch_bytes} B/op {:.1} us/op ({:.0} ops/s) routed_files={} visited_pages={} | sql={small_sql_allocs} allocs/op {small_sql_bytes} B/op {:.1} us/op ({:.0} ops/s) | commit={small_commit_allocs} allocs/op {small_commit_bytes} B/op {:.1} us/op ({:.0} ops/s)",
        small_read.prefetch_ns as f64 / (READ_OPS as f64 * 1e3),
        READ_OPS as f64 * 1e9 / small_read.prefetch_ns.max(1) as f64,
        small_read.routed_files,
        small_read.visited_pages,
        small_read.sql_ns as f64 / (READ_OPS as f64 * 1e3),
        READ_OPS as f64 * 1e9 / small_read.sql_ns.max(1) as f64,
        small_commit.commit_ns as f64 / (WRITE_OPS as f64 * 1e3),
        WRITE_OPS as f64 * 1e9 / small_commit.commit_ns.max(1) as f64,
    );
    eprintln!(
        "RTDB_BUDGET large(500): prefetch={large_prefetch_allocs} allocs/op {large_prefetch_bytes} B/op {:.1} us/op ({:.0} ops/s) routed_files={} visited_pages={} | sql={large_sql_allocs} allocs/op {large_sql_bytes} B/op {:.1} us/op ({:.0} ops/s) | commit={large_commit_allocs} allocs/op {large_commit_bytes} B/op {:.1} us/op ({:.0} ops/s)",
        large_read.prefetch_ns as f64 / (READ_OPS as f64 * 1e3),
        READ_OPS as f64 * 1e9 / large_read.prefetch_ns.max(1) as f64,
        large_read.routed_files,
        large_read.visited_pages,
        large_read.sql_ns as f64 / (READ_OPS as f64 * 1e3),
        READ_OPS as f64 * 1e9 / large_read.sql_ns.max(1) as f64,
        large_commit.commit_ns as f64 / (WRITE_OPS as f64 * 1e3),
        WRITE_OPS as f64 * 1e9 / large_commit.commit_ns.max(1) as f64,
    );

    // O(1) persisted file/page reads across 10x table growth (50 -> 500 rows).
    assert_eq!(
        large_read.routed_files, small_read.routed_files,
        "point lookup routed_files must stay O(1) across 10x table growth: small={small_read:?} large={large_read:?}"
    );
    assert_eq!(
        large_read.visited_pages, small_read.visited_pages,
        "point lookup visited_pages must stay O(1) across 10x table growth: small={small_read:?} large={large_read:?}"
    );
    assert!(
        large_read.routed_files <= READ_OPS as u64,
        "warm point lookup routed >1 file/op: {large_read:?}"
    );
    assert!(
        large_read.visited_pages <= READ_OPS as u64,
        "warm point lookup visited >1 page/op: {large_read:?}"
    );

    // Tight per-op heap-allocation count and byte ceilings for warm point lookups & commits.
    for (label, p_allocs, p_bytes, s_allocs, s_bytes, c_allocs, c_bytes) in [
        ("N=50", small_prefetch_allocs, small_prefetch_bytes, small_sql_allocs, small_sql_bytes, small_commit_allocs, small_commit_bytes),
        ("N=500", large_prefetch_allocs, large_prefetch_bytes, large_sql_allocs, large_sql_bytes, large_commit_allocs, large_commit_bytes),
    ] {
        assert!(
            p_allocs <= MAX_PREFETCH_ALLOCS_PER_OP,
            "{label}: warm point prefetch allocs/op={p_allocs} exceeded ceiling {MAX_PREFETCH_ALLOCS_PER_OP}"
        );
        assert!(
            p_bytes <= MAX_PREFETCH_BYTES_PER_OP,
            "{label}: warm point prefetch bytes/op={p_bytes} exceeded ceiling {MAX_PREFETCH_BYTES_PER_OP}"
        );
        assert!(
            s_allocs <= MAX_SQL_POINT_ALLOCS_PER_OP,
            "{label}: warm SQL point lookup allocs/op={s_allocs} exceeded ceiling {MAX_SQL_POINT_ALLOCS_PER_OP}"
        );
        assert!(
            s_bytes <= MAX_SQL_POINT_BYTES_PER_OP,
            "{label}: warm SQL point lookup bytes/op={s_bytes} exceeded ceiling {MAX_SQL_POINT_BYTES_PER_OP}"
        );
        assert!(
            c_allocs <= MAX_COMMIT_ALLOCS_PER_OP,
            "{label}: single-row commit allocs/op={c_allocs} exceeded ceiling {MAX_COMMIT_ALLOCS_PER_OP}"
        );
        assert!(
            c_bytes <= MAX_COMMIT_BYTES_PER_OP,
            "{label}: single-row commit bytes/op={c_bytes} exceeded ceiling {MAX_COMMIT_BYTES_PER_OP}"
        );
    }

    // O(1) allocation-count scaling across 10x table growth (never linear in row count).
    assert!(
        large_prefetch_allocs * 10 <= small_prefetch_allocs * 12 + 160,
        "prefetch allocs/op scaled with table size: small={small_prefetch_allocs} large={large_prefetch_allocs}"
    );
    assert!(
        large_sql_allocs * 10 <= small_sql_allocs * 12 + 160,
        "SQL point lookup allocs/op scaled with table size: small={small_sql_allocs} large={large_sql_allocs}"
    );
    assert!(
        large_commit_allocs * 10 <= small_commit_allocs * 12 + 160,
        "single-row commit allocs/op scaled with table size: small={small_commit_allocs} large={large_commit_allocs}"
    );
}
