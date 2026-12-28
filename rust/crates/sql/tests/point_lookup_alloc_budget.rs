//! Deterministic per-op heap-allocation budget gate for warm SQL point lookups
//! (`parse -> bind -> plan -> open -> fetch`).

use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
use rtdb_format::trie::TrieConfig;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions, parse_in};
use rtdb_unit_store::cache::BufferPool;
use {
    rtdb_storage_encoding::position::{TransactionKey, TxId},
    rtdb_storage_encoding::{id::TableRef, ordered::StructFields, value::Value},
    rtdb_value::{time::Interval, timestamp::Timestamp},
    rtdb_domain::scope::ScopeFilter,
};
use tokio_util::sync::CancellationToken;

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

fn snap() -> (u64, u64) {
    (ALLOC_COUNT.load(Ordering::SeqCst), ALLOC_BYTES.load(Ordering::SeqCst))
}

fn delta(a: (u64, u64), b: (u64, u64)) -> (u64, u64) {
    (b.0.saturating_sub(a.0), b.1.saturating_sub(a.1))
}

#[tokio::test(flavor = "current_thread")]
async fn sql_point_lookup_stays_within_allocation_budgets() {
    let memory = MemoryBudget::new(64 << 20);
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "items");
    let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1000) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), tx, Arc::clone(&memory)).unwrap();
    for id in 0..500i64 {
        write
            .put(
                table.clone(),
                StructFields::from([
                    ("_id".to_owned(), Value::I64(id)),
                    ("v".to_owned(), Value::Utf8(format!("item-{id}"))),
                ]),
                Interval::ALL,
            )
            .unwrap();
    }
    state.apply(&write.stage().unwrap()).unwrap();
    let storage = Arc::new(BufferPool::in_memory(4 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot()),
        storage,
        rtdb_query::open_source,
    );
    let catalog =
        CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".to_owned(), database)])).unwrap();
    let options = PrepareOptions {
        default_timezone: "UTC".to_owned(),
        ..Default::default()
    };
    let cancel = CancellationToken::new();
    let context = QueryContext::new(
        catalog,
        Arc::clone(&memory),
        Timestamp(2000),
        "UTC",
        ScopeFilter::Database,
        QueryOptions::default(),
        &cancel,
    )
    .unwrap();

    // Warmup one query before measuring.
    {
        let sql = "SELECT _id, v FROM items WHERE _id = 0";
        let parsed = parse_in(sql, &rtdb_xtql::Xtql, &memory).unwrap();
        let stmt = parsed.into_iter().next().unwrap();
        let prepared_stmt = stmt.bind(&context.catalog, &options).unwrap();
        let query = PreparedQuery::from_prepared_in(prepared_stmt, &context.catalog, &memory).unwrap();
        let mut cursor = query.execute_column_rows(Arc::clone(&context), vec![]).await.unwrap();
        let mut count = 0usize;
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            count += batch.as_record_batch().num_rows();
        }
        assert_eq!(count, 1);
    }

    const OPS: u64 = 40;
    let queries: Vec<String> = (0..OPS)
        .map(|op| {
            let id = ((op as i64 + 1) * 37) % 500;
            format!("SELECT _id, v FROM items WHERE _id = {id}")
        })
        .collect();

    let mut parse_tot = (0u64, 0u64);
    let mut bind_tot = (0u64, 0u64);
    let mut plan_tot = (0u64, 0u64);
    let mut open_tot = (0u64, 0u64);
    let mut fetch_tot = (0u64, 0u64);

    for sql in &queries {
        let t0 = snap();
        let parsed = parse_in(sql, &rtdb_xtql::Xtql, &memory).unwrap();
        let stmt = parsed.into_iter().next().unwrap();
        let t1 = snap();
        let prepared_stmt = stmt.bind(&context.catalog, &options).unwrap();
        let t2 = snap();
        let query = PreparedQuery::from_prepared_in(prepared_stmt, &context.catalog, &memory).unwrap();
        let t3 = snap();
        let mut cursor = query.execute_column_rows(Arc::clone(&context), vec![]).await.unwrap();
        let t4 = snap();
        let mut count = 0usize;
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            count += batch.as_record_batch().num_rows();
        }
        drop(cursor);
        let t5 = snap();
        assert_eq!(count, 1);

        let d = |a, b, acc: (u64, u64)| {
            let x = delta(a, b);
            (acc.0 + x.0, acc.1 + x.1)
        };
        parse_tot = d(t0, t1, parse_tot);
        bind_tot = d(t1, t2, bind_tot);
        plan_tot = d(t2, t3, plan_tot);
        open_tot = d(t3, t4, open_tot);
        fetch_tot = d(t4, t5, fetch_tot);
    }

    let (pa, pb) = (parse_tot.0 / OPS, parse_tot.1 / OPS);
    let (ba, bb) = (bind_tot.0 / OPS, bind_tot.1 / OPS);
    let (la, lb) = (plan_tot.0 / OPS, plan_tot.1 / OPS);
    let (oa, ob) = (open_tot.0 / OPS, open_tot.1 / OPS);
    let (fa, fb) = (fetch_tot.0 / OPS, fetch_tot.1 / OPS);
    let (ta, tb) = (
        (parse_tot.0 + bind_tot.0 + plan_tot.0 + open_tot.0 + fetch_tot.0) / OPS,
        (parse_tot.1 + bind_tot.1 + plan_tot.1 + open_tot.1 + fetch_tot.1) / OPS,
    );

    eprintln!("SQL_POINT_BREAKDOWN (per op over {OPS} ops):");
    eprintln!("  parse: {pa:6} allocs, {pb:7} B");
    eprintln!("  bind:  {ba:6} allocs, {bb:7} B");
    eprintln!("  plan:  {la:6} allocs, {lb:7} B");
    eprintln!("  open:  {oa:6} allocs, {ob:7} B");
    eprintln!("  fetch: {fa:6} allocs, {fb:7} B");
    eprintln!("  TOTAL: {ta:6} allocs, {tb:7} B");

    assert!(pa <= 80 && pb <= 20 * 1024, "parse regressed: {pa} allocs, {pb} B");
    assert!(ba <= 265 && bb <= 32 * 1024, "bind regressed: {ba} allocs, {bb} B");
    assert!(la <= 145 && lb <= 20 * 1024, "plan regressed: {la} allocs, {lb} B");
    assert!(oa <= 280 && ob <= 48 * 1024, "open regressed: {oa} allocs, {ob} B");
    assert!(fa <= 90 && fb <= 20 * 1024, "fetch regressed: {fa} allocs, {fb} B");
    assert!(ta <= 850 && tb <= 136 * 1024, "total SQL point lookup regressed: {ta} allocs, {tb} B");
}
