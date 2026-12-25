//! No statement text makes a plan that is too tall for a stack or too large for a node.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot};
use rtdb_unit_store::cache::BufferPool;

fn prepare(sql: &str) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::without_partitions(pool, rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]))?;
    rtdb_sql::prepare_in(sql, &catalog, &rtdb_sql::PrepareOptions::default(), &MemoryBudget::new(1 << 30))
}

/// Runs on the smallest stack a caller has: what overflows here aborts a server.
fn on_a_small_stack(run: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new().stack_size(2 << 20).spawn(run).unwrap().join().unwrap();
}

/// `count` definitions, each of which reads the one before it `readers` times.
fn chained(count: usize, readers: usize) -> String {
    let mut sql = "WITH d0 AS (SELECT 1 AS x)".to_owned();
    for at in 1..=count {
        let from: Vec<_> = (0..readers).map(|reader| format!("d{} AS r{reader}", at - 1)).collect();
        sql += &format!(", d{at} AS (SELECT r0.x AS x FROM {})", from.join(", "));
    }
    sql + &format!(" SELECT x FROM d{count}")
}

#[test]
fn a_definition_that_doubles_with_each_name_is_refused() {
    on_a_small_stack(|| {
        assert_eq!(prepare(&chained(40, 2)).unwrap_err().code.name, "rtdb.plan/query-too-large");
        prepare(&chained(5, 2)).unwrap();
        prepare(&chained(50, 1)).unwrap();
        assert_eq!(prepare(&chained(1000, 1)).unwrap_err().code.name, "rtdb.plan/query-too-large");
    });
}

#[test]
fn relations_that_one_select_puts_on_each_other_are_counted() {
    on_a_small_stack(|| {
        let many = |item: &str, count: usize| vec![item; count].join(", ");
        for sql in [
            format!("SELECT [{}]", many("(SELECT 1)", 10_000)),
            format!("SELECT 1 WHERE 1 IN ({}, (SELECT 1 WHERE 1 IN ({}))) ", many("2", 10), many("(SELECT 1)", 5)) + &" AND EXISTS (SELECT 1)".repeat(2_100),
        ] {
            let start = sql.get(..60).unwrap_or(&sql).to_owned();
            assert!(prepare(&sql).is_err(), "{start}");
        }
        prepare(&format!("SELECT [{}]", many("(SELECT 1)", 200))).unwrap();
    });
}

#[test]
fn rows_side_by_side_make_no_tall_plan() {
    on_a_small_stack(|| {
        for row in ["((SELECT 1))", "(1)"] {
            prepare(&format!("VALUES {}", vec![row; 5_000].join(", "))).unwrap();
        }
        prepare(&format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(1_500))).unwrap();
        prepare(&format!("SELECT 1 IN ({})", vec!["(SELECT 1)"; 5_000].join(", "))).unwrap();
    });
}
