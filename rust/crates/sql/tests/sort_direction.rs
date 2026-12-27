use std::{collections::BTreeMap, sync::Arc};
use rtdb_plan::{Expr, Relation, RelationNode, ScalarId, Statement};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;

fn catalog() -> CatalogSnapshot {
    CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source))])).unwrap()
}
fn directions(relation: &Relation, output: &mut Vec<(bool, bool)>) {
    match relation.node() {
        RelationNode::Sort { order_by, .. } | RelationNode::Window { order_by, .. } => output.extend(order_by.iter().map(|order| (order.descending, order.nulls_first))),
        RelationNode::Aggregate { aggregates, .. } => for aggregate in aggregates { output.extend(aggregate.order_by.iter().map(|order| (order.descending, order.nulls_first))); },
        _ => (),
    }
    for child in relation.children() { directions(child, output); }
}

#[test]
fn sqlparser_sort_enum_preserves_directions_and_null_order_at_every_binding_site() {
    for sql in [
        "SELECT n FROM (VALUES (1),(2)) t(n) ORDER BY n {order}",
        "VALUES (1),(2) ORDER BY 1 {order}",
        "VALUES (1),(2) ORDER BY _column_1 {order}",
        "SELECT ARRAY_AGG(n ORDER BY n {order}) FROM (VALUES (1),(2)) t(n)",
        "SELECT ROW_NUMBER() OVER (ORDER BY n {order}) FROM (VALUES (1),(2)) t(n)",
    ] {
        for (order, expected) in [("", (false, false)), ("ASC", (false, false)), ("DESC", (true, true)), ("ASC NULLS FIRST", (false, true)), ("DESC NULLS LAST", (true, false))] {
            let sql = sql.replace("{order}", order);
            let Statement::Query(relation) = prepare(&sql, &catalog(), &PrepareOptions::default()).unwrap().statement else { panic!("expected query") };
            let mut actual = Vec::new(); directions(&relation, &mut actual);
            assert_eq!(actual, [expected], "{sql}");
        }
    }
}

#[test]
fn a_float_key_is_sorted_by_as_written_so_that_an_index_can_answer_it() {
    let key = |sql: &str| {
        let Statement::Query(relation) = prepare(sql, &catalog(), &PrepareOptions::default()).unwrap().statement else { panic!("expected query") };
        let mut relation = &relation;
        loop {
            if let RelationNode::Sort { order_by, .. } = relation.node() { return order_by[0].expr.clone(); }
            relation = relation.children()[0];
        }
    };
    let from = "FROM (VALUES (CAST(1.5 AS DOUBLE PRECISION), ARRAY[1.0, 0.0])) AS t(score, embedding)";
    for sql in [format!("SELECT score {from} ORDER BY score"), format!("SELECT score {from} ORDER BY 1")] {
        assert!(matches!(key(&sql), Expr::Column { .. }), "{sql}");
    }
    let distance = key(&format!("SELECT score {from} ORDER BY COSINE_DISTANCE(embedding, ARRAY[1.0, 0.0])"));
    assert!(matches!(distance, Expr::Call { dispatch, .. } if dispatch.scalar_id() == ScalarId::CosineDistance));
}

#[test]
fn order_by_using_is_rejected_for_queries_windows_arrays_and_percentiles() {
    for sql in [
        "SELECT n FROM (VALUES (1),(2)) t(n) ORDER BY n USING <",
        "VALUES (1),(2) ORDER BY 1 USING <",
        "SELECT ARRAY_AGG(n ORDER BY n USING <) FROM (VALUES (1),(2)) t(n)",
        "SELECT ROW_NUMBER() OVER (ORDER BY n USING <) FROM (VALUES (1),(2)) t(n)",
        "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n USING <) FROM (VALUES (1),(2)) t(n)",
    ] { assert!(prepare(sql, &catalog(), &PrepareOptions::default()).is_err(), "{sql}"); }
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
