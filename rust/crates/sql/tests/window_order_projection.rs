use std::{collections::BTreeMap,sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Expr,Relation,RelationNode,Statement};
use rtdb_query::{CatalogSnapshot,DatabaseSnapshot,PreparedQuery,QueryContext,QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::value::Value as V};
use tokio_util::sync::CancellationToken;

fn context(batch_rows: usize) -> Arc<QueryContext> { context_on(rtdb_query::QueryHost::detached(), batch_rows) }
fn context_on(host: rtdb_query::QueryHost, batch_rows: usize) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    let cancellation = CancellationToken::new();
    QueryContext::hosted(catalog, host, rtdb_query::Observation::unobserved(), rtdb_query::ReadSettings::at(Timestamp(0), "UTC", rtdb_query::Asker::in_public(Some("xtdb")), rtdb_domain::scope::ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)), MemoryBudget::new(1 << 27), QueryOptions { batch_rows,..Default::default() }, &cancellation, &cancellation).unwrap()
}
async fn query(source: &str,parameters: Vec<V>,context: Arc<QueryContext>) -> Result<Vec<Vec<V>>> {
    let prepared = prepare(source,&context.catalog,&PrepareOptions::default())?;
    let prepared = PreparedQuery::from_prepared(prepared,&context.memory)?;
    let mut cursor = prepared.execute(context,parameters).await?;
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        for row in 0..page.as_record_batch().num_rows() {
            rows.push(page.as_record_batch().schema().fields().iter().zip(page.as_record_batch().columns()).map(|(field,array)|read_value(field,array.as_ref(),row)).collect::<Result<_>>()?);
        }
    }
    Ok(rows)
}
fn window(relation: &Relation) -> Option<&Relation> {
    if matches!(relation.node(),RelationNode::Window {..}) { return Some(relation); }
    relation.children().into_iter().find_map(|child|window(child))
}

#[test]
fn window_order_inputs_are_private_upstream_projections_in_source_order() {
    let context = context(1);
    let Statement::Query(relation) = prepare("SELECT *,ROW_NUMBER() OVER(PARTITION BY p ORDER BY v,v+1) AS rn FROM (VALUES (1,2)) t(p,v)",&context.catalog,&PrepareOptions::default()).unwrap().statement else { panic!("query") };
    assert_eq!(relation.schema().fields().iter().map(|field|field.name.as_str()).collect::<Vec<_>>(),["p","v","rn"]);
    let RelationNode::Window { input,order_by,.. } = window(&relation).unwrap().node() else { panic!("window") };
    let RelationNode::Extend { input: source,expressions } = input.node() else { panic!("append projection") };
    assert_eq!(source.schema().len(),2);
    assert_eq!(expressions.len(),2);
    assert!(matches!(expressions[0].expr,Expr::Column {..}));
    assert!(matches!(expressions[1].expr,Expr::Binary {..}));
    for (order,projection) in order_by.iter().zip(expressions) {
        assert_eq!(order.expr,projection.field.expression());
        assert!(source.schema().get(projection.field.id).is_none());
    }
}

#[tokio::test]
async fn window_order_payload_failure_precedes_partition_type_admission() {
    for batch_rows in [1,1024] {
        let context = context(batch_rows);
        let result = query("SELECT ROW_NUMBER() OVER(PARTITION BY x ORDER BY 1/0) FROM (VALUES ($1)) t(x)",vec![V::Set(vec![V::I64(1)])],Arc::clone(&context)).await;
        assert_eq!(result.unwrap_err().code.name,"rtdb.lang/division-by-zero");
        assert_eq!(context.spill_bytes(),0);assert_eq!(context.memory.used_bytes(),0);
    }
}

#[test]
fn window_order_effects_complete_before_partition_type_admission() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let context = context_on(rtdb_query::QueryHost::of_effects(&effects), 1);
        let start = effects.monotonic().now();
        let result = query("SELECT ROW_NUMBER() OVER(PARTITION BY x ORDER BY PG_SLEEP(60.0)) FROM (VALUES ($1)) t(x)",vec![V::Set(vec![V::I64(1)])],Arc::clone(&context)).await;
        assert_eq!(result.unwrap_err().code.name,"rtdb.lang/set-equality");
        assert!(effects.monotonic().now() > start);
        assert_eq!(context.spill_bytes(),0);assert_eq!(context.memory.used_bytes(),0);
    });
}

#[tokio::test]
async fn private_window_order_columns_do_not_change_wildcards_or_results() {
    let context = context(1);
    assert_eq!(query("SELECT *,ROW_NUMBER() OVER(PARTITION BY p ORDER BY -v) AS rn FROM (VALUES (1,2),(1,3)) t(p,v)",vec![],Arc::clone(&context)).await.unwrap(),[
        vec![V::I64(1),V::I64(3),V::I64(1)],vec![V::I64(1),V::I64(2),V::I64(2)],
    ]);
    assert_eq!(context.spill_bytes(),0);assert_eq!(context.memory.used_bytes(),0);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
