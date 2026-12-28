use std::{collections::BTreeMap, future::{Future, poll_fn}, pin::Pin, sync::Arc, task::Poll};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, Schema};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{logical::{LogicalType, TimeUnit}, value::Value}, rtdb_value::timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

fn context(query: &CancellationToken, owner: &CancellationToken, effects: &rtdb_effects::Effects) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::hosted(catalog, rtdb_query::QueryHost::of_effects(effects), rtdb_query::Observation::unobserved(), rtdb_query::ReadSettings::at(Timestamp(0), "UTC", rtdb_query::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)), MemoryBudget::new(1 << 24), QueryOptions::default(), query, owner).unwrap()
}
fn field(data_type: LogicalType) -> Field {
    Field { id: ColumnId(0), name: "value".into(), qualifier: None, qualified_only: false, unnamed: false, data_type }
}

fn projected(expression: Expr) -> PreparedQuery {
    let projection = NamedExpr { field: field(expression.data_type()), expr: expression };
    let relation = Arc::new(Relation::unit()).project(vec![projection]).unwrap();
    PreparedQuery::new(Arc::new(relation)).unwrap()
}

/// (Unrun.) The quick answer of a parameter projection may give the row to the ordinary plan after it computed it.
#[test]
fn a_parameter_projection_draws_nothing() {
    let parameter = || Expr::Parameter { index: 0, data_type: Value::I64(0).logical_type() };
    let query = |drawn: Option<Expr>| {
        let expressions = std::iter::once(parameter()).chain(drawn).enumerate().map(|(index, expr)| NamedExpr {
            field: Field { id: ColumnId(index as u32), name: format!("c{index}"), ..field(expr.data_type()) }, expr,
        }).collect();
        PreparedQuery::new(Arc::new(Arc::new(Relation::unit()).project(expressions).unwrap())).unwrap()
    };
    assert!(query(None).is_parameter_projection());
    assert!(!query(Some(Expr::call(rtdb_plan::ScalarId::Random, vec![]).unwrap())).is_parameter_projection());
}

fn sleep_effect(input: Arc<Relation>, output: Field) -> Arc<Relation> {
    let args = vec![Expr::Literal(Value::Duration { value: 60_000, unit: TimeUnit::Millisecond })];
    let rtdb_lang::Selected::Effect { dispatch, .. } = rtdb_lang::FunctionCatalog::shared_builtins()
        .select_scalar(rtdb_plan::ScalarId::Sleep, &[args[0].data_type()])
        .unwrap()
    else { panic!("sleep is an effect") };
    Arc::new(input.effect(dispatch, args, output).unwrap())
}

fn projected_sleep() -> PreparedQuery {
    PreparedQuery::new(sleep_effect(Arc::new(Relation::unit()), field(LogicalType::Null))).unwrap()
}

fn sleeping_values() -> PreparedQuery {
    let schema = Schema::new(vec![field(LogicalType::Null)]).unwrap();
    let rows = vec![vec![Expr::Literal(Value::Null)], vec![Expr::Literal(Value::Null)]];
    let input = Arc::new(Relation::new(schema, RelationNode::Values { rows }).unwrap());
    let output = Field { id: ColumnId(1), ..field(LogicalType::Null) };
    PreparedQuery::new(sleep_effect(input, output)).unwrap()
}

async fn assert_pending<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|context| {
        assert!(future.as_mut().poll(context).is_pending());
        Poll::Ready(())
    }).await;
}

#[test]
fn pending_sleep_yields_to_query_and_database_cancellation_and_releases_row_scope() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        for cancel_owner in [false, true] {
            let query = CancellationToken::new();
            let owner = CancellationToken::new();
            let context = context(&query, &owner, &effects);
            let mut cursor = projected_sleep().execute(Arc::clone(&context), vec![]).await.unwrap();
            let cancel = if cancel_owner { &owner } else { &query };
            let (result, ()) = tokio::join!(cursor.next_batch(), async { tokio::task::yield_now().await; cancel.cancel(); });
            assert_eq!(result.err().unwrap().code.name, "rtdb.query-operators/query-cancelled");
            drop(cursor);
            assert_eq!(context.memory.used_bytes(), 0);
        }
    });
}

#[test]
fn dropping_a_pending_sleep_pull_and_cursor_keeps_sibling_query_usable() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(2),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let context = context(&CancellationToken::new(), &CancellationToken::new(), &effects);
        let mut sleeping = projected_sleep().execute(Arc::clone(&context), vec![]).await.unwrap();
        {
            let mut pending = Box::pin(sleeping.next_batch());
            assert_pending(pending.as_mut()).await;
        }
        sleeping.cancel();
        drop(sleeping);
        assert_eq!(context.memory.used_bytes(), 0);
        let mut sibling = projected(Expr::Literal(Value::I64(7))).execute(Arc::clone(&context), vec![]).await.unwrap();
        let batch = sibling.next_batch().await.unwrap().unwrap();
        assert_eq!(read_value(batch.as_record_batch().schema().field(0), batch.as_record_batch().column(0).as_ref(), 0).unwrap(), Value::I64(7));
        drop(batch); drop(sibling);
        assert_eq!(context.memory.used_bytes(), 0);
    });
}

#[test]
fn cancelling_values_opening_releases_unpublished_rows() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(3),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        for cancel_owner in [false, true] {
            let query = CancellationToken::new();
            let owner = CancellationToken::new();
            let context = context(&query, &owner, &effects);
            let statement = sleeping_values();
            let mut cursor = statement.execute(Arc::clone(&context), vec![]).await.unwrap();
            let mut pending = Box::pin(cursor.next_batch());
            assert_pending(pending.as_mut()).await;
            let cancel = if cancel_owner { &owner } else { &query };
            cancel.cancel();
            let result = pending.await;
            assert_eq!(result.err().unwrap().code.name, "rtdb.query-operators/query-cancelled");
            drop(cursor);
            assert_eq!(context.memory.used_bytes(), 0);
        }
    });
}

#[test]
fn dropping_values_opening_releases_unpublished_rows_without_cancelling_its_sibling() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(4),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let query = CancellationToken::new();
        let owner = CancellationToken::new();
        let context = context(&query, &owner, &effects);
        let statement = sleeping_values();
        let mut cursor = statement.execute(Arc::clone(&context), vec![]).await.unwrap();
        {
            let mut pending = Box::pin(cursor.next_batch());
            assert_pending(pending.as_mut()).await;
        }
        drop(cursor);
        assert_eq!(context.memory.used_bytes(), 0);
        assert!(!query.is_cancelled());
        assert!(!owner.is_cancelled());
        let mut sibling = projected(Expr::Literal(Value::I64(7))).execute(Arc::clone(&context), vec![]).await.unwrap();
        let batch = sibling.next_batch().await.unwrap().unwrap();
        assert_eq!(read_value(batch.as_record_batch().schema().field(0), batch.as_record_batch().column(0).as_ref(), 0).unwrap(), Value::I64(7));
        drop(batch); drop(sibling);
        assert_eq!(context.memory.used_bytes(), 0);
    });
}
