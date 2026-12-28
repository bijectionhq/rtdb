use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Expr, RelationNode, Statement, UnaryOp};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 27), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap()
}

fn projected(sql: &str) -> Vec<Expr> {
    let context = context();
    let Statement::Query(relation) = prepare(sql, &context.catalog, &PrepareOptions::default()).unwrap().statement else { panic!("a query") };
    let RelationNode::Project { expressions, .. } = relation.node() else { panic!("a projection, not {:?}", relation.node()) };
    expressions.iter().map(|named| named.expr.clone()).collect()
}

async fn query(sql: &str) -> Result<Vec<Vec<Value>>> {
    let context = context();
    let prepared = prepare(sql, &context.catalog, &PrepareOptions::default())?;
    let mut cursor = PreparedQuery::from_prepared(prepared, &context.memory)?.execute(Arc::clone(&context), vec![]).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        let batch = batch.as_record_batch();
        for row in 0..batch.num_rows() {
            rows.push(batch.schema().fields().iter().zip(batch.columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    Ok(rows)
}

#[test]
fn a_negated_numeric_literal_lowers_as_the_negative_literal() {
    let expressions = projected("SELECT -1, -1.5, -0.0, - -2, -(3), -9223372036854775807, -9223372036854775808");
    let [minus_one, minus_half, minus_zero, two, minus_three, min_plus_one, min] = expressions.as_slice() else { panic!("{expressions:?}") };
    assert_eq!(*minus_one, Expr::Literal(Value::I64(-1)));
    assert_eq!(minus_one.data_type(), LogicalType::Scalar(ScalarType::I64));
    assert_eq!(*minus_half, Expr::Literal(Value::F64(-1.5)));
    assert!(matches!(minus_zero, Expr::Literal(Value::F64(zero)) if *zero == 0.0 && zero.is_sign_negative()));
    assert_eq!(*two, Expr::Literal(Value::I64(2)));
    assert_eq!(*minus_three, Expr::Literal(Value::I64(-3)));
    assert_eq!(*min_plus_one, Expr::Literal(Value::I64(-i64::MAX)));
    assert_eq!(*min, Expr::Literal(Value::I64(i64::MIN)));
}

#[tokio::test]
async fn a_negation_that_overflows_stays_one_and_raises_as_it_is_evaluated() {
    let expressions = projected("SELECT -(-9223372036854775808), -(1 + 1)");
    assert!(matches!(&expressions[0], Expr::Unary { op: UnaryOp::Negate, expr } if **expr == Expr::Literal(Value::I64(i64::MIN))));
    assert!(matches!(&expressions[1], Expr::Unary { op: UnaryOp::Negate, .. }), "only a literal operand folds");
    let error = query("SELECT -(-9223372036854775808)").await.expect_err("the negation overflows");
    let computed = query("SELECT -x FROM (VALUES (-9223372036854775808)) AS t(x)").await.expect_err("as a column's negation does");
    assert_eq!(error.code, computed.code);
}

#[tokio::test]
async fn negative_literals_answer_as_the_negations_they_replace() {
    let rows = query("SELECT -1, -1.5, - -2, 5 + -3").await.unwrap();
    assert_eq!(rows, [vec![Value::I64(-1), Value::F64(-1.5), Value::I64(2), Value::I64(2)]]);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
