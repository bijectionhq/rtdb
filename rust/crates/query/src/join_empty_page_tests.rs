use super::*;
use std::{collections::BTreeMap, sync::Arc};
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{ColumnId, Expr, Field, Schema};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{logical::{LogicalType, ScalarType}, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;
use rtdb_query_functions::parameters::BoundParameters;
use crate::{CatalogSnapshot,DatabaseSnapshot,QueryContext,QueryOptions};
use rtdb_query_operators::expression_execution::OuterRows;

fn schema(id: u32) -> Schema { Schema::new(vec![Field { id: ColumnId(id),name: format!("c{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type: LogicalType::Scalar(ScalarType::I64) }]).unwrap() }

#[test]
fn extension_retains_the_input_cardinality_used_for_outer_join_build_selection() {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
    let context = QueryContext::new(
        catalog, MemoryBudget::new(1 << 25), Timestamp(0), "UTC", QueryOptions::default(), &CancellationToken::new(),
    ).unwrap();
    let execution = Execution {
        parameters: Arc::new(BoundParameters::infer(vec![], &context.memory).unwrap()),
        outer: OuterRows::empty(&context.memory).unwrap(), context, bindings: None, analysis: None,
    };
    let left = Arc::new(Relation::unit());
    let right = Relation::new(Schema::default(), RelationNode::Values { rows: vec![vec![], vec![]] }).unwrap();
    let extended = Arc::clone(&left).extend(vec![rtdb_plan::NamedExpr {
        field: schema(0).fields()[0].clone(), expr: Expr::Literal(Value::I64(1)),
    }]).unwrap();
    assert!(build_left(&left, &right, JoinKind::Left, &execution).unwrap());
    assert!(build_left(&extended, &right, JoinKind::Left, &execution).unwrap());
}
