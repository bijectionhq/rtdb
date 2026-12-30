use std::sync::Arc;

use arrow_array::TimestampMicrosecondArray;
use rtdb_budget::memory::MemoryBudget;
use rtdb_eval::parameters::BoundParameters;
use rtdb_plan::{ColumnId, Expr, Field, Schema};
use {rtdb_columnar::{BatchCursor, Column, ColumnBatch, periods::bounds}, super::super::single_batch};
use {rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType, TimeUnit},
    period_relation::Period,
    value::Value,
}, rtdb_value::timestamp::Timestamp};

use super::{BatchExpressions, fixture_context};
use super::super::expression_execution::{ExpressionExecution, OuterRows};

#[tokio::test]
async fn period_projection_writes_arrow_with_a_literal_unbounded_endpoint() {
    let memory = MemoryBudget::new(1 << 20);
    let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));
    let execution = ExpressionExecution {
        context: Arc::clone(&context),
        parameters: Arc::new(BoundParameters::infer(vec![], &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(),
    };
    let ty = LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    })
    .maybe();
    let input = Field {
        id: ColumnId(0),
        name: "endpoint".into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type: ty.clone(),
    };
    let schema = Schema::new(vec![input.clone()]).unwrap();
    let array = TimestampMicrosecondArray::from(vec![Some(7), None]).with_timezone("UTC");
    let field = Arc::new(rtdb_columnar::to_field("endpoint", &ty).unwrap());

    for (args, expected) in [
        (vec![input.expression(), Expr::Literal(Value::Null)], Period::new(Some(7), None)),
        (vec![Expr::Literal(Value::Null), input.expression()], Period::new(None, Some(7))),
    ] {
        let batch = ColumnBatch::settled(
            vec![Column::Arrow {
                array: Arc::new(array.clone()),
                field: Arc::clone(&field),
                logical: Some(ty.clone()),
            }],
            2,
            memory.reserve(4096).unwrap(),
        )
        .unwrap();
        let period = Expr::call(rtdb_plan::ScalarId::Period, args).unwrap();
        let mut cursor = BatchExpressions::new(
            single_batch(Some(batch), Arc::clone(&context)),
            schema.clone(),
            vec![period],
            execution.clone(),
        )
        .unwrap();
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert!(matches!(page.columns[0], Column::Arrow { .. }));
        assert_eq!(bounds(&page.columns[0], 0), Some(expected));
        assert_eq!(bounds(&page.columns[0], 1), Some(Period::new(None, None)));
    }
}
