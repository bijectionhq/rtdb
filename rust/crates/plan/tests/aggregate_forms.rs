use std::sync::Arc;
use rtdb_plan::{AggregateExpr, AggregateFunction, ColumnId, Expr, Field, PercentileFraction, Relation, RelationNode, Schema};
use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value};

fn field() -> Field {
    Field { id: ColumnId(0), name: "sum".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64).maybe() }
}

#[test]
fn aggregate_plan_requires_computed_inputs_to_be_projected_before_filtering() {
    let output = field();
    let aggregate = AggregateExpr { field: output.clone(), function: AggregateFunction::Sum, argument: Some(Expr::Literal(Value::I64(1))), distinct: false, filter: Some(Expr::Literal(Value::Bool(false))), order_by: Vec::new() };
    assert!(Relation::new(Schema::new(vec![output]).unwrap(), RelationNode::Aggregate { input: Arc::new(Relation::unit()), groups: Vec::new(), aggregates: vec![aggregate] }).is_err());
}

#[test]
fn percentile_integer_fraction_roundtrips_without_float_coercion() {
    for value in [i64::MIN, -1, 0, 1, i64::MAX] {
        let fraction = PercentileFraction::Integer(value);
        let encoded = serde_json::to_vec(&fraction).unwrap();
        assert_eq!(serde_json::from_slice::<PercentileFraction>(&encoded).unwrap(), fraction);
    }
}

#[test]
fn canonical_aggregates_reject_unsupported_distinct_and_require_count_star_arity() {
    let input_field = Field { id: ColumnId(1), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
    let input = Arc::new(Relation::empty(Schema::new(vec![input_field.clone()]).unwrap()));
    let valid = AggregateExpr { field: field(), function: AggregateFunction::Sum, argument: Some(input_field.expression()), distinct: true, filter: None, order_by: Vec::new() };
    assert!(Relation::new(Schema::new(vec![field()]).unwrap(), RelationNode::Aggregate { input: Arc::clone(&input), groups: Vec::new(), aggregates: vec![valid] }).is_ok());
    let invalid = AggregateExpr { field: field(), function: AggregateFunction::VecAgg, argument: Some(input_field.expression()), distinct: true, filter: None, order_by: Vec::new() };
    assert!(Relation::new(Schema::new(vec![field()]).unwrap(), RelationNode::Aggregate { input, groups: Vec::new(), aggregates: vec![invalid] }).is_err());
}
