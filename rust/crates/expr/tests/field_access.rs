use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
use rtdb_expr::{EvalContext, evaluate};
use rtdb_plan::{Expr, Schema, field_type};
use rtdb_value::{ordered::StructFields, value::Value as V};

fn field(expr: Expr, name: &str) -> Expr {
    Expr::Field {
        data_type: field_type(&expr.data_type(), name),
        expr: Box::new(expr),
        name: name.into(),
    }
}

fn selected(value: V, name: &str) -> V {
    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let allocation = AllocationScope::new(&memory).unwrap();
    evaluate(
        &field(Expr::Literal(value), name),
        &Schema::default(),
        &[],
        &EvalContext {
            allocation: Some(&allocation),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn struct_field_access_reads_named_fields_and_returns_null_for_absent_or_non_struct() {
    let record = V::Struct(StructFields::from([
        ("a".into(), V::Bool(false)),
        ("b".into(), V::I64(42)),
    ]));
    assert_eq!(selected(record.clone(), "a"), V::Bool(false));
    assert_eq!(selected(record.clone(), "b"), V::I64(42));
    assert_eq!(selected(record, "absent"), V::Null);
    assert_eq!(selected(V::I64(1), "a"), V::Null);
}
