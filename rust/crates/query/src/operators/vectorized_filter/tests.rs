use super::*;
use crate::operators::aggregate::fixtures::{TestExecution, TestOptions};
use arrow_array::ArrayRef;
use rtdb_eval::parameters::BoundParameters;
use rtdb_plan::{ColumnId, Expr, Field, Schema};

fn page(array: ArrayRef, ty: ScalarType, memory: &Arc<MemoryBudget>) -> (ColumnBatch, Schema) {
    let len = array.len();
    let logical = LogicalType::Scalar(ty).maybe();
    let schema = Schema::new(vec![Field {
        id: ColumnId(0), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: logical.clone(),
    }]).unwrap();
    let field = Arc::new(rtdb_columnar::to_field("v", &logical).unwrap());
    let column = Column::Arrow { array, field, logical: Some(logical) };
    (ColumnBatch::settled(vec![column], len, memory.reserve(0).unwrap()).unwrap(), schema)
}

#[test]
fn text_members_borrow_the_program_and_each_executions_parameters() {
    let mut exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let (batch, schema) = page(
        Arc::new(StringArray::from(vec![Some("one"), None, Some("two"), Some("three"), Some("other")])),
        ScalarType::Utf8, memory,
    );
    let mut values = vec![
        Expr::Literal(Value::Utf8("one".into())),
        Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Utf8) },
        Expr::Literal(Value::Null),
    ];
    values.extend((0..8).map(|i| Expr::Literal(Value::Utf8(i.to_string()))));
    let expr = Expr::In { expr: Box::new(schema.fields()[0].expression()), values, negated: false };
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::In { values, .. })) = program.root() else {
        panic!("direct membership")
    };
    let ProgramNode::Lowered(LoweredNode::Literal { value, .. }) = &values[0] else { panic!("literal") };
    for (param, row) in [("two", 2), ("three", 3)] {
        exec.expressions.parameters = Arc::new(BoundParameters::infer(vec![Value::Utf8(param.into())], memory).unwrap());
        let bound = exec.expressions.parameters.get(0).unwrap().unwrap();
        assert!(std::ptr::eq(unwrap_literal_or_param(&values[0], &exec.expressions).unwrap(), value));
        assert!(std::ptr::eq(unwrap_literal_or_param(&values[1], &exec.expressions).unwrap(), bound));
        let before = memory.used_bytes();
        let truth = try_eval_truth(&program, &batch, &exec.expressions).unwrap().unwrap();
        assert_eq!(truth, (0..5).map(|i| (i == 0 || i == row).then_some(true)).collect::<Vec<_>>());
        assert_eq!(memory.used_bytes(), before);
    }
}
