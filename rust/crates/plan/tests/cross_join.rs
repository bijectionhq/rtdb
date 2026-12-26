use std::sync::Arc;
use rtdb_plan::{Expr,JoinKind,Relation,RelationNode,Schema};
use rtdb_value::value::Value;

#[test]
fn nested_children_precede_the_pending_right_input_even_when_a_leaf_is_shared() {
    let shared = Arc::new(Relation::unit());
    let other = Arc::new(Relation::empty(Schema::default()));
    let inner = Arc::new(Relation::join(shared.clone(), other.clone(), JoinKind::Cross, None).unwrap());
    let left = Arc::new(inner.clone().filter(Expr::Literal(Value::Bool(true))).unwrap());
    let root = Relation::join(left.clone(), shared.clone(), JoinKind::Cross, None).unwrap();
    let expected = [&root, left.as_ref(), inner.as_ref(), shared.as_ref(), other.as_ref(), shared.as_ref()];
    let visited = root.nodes();
    assert_eq!(visited.len(), expected.len());
    assert!(visited.into_iter().zip(expected).all(|(node, wanted)| std::ptr::eq(node, wanted)));
    let mut children = Vec::new();
    root.for_each_child(|child| children.push(child));
    assert_eq!(children, [&left, &shared]);
}

#[test]
fn cross_join_accepts_only_the_conditionless_operator_form() {
    let left = Arc::new(Relation::empty(Schema::default()));let right = Arc::clone(&left);
    for condition in [Some(Expr::Literal(Value::Bool(true))),Some(Expr::Literal(Value::Null))] {
        assert!(Relation::new(Schema::default(),RelationNode::Join { left: Arc::clone(&left),right: Arc::clone(&right),kind: JoinKind::Cross,condition }).is_err());
    }
    assert!(Relation::new(Schema::default(),RelationNode::Join { left,right,kind: JoinKind::Cross,condition: None }).is_ok());
}
