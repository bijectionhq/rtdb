use std::sync::Arc;
use rtdb_plan::{Expr,JoinKind,Relation,RelationNode,Schema};
use rtdb_value::value::Value;

#[test]
fn a_let_visits_its_definition_before_the_body_and_a_reference_does_not_visit_it_again() {
    let definition = Arc::new(Relation::unit());
    let binding = Arc::new(rtdb_plan::MaterializedBinding { name: "q".into(), relation: definition.clone() });
    let body = Arc::new(Relation::new(Schema::default(), RelationNode::Reference { binding: binding.clone() }).unwrap());
    let root = Relation::new(Schema::default(), RelationNode::Let { binding, body: body.clone() }).unwrap();
    assert!(body.children().is_empty());
    let children = root.children();
    assert_eq!(children.len(), 2);
    assert!(Arc::ptr_eq(children[0], &definition));
    assert!(Arc::ptr_eq(children[1], &body));
    let nodes = root.nodes();
    assert_eq!(nodes.len(), 3);
    assert!(std::ptr::eq(nodes[1], definition.as_ref()));
    assert!(std::ptr::eq(nodes[2], body.as_ref()));
}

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
