use std::sync::Arc;
use rtdb_plan::{Expr,JoinKind,Relation,RelationNode,Schema};
use rtdb_storage_encoding::value::Value;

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

#[test]
fn a_probe_reaches_its_scan_through_projections_but_stops_at_limits_and_joins() {
    use rtdb_plan::{QualifiedTable, Scan, TableBinding, TemporalFilter, pushdown::probe_scan};
    use rtdb_storage_encoding::{id::TableRef, ordered::StructFields};

    let base = Arc::new(Relation::scan(Scan {
        table: TableBinding::new(
            QualifiedTable { database: "archive".into(), table: TableRef::new("public", "records") },
            None, StructFields::new(),
        ),
        columns: vec![], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
        clamp_valid_time: false, access: Default::default(), predicates: vec![],
        nullness: Default::default(), includes_expired: false,
    }).unwrap());
    let filtered = Arc::new(base.clone().filter(Expr::Literal(Value::Bool(true))).unwrap());
    let extended = Arc::new(filtered.extend(vec![]).unwrap());
    let projected = Arc::new(extended.project(vec![]).unwrap());
    let renamed = Arc::new(Relation::new(Schema::default(), RelationNode::Rename {
        input: projected, prefix: "r".into(), expressions: vec![],
    }).unwrap());
    let RelationNode::Scan(scan) = base.node() else { panic!() };
    assert!(std::ptr::eq(probe_scan(&renamed).unwrap(), scan));
    let limited = renamed.clone().limit(None, Some(Expr::Literal(Value::I64(1)))).unwrap();
    assert!(probe_scan(&limited).is_none());
    let join = Relation::join(renamed, base, JoinKind::Cross, None).unwrap();
    assert!(probe_scan(&join).is_none());
}
