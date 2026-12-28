use std::sync::Arc;

use rtdb_plan::{
    AggregateExpr, AggregateFunction, ApplyKind, BinaryOp, ColumnId, Expr, Field, Ids, JoinKind,
    NamedExpr, QualifiedTable, Relation, RelationNode, Schema, TableStatistics, UnaryOp,
    decorrelate, order_with_statistics,
};
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::error::Result};

fn prepare(relation: Arc<Relation>) -> Result<Arc<Relation>> {
    rtdb_plan::prepare(relation, true)
}

fn integer(id: u32, name: &str) -> Field {
    Field { id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64).maybe() }
}

fn typed(id: u32, name: &str, data_type: LogicalType) -> Field { Field { data_type, ..integer(id, name) } }

fn int() -> LogicalType { LogicalType::Scalar(ScalarType::I64) }

fn bool_type() -> LogicalType { LogicalType::Scalar(ScalarType::Bool) }

fn literal(value: i64) -> Expr { Expr::Literal(Value::I64(value)) }

fn values(fields: Vec<Field>, rows: &[&[Option<i64>]]) -> Arc<Relation> {
    let rows = rows.iter().map(|row| row.iter().map(|cell| Expr::Literal(cell.map_or(Value::Null, Value::I64))).collect()).collect();
    Arc::new(Relation::new(Schema::new(fields).unwrap(), RelationNode::Values { rows }).unwrap())
}

fn customer_id() -> Field { integer(0, "id") }

fn customer_region() -> Field { integer(1, "region") }

fn order_customer() -> Field { integer(2, "customer") }

fn order_amount() -> Field { integer(3, "amount") }

/// Customers with a duplicate row and nulls in each column.
fn customers() -> Arc<Relation> {
    values(vec![customer_id(), customer_region()], &[
        &[Some(1), Some(10)], &[Some(2), Some(20)], &[Some(2), Some(20)], &[Some(3), None], &[None, Some(10)], &[Some(5), Some(30)],
    ])
}

/// Orders with several rows for one customer, rows for no customer, and nulls in each column.
fn orders() -> Arc<Relation> {
    values(vec![order_customer(), order_amount()], &[
        &[Some(1), Some(100)], &[Some(1), Some(150)], &[Some(2), None], &[None, Some(50)], &[Some(4), Some(70)], &[Some(3), Some(30)], &[Some(3), Some(30)],
    ])
}

fn parameter(index: usize, field: &Field) -> Expr { Expr::Parameter { index, data_type: field.data_type.clone() } }

fn equals(left: Expr, right: Expr) -> Expr { Expr::binary(BinaryOp::Eq, left, right) }

fn select(input: Arc<Relation>, predicate: Expr) -> Arc<Relation> { Arc::new(input.filter(predicate).unwrap()) }

fn keep(input: Arc<Relation>, fields: &[Field]) -> Arc<Relation> {
    Arc::new(input.project(fields.iter().map(|field| NamedExpr { field: field.clone(), expr: field.expression() }).collect()).unwrap())
}

fn apply(input: &Arc<Relation>, dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, kind: ApplyKind, output: Option<Field>) -> Arc<Relation> {
    let schema = kind.result_schema(input.schema(), dependent.schema(), output.as_ref()).unwrap();
    Arc::new(Relation::new(schema, RelationNode::Apply { input: Arc::clone(input), dependent, arguments, kind, output }).unwrap())
}

fn aggregate(input: Arc<Relation>, aggregates: Vec<AggregateExpr>) -> Arc<Relation> {
    let schema = Schema::new(aggregates.iter().map(|aggregate| aggregate.field.clone()).collect()).unwrap();
    Arc::new(Relation::new(schema, RelationNode::Aggregate { input, groups: Vec::new(), aggregates }).unwrap())
}

fn counted(field: Field, function: AggregateFunction, argument: Option<Expr>, filter: Option<Expr>) -> AggregateExpr {
    AggregateExpr { field, function, argument, distinct: false, filter, order_by: Vec::new() }
}

/// The orders of the customer bound to parameter 0.
fn customer_orders() -> Arc<Relation> { select(orders(), equals(order_customer().expression(), parameter(0, &customer_id()))) }

fn by_customer() -> Vec<(usize, Expr)> { vec![(0, customer_id().expression())] }

/// `SELECT c.* FROM c WHERE [NOT] EXISTS (<dependent>)`, with `extra` conjoined to the test.
fn exists(dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, negated: bool, extra: Option<Expr>) -> Arc<Relation> {
    let mark = typed(11, "_sq_11", bool_type());
    let applied = apply(&customers(), dependent, arguments, ApplyKind::Exists, Some(mark.clone()));
    let test = if negated { Expr::unary(UnaryOp::Not, mark.expression()) } else { mark.expression() };
    let predicate = match extra { Some(extra) => Expr::binary(BinaryOp::And, test, extra), None => test };
    keep(select(applied, predicate), &[customer_id(), customer_region()])
}

fn one(input: Arc<Relation>) -> Arc<Relation> {
    Arc::new(input.project(vec![NamedExpr { field: typed(10, "one", int()), expr: literal(1) }]).unwrap())
}

/// `c.id [NOT] IN (SELECT o.customer FROM o WHERE o.amount > c.region)` as the SQL binder plans it, selected on where
/// `filtered`, or projected.
fn quantified(negated: bool, filtered: bool) -> Arc<Relation> {
    let candidate = integer(14, "candidate");
    let dependent = Arc::new(select(orders(), Expr::binary(BinaryOp::Gt, order_amount().expression(), parameter(1, &customer_region())))
        .project(vec![NamedExpr { field: candidate.clone(), expr: order_customer().expression() }]).unwrap());
    let output = typed(19, "_sq_19", bool_type().maybe());
    let marked = Arc::new(Relation::new(customers().schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap(), RelationNode::Mark {
        input: customers(), dependent, arguments: vec![(1, customer_region().expression())], condition: None,
        comparison: equals(customer_id().expression(), candidate.expression()), output: output.clone(),
    }).unwrap());
    if !filtered { return marked; }
    let test = if negated { Expr::unary(UnaryOp::Not, output.expression()) } else { output.expression() };
    keep(select(marked, test), &[customer_id(), customer_region()])
}

/// `SELECT c.*, (<dependent>) FROM c`.
fn scalar(dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>) -> Arc<Relation> {
    let output = Field { data_type: dependent.schema().fields()[0].data_type.clone().maybe(), ..integer(13, "_sq_13") };
    apply(&customers(), dependent, arguments, ApplyKind::Scalar, Some(output))
}

fn grouped(input: Arc<Relation>, groups: Vec<NamedExpr>, aggregates: Vec<AggregateExpr>) -> Arc<Relation> {
    let schema = Schema::new(groups.iter().map(|group| group.field.clone()).chain(aggregates.iter().map(|aggregate| aggregate.field.clone())).collect()).unwrap();
    Arc::new(Relation::new(schema, RelationNode::Aggregate { input, groups, aggregates }).unwrap())
}

fn lookup_key() -> Field { integer(30, "key") }

fn lookup_name() -> Field { integer(31, "name") }

/// A table with at most one row per key, and keys no customer has.
fn lookup() -> Arc<Relation> {
    values(vec![lookup_key(), lookup_name()], &[&[Some(1), Some(100)], &[Some(3), None], &[Some(6), Some(600)], &[None, Some(700)]])
}

/// The lookup row of the customer bound to parameter 0.
fn customer_lookup() -> Arc<Relation> { select(lookup(), equals(lookup_key().expression(), parameter(0, &customer_id()))) }

fn tags() -> Field { typed(40, "tags", LogicalType::list(int().maybe()).maybe()) }

/// Customers with a list of tags each: several, none, null, and one with a null element; one customer appears twice.
fn tagged() -> Arc<Relation> {
    let list = |elements: &[Option<i64>]| Expr::Literal(Value::list(elements.iter().map(|element| element.map_or(Value::Null, Value::I64)).collect()));
    let rows = vec![
        vec![literal(1), list(&[Some(10), Some(20)])], vec![literal(2), list(&[])], vec![literal(3), Expr::Literal(Value::Null)],
        vec![literal(4), list(&[Some(30), None])], vec![literal(4), list(&[Some(30), None])],
    ];
    Arc::new(Relation::new(Schema::new(vec![customer_id(), tags()]).unwrap(), RelationNode::Values { rows }).unwrap())
}

fn tag_column_table(numbered: bool) -> Arc<Relation> {
    let element = integer(41, "tag");
    let table = Arc::new(Relation::new(Schema::new(vec![element.clone()]).unwrap(), RelationNode::ColumnTable { expr: parameter(0, &tags()), element }).unwrap());
    if numbered { Arc::new(table.with_ordinality(typed(42, "n", int()), rtdb_plan::OrdinalityScope::Page).unwrap()) } else { table }
}

/// `SELECT t.*, u.* FROM t JOIN LATERAL UNNEST(t.tags) [WITH ORDINALITY] AS u ON <selected>`, binding the tags to
/// parameter 0 and the customer to parameter 1.
fn unnested(numbered: bool, selected: Option<Expr>) -> Arc<Relation> {
    let table = tag_column_table(numbered);
    let table = match selected { Some(predicate) => select(table, predicate), None => table };
    apply(&tagged(), table, vec![(0, tags().expression()), (1, customer_id().expression())], ApplyKind::Inner, None)
}

fn owner() -> Field { integer(50, "owner") }

fn owned_tags() -> Field { typed(51, "owned_tags", LogicalType::list(int().maybe()).maybe()) }

fn owned_tag() -> Field { integer(52, "owned_tag") }

/// Tag lists by owner: two lists for one customer, an empty and a null list, a null owner, a list with a null element, and
/// an owner who is no customer.
fn tag_lists() -> Arc<Relation> {
    let list = |elements: &[Option<i64>]| Expr::Literal(Value::list(elements.iter().map(|element| element.map_or(Value::Null, Value::I64)).collect()));
    let rows = vec![
        vec![literal(1), list(&[Some(10), Some(20)])], vec![literal(1), list(&[Some(30)])], vec![literal(2), list(&[])],
        vec![literal(3), Expr::Literal(Value::Null)], vec![Expr::Literal(Value::Null), list(&[Some(40)])],
        vec![literal(5), list(&[Some(60), None])], vec![literal(9), list(&[Some(90)])],
    ];
    Arc::new(Relation::new(Schema::new(vec![owner(), owned_tags()]).unwrap(), RelationNode::Values { rows }).unwrap())
}

/// The elements of the non-null tag lists of the customer bound to parameter 0, with their positions where `numbered`, and
/// a row for each empty list where `outer`: the correlated selection is beneath the unnest.
fn customer_tags(numbered: bool, outer: bool) -> Arc<Relation> {
    let lists = select(tag_lists(), Expr::binary(BinaryOp::And,
        equals(owner().expression(), parameter(0, &customer_id())), Expr::unary(UnaryOp::IsNotNull, owned_tags().expression())));
    let ordinality = numbered.then(|| typed(53, "position", LogicalType::Scalar(ScalarType::I32).maybe()));
    let fields = lists.schema().fields().iter().cloned().chain([owned_tag()]).chain(ordinality.clone()).collect();
    Arc::new(Relation::new(Schema::new(fields).unwrap(), RelationNode::Unnest {
        input: lists, expr: owned_tags().expression(), element: owned_tag(), ordinality, outer,
    }).unwrap())
}

fn per_customer() -> Field { typed(25, "per_customer", int()) }

/// `SELECT o.customer, count(*) FROM o WHERE o.customer = ? AND o.amount > 40 GROUP BY o.customer`: the correlated
/// selection reads only the grouping column, and the uncorrelated one a column the grouping drops.
fn customer_group() -> Arc<Relation> {
    let selected = select(orders(), Expr::binary(BinaryOp::And,
        equals(order_customer().expression(), parameter(0, &customer_id())), Expr::binary(BinaryOp::Gt, order_amount().expression(), literal(40))));
    grouped(selected, vec![NamedExpr { field: integer(24, "customer_group"), expr: order_customer().expression() }],
        vec![counted(per_customer(), AggregateFunction::CountStar, None, None)])
}

fn count_nodes(relation: &Relation, matches: &impl Fn(&RelationNode) -> bool) -> usize {
    usize::from(matches(relation.node())) + relation.children().into_iter().map(|child| count_nodes(child, matches)).sum::<usize>()
}

fn applies(relation: &Relation) -> usize {
    count_nodes(relation, &|node: &RelationNode| {
        matches!(node, RelationNode::Apply { kind, .. } if *kind != ApplyKind::LeftUnnest)
            || matches!(node, RelationNode::Mark { arguments, .. } if !arguments.is_empty())
    })
}

fn joins(relation: &Relation, kind: JoinKind) -> usize {
    count_nodes(relation, &|node: &RelationNode| matches!(node, RelationNode::Join { kind: found, .. } if *found == kind))
}

#[test]
fn a_selected_exists_becomes_a_semi_join_and_its_negation_an_anti_join() {
    let semi = prepare(exists(one(customer_orders()), by_customer(), false, None)).unwrap();
    assert_eq!((applies(&semi), joins(&semi, JoinKind::Semi)), (0, 1), "{semi:?}");
    let anti = prepare(exists(one(customer_orders()), by_customer(), true, None)).unwrap();
    assert_eq!((applies(&anti), joins(&anti, JoinKind::Anti)), (0, 1), "{anti:?}");
}

#[test]
fn a_volatile_selection_keeps_its_exists_conjunct() {
    let mark = typed(11, "_sq_11", bool_type());
    let applied = apply(&customers(), one(customer_orders()), by_customer(), ApplyKind::Exists, Some(mark.clone()));
    let random = Expr::call(rtdb_plan::ScalarId::Random, Vec::new()).unwrap();
    let predicate = Expr::binary(BinaryOp::And,
        Expr::binary(BinaryOp::Gt, random, Expr::Literal(Value::F64(0.5))), mark.expression());
    let prepared = prepare(select(applied, predicate.clone())).unwrap();
    assert_eq!(joins(&prepared, JoinKind::Semi), 0);
    assert_eq!(count_nodes(&prepared, &|node| matches!(node, RelationNode::Filter { predicate: kept, .. } if kept == &predicate)), 1);
}

#[test]
fn a_selected_quantified_comparison_becomes_a_semi_or_anti_join() {
    let semi = prepare(quantified(false, true)).unwrap();
    assert_eq!((applies(&semi), joins(&semi, JoinKind::Semi)), (0, 1), "{semi:?}");
    let anti = prepare(quantified(true, true)).unwrap();
    assert_eq!((applies(&anti), joins(&anti, JoinKind::Anti)), (0, 1), "{anti:?}");
}

#[test]
fn a_correlated_aggregate_becomes_a_grouped_left_join_over_numbered_input_rows() {
    let count = typed(12, "count", int());
    let prepared = prepare(scalar(aggregate(customer_orders(), vec![counted(count, AggregateFunction::CountStar, None, None)]), by_customer())).unwrap();
    assert_eq!(applies(&prepared), 0, "{prepared:?}");
    assert_eq!(joins(&prepared, JoinKind::Left), 1, "{prepared:?}");
    assert_eq!(count_nodes(&prepared, &|node: &RelationNode| matches!(node, RelationNode::Ordinality { scope: rtdb_plan::OrdinalityScope::Relation, .. })), 1);
    assert_eq!(count_nodes(&prepared, &|node: &RelationNode| matches!(node, RelationNode::Aggregate { groups, .. } if groups.len() == 3)), 1,
        "grouped by both customer columns and the row number");
}

#[test]
fn a_correlated_scalar_value_becomes_a_single_join() {
    let prepared = prepare(scalar(keep(customer_lookup(), &[lookup_name()]), by_customer())).unwrap();
    assert_eq!((applies(&prepared), joins(&prepared, JoinKind::Single)), (0, 1), "{prepared:?}");
}

#[test]
fn a_correlated_grouped_lateral_becomes_a_grouping_over_numbered_input_rows() {
    let per_amount = grouped(customer_orders(), vec![NamedExpr { field: integer(21, "amount_group"), expr: order_amount().expression() }],
        vec![counted(typed(22, "per_amount", int()), AggregateFunction::CountStar, None, None)]);
    let prepared = prepare(apply(&customers(), per_amount, by_customer(), ApplyKind::Inner, None)).unwrap();
    assert_eq!(applies(&prepared), 0, "{prepared:?}");
    assert_eq!(count_nodes(&prepared, &|node: &RelationNode| matches!(node, RelationNode::Aggregate { groups, .. } if groups.len() == 4)), 1,
        "grouped by both customer columns, the row number and the subquery's own group");
}

#[test]
fn a_lateral_list_table_becomes_an_unnest() {
    let prepared = prepare(unnested(true, None)).unwrap();
    assert_eq!(applies(&prepared), 0, "{prepared:?}");
    assert_eq!(count_nodes(&prepared, &|node: &RelationNode| matches!(node, RelationNode::Unnest { ordinality: Some(_), outer: false, .. })), 1, "{prepared:?}");

    let input = tagged();
    let arguments = [(0, tags().expression())];
    let null = Expr::Literal(Value::Null);
    let yes = Expr::Literal(Value::Bool(true));
    for (op, left, right, allowed) in [
        (BinaryOp::IsNotDistinctFrom, yes.clone(), null.clone(), true),
        (BinaryOp::Lt, yes.clone(), yes, false),
        (BinaryOp::GtEq, null.clone(), null.clone(), false),
        (BinaryOp::GtEq, literal(1), null, true),
        (BinaryOp::Eq, literal(1), Expr::Literal(Value::Bool(true)), false),
    ] {
        let dependent = select(tag_column_table(false), Expr::binary(op, left, right));
        assert_eq!(rtdb_plan::filtered_left_unnest_source(&input, &dependent, &arguments).is_some(), allowed, "{op:?}");
    }
}

#[test]
fn a_correlated_selection_on_a_grouping_column_moves_above_the_grouping() {
    let prepared = prepare(apply(&customers(), customer_group(), by_customer(), ApplyKind::Left, None)).unwrap();
    assert_eq!((applies(&prepared), joins(&prepared, JoinKind::Left)), (0, 1), "{prepared:?}");
    assert_eq!(count_nodes(&prepared, &|node: &RelationNode| matches!(node, RelationNode::Ordinality { .. })), 0, "no row numbers: {prepared:?}");
}

#[test]
fn a_selection_that_can_tell_the_values_of_a_group_apart_stays_beneath_the_grouping() {
    let float = LogicalType::Scalar(ScalarType::F64).maybe();
    let score = typed(80, "score", float.clone());
    let bound = Expr::Parameter { index: 0, data_type: float };
    let scores = Arc::new(Relation::new(Schema::new(vec![score.clone()]).unwrap(), RelationNode::Values {
        rows: [0.0, -0.0].map(|value| vec![Expr::Literal(Value::F64(value))]).to_vec(),
    }).unwrap());
    let input = Arc::new(Relation::new(Schema::new(vec![typed(81, "wanted", score.data_type.clone())]).unwrap(), RelationNode::Values {
        rows: vec![vec![Expr::Literal(Value::F64(0.0))]],
    }).unwrap());
    let shifted = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::F64(1.0)), score.expression());
    for (key, kept) in [(score.expression(), 0), (shifted, 1)] {
        let groups = vec![NamedExpr { field: typed(82, "score_group", score.data_type.clone()), expr: score.expression() }];
        let dependent = grouped(select(Arc::clone(&scores), equals(key, bound.clone())), groups,
            vec![counted(per_customer(), AggregateFunction::CountStar, None, None)]);
        let wanted = input.schema().fields()[0].expression();
        let prepared = prepare(apply(&input, dependent, vec![(0, wanted)], ApplyKind::Left, None)).unwrap();
        assert_eq!(applies(&prepared), kept, "{prepared:?}");
    }
}

#[test]
fn an_order_on_texts_and_keywords_stays_beneath_the_grouping() {
    let scalar = |scalar| LogicalType::Scalar(scalar);
    let names = LogicalType::from_legs([scalar(ScalarType::Utf8), scalar(ScalarType::Keyword)]);
    let numbers = LogicalType::from_legs([scalar(ScalarType::I64), scalar(ScalarType::F64)]);
    let text = |text: &str| Expr::Literal(Value::Utf8(text.into()));
    let keyword = Expr::Literal(Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("é")));
    for (data_type, rows, bound, op, kept) in [
        (names.clone(), vec![vec![text("é")], vec![keyword.clone()]], text("a"), BinaryOp::Lt, 1),
        (names, vec![vec![text("é")], vec![keyword]], text("é"), BinaryOp::Eq, 0),
        (numbers, vec![vec![literal(1)], vec![Expr::Literal(Value::F64(1.0))]], literal(2), BinaryOp::Lt, 0),
    ] {
        let name = typed(80, "name", data_type.clone());
        let wanted = typed(81, "wanted", bound.data_type());
        let rows = Arc::new(Relation::new(Schema::new(vec![name.clone()]).unwrap(), RelationNode::Values { rows }).unwrap());
        let input = Arc::new(Relation::new(Schema::new(vec![wanted.clone()]).unwrap(), RelationNode::Values { rows: vec![vec![bound]] }).unwrap());
        let groups = vec![NamedExpr { field: typed(82, "name_group", data_type), expr: name.expression() }];
        let dependent = grouped(select(rows, Expr::binary(op, name.expression(), parameter(0, &wanted))), groups,
            vec![counted(per_customer(), AggregateFunction::CountStar, None, None)]);
        let prepared = prepare(apply(&input, dependent, vec![(0, wanted.expression())], ApplyKind::Left, None)).unwrap();
        assert_eq!(applies(&prepared), kept, "{prepared:?}");
    }
}

#[test]
fn a_correlated_selection_beneath_an_unnest_moves_above_it() {
    let prepared = prepare(apply(&customers(), customer_tags(true, true), by_customer(), ApplyKind::Left, None)).unwrap();
    assert_eq!((applies(&prepared), joins(&prepared, JoinKind::Left)), (0, 1), "{prepared:?}");
    assert_eq!(count_nodes(&prepared, &|node: &RelationNode| matches!(node, RelationNode::Unnest { outer: true, ordinality: Some(_), .. })), 1, "{prepared:?}");
}

#[test]
fn ungrouped_lateral_aggregates_become_grouped_left_joins() {
    let count = aggregate(customer_orders(), vec![counted(typed(12, "count", int()), AggregateFunction::CountStar, None, None)]);
    let prepared = prepare(apply(&customers(), count, by_customer(), ApplyKind::Inner, None)).unwrap();
    assert_eq!((applies(&prepared), joins(&prepared, JoinKind::Left)), (0, 1), "{prepared:?}");
    let collected = aggregate(customer_orders(), vec![
        counted(typed(12, "amounts", LogicalType::list(int().maybe()).maybe()), AggregateFunction::ArrayAgg, Some(order_amount().expression()), None),
    ]);
    let collected = prepare(apply(&customers(), collected, by_customer(), ApplyKind::Inner, None)).unwrap();
    assert_eq!((applies(&collected), joins(&collected, JoinKind::Left)), (0, 1), "{collected:?}");
    assert_eq!(count_nodes(&collected, &|node| matches!(node, RelationNode::Aggregate { groups, aggregates, .. }
        if groups.len() == 1 && aggregates.iter().any(|aggregate| aggregate.function == AggregateFunction::ArrayAgg))),
        1, "{collected:?}");
}

#[test]
fn a_selected_mark_join_becomes_a_semi_join_and_standalone_exists_a_shared_mark() {
    let mark = typed(60, "_mark_60", bool_type().maybe());
    let marked = Arc::new(Relation::new(
        customers().schema().concat(&Schema::new(vec![mark.clone()]).unwrap()).unwrap(),
        RelationNode::Mark {
            input: customers(),
            dependent: orders(),
            arguments: Vec::new(),
            condition: None,
            comparison: equals(customer_id().expression(), order_customer().expression()),
            output: mark.clone(),
        },
    ).unwrap());
    let semi = prepare(keep(select(marked, mark.expression()), &[customer_id(), customer_region()])).unwrap();
    assert_eq!((applies(&semi), joins(&semi, JoinKind::Semi)), (0, 1), "{semi:?}");
    assert_eq!(count_nodes(&semi, &|node: &RelationNode| matches!(node, RelationNode::Mark { .. })), 0, "{semi:?}");

    let exists_field = typed(61, "_exists_61", bool_type());
    let projected = prepare(apply(&customers(), one(customer_orders()), by_customer(), ApplyKind::Exists, Some(exists_field))).unwrap();
    assert_eq!(applies(&projected), 0, "{projected:?}");
    assert_eq!(count_nodes(&projected, &|node: &RelationNode| matches!(node, RelationNode::Mark { arguments, .. } if arguments.is_empty())), 1, "{projected:?}");
}

#[test]
fn an_uncorrelated_aggregate_with_a_correlated_projection_uses_a_single_join_without_ordinality() {
    let count = typed(12, "count", int());
    let dependent = Arc::new(aggregate(orders(), vec![counted(count.clone(), AggregateFunction::CountStar, None, None)])
        .project(vec![NamedExpr { field: integer(66, "shifted"), expr: Expr::binary(BinaryOp::Add, count.expression(), parameter(0, &customer_region())) }]).unwrap());
    let prepared = prepare(scalar(dependent, vec![(0, customer_region().expression())])).unwrap();
    assert_eq!((applies(&prepared), joins(&prepared, JoinKind::Single)), (0, 1), "{prepared:?}");
    assert_eq!(count_nodes(&prepared, &|node: &RelationNode| matches!(node, RelationNode::Ordinality { .. })), 0, "{prepared:?}");
}

#[test]
fn a_dependent_plan_with_a_volatile_call_keeps_its_apply() {
    let random = Expr::call(rtdb_plan::ScalarId::Random, Vec::new()).unwrap();
    let dependent = select(orders(), Expr::binary(BinaryOp::And,
        equals(order_customer().expression(), parameter(0, &customer_id())), Expr::binary(BinaryOp::Gt, random, Expr::Literal(Value::F64(0.5)))));
    let prepared = prepare(exists(one(dependent), by_customer(), false, None)).unwrap();
    assert_eq!(applies(&prepared), 1, "{prepared:?}");
}

/// The apply draws a volatile argument once for each row of its input. A join would draw it again in each place that reads
/// the parameter, so that a row could be less than its number in one condition and greater in the next.
#[test]
fn a_volatile_argument_keeps_its_apply() {
    let random = || Expr::call(rtdb_plan::ScalarId::Random, Vec::new()).unwrap();
    let drawn = typed(0, "drawn", LogicalType::Scalar(ScalarType::F64));
    let half = || Expr::Literal(Value::F64(0.5));
    let contradiction = Expr::binary(BinaryOp::And,
        Expr::binary(BinaryOp::Gt, parameter(0, &drawn), half()), Expr::binary(BinaryOp::Lt, parameter(0, &drawn), half()));
    let nothing = || one(select(orders(), contradiction.clone()));
    let mark = typed(11, "_sq_11", bool_type());
    let arguments = || vec![(0, random())];
    let relations = [
        exists(nothing(), arguments(), false, None),
        exists(nothing(), arguments(), true, None),
        apply(&customers(), nothing(), arguments(), ApplyKind::Exists, Some(mark)),
        apply(&customers(), nothing(), arguments(), ApplyKind::Inner, None),
        apply(&customers(), nothing(), arguments(), ApplyKind::Left, None),
        scalar(nothing(), arguments()),
    ];
    for relation in relations {
        let prepared = prepare(relation).unwrap();
        assert_eq!(applies(&prepared), 1, "{prepared:?}");
    }
}

/// Five tables of different sizes, with duplicates and nulls, whose first `count` are crossed and selected on a chain of
/// equalities, as the SQL binder plans `FROM a, b, ... WHERE ...`.
#[test]
fn relations_without_estimates_keep_the_written_order() {
    struct Unknown;
    impl TableStatistics for Unknown {
        fn row_count(&mut self, _: &QualifiedTable) -> Result<Option<u64>> { Ok(None) }
        fn distinct_values(&mut self, _: &QualifiedTable, _: &str) -> Result<Option<u64>> { Ok(None) }
    }
    let [a, b, c] = [0, 1, 2].map(|id| integer(id, &format!("c{id}")));
    let scan = |field: &Field| {
        use rtdb_plan::{QualifiedTable, Scan, TableBinding, TemporalFilter};
        let table = TableBinding::new(QualifiedTable { database: "xtdb".into(), table: rtdb_storage_encoding::id::TableRef::new("public", "docs") }, None, [(field.name.clone(), field.data_type.clone())].into_iter().collect());
        Arc::new(Relation::scan(Scan { table, columns: vec![field.clone()], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false, }).unwrap())
    };
    let crossed = Arc::new(Relation::join(Arc::new(Relation::join(scan(&a), scan(&b), JoinKind::Cross, None).unwrap()), scan(&c), JoinKind::Cross, None).unwrap());
    let relation = select(crossed, Expr::binary(BinaryOp::And, equals(a.expression(), b.expression()), equals(b.expression(), c.expression())));
    let prepared = prepare(relation).unwrap();
    assert_eq!(order_with_statistics(Arc::clone(&prepared), &mut Unknown, |scan| rtdb_plan::ScanPath::planned(&scan.access)).unwrap().logical(), &prepared);
}

#[test]
fn an_error_building_a_rewrite_fails_the_plan_rather_than_keeping_the_apply() {
    let count = typed(12, "count", int());
    let relation = scalar(aggregate(customer_orders(), vec![counted(count, AggregateFunction::CountStar, None, None)]), by_customer());
    let last = values(vec![integer(u32::MAX - 1, "last")], &[&[Some(0)]]);
    let mut ids = Ids::after(&last).unwrap();
    let error = rtdb_value::error::Anomaly::from_code(rtdb_plan::errors::QUERY_TOO_LARGE, "Column identifier space is exhausted");
    assert_eq!(decorrelate(relation, &mut ids).unwrap_err(), error);
}

#[test]
fn a_condition_does_not_grow_with_each_lateral_around_it() {
    const LEVELS: u32 = 30;
    let outer = |level: u32| integer(level + 1, &format!("o{level}"));
    let row = integer(0, "v");
    // SELECT * FROM (SELECT * FROM r WHERE r.v = COALESCE(o0.v, o1.v, ...)) WHERE 1 / COALESCE(o0.v, o1.v, ...) > 0
    let first = || Expr::Coalesce((0..LEVELS).map(|level| parameter(level as usize, &outer(level))).collect());
    let matching = select(values(vec![row.clone()], &[&[Some(1)], &[Some(2)]]), equals(row.expression(), first()));
    let inverse = Expr::binary(BinaryOp::Divide, literal(1), first());
    let innermost = select(matching, Expr::binary(BinaryOp::Gt, inverse, literal(0)));
    let nested = (0..LEVELS).fold(innermost, |dependent, level| {
        let input = values(vec![outer(level)], &[&[Some(1)], &[None]]);
        apply(&input, dependent, vec![(level as usize, outer(level).expression())], ApplyKind::Inner, None)
    });
    let prepared = prepare(nested).unwrap();
    let mut nodes = 0;
    for relation in prepared.nodes() {
        assert!(!matches!(relation.node(), RelationNode::Apply { .. }));
        if let RelationNode::Join { condition: Some(condition), .. } = relation.node() { condition.visit(&mut |_| nodes += 1); }
    }
    // The equality, and the division behind it.
    assert!((LEVELS as usize..5 * LEVELS as usize).contains(&nodes), "{nodes}");
}

#[test]
fn a_test_that_can_fail_and_reads_no_outer_row_meets_no_row_that_a_filter_beneath_the_join_leaves_out() {
    // FROM a, LATERAL (SELECT * FROM (SELECT * FROM b WHERE b.k = a.k) x, LATERAL (SELECT * FROM
    //   (SELECT * FROM c WHERE c.k = a.k AND 1 / (c.v - x.v) > 0) s WHERE 1 / (s.w - a.w) > 0) t) u
    let [ak, aw, bk, bv, ck, cv, cw] = [(0, "ak"), (1, "aw"), (2, "bk"), (3, "bv"), (4, "ck"), (5, "cv"), (6, "cw")].map(|(id, name)| integer(id, name));
    let inverse = |left: Expr, right: Expr| Expr::binary(BinaryOp::Gt,
        Expr::binary(BinaryOp::Divide, literal(1), Expr::binary(BinaryOp::Subtract, left, right)), literal(0));
    let fails = inverse(cv.expression(), parameter(2, &bv));
    let matching = select(values(vec![ck.clone(), cv.clone(), cw.clone()], &[&[Some(1), Some(1), Some(1)]]),
        Expr::binary(BinaryOp::And, equals(ck.expression(), parameter(0, &ak)), fails));
    let innermost = select(matching, inverse(cw.expression(), parameter(1, &aw)));
    let kept = select(values(vec![bk.clone(), bv.clone()], &[&[Some(1), Some(0)], &[Some(2), Some(1)]]), equals(bk.expression(), parameter(0, &ak)));
    let inner = apply(&kept, innermost, vec![(2, bv.expression())], ApplyKind::Inner, None);
    let outer = values(vec![ak.clone(), aw.clone()], &[&[Some(1), Some(0)]]);
    let prepared = prepare(apply(&outer, inner, vec![(0, ak.expression()), (1, aw.expression())], ApplyKind::Inner, None)).unwrap();
    // No join of b and c alone tests the division: the selection on b.k would run after it.
    for relation in prepared.nodes() {
        let RelationNode::Join { left, right, condition: Some(condition), .. } = relation.node() else { continue };
        let mut divides = false;
        condition.visit(&mut |expression| divides |= matches!(expression, Expr::Binary { op: BinaryOp::Divide, .. }));
        let reads = |field: &Field| left.schema().get(field.id).or(right.schema().get(field.id)).is_some();
        assert!(!divides || reads(&ak) || prepared.nodes().iter().any(|node| matches!(node.node(), RelationNode::Apply { .. })));
    }
}

#[test]
fn a_condition_over_two_sides_with_one_column_is_refused() {
    let condition = equals(customer_id().expression(), customer_id().expression());
    let mark = typed(12, "mark", bool_type().maybe());
    let schema = customers().schema().concat(&Schema::new(vec![mark.clone()]).unwrap()).unwrap();
    let marked = Relation::new(schema, RelationNode::Mark {
        input: customers(), dependent: customers(), arguments: Vec::new(), condition: None, comparison: condition.clone(), output: mark,
    });
    let joined = |kind| Relation::join(customers(), customers(), kind, Some(condition.clone()));
    for refused in [marked, joined(JoinKind::Semi), joined(JoinKind::Anti), joined(JoinKind::Inner)] {
        assert_eq!(refused.unwrap_err().code, rtdb_plan::errors::DUPLICATE_COLUMN_ID);
    }
}
