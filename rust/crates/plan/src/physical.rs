use std::num::NonZeroUsize;
use std::sync::Arc;

use rtdb_value::{
    logical::{LogicalType, ScalarType, TimeUnit},
    value::Value,
};

use crate::{
    AggregateExpr, ApplyKind, BinaryOp, ColumnId, Expr, Field, JoinKind, LiteralArrowPages, MaterializedBinding, NamedExpr,
    OrdinalityScope, Relation, RelationNode, Scan, ScanAccess, Schema, SetOperator, SortExpr, TableSource, WindowExpr,
    WindowFunction, number_bound::{Compared, first_rows}, sorted_prefix::{Key, sorted_by},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum EmissionMode {
    ArrowFields,
    Execution,
}

impl EmissionMode {
    pub fn field_type(self, ty: &rtdb_value::logical::LogicalType) -> rtdb_value::logical::LogicalType {
        match self {
            Self::ArrowFields => ty.clone(),
            Self::Execution => rtdb_columnar::execution_type(ty),
        }
    }
}

/// Planned physical key layout for window input-order reuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowKeyLayout {
    Null,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
    Bool,
    Utf8,
    Timestamp(TimeUnit, bool),
}

impl WindowKeyLayout {
    pub fn bind(logical: &LogicalType) -> Option<Self> {
        Some(match logical {
            LogicalType::Maybe(value) => return Self::bind(value),
            LogicalType::Null => Self::Null,
            LogicalType::Scalar(ScalarType::I8) => Self::I8,
            LogicalType::Scalar(ScalarType::I16) => Self::I16,
            LogicalType::Scalar(ScalarType::I32) => Self::I32,
            LogicalType::Scalar(ScalarType::I64) => Self::I64,
            LogicalType::Scalar(ScalarType::F32) => Self::F32,
            LogicalType::Scalar(ScalarType::F64) => Self::F64,
            LogicalType::Scalar(ScalarType::Bool) => Self::Bool,
            LogicalType::Scalar(ScalarType::Utf8) => Self::Utf8,
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) => Self::Timestamp(*unit, timezone.is_some()),
            _ => return None,
        })
    }
}

/// Physical planner proof that a window's input is already sorted by its `(partition_by, order_by)` prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowInputOrder {
    pub keys: Vec<(usize, WindowKeyLayout)>,
}

impl WindowInputOrder {
    pub fn plan(input: &PhysicalNode, partition_by: &[ColumnId], order_by: &[SortExpr]) -> Option<Self> {
        let width = partition_by.len().checked_add(order_by.len())?;
        if width == 0 {
            return None;
        }
        let mut columns = Vec::with_capacity(width);
        columns.extend_from_slice(partition_by);
        for order in order_by {
            columns.push(order.expr.direct_column_id()?);
        }
        let mut keys = Vec::with_capacity(width);
        for &id in &columns {
            let position = input.schema().position(id)?;
            keys.push((position, WindowKeyLayout::bind(&input.schema().fields().get(position)?.data_type)?));
        }

        let mut source = input;
        loop {
            let (projections, extends) = match source.operator() {
                PhysicalOperator::Project { expressions } | PhysicalOperator::Rename { expressions, .. } => (expressions, false),
                PhysicalOperator::Extend { expressions } => (expressions, true),
                PhysicalOperator::Sort { order_by: provided }
                | PhysicalOperator::SortLimit { order_by: provided, offset: None, fetch: None } => {
                    let sorted: Vec<Key> = provided.iter()
                        .map(|key| Key { column: key.expr.direct_column_id().map(|id| id.0), descending: key.descending, nulls_first: key.nulls_first })
                        .collect();
                    // A key of the partition has no direction, and `sorted_by` reads none.
                    let directions = partition_by.iter().map(|_| (false, false))
                        .chain(order_by.iter().map(|key| (key.descending, key.nulls_first)));
                    let asked: Vec<Key> = columns.iter().zip(directions)
                        .map(|(id, (descending, nulls_first))| Key { column: Some(id.0), descending, nulls_first })
                        .collect();
                    return sorted_by(&sorted, &asked, partition_by.len()).then_some(Self { keys });
                }
                _ => return None,
            };
            let child = source.children().first()?;
            for id in &mut columns {
                if !extends || child.schema().get(*id).is_none() {
                    *id = projection_source(projections, *id)?;
                }
            }
            source = child;
        }
    }
}

/// Planned numeric column specification for a top-k `ROW_NUMBER()` window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowNumericOrderColumn {
    pub position: usize,
    pub float: bool,
    pub descending: bool,
    pub nulls_first: bool,
}

impl WindowNumericOrderColumn {
    fn bind(schema: &Schema, order: &SortExpr) -> Option<Self> {
        let Expr::Column { id, .. } = &order.expr else { return None; };
        let position = schema.position(*id)?;
        let float = match rtdb_columnar::nonnull(&schema.fields().get(position)?.data_type) {
            LogicalType::Scalar(ScalarType::F32 | ScalarType::F64) => true,
            LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => false,
            _ => return None,
        };
        Some(Self { position, float, descending: order.descending, nulls_first: order.nulls_first })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowNumericOrder {
    Single([WindowNumericOrderColumn; 1]),
    Pair([WindowNumericOrderColumn; 2]),
}

impl WindowNumericOrder {
    fn bind(schema: &Schema, order: &[SortExpr]) -> Option<Self> {
        let bind = |key| WindowNumericOrderColumn::bind(schema, key);
        match order {
            [first] => Some(Self::Single([bind(first)?])),
            [first, second] => Some(Self::Pair([bind(first)?, bind(second)?])),
            _ => None,
        }
    }
}

/// Physical planner decision to answer `Filter(Window(ROW_NUMBER()), rn <= k)` with bounded top-k selection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowRowNumberLimit {
    pub count: usize,
    pub order: WindowNumericOrder,
}

impl WindowRowNumberLimit {
    pub fn plan(window: &PhysicalNode, predicate: &Expr) -> Option<Self> {
        let PhysicalOperator::Window { partition_by, order_by, expressions, .. } = window.operator() else {
            return None;
        };
        let [WindowExpr { field, function: WindowFunction::RowNumber }] = expressions.as_slice() else {
            return None;
        };
        let Expr::Binary { op, left, right } = predicate else { return None; };
        let test = match op {
            BinaryOp::Lt => Compared::Less,
            BinaryOp::LtEq => Compared::LessOrEqual,
            BinaryOp::Gt => Compared::Greater,
            BinaryOp::GtEq => Compared::GreaterOrEqual,
            _ => return None,
        };
        let (number_first, id, bound) = match (left.as_ref(), right.as_ref()) {
            (Expr::Column { id, .. }, Expr::Literal(Value::I64(bound))) => (true, *id, *bound),
            (Expr::Literal(Value::I64(bound)), Expr::Column { id, .. }) => (false, *id, *bound),
            _ => return None,
        };
        if id != field.id || partition_by.is_empty() { return None; }
        let count = usize::try_from(first_rows(test, number_first, bound)?).ok()?;
        let input = window.children().first()?;
        let order = WindowNumericOrder::bind(input.schema(), order_by)?;
        replayable(input).then_some(Self { count, order })
    }
}

fn projection_source(projections: &[NamedExpr], id: ColumnId) -> Option<ColumnId> {
    projections.iter().find(|projection| projection.field.id == id)?.expr.direct_column_id()
}

/// Whether a second run of `input` gives the same rows. The top-k window opens its input again when its memory runs out, so
/// nothing here computes a value: columns are copied, a stored scan has no predicate and literal bounds, and rows are literals.
fn replayable(mut input: &PhysicalNode) -> bool {
    loop {
        match input.operator() {
            PhysicalOperator::Rename { expressions, .. }
            | PhysicalOperator::Project { expressions }
            | PhysicalOperator::Extend { expressions }
                if expressions.iter().all(NamedExpr::is_positional) => {
                let Some(child) = input.children().first() else { return false; };
                input = child;
            }
            PhysicalOperator::Scan { scan, source, .. } => {
                return source.is_stored()
                    && scan.access.is_plain()
                    && scan.predicates.is_empty()
                    && scan
                        .valid_time
                        .expressions()
                        .into_iter()
                        .chain(scan.system_time.expressions())
                        .all(|expr| matches!(expr, Expr::Literal(_)));
            }
            PhysicalOperator::Values { rows } => {
                return rows.iter().flatten().all(|expr| matches!(expr, Expr::Literal(_)));
            }
            PhysicalOperator::LiteralPages { pages } => {
                return pages.iter().flatten().flatten().all(|expr| matches!(expr, Expr::Literal(_)));
            }
            PhysicalOperator::ArrowLiteralPages { .. } => return true,
            _ => return false,
        }
    }
}

/// Why the physical planner chose a join build input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinBuildReason { SmallerInput, KnownInput, StableTie, UnknownInputs, ExistingOrder }

impl JoinBuildReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SmallerInput => "smaller-input",
            Self::KnownInput => "known-input",
            Self::StableTie => "stable-tie",
            Self::UnknownInputs => "unknown-inputs",
            Self::ExistingOrder => "existing-order",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinPlanEvidence {
    pub build_left: bool,
    pub build_rows: Option<u64>,
    pub probe_rows: Option<u64>,
    pub reason: JoinBuildReason,
}

/// A lowered operator tree with operator arguments and schemas backed by the bound relation.
#[derive(Debug)]
pub struct PhysicalNode {
    relation: Arc<Relation>,
    shape: Shape,
}

#[derive(Debug)]
enum Shape {
    Scan(ScanPath),
    Filter {
        input: [Arc<PhysicalNode>; 1],
        row_number_limit: Option<WindowRowNumberLimit>,
    },
    Window {
        input: [Arc<PhysicalNode>; 1],
        input_order: Option<WindowInputOrder>,
    },
    Leaf,
    Unary([Arc<PhysicalNode>; 1]),
    Binary([Arc<PhysicalNode>; 2]),
    Join { inputs: [Arc<PhysicalNode>; 2], evidence: Option<JoinPlanEvidence> },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScanPath {
    Full,
    Points,
    Claimed,
}

impl ScanPath {
    pub fn planned(access: &ScanAccess) -> Self {
        if access.claim().is_some() {
            return Self::Claimed;
        }
        match access {
            ScanAccess::Full { .. } => Self::Full,
            ScanAccess::Points { .. } => Self::Points,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Full => "table-scan",
            Self::Points => "points",
            Self::Claimed => "side-index",
        }
    }
}

/// The execution parameters for one operator. Inputs are in the same order as `PhysicalNode::children`.
#[derive(Clone, Copy)]
pub enum PhysicalOperator<'a> {
    Values { rows: &'a Vec<Vec<Expr>> },
    LiteralPages { pages: &'a Vec<Vec<Vec<Expr>>> },
    ArrowLiteralPages { pages: &'a LiteralArrowPages },
    List { expr: &'a Expr, element: &'a Field, page_rows: Option<NonZeroUsize> },
    ColumnTable { expr: &'a Expr, element: &'a Field },
    Ordinality { field: &'a Field, scope: OrdinalityScope },
    Scan { scan: &'a Scan, source: TableSource, path: ScanPath },
    Project { expressions: &'a Vec<NamedExpr> },
    Extend { expressions: &'a Vec<NamedExpr> },
    Rename { prefix: &'a str, expressions: &'a Vec<NamedExpr> },
    Let { binding: &'a Arc<MaterializedBinding> },
    Reference { binding: &'a Arc<MaterializedBinding> },
    Filter { predicate: &'a Expr, row_number_limit: Option<&'a WindowRowNumberLimit> },
    Join { kind: JoinKind, condition: &'a Option<Expr>, evidence: Option<JoinPlanEvidence> },
    Apply { arguments: &'a Vec<(usize, Expr)>, kind: ApplyKind, output: &'a Option<Field> },
    Mark { arguments: &'a Vec<(usize, Expr)>, condition: &'a Option<Expr>, comparison: &'a Expr, output: &'a Field },
    Aggregate { groups: &'a Vec<NamedExpr>, aggregates: &'a Vec<AggregateExpr> },
    Window { partition_by: &'a Vec<ColumnId>, order_by: &'a Vec<SortExpr>, expressions: &'a Vec<WindowExpr>, input_order: Option<&'a WindowInputOrder> },
    Sort { order_by: &'a Vec<SortExpr> },
    SortLimit { order_by: &'a Vec<SortExpr>, offset: &'a Option<Expr>, fetch: &'a Option<Expr> },
    Limit { offset: &'a Option<Expr>, fetch: &'a Option<Expr> },
    Distinct,
    Set { operator: SetOperator, all: bool },
    Unnest { expr: &'a Expr, element: &'a Field, ordinality: &'a Option<Field>, outer: bool },
    PatchGaps { iid: ColumnId, valid_from: ColumnId, valid_to: ColumnId, document: ColumnId, from: crate::PatchEndpoint, to: crate::PatchEndpoint },
    Effect { dispatch: &'a rtdb_lang::EffectDispatch, args: &'a Vec<Expr>, output: &'a Field },
}

impl PhysicalNode {
    pub fn lower(relation: Arc<Relation>) -> Arc<Self> {
        Self::lower_with_scan_paths(relation, &|scan| ScanPath::planned(&scan.access))
    }

    pub fn lower_with_scan_paths(relation: Arc<Relation>, select: &impl Fn(&Scan) -> ScanPath) -> Arc<Self> {
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
            let children = relation.children().into_iter()
                .map(|child| Self::lower_with_scan_paths(Arc::clone(child), select)).collect();
            Self::with_inputs(relation, children, select, None)
        })
    }

    #[allow(clippy::expect_used, clippy::unreachable, reason = "Every caller gives the lowered form of each of the relation's own inputs, so their number fits its kind.")]
    pub(crate) fn with_inputs(
        relation: Arc<Relation>, mut children: Vec<Arc<Self>>, select: &impl Fn(&Scan) -> ScanPath,
        evidence: Option<JoinPlanEvidence>,
    ) -> Arc<Self> {
        let shape = match relation.node() {
            RelationNode::Scan(scan) => Shape::Scan(select(scan)),
            RelationNode::Filter { predicate, .. } => {
                let child = children.pop().expect("a filter has one input");
                let row_number_limit = WindowRowNumberLimit::plan(&child, predicate);
                Shape::Filter { input: [child], row_number_limit }
            }
            RelationNode::Window { partition_by, order_by, .. } => {
                let child = children.pop().expect("a window has one input");
                let input_order = WindowInputOrder::plan(&child, partition_by, order_by);
                Shape::Window { input: [child], input_order }
            }
            RelationNode::Join { .. } => Shape::Join {
                inputs: children.try_into().expect("a join has two inputs"), evidence,
            },
            _ => match children.len() {
                0 => Shape::Leaf,
                1 => Shape::Unary(children.try_into().expect("one input")),
                2 => Shape::Binary(children.try_into().expect("two inputs")),
                _ => unreachable!("a relation has at most two inputs"),
            },
        };
        Arc::new(Self { relation, shape })
    }

    pub fn logical(&self) -> &Arc<Relation> { &self.relation }
    pub fn schema(&self) -> &Schema { self.relation.schema() }

    pub fn children(&self) -> &[Arc<Self>] {
        match &self.shape {
            Shape::Leaf | Shape::Scan(_) => &[],
            Shape::Unary(children) | Shape::Filter { input: children, .. } | Shape::Window { input: children, .. } => children,
            Shape::Binary(children) | Shape::Join { inputs: children, .. } => children,
        }
    }

    #[allow(clippy::unreachable, reason = "Only `with_inputs` builds a node, and it gives each kind of relation its own shape.")]
    pub fn operator(&self) -> PhysicalOperator<'_> {
        use PhysicalOperator as Op;

        match self.relation.node() {
            RelationNode::Scan(scan) => {
                let Shape::Scan(path) = &self.shape else { unreachable!("a scan has a physical access path") };
                Op::Scan { scan, source: scan.table.source(), path: *path }
            }
            RelationNode::Values { rows } => Op::Values { rows },
            RelationNode::LiteralPages { pages } => Op::LiteralPages { pages },
            RelationNode::ArrowLiteralPages { pages } => Op::ArrowLiteralPages { pages },
            RelationNode::List { expr, element, page_rows } => Op::List { expr, element, page_rows: *page_rows },
            RelationNode::ColumnTable { expr, element } => Op::ColumnTable { expr, element },
            RelationNode::Ordinality { field, scope, .. } => Op::Ordinality { field, scope: *scope },
            RelationNode::Project { expressions, .. } => Op::Project { expressions },
            RelationNode::Extend { expressions, .. } => Op::Extend { expressions },
            RelationNode::Rename { prefix, expressions, .. } => Op::Rename { prefix, expressions },
            RelationNode::Let { binding, .. } => Op::Let { binding },
            RelationNode::Reference { binding } => Op::Reference { binding },
            RelationNode::Filter { predicate, .. } => {
                let Shape::Filter { row_number_limit, .. } = &self.shape else { unreachable!("a filter carries its planned strategy") };
                Op::Filter { predicate, row_number_limit: row_number_limit.as_ref() }
            }
            RelationNode::Join { kind, condition, .. } => {
                let Shape::Join { evidence, .. } = &self.shape else { unreachable!("a join carries its planned evidence") };
                Op::Join { kind: *kind, condition, evidence: *evidence }
            }
            RelationNode::Apply { arguments, kind, output, .. } => Op::Apply { arguments, kind: *kind, output },
            RelationNode::Mark { arguments, condition, comparison, output, .. } => Op::Mark { arguments, condition, comparison, output },
            RelationNode::Aggregate { groups, aggregates, .. } => Op::Aggregate { groups, aggregates },
            RelationNode::Window { partition_by, order_by, expressions, .. } => {
                let Shape::Window { input_order, .. } = &self.shape else { unreachable!("a window carries its planned input order") };
                Op::Window { partition_by, order_by, expressions, input_order: input_order.as_ref() }
            }
            RelationNode::Sort { order_by, .. } => Op::Sort { order_by },
            RelationNode::SortLimit { order_by, offset, fetch, .. } => Op::SortLimit { order_by, offset, fetch },
            RelationNode::Limit { offset, fetch, .. } => Op::Limit { offset, fetch },
            RelationNode::Distinct { .. } => Op::Distinct,
            RelationNode::Set { operator, all, .. } => Op::Set { operator: *operator, all: *all },
            RelationNode::Unnest { expr, element, ordinality, outer, .. } => Op::Unnest { expr, element, ordinality, outer: *outer },
            RelationNode::PatchGaps { iid, valid_from, valid_to, document, from, to, .. } => Op::PatchGaps {
                iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from: *from, to: *to,
            },
            RelationNode::Effect { dispatch, args, output, .. } => Op::Effect { dispatch, args, output },
        }
    }
}

impl PhysicalOperator<'_> {
    pub fn name(self) -> &'static str {
        match self {
            Self::Values { .. } | Self::ColumnTable { .. } => "table",
            Self::LiteralPages { .. } | Self::ArrowLiteralPages { .. } => "pages",
            Self::Scan { .. } => "scan",
            Self::Project { .. } | Self::Extend { .. } => "project",
            Self::Rename { .. } => "rename",
            Self::Let { .. } => "let",
            Self::Reference { .. } => "relation",
            Self::Filter { .. } => "select",
            Self::Limit { .. } => "top",
            Self::Distinct => "distinct",
            Self::Sort { .. } => "order-by",
            Self::SortLimit { .. } => "sort",
            Self::Join { kind, .. } => match kind {
                JoinKind::Inner => "inner-join",
                JoinKind::Cross => "cross-join",
                JoinKind::Left | JoinKind::Right => "left-join",
                JoinKind::Full => "full-join",
                JoinKind::Semi => "semi-join",
                JoinKind::Anti => "anti-join",
                JoinKind::Single => "single-join",
            },
            Self::Aggregate { .. } => "group-by",
            Self::Window { .. } => "window",
            Self::Set { operator, .. } => match operator {
                SetOperator::Union => "union-all",
                SetOperator::Intersect => "intersection",
                SetOperator::Except => "difference",
            },
            Self::Unnest { .. } => "unnest",
            Self::List { .. } => "list",
            Self::Ordinality { .. } => "map",
            Self::Mark { arguments, .. } if arguments.is_empty() => "mark-join",
            Self::Mark { .. } => "apply-mark-join",
            Self::Apply { kind, .. } => match kind {
                ApplyKind::Inner => "apply-cross-join",
                ApplyKind::Left | ApplyKind::LeftUnnest => "apply-left-join",
                ApplyKind::Semi => "apply-semi-join",
                ApplyKind::Anti => "apply-anti-join",
                ApplyKind::Exists | ApplyKind::Mark => "apply-mark-join",
                ApplyKind::Single | ApplyKind::Scalar | ApplyKind::Pull | ApplyKind::PullMany => "apply-single-join",
            },
            Self::PatchGaps { .. } => "patch-gaps",
            Self::Effect { .. } => "effect",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Field, QualifiedTable, Scan, ScanAccess, Schema, TableBinding, TemporalFilter, WindowFunction};
    use rtdb_value::{id::TableRef, logical::{LogicalType, ScalarType}, value::Value};

    fn i64_field(id: u32, name: &str) -> Field {
        Field {
            id: ColumnId(id),
            name: name.into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        }
    }

    #[test]
    fn physical_lowering_plans_window_row_number_limit_and_presorted_input() {
        let part = i64_field(0, "p");
        let ord = i64_field(1, "o");
        let rn = i64_field(2, "rn");
        let scan = Arc::new(Relation::new(
            Schema::new(vec![part.clone(), ord.clone()]).unwrap(),
            RelationNode::Scan(Scan {
                table: TableBinding::new(
                    QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") },
                    None,
                    Default::default(),
                ),
                columns: vec![part.clone(), ord.clone()],
                valid_time: TemporalFilter::Default,
                system_time: TemporalFilter::Default,
                clamp_valid_time: false,
                access: ScanAccess::default(),
                predicates: Vec::new(),
                nullness: Default::default(),
                includes_expired: false,
            }),
        ).unwrap());
        let order_by = vec![SortExpr { expr: ord.expression(), descending: false, nulls_first: false }];
        let window_schema = scan.schema().concat(&Schema::new(vec![rn.clone()]).unwrap()).unwrap();
        let replayable_window = Arc::new(Relation::new(
            window_schema.clone(),
            RelationNode::Window {
                input: Arc::clone(&scan),
                partition_by: vec![part.id],
                order_by: order_by.clone(),
                expressions: vec![WindowExpr { field: rn.clone(), function: WindowFunction::RowNumber }],
            },
        ).unwrap());
        let filtered = Arc::new(replayable_window.filter(Expr::binary(BinaryOp::LtEq, rn.expression(), Expr::Literal(Value::I64(5)))).unwrap());
        let lowered = PhysicalNode::lower(filtered);
        let PhysicalOperator::Filter { row_number_limit, .. } = lowered.operator() else {
            panic!("expected filter root");
        };
        let limit = row_number_limit.expect("physical planner selects window row_number top-k strategy");
        assert_eq!(limit.count, 5);
        assert_eq!(
            limit.order,
            WindowNumericOrder::Single([WindowNumericOrderColumn { position: 1, float: false, descending: false, nulls_first: false }]),
        );

        // A drawn column makes another input of a second run.
        let number = Field { data_type: LogicalType::Scalar(ScalarType::F64), ..i64_field(3, "r") };
        let drawn = Arc::new(Arc::clone(&scan).extend(vec![NamedExpr {
            field: number, expr: Expr::call(crate::ScalarId::Random, vec![]).unwrap(),
        }]).unwrap());
        let drawn_window = Arc::new(Relation::new(
            drawn.schema().concat(&Schema::new(vec![rn.clone()]).unwrap()).unwrap(),
            RelationNode::Window {
                input: drawn,
                partition_by: vec![part.id],
                order_by: order_by.clone(),
                expressions: vec![WindowExpr { field: rn.clone(), function: WindowFunction::RowNumber }],
            },
        ).unwrap());
        let filtered = Arc::new(drawn_window.filter(Expr::binary(BinaryOp::LtEq, rn.expression(), Expr::Literal(Value::I64(5)))).unwrap());
        let lowered = PhysicalNode::lower(filtered);
        assert!(matches!(lowered.operator(), PhysicalOperator::Filter { row_number_limit: None, .. }));

        let sorted = Arc::new(Relation::new(
            scan.schema().clone(),
            RelationNode::Sort {
                input: scan,
                order_by: vec![
                    SortExpr { expr: part.expression(), descending: false, nulls_first: false },
                    order_by[0].clone(),
                ],
            },
        ).unwrap());
        let presorted_window = Arc::new(Relation::new(
            window_schema,
            RelationNode::Window {
                input: sorted,
                partition_by: vec![part.id],
                order_by,
                expressions: vec![WindowExpr { field: rn.clone(), function: WindowFunction::RowNumber }],
            },
        ).unwrap());
        let lowered_window = PhysicalNode::lower(presorted_window);
        let PhysicalOperator::Window { input_order, .. } = lowered_window.operator() else {
            panic!("expected window root");
        };
        let input_order = input_order.expect("physical planner recognises presorted window input");
        assert_eq!(input_order.keys, vec![(0, WindowKeyLayout::I64), (1, WindowKeyLayout::I64)]);
    }
}
