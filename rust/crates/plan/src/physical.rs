use std::num::NonZeroUsize;
use std::sync::Arc;

use rtdb_value::{
    logical::{LogicalType, ScalarType, TimeUnit},
    value::Value,
};

use crate::{
    AggregateExpr, ApplyKind, ColumnId, Expr, Field, JoinBuildReason, JoinKind, JoinPlanEvidence, LiteralArrowPages, MaterializedBinding, NamedExpr,
    OrdinalityScope, Relation, RelationNode, Scan, ScanAccess, ScanPath, Schema, SetOperator, SortExpr, TableSource, WindowExpr,
    WindowFunction, WindowNumericOrder, WindowNumericOrderColumn, WindowRowNumberLimit, number_bound::numbered_limit,
    physical_step::{self, Operand, OrderSource, OrderStep, Replay, ReplaySource, Storage}, sorted_prefix::{Key, prefix_width, sorted_by},
};

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
        match logical {
            LogicalType::Maybe(value) => Self::bind(value),
            LogicalType::Null => Some(Self::Null),
            LogicalType::Scalar(scalar) => projection_step::layout_step(scalar),
            _ => None,
        }
    }
}

/// Physical planner proof that a window's input is already sorted by its `(partition_by, order_by)` prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WindowInputOrder {
    pub keys: Vec<(usize, WindowKeyLayout)>,
}

impl WindowInputOrder {
    pub fn plan(input: &PhysicalNode, partition_by: &[ColumnId], order_by: &[SortExpr]) -> Option<Self> {
        let width = prefix_width(partition_by.len(), order_by.len())?;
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
            let (projections, extends) = match physical_step::order_step(order_source(source.operator()))? {
                OrderStep::Trace { projections, extends } => (projections, extends),
                OrderStep::Check(provided) => {
                    return window_order_matches(provided, &columns, partition_by.len(), order_by)?.then_some(Self { keys });
                }
            };
            let child = source.children().first()?;
            trace_keys(&mut columns, projections, extends, child.schema())?;
            source = child;
        }
    }
}

fn order_source(operator: PhysicalOperator<'_>) -> OrderSource<&Vec<NamedExpr>, &Vec<SortExpr>> {
    match operator {
        PhysicalOperator::Project { expressions } | PhysicalOperator::Rename { expressions, .. } => OrderSource::Project(expressions),
        PhysicalOperator::Extend { expressions } => OrderSource::Extend(expressions),
        PhysicalOperator::Sort { order_by } => OrderSource::Sort { keys: order_by, offset: false, fetch: false },
        PhysicalOperator::SortLimit { order_by, offset, fetch } => OrderSource::Sort {
            keys: order_by, offset: offset.is_some(), fetch: fetch.is_some(),
        },
        _ => OrderSource::Other,
    }
}

fn window_order_matches(provided: &[SortExpr], columns: &[ColumnId], partition: usize, order_by: &[SortExpr]) -> Option<bool> {
    let sorted: Vec<Key> = provided.iter()
        .map(|key| Key { column: key.expr.direct_column_id().map(|id| id.0), descending: key.descending, nulls_first: key.nulls_first })
        .collect();
    let mut asked = Vec::with_capacity(columns.len());
    for (at, id) in columns.iter().enumerate() {
        let (descending, nulls_first) = match physical_step::order_slot(at, partition) {
            None => (false, false),
            Some(slot) => {
                let key = order_by.get(slot)?;
                (key.descending, key.nulls_first)
            }
        };
        asked.push(Key { column: Some(id.0), descending, nulls_first });
    }
    Some(sorted_by(&sorted, &asked, partition))
}

fn trace_keys(columns: &mut [ColumnId], projections: &[NamedExpr], extends: bool, input: &Schema) -> Option<()> {
    for id in columns {
        let carried = extends && input.get(*id).is_some();
        if physical_step::resolve_projection(extends, carried) {
            *id = projection_source(projections, *id)?;
        }
    }
    Some(())
}

impl WindowNumericOrderColumn {
    fn bind(schema: &Schema, order: &SortExpr) -> Option<Self> {
        let Expr::Column { id, .. } = &order.expr else { return None; };
        let position = schema.position(*id)?;
        let storage = match rtdb_columnar::nonnull(&schema.fields().get(position)?.data_type) {
            LogicalType::Scalar(ScalarType::F32 | ScalarType::F64) => Storage::Float,
            LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => Storage::Integer,
            _ => Storage::Other,
        };
        physical_step::numeric_kind(storage, position, order.descending, order.nulls_first)
    }
}

impl WindowNumericOrder {
    fn bind(schema: &Schema, order: &[SortExpr]) -> Option<Self> {
        let bind = |key| WindowNumericOrderColumn::bind(schema, key);
        physical_step::numeric_order(order.len(), order.first().and_then(bind), order.get(1).and_then(bind))
    }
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
        let operand = |expr: &Expr| match expr {
            Expr::Column { id, .. } => Operand::Column(id.0),
            Expr::Literal(Value::I64(n)) => Operand::Bound(*n),
            _ => Operand::Other,
        };
        let count = numbered_limit(*op, operand(left), operand(right), field.id.0, partition_by.len())?;
        let input = window.children().first()?;
        let order = WindowNumericOrder::bind(input.schema(), order_by)?;
        physical_step::replayable_limit(count, order, replayable(input))
    }
}

fn projection_source(projections: &[NamedExpr], id: ColumnId) -> Option<ColumnId> {
    projections.iter().find(|projection| projection.field.id == id)?.expr.direct_column_id()
}

/// Whether a second run of `input` gives the same rows. The top-k window opens its input again when its memory runs out, so
/// nothing here computes a value: columns are copied, a stored scan has no predicate and literal bounds, and rows are literals.
fn replayable(mut input: &PhysicalNode) -> bool {
    loop {
        match physical_step::reread(replay_source(input)) {
            Replay::Inspect(child) => input = child,
            Replay::Answer(answer) => return answer,
        }
    }
}

fn replay_source(input: &PhysicalNode) -> ReplaySource<&PhysicalNode> {
    match input.operator() {
        PhysicalOperator::Rename { expressions, .. }
        | PhysicalOperator::Project { expressions }
        | PhysicalOperator::Extend { expressions } => ReplaySource::Projection {
            positional: expressions.iter().all(NamedExpr::is_positional),
            child: input.children().first().map(Arc::as_ref),
        },
        PhysicalOperator::Scan { scan, source, .. } => scan_replay_source(scan, source),
        PhysicalOperator::Values { rows } => ReplaySource::Rows {
            literal: literal_rows(rows.iter()),
        },
        PhysicalOperator::LiteralPages { pages } => ReplaySource::Rows {
            literal: literal_rows(pages.iter().flatten()),
        },
        PhysicalOperator::ArrowLiteralPages { .. } => ReplaySource::ArrowPages,
        _ => ReplaySource::Other,
    }
}

fn literal_rows<'a>(rows: impl Iterator<Item = &'a Vec<Expr>>) -> bool {
    rows.flatten().all(|expr| matches!(expr, Expr::Literal(_)))
}

fn scan_replay_source(scan: &Scan, source: TableSource) -> ReplaySource<&PhysicalNode> {
    if !physical_step::scan_candidate(source.is_stored(), scan.access.is_plain(), scan.predicates.len()) {
        return ReplaySource::Other;
    }
    let literal = |time: &crate::TemporalFilter| time.expressions().into_iter()
        .all(|expr| matches!(expr, Expr::Literal(_)));
    ReplaySource::CandidateScan {
        valid_literal: literal(&scan.valid_time), system_literal: literal(&scan.system_time),
    }
}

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

/// A lowered operator tree with operator arguments and schemas backed by the bound relation.
#[derive(Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PhysicalNode {
    relation: Arc<Relation>,
    shape: Shape,
}

#[derive(Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

impl ScanPath {
    pub fn planned(access: &ScanAccess) -> Self {
        crate::access_step::scan_path(access.claim().is_some(), access.points().is_some())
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
pub type PhysicalOperator<'a> = physical_step::Operator<
    &'a Vec<Vec<Expr>>, &'a Vec<Vec<Vec<Expr>>>, &'a LiteralArrowPages, &'a Expr, &'a Field,
    Option<NonZeroUsize>, OrdinalityScope, &'a Scan, TableSource, ScanPath, &'a Vec<NamedExpr>, &'a str,
    &'a Arc<MaterializedBinding>, Option<&'a WindowRowNumberLimit>, JoinKind, &'a Option<Expr>,
    Option<JoinPlanEvidence>, &'a Vec<(usize, Expr)>, ApplyKind, &'a Option<Field>, &'a Vec<AggregateExpr>,
    &'a Vec<ColumnId>, &'a Vec<SortExpr>, &'a Vec<WindowExpr>, Option<&'a WindowInputOrder>, SetOperator,
    ColumnId, crate::PatchEndpoint, &'a rtdb_lang::EffectDispatch, &'a Vec<Expr>,
>;

/// The operator borrows its logical arguments and takes strategy data only from the matching physical shape.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod projection_step {
    use super::{ScalarType, WindowKeyLayout as Layout};
    use crate::physical_step::Operator;
    use crate::relation::relation_node::{MaterializedBinding, RelationNode as Node};
    use std::sync::Arc;
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
    pub(super) enum Lowering<S, E, I, K> {
        Scan(S),
        Filter(E),
        Window(I, K),
        Join,
        Leaf,
        Unary,
        Binary,
    }

    /// Ordinary shapes follow the full input walk, including both edges of a lexical binding.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match node {
            Node::Scan(scan) => out == Lowering::Scan(scan),
            Node::Filter { predicate, .. } => out == Lowering::Filter(predicate),
            Node::Window { partition_by, order_by, .. } => out == Lowering::Window(partition_by, order_by),
            Node::Join { .. } => out is Join,
            _ => match out {
                Lowering::Leaf => node.inputs().len() == 0,
                Lowering::Unary => node.inputs().len() == 1,
                Lowering::Binary => node.inputs().len() == 2,
                _ => false,
            },
        },
    ))]
    pub(super) fn shape_step<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>(
        node: &Node<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>,
    ) -> Lowering<&S, &E, &Vec<I>, &Vec<K>> {
        use crate::node_walk::ChildInputs;
        match node {
            Node::Scan(scan) => Lowering::Scan(scan),
            Node::Filter { predicate, .. } => Lowering::Filter(predicate),
            Node::Window { partition_by, order_by, .. } => Lowering::Window(partition_by, order_by),
            Node::Join { .. } => Lowering::Join,
            _ => match node.child_inputs() {
                ChildInputs::Leaf => Lowering::Leaf,
                ChildInputs::One(_) => Lowering::Unary,
                ChildInputs::Pair(_, _) => Lowering::Binary,
            },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match *scalar {
            ScalarType::I8 => Some(Layout::I8),
            ScalarType::I16 => Some(Layout::I16),
            ScalarType::I32 => Some(Layout::I32),
            ScalarType::I64 => Some(Layout::I64),
            ScalarType::F32 => Some(Layout::F32),
            ScalarType::F64 => Some(Layout::F64),
            ScalarType::Bool => Some(Layout::Bool),
            ScalarType::Utf8 => Some(Layout::Utf8),
            ScalarType::Timestamp { unit, timezone } => Some(Layout::Timestamp(unit, timezone is Some)),
            _ => None,
        },
    ))]
    pub(super) fn layout_step(scalar: &ScalarType) -> Option<Layout> {
        Some(match scalar {
            ScalarType::I8 => Layout::I8,
            ScalarType::I16 => Layout::I16,
            ScalarType::I32 => Layout::I32,
            ScalarType::I64 => Layout::I64,
            ScalarType::F32 => Layout::F32,
            ScalarType::F64 => Layout::F64,
            ScalarType::Bool => Layout::Bool,
            ScalarType::Utf8 => Layout::Utf8,
            ScalarType::Timestamp { unit, timezone } => Layout::Timestamp(*unit, timezone.is_some()),
            _ => return None,
        })
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
    pub(super) enum Planned<T, H, F, W, J> {
        Plain,
        Scan(T, H),
        Filter(F),
        Window(W),
        Join(J),
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match (node, planned) {
            (Node::Scan(scan), Planned::Scan(source, path)) =>
                out == Some(Operator::Scan { scan, source, path }),
            (Node::Values { rows }, Planned::Plain) =>
                out == Some(Operator::Values { rows }),
            (Node::LiteralPages { pages }, Planned::Plain) =>
                out == Some(Operator::LiteralPages { pages }),
            (Node::ArrowLiteralPages { pages }, Planned::Plain) =>
                out == Some(Operator::ArrowLiteralPages { pages }),
            (Node::List { expr, element, page_rows }, Planned::Plain) =>
                out == Some(Operator::List { expr, element, page_rows: *page_rows }),
            (Node::ColumnTable { expr, element }, Planned::Plain) =>
                out == Some(Operator::ColumnTable { expr, element }),
            (Node::Ordinality { field, scope, .. }, Planned::Plain) =>
                out == Some(Operator::Ordinality { field, scope: *scope }),
            (Node::Project { expressions, .. }, Planned::Plain) =>
                out == Some(Operator::Project { expressions }),
            (Node::Extend { expressions, .. }, Planned::Plain) =>
                out == Some(Operator::Extend { expressions }),
            (Node::Rename { prefix, expressions, .. }, Planned::Plain) =>
                out matches Some(Operator::Rename { prefix: text, expressions: fields })
                    && text@ == prefix@ && fields == expressions,
            (Node::Let { binding, .. }, Planned::Plain) =>
                out == Some(Operator::Let { binding }),
            (Node::Reference { binding }, Planned::Plain) =>
                out == Some(Operator::Reference { binding }),
            (Node::Filter { predicate, .. }, Planned::Filter(row_number_limit)) =>
                out == Some(Operator::Filter { predicate, row_number_limit }),
            (Node::Join { kind, condition, .. }, Planned::Join(evidence)) =>
                out == Some(Operator::Join { kind: *kind, condition, evidence }),
            (Node::Apply { arguments, kind, output, .. }, Planned::Plain) =>
                out == Some(Operator::Apply { arguments, kind: *kind, output }),
            (Node::Mark { arguments, condition, comparison, output, .. }, Planned::Plain) =>
                out == Some(Operator::Mark { arguments, condition, comparison, output }),
            (Node::Aggregate { groups, aggregates, .. }, Planned::Plain) =>
                out == Some(Operator::Aggregate { groups, aggregates }),
            (Node::Window { partition_by, order_by, expressions, .. }, Planned::Window(input_order)) =>
                out == Some(Operator::Window { partition_by, order_by, expressions, input_order }),
            (Node::Sort { order_by, .. }, Planned::Plain) =>
                out == Some(Operator::Sort { order_by }),
            (Node::SortLimit { order_by, offset, fetch, .. }, Planned::Plain) =>
                out == Some(Operator::SortLimit { order_by, offset, fetch }),
            (Node::Limit { offset, fetch, .. }, Planned::Plain) =>
                out == Some(Operator::Limit { offset, fetch }),
            (Node::Distinct { .. }, Planned::Plain) =>
                out == Some(Operator::Distinct),
            (Node::Set { operator, all, .. }, Planned::Plain) =>
                out == Some(Operator::Set { operator: *operator, all: *all }),
            (Node::Unnest { expr, element, ordinality, outer, .. }, Planned::Plain) =>
                out == Some(Operator::Unnest { expr, element, ordinality, outer: *outer }),
            (Node::PatchGaps { iid, valid_from, valid_to, document, from, to, .. }, Planned::Plain) =>
                out == Some(Operator::PatchGaps { iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from: *from, to: *to, }),
            (Node::Effect { dispatch, args, output, .. }, Planned::Plain) =>
                out == Some(Operator::Effect { dispatch, args, output }),
            _ => out is None,
        },
    ))]
    pub(super) fn operator_step<
        'a, R, E, F, P: Copy, O: Copy, S, N, J: Copy, A: Copy, G, I: Copy, K, W, U: Copy, B: Copy, D, L,
        Source, Path, Limit, Order, Evidence,
    >(
        node: &'a Node<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>,
        planned: Planned<Source, Path, Limit, Order, Evidence>,
    ) -> Option<Operator<
        &'a Vec<Vec<E>>, &'a Vec<Vec<Vec<E>>>, &'a L, &'a E, &'a F, Option<P>, O, &'a S, Source, Path,
        &'a Vec<N>, &'a str, &'a Arc<MaterializedBinding<R>>, Limit, J, &'a Option<E>, Evidence,
        &'a Vec<(usize, E)>, A, &'a Option<F>, &'a Vec<G>, &'a Vec<I>, &'a Vec<K>, &'a Vec<W>, Order,
        U, I, B, &'a D, &'a Vec<E>,
    >> {
        use Operator as Op;
        match (node, planned) {
            (Node::Scan(scan), Planned::Scan(source, path)) =>
                Some(Op::Scan { scan, source, path }),
            (Node::Values { rows }, Planned::Plain) =>
                Some(Op::Values { rows }),
            (Node::LiteralPages { pages }, Planned::Plain) =>
                Some(Op::LiteralPages { pages }),
            (Node::ArrowLiteralPages { pages }, Planned::Plain) =>
                Some(Op::ArrowLiteralPages { pages }),
            (Node::List { expr, element, page_rows }, Planned::Plain) =>
                Some(Op::List { expr, element, page_rows: *page_rows }),
            (Node::ColumnTable { expr, element }, Planned::Plain) =>
                Some(Op::ColumnTable { expr, element }),
            (Node::Ordinality { field, scope, .. }, Planned::Plain) =>
                Some(Op::Ordinality { field, scope: *scope }),
            (Node::Project { expressions, .. }, Planned::Plain) =>
                Some(Op::Project { expressions }),
            (Node::Extend { expressions, .. }, Planned::Plain) =>
                Some(Op::Extend { expressions }),
            (Node::Rename { prefix, expressions, .. }, Planned::Plain) =>
                Some(Op::Rename { prefix: prefix.as_str(), expressions }),
            (Node::Let { binding, .. }, Planned::Plain) =>
                Some(Op::Let { binding }),
            (Node::Reference { binding }, Planned::Plain) =>
                Some(Op::Reference { binding }),
            (Node::Filter { predicate, .. }, Planned::Filter(row_number_limit)) =>
                Some(Op::Filter { predicate, row_number_limit }),
            (Node::Join { kind, condition, .. }, Planned::Join(evidence)) =>
                Some(Op::Join { kind: *kind, condition, evidence }),
            (Node::Apply { arguments, kind, output, .. }, Planned::Plain) =>
                Some(Op::Apply { arguments, kind: *kind, output }),
            (Node::Mark { arguments, condition, comparison, output, .. }, Planned::Plain) =>
                Some(Op::Mark { arguments, condition, comparison, output }),
            (Node::Aggregate { groups, aggregates, .. }, Planned::Plain) =>
                Some(Op::Aggregate { groups, aggregates }),
            (Node::Window { partition_by, order_by, expressions, .. }, Planned::Window(input_order)) =>
                Some(Op::Window { partition_by, order_by, expressions, input_order }),
            (Node::Sort { order_by, .. }, Planned::Plain) =>
                Some(Op::Sort { order_by }),
            (Node::SortLimit { order_by, offset, fetch, .. }, Planned::Plain) =>
                Some(Op::SortLimit { order_by, offset, fetch }),
            (Node::Limit { offset, fetch, .. }, Planned::Plain) =>
                Some(Op::Limit { offset, fetch }),
            (Node::Distinct { .. }, Planned::Plain) =>
                Some(Op::Distinct),
            (Node::Set { operator, all, .. }, Planned::Plain) =>
                Some(Op::Set { operator: *operator, all: *all }),
            (Node::Unnest { expr, element, ordinality, outer, .. }, Planned::Plain) =>
                Some(Op::Unnest { expr, element, ordinality, outer: *outer }),
            (Node::PatchGaps { iid, valid_from, valid_to, document, from, to, .. }, Planned::Plain) =>
                Some(Op::PatchGaps { iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from: *from, to: *to, }),
            (Node::Effect { dispatch, args, output, .. }, Planned::Plain) =>
                Some(Op::Effect { dispatch, args, output }),
            _ => None,
        }
    }
}

impl PhysicalNode {
    pub fn lower(relation: Arc<Relation>) -> Arc<Self> {
        Self::lower_with_scan_paths(relation, &|scan| ScanPath::planned(&scan.access))
    }

    pub fn lower_with_scan_paths(relation: Arc<Relation>, select: &impl Fn(&Scan) -> ScanPath) -> Arc<Self> {
        let (reserve, stack) = physical_step::stack_growth();
        stacker::maybe_grow(reserve, stack, || {
            let children = relation.children().into_iter()
                .map(|child| Self::lower_with_scan_paths(Arc::clone(child), select)).collect();
            Self::with_inputs(relation, children, select, None)
        })
    }

    #[allow(clippy::expect_used, reason = "Every caller gives the lowered form of each of the relation's own inputs, so their number fits its kind.")]
    pub(crate) fn with_inputs(
        relation: Arc<Relation>, mut children: Vec<Arc<Self>>, select: &impl Fn(&Scan) -> ScanPath,
        evidence: Option<JoinPlanEvidence>,
    ) -> Arc<Self> {
        use projection_step::Lowering;
        let shape = match projection_step::shape_step(relation.node()) {
            Lowering::Scan(scan) => Shape::Scan(select(scan)),
            Lowering::Filter(predicate) => {
                let child = children.pop().expect("a filter has one input");
                let row_number_limit = WindowRowNumberLimit::plan(&child, predicate);
                Shape::Filter { input: [child], row_number_limit }
            }
            Lowering::Window(partition_by, order_by) => {
                let child = children.pop().expect("a window has one input");
                let input_order = WindowInputOrder::plan(&child, partition_by, order_by);
                Shape::Window { input: [child], input_order }
            }
            Lowering::Join => Shape::Join {
                inputs: children.try_into().expect("a join has two inputs"), evidence,
            },
            Lowering::Leaf => Shape::Leaf,
            Lowering::Unary => Shape::Unary(children.try_into().expect("one input")),
            Lowering::Binary => Shape::Binary(children.try_into().expect("two inputs")),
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

    #[allow(clippy::expect_used, reason = "with_inputs assigns each node the strategy for that same operator.")]
    pub fn operator(&self) -> PhysicalOperator<'_> {
        use projection_step::Planned;
        let node = self.relation.node();
        let planned = match (node, &self.shape) {
            (RelationNode::Scan(scan), Shape::Scan(path)) => Planned::Scan(scan.table.source(), *path),
            (_, Shape::Filter { row_number_limit, .. }) => Planned::Filter(row_number_limit.as_ref()),
            (_, Shape::Window { input_order, .. }) => Planned::Window(input_order.as_ref()),
            (_, Shape::Join { evidence, .. }) => Planned::Join(*evidence),
            _ => Planned::Plain,
        };
        projection_step::operator_step(node, planned).expect("physical strategy matches the logical node")
    }
}

impl PhysicalOperator<'_> {
    pub fn name(self) -> &'static str {
        use physical_step::Label;
        match physical_step::label_step(self) {
            Label::Fixed(name) => name,
            Label::Join(kind) => crate::join_push::join_name_step(kind),
            Label::Apply(kind) => crate::apply_push::apply_name_step(kind),
            Label::Set(SetOperator::Union) => "union-all",
            Label::Set(SetOperator::Intersect) => "intersection",
            Label::Set(SetOperator::Except) => "difference",
            Label::Mark(arguments) => if physical_step::correlated_mark(arguments.len()) { "apply-mark-join" } else { "mark-join" },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BinaryOp, Field, QualifiedTable, Scan, ScanAccess, Schema, TableBinding, TemporalFilter, WindowFunction};
    use rtdb_value::{id::TableRef, logical::{LogicalType, ScalarType}, value::Value};

    #[test]
    fn operator_names_preserve_join_kind_and_distinguish_partial_sorts() {
        let keys = Vec::new();
        let sort = PhysicalOperator::Sort { order_by: &keys };
        let limited = PhysicalOperator::SortLimit { order_by: &keys, offset: &None, fetch: &None };
        assert_eq!(sort.name(), "order-by");
        assert_eq!(limited.name(), "sort");
        let join = PhysicalOperator::Join { kind: JoinKind::Right, condition: &None, evidence: None };
        assert_eq!(join.name(), "left-join");
        let apply = PhysicalOperator::Apply { arguments: &Vec::new(), kind: ApplyKind::LeftUnnest, output: &None };
        assert_eq!(apply.name(), "apply-left-join");
    }

    #[test]
    fn only_extensions_keep_the_input_fields_of_a_projection() {
        use physical_step::{SchemaMap, SchemaRule, schema_step};
        let expressions = Vec::new();
        let project = PhysicalOperator::Project { expressions: &expressions };
        let extend = PhysicalOperator::Extend { expressions: &expressions };
        assert!(matches!(schema_step(project), SchemaRule::Map(SchemaMap::Project(_, false))));
        assert!(matches!(schema_step(extend), SchemaRule::Map(SchemaMap::Project(_, true))));
    }

    #[test]
    fn lowering_a_let_keeps_the_definition_before_the_body() {
        let definition = Arc::new(Relation::unit());
        let body = Arc::new(Relation::unit());
        let binding = Arc::new(MaterializedBinding { name: "x".into(), relation: definition.clone() });
        let plan = PhysicalNode::lower(Arc::new(Relation::new(Schema::default(), RelationNode::Let {
            binding, body: body.clone(),
        }).unwrap()));
        assert_eq!(plan.children().len(), 2);
        assert!(Arc::ptr_eq(plan.children()[0].logical(), &definition));
        assert!(Arc::ptr_eq(plan.children()[1].logical(), &body));
    }

    #[test]
    fn projection_keeps_extension_and_timestamp_layout() {
        let input = Arc::new(Relation::unit());
        let plan = PhysicalNode::lower(Arc::new(Relation::new(Schema::default(), RelationNode::Extend {
            input, expressions: Vec::new(),
        }).unwrap()));
        assert!(matches!(plan.operator(), PhysicalOperator::Extend { .. }));
        let timestamp = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
        assert_eq!(WindowKeyLayout::bind(&timestamp.maybe()), Some(WindowKeyLayout::Timestamp(TimeUnit::Microsecond, true)));
        assert_eq!(WindowKeyLayout::bind(&LogicalType::Scalar(ScalarType::I64)), Some(WindowKeyLayout::I64));
    }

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
