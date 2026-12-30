use std::num::NonZeroUsize;
use std::sync::Arc;

use rtdb_storage_encoding::{logical::LogicalType, value::Value};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{
    AggregateExpr, ApplyKind, ColumnId, Expr, Field, JoinBuildReason, JoinKind, JoinPlanEvidence, LiteralArrowPages, MaterializedBinding, NamedExpr,
    OrdinalityScope, Relation, Scan, ScanAccess, ScanPath, Schema, SetOperator, SortExpr, TableSource, WindowExpr,
    WindowFunction, WindowNumericOrder, WindowNumericOrderColumn, WindowRowNumberLimit, number_bound::numbered_limit,
    physical_step::{self, Label, Operand, OrderStep, Replay, ReplaySource}, sorted_prefix::{Key, sorted_by, window_columns_step, window_layouts_step},
};

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EmissionMode {
    ArrowFields,
    Execution,
}

impl EmissionMode {
    pub fn field_type(self, ty: &LogicalType) -> LogicalType {
        field_type_step(self, || ty.clone(), || rtdb_storage_encoding::logical::execution_type(ty))
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        mode is ArrowFields ==> call_requires(declared, ()),
        mode is Execution ==> call_requires(execution, ()),
    ensures match mode {
        EmissionMode::ArrowFields => call_ensures(declared, (), out),
        EmissionMode::Execution => call_ensures(execution, (), out),
    },
))]
fn field_type_step<T, D: FnOnce() -> T, E: FnOnce() -> T>(mode: EmissionMode, declared: D, execution: E) -> T {
    match mode {
        EmissionMode::ArrowFields => declared(),
        EmissionMode::Execution => execution(),
    }
}

use projection_step::Shape;
pub use projection_step::WindowKeyLayout;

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
        let mut columns = window_columns_step(partition_by, order_by, |order| order.expr.direct_column_id())?;
        let schema = input.schema();
        let keys = window_layouts_step(&columns, |id| schema.position(id), |position| {
            WindowKeyLayout::bind(&schema.fields().get(position)?.data_type)
        })?;

        let mut source = input;
        loop {
            let (projections, extends) = match physical_step::order_step(source.operator())? {
                OrderStep::Trace { projections, extends } => (projections, extends),
                OrderStep::Check(provided) => {
                    return window_order(provided, &columns, partition_by.len(), order_by, Self { keys });
                }
            };
            let child = source.children().first()?;
            columns = trace_keys_step(columns, |id| {
                physical_step::trace_key_step(
                    id, extends, |key| child.schema().get(key).is_some(), |key| projection_source(projections, key),
                )
            })?;
            source = child;
        }
    }
}

fn window_order(
    provided: &[SortExpr], columns: &[ColumnId], partition: usize, order_by: &[SortExpr], layout: WindowInputOrder,
) -> Option<WindowInputOrder> {
    let sorted: Vec<Key> = provided.iter()
        .map(|key| Key { column: key.expr.direct_column_id().map(|id| id.0), descending: key.descending, nulls_first: key.nulls_first })
        .collect();
    let mut asked = Vec::with_capacity(columns.len());
    for (at, id) in columns.iter().enumerate() {
        let (descending, nulls_first) = physical_step::order_flags_step(at, partition, |slot| {
            order_by.get(slot).map(|key| (key.descending, key.nulls_first))
        })?;
        asked.push(Key { column: Some(id.0), descending, nulls_first });
    }
    window_order_step(&sorted, &asked, partition, layout)
}

/// Keep the original input slots after tracing the required prefix through projections.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (asked@.len() <= sorted@.len()
            && forall|i: int| 0 <= i < asked@.len() ==>
                crate::sorted_prefix::meets(#[trigger] sorted@[i], asked@[i], i >= partition)),
        out matches Some(kept) ==> kept == layout,
))]
fn window_order_step(sorted: &[Key], asked: &[Key], partition: usize, layout: WindowInputOrder) -> Option<WindowInputOrder> {
    if sorted_by(sorted, asked, partition) { Some(layout) } else { None }
}

/// A projection must trace every key in place, keeping duplicates and their order.
/// A missing source invalidates the entire prefix.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the slot being traced.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < columns@.len() ==> #[trigger] trace.requires((columns@[i],)),
    ensures
        out matches Some(keys) ==> {
            &&& keys@.len() == columns@.len()
            &&& forall|i: int| 0 <= i < columns@.len() ==> #[trigger] trace.ensures((columns@[i],), Some(keys@[i]))
        },
        out is None ==> exists|i: int| 0 <= i < columns@.len() && #[trigger] trace.ensures((columns@[i],), None::<C>),
))]
fn trace_keys_step<C: Copy, F: Fn(C) -> Option<C>>(mut columns: Vec<C>, trace: F) -> Option<Vec<C>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost original = columns@; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= columns@.len(), columns@.len() == original.len(),
            forall|i: int| 0 <= i < original.len() ==> #[trigger] trace.requires((original[i],)),
            forall|i: int| at <= i < original.len() ==> #[trigger] columns@[i] == original[i],
            forall|i: int| 0 <= i < at ==> #[trigger] trace.ensures((original[i],), Some(columns@[i])),
        decreases columns@.len() - at,
    ))]
    while at < columns.len() {
        let Some(source) = trace(columns[at]) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(trace.ensures((original[at as int],), None::<C>)); }
            return None;
        };
        columns[at] = source;
        at += 1;
    }
    Some(columns)
}

impl WindowNumericOrderColumn {
    fn bind(schema: &Schema, order: &SortExpr) -> Option<Self> {
        let Expr::Column { id, .. } = &order.expr else { return None; };
        let position = schema.position(*id)?;
        let ty = &schema.fields().get(position)?.data_type;
        let LogicalType::Scalar(scalar) = (match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty }) else {
            return None;
        };
        let storage = projection_step::numeric_storage_step(scalar);
        physical_step::numeric_kind(storage, position, order.descending, order.nulls_first)
    }
}

impl WindowNumericOrder {
    fn bind(schema: &Schema, order: &[SortExpr]) -> Option<Self> {
        let bind = |key| WindowNumericOrderColumn::bind(schema, key);
        physical_step::numeric_order(order.len(), order.first().and_then(bind), order.get(1).and_then(bind))
    }
}

/// A bound on one result can prune the window only when ROW_NUMBER is its sole output.
#[allow(clippy::indexing_slicing, reason = "The arity check requires exactly one output.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires expressions@.len() == 1 ==> call_requires(read, (&expressions@[0],)),
    ensures
        expressions@.len() != 1 ==> out is None,
        expressions@.len() == 1 ==> match out {
            Some(id) => call_ensures(read, (&expressions@[0],), (id, true)),
            None => exists|id: u32| #[trigger] call_ensures(read, (&expressions@[0],), (id, false)),
        },
))]
fn numbered_field_step<T, F: FnOnce(&T) -> (u32, bool)>(expressions: &[T], read: F) -> Option<u32> {
    if expressions.len() != 1 { return None; }
    let (id, numbered) = read(&expressions[0]);
    if numbered { Some(id) } else { None }
}

impl WindowRowNumberLimit {
    pub fn plan(window: &PhysicalNode, predicate: &Expr) -> Option<Self> {
        let PhysicalOperator::Window { partition_by, order_by, expressions, .. } = window.operator() else {
            return None;
        };
        let numbered = numbered_field_step(expressions, |expr| {
            (expr.field.id.0, expr.function == WindowFunction::RowNumber)
        })?;
        let Expr::Binary { op, left, right } = predicate else { return None; };
        let operand = |expr: &Expr| match expr {
            Expr::Column { id, .. } => Operand::Column(id.0),
            Expr::Literal(Value::I64(n)) => Operand::Bound(*n),
            _ => Operand::Other,
        };
        let count = numbered_limit(*op, operand(left), operand(right), numbered, partition_by.len())?;
        let input = window.children().first()?;
        let order = WindowNumericOrder::bind(input.schema(), order_by)?;
        physical_step::replayable_limit(count, order, replayable(input))
    }
}

fn projection_source(projections: &[NamedExpr], id: ColumnId) -> Option<ColumnId> {
    let source = rtdb_storage_encoding::walks::find(projections.iter(), |named| {
        crate::column_need::order_source(id.0, named.field.id.0, &named.expr)
    })?;
    source.direct_column_id()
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
    physical_step::replay_source_step(
        input.operator(), input.children().first().map(Arc::as_ref),
        |expressions| replay_all_step(expressions, NamedExpr::is_positional),
        scan_replay_source,
        |rows| literal_rows(rows),
        |pages| replay_all_step(pages, |rows| literal_rows(rows)),
    )
}

/// A replay source must pass every check, stopping at the first rejection.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the replay input index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < items@.len() ==> #[trigger] check.requires((&items@[i],)),
    ensures
        out ==> forall|i: int| 0 <= i < items@.len() ==> #[trigger] check.ensures((&items@[i],), true),
        !out ==> exists|at: int| 0 <= at < items@.len()
            && #[trigger] check.ensures((&items@[at],), false)
            && (forall|i: int| 0 <= i < at ==> #[trigger] check.ensures((&items@[i],), true)),
))]
fn replay_all_step<T, F: Fn(&T) -> bool>(items: &[T], check: F) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= items@.len(),
            forall|i: int| 0 <= i < items@.len() ==> #[trigger] check.requires((&items@[i],)),
            forall|i: int| 0 <= i < at ==> #[trigger] check.ensures((&items@[i],), true),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if !check(&items[at]) { return false; }
        at += 1;
    }
    true
}

fn literal_rows(rows: &[Vec<Expr>]) -> bool {
    replay_all_step(rows, |row| replay_all_step(row, |expr| matches!(expr, Expr::Literal(_))))
}

fn scan_replay_source(scan: &Scan, source: TableSource) -> Option<(bool, bool)> {
    let literal = |time: &crate::TemporalFilter| replay_all_step(&time.expressions(), |expr| matches!(expr, Expr::Literal(_)));
    physical_step::scan_bounds_step(
        source.is_stored(), scan.access.is_plain(), scan.predicates.len(),
        || literal(&scan.valid_time), || literal(&scan.system_time),
    )
}

impl JoinBuildReason {
    pub fn as_str(self) -> &'static str {
        build_reason_step(self)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match reason {
        JoinBuildReason::SmallerInput => "smaller-input"@,
        JoinBuildReason::KnownInput => "known-input"@,
        JoinBuildReason::StableTie => "stable-tie"@,
        JoinBuildReason::UnknownInputs => "unknown-inputs"@,
        JoinBuildReason::ExistingOrder => "existing-order"@,
    },
))]
fn build_reason_step(reason: JoinBuildReason) -> &'static str {
    match reason {
        JoinBuildReason::SmallerInput => "smaller-input",
        JoinBuildReason::KnownInput => "known-input",
        JoinBuildReason::StableTie => "stable-tie",
        JoinBuildReason::UnknownInputs => "unknown-inputs",
        JoinBuildReason::ExistingOrder => "existing-order",
    }
}

/// A lowered operator tree with operator arguments and schemas backed by the bound relation.
#[derive(Debug)]
pub struct PhysicalNode {
    relation: Arc<Relation>,
    shape: Shape<Arc<Self>, ScanPath, WindowRowNumberLimit, WindowInputOrder, JoinPlanEvidence>,
}

impl ScanPath {
    pub fn planned(access: &ScanAccess) -> Self {
        crate::access_step::scan_path(access.claim().is_some(), access.points().is_some())
    }

    pub fn name(self) -> &'static str {
        scan_name_step(self)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match path {
        ScanPath::Full => "table-scan"@,
        ScanPath::Points => "points"@,
        ScanPath::Claimed => "side-index"@,
    },
))]
fn scan_name_step(path: ScanPath) -> &'static str {
    match path {
        ScanPath::Full => "table-scan",
        ScanPath::Points => "points",
        ScanPath::Claimed => "side-index",
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match operator {
        SetOperator::Union => "union-all"@,
        SetOperator::Intersect => "intersection"@,
        SetOperator::Except => "difference"@,
    },
))]
fn set_name_step(operator: SetOperator) -> &'static str {
    match operator {
        SetOperator::Union => "union-all",
        SetOperator::Intersect => "intersection",
        SetOperator::Except => "difference",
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
mod projection_step;

impl PhysicalNode {
    pub fn lower(relation: Arc<Relation>) -> Arc<Self> {
        Self::lower_with_scan_paths(relation, &|scan| ScanPath::planned(&scan.access))
    }

    pub fn lower_with_scan_paths(relation: Arc<Relation>, scan_path: &impl Fn(&Scan) -> ScanPath) -> Arc<Self> {
        let (reserve, stack) = physical_step::stack_growth();
        stacker::maybe_grow(reserve, stack, || {
            let children = relation.children().into_iter()
                .map(|child| Self::lower_with_scan_paths(Arc::clone(child), scan_path)).collect();
            Self::with_inputs(relation, children, scan_path, None)
        })
    }

    #[allow(clippy::expect_used, reason = "Every caller gives the lowered form of each of the relation's own inputs, so their number fits its kind.")]
    pub(crate) fn with_inputs(
        relation: Arc<Relation>, children: Vec<Arc<Self>>, scan_path: &impl Fn(&Scan) -> ScanPath,
        evidence: Option<JoinPlanEvidence>,
    ) -> Arc<Self> {
        let shape = projection_step::inputs_step(
            projection_step::shape_step(relation.node()), children, evidence, scan_path,
            |child, predicate| WindowRowNumberLimit::plan(child, predicate),
            |child, partition, order| WindowInputOrder::plan(child, partition, order),
        ).expect("lowered inputs match the logical operator arity");
        Arc::new(Self { relation, shape })
    }

    pub fn logical(&self) -> &Arc<Relation> { &self.relation }
    pub fn schema(&self) -> &Schema { self.relation.schema() }

    pub fn children(&self) -> &[Arc<Self>] {
        projection_step::children_step(&self.shape)
    }

    #[allow(clippy::expect_used, reason = "with_inputs assigns each node the strategy for that same operator.")]
    pub fn operator(&self) -> PhysicalOperator<'_> {
        let node = self.relation.node();
        let planned = projection_step::planned_step(node, &self.shape, |scan| scan.table.source());
        projection_step::operator_step(node, planned).expect("physical strategy matches the logical node")
    }
}

/// Fixed labels pass through unchanged. A mark depends on whether it binds arguments.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        label matches Label::Join(kind) ==> call_requires(join, (kind,)),
        label matches Label::Apply(kind) ==> call_requires(apply, (kind,)),
        label matches Label::Set(op) ==> call_requires(set, (op,)),
    ensures match label {
        Label::Fixed(name) => out@ == name@,
        Label::Join(kind) => call_ensures(join, (kind,), out),
        Label::Apply(kind) => call_ensures(apply, (kind,), out),
        Label::Set(op) => call_ensures(set, (op,), out),
        Label::Mark(args) => out@ == if args@.len() == 0 { "mark-join"@ } else { "apply-mark-join"@ },
    },
))]
fn operator_name_step<J, A, S, T, F: FnOnce(J) -> &'static str, G: FnOnce(A) -> &'static str, H: FnOnce(S) -> &'static str>(
    label: Label<J, A, S, &Vec<T>>, join: F, apply: G, set: H,
) -> &'static str {
    match label {
        Label::Fixed(name) => name,
        Label::Join(kind) => join(kind),
        Label::Apply(kind) => apply(kind),
        Label::Set(operator) => set(operator),
        Label::Mark(arguments) => physical_step::mark_name_step(arguments.len()),
    }
}

impl PhysicalOperator<'_> {
    pub fn name(self) -> &'static str {
        operator_name_step(
            physical_step::label_step(self), crate::join_push::join_name_step, crate::apply_push::apply_name_step, set_name_step,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BinaryOp, Field, QualifiedTable, RelationNode, Scan, ScanAccess, Schema, TableBinding, TemporalFilter, WindowFunction};
    use rtdb_storage_encoding::{id::TableRef, logical::{LogicalType, ScalarType, TimeUnit}, value::Value};

    #[test]
    fn a_row_number_bound_requires_one_numbered_output() {
        assert_eq!(numbered_field_step(&[] as &[u32], |_| panic!()), None);
        assert_eq!(numbered_field_step(&[3, 5], |_| panic!()), None);
        assert_eq!(numbered_field_step(&[7], |id| (*id, false)), None);
        assert_eq!(numbered_field_step(&[9], |id| (*id, true)), Some(9));
    }

    #[test]
    fn projections_trace_every_slot_once_and_stop_on_a_missing_source() {
        assert_eq!(trace_keys_step(vec![] as Vec<u32>, |_| panic!()), Some(vec![]));
        assert_eq!(trace_keys_step(vec![3, 1, 3], |id| Some(id + 2)), Some(vec![5, 3, 5]));
        assert_eq!(trace_keys_step(vec![3, 1, 7], |id| match id {
            3 => Some(5),
            1 => None,
            _ => panic!(),
        }), None);
    }

    #[test]
    fn traced_order_keeps_input_slots_and_checks_direction_only_after_the_partition() {
        let layout = WindowInputOrder { keys: vec![(3, WindowKeyLayout::I64), (1, WindowKeyLayout::Utf8)] };
        let key = Key { column: Some(5), descending: false, nulls_first: false };
        let order = Key { column: Some(8), ..key };
        let asked = [key, order];
        let sorted = [Key { descending: true, nulls_first: true, ..key }, order];
        assert_eq!(window_order_step(&sorted, &asked, 1, layout.clone()), Some(layout.clone()));
        assert_eq!(window_order_step(&sorted, &asked, 0, layout.clone()), None);
        assert_eq!(window_order_step(&[key], &asked, 1, layout), None);
    }

    #[test]
    fn field_emission_reads_only_the_requested_representation() {
        assert_eq!(field_type_step(EmissionMode::ArrowFields, || 3, || panic!()), 3);
        assert_eq!(field_type_step(EmissionMode::Execution, || panic!(), || 7), 7);
    }

    #[test]
    fn join_build_evidence_keeps_its_explain_and_trace_label() {
        for (reason, label) in [
            (JoinBuildReason::SmallerInput, "smaller-input"),
            (JoinBuildReason::KnownInput, "known-input"),
            (JoinBuildReason::StableTie, "stable-tie"),
            (JoinBuildReason::UnknownInputs, "unknown-inputs"),
            (JoinBuildReason::ExistingOrder, "existing-order"),
        ] {
            assert_eq!(reason.as_str(), label);
        }
    }

    #[test]
    fn scan_paths_and_set_operations_keep_their_plan_labels() {
        assert_eq!(ScanPath::Full.name(), "table-scan");
        assert_eq!(ScanPath::Points.name(), "points");
        assert_eq!(ScanPath::Claimed.name(), "side-index");
        for (operator, name) in [
            (SetOperator::Union, "union-all"),
            (SetOperator::Intersect, "intersection"),
            (SetOperator::Except, "difference"),
        ] {
            for all in [false, true] {
                assert_eq!(PhysicalOperator::Set { operator, all }.name(), name);
            }
        }
    }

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
        let output = i64_field(1, "mark");
        let comparison = Expr::Literal(Value::Bool(true));
        let mut arguments = Vec::new();
        let mark = PhysicalOperator::Mark { arguments: &arguments, condition: &None, comparison: &comparison, output: &output };
        assert_eq!(mark.name(), "mark-join");
        arguments.push((0, comparison.clone()));
        let correlated = PhysicalOperator::Mark { arguments: &arguments, condition: &None, comparison: &comparison, output: &output };
        assert_eq!(correlated.name(), "apply-mark-join");
    }

    #[test]
    fn mark_labels_never_consult_the_kind_based_names() {
        let skip = |_: ()| -> &'static str { panic!() };
        assert_eq!(operator_name_step(Label::Mark(&vec![2, 5]), skip, skip, skip), "apply-mark-join");
        assert_eq!(operator_name_step(Label::Mark(&Vec::<u8>::new()), skip, skip, skip), "mark-join");
    }

    #[test]
    fn replay_checks_empty_inputs_and_stops_at_the_first_computed_cell() {
        assert!(replay_all_step(&[] as &[u8], |_| panic!()));
        assert!(literal_rows(&[vec![], vec![Expr::Literal(Value::Null)]]));
        assert!(!literal_rows(&[vec![Expr::Literal(Value::Null), i64_field(1, "key").expression()]]));
        assert!(!replay_all_step(&[1, 0, 2], |item| match item {
            1 => true,
            0 => false,
            _ => panic!(),
        }));
    }

    #[test]
    fn replay_inspects_only_the_selected_source_and_never_looks_through_a_filter() {
        let classify = |op: PhysicalOperator<'_>| physical_step::replay_source_step(
            op, Some(7), |expressions| expressions.is_empty(), |_, _| panic!(),
            |rows| literal_rows(rows), |pages| replay_all_step(pages, |rows| literal_rows(rows)),
        );
        let expressions = Vec::new();
        for op in [
            PhysicalOperator::Project { expressions: &expressions },
            PhysicalOperator::Extend { expressions: &expressions },
            PhysicalOperator::Rename { prefix: "p", expressions: &expressions },
        ] {
            assert!(matches!(classify(op), ReplaySource::Projection { positional: true, child: Some(7) }));
        }
        let column = i64_field(1, "key").expression();
        let filter = PhysicalOperator::Filter { predicate: &column, row_number_limit: None };
        assert!(matches!(classify(filter), ReplaySource::Other));
        let rows = vec![vec![Expr::Literal(Value::I64(1))]];
        assert!(matches!(classify(PhysicalOperator::Values { rows: &rows }), ReplaySource::Rows { literal: true }));
        let pages = vec![rows, vec![vec![column]]];
        assert!(matches!(classify(PhysicalOperator::LiteralPages { pages: &pages }), ReplaySource::Rows { literal: false }));
    }

    #[test]
    fn only_a_whole_sort_ends_a_successful_search_for_window_order() {
        use physical_step::order_step;
        let keys = vec![SortExpr { expr: i64_field(1, "key").expression(), descending: true, nulls_first: false }];
        let bound = Some(Expr::Literal(Value::I64(0)));
        let full = PhysicalOperator::Sort { order_by: &keys };
        let limited = PhysicalOperator::SortLimit { order_by: &keys, offset: &None, fetch: &None };
        for sort in [full, limited] {
            assert!(matches!(order_step(sort), Some(OrderStep::Check(order)) if std::ptr::eq(order, &keys)));
        }
        for (offset, fetch) in [(&bound, &None), (&None, &bound), (&bound, &bound)] {
            assert!(order_step(PhysicalOperator::SortLimit { order_by: &keys, offset, fetch }).is_none());
        }
        assert!(order_step(PhysicalOperator::Distinct).is_none());
    }

    #[test]
    fn only_extensions_inherit_order_keys_and_renames_follow_the_written_mapping() {
        use physical_step::order_step;
        let input = i64_field(1, "key");
        let output = i64_field(2, "key");
        let projections = vec![NamedExpr { field: output.clone(), expr: input.expression() }];
        let project = PhysicalOperator::Project { expressions: &projections };
        let rename = PhysicalOperator::Rename { prefix: "p", expressions: &projections };
        for op in [project, rename] {
            assert!(matches!(order_step(op), Some(OrderStep::Trace { projections: mapping, extends: false })
                if std::ptr::eq(mapping, &projections)));
        }
        let extend = PhysicalOperator::Extend { expressions: &projections };
        assert!(matches!(order_step(extend), Some(OrderStep::Trace { projections: mapping, extends: true })
            if std::ptr::eq(mapping, &projections)));
        assert_eq!(projection_source(&projections, output.id), Some(input.id));
        assert_eq!(projection_source(&projections, input.id), None);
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
    fn a_join_needs_two_inputs_and_its_own_strategy() {
        use projection_step::{Lowering, Planned, operator_step, shape_step};
        let input = Arc::new(Relation::unit());
        let join = Relation::join(input.clone(), input, JoinKind::Cross, None).unwrap();
        assert!(matches!(shape_step(join.node()), Lowering::Join));
        assert_eq!(join.children().len(), 2);
        let shape: Shape<_, (), (), (), u8> = Shape::Join { inputs: [1, 2], evidence: Some(7) };
        let strategy = projection_step::planned_step(join.node(), &shape, |_| -> () { panic!() });
        assert!(matches!(operator_step(join.node(), strategy), Some(physical_step::Operator::Join { evidence: Some(7), .. })));
        assert!(operator_step(join.node(), Planned::<(), (), (), (), ()>::Plain).is_none());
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
        let local = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: None });
        assert_eq!(WindowKeyLayout::bind(&local), Some(WindowKeyLayout::Timestamp(TimeUnit::Microsecond, false)));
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
