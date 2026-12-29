//! Physical window keys, replayable scans and the distinction between mark and apply-mark joins.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Operator arguments are borrowed from the bound relation. Naming needs only the discriminant,
/// the join, apply or set kind, or the parameter list of a mark.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Operator<
    Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, Source, Path, Projections, Prefix,
    Binding, RowLimit, Join, Bound, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
    Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args,
> {
    Values { rows: Rows },
    LiteralPages { pages: Pages },
    ArrowLiteralPages { pages: Arrow },
    List { expr: ExprRef, element: FieldRef, page_rows: PageSize },
    ColumnTable { expr: ExprRef, element: FieldRef },
    Ordinality { field: FieldRef, scope: Scope },
    Scan { scan: ScanRef, source: Source, path: Path },
    Project { expressions: Projections },
    Extend { expressions: Projections },
    Rename { prefix: Prefix, expressions: Projections },
    Let { binding: Binding },
    Reference { binding: Binding },
    Filter { predicate: ExprRef, row_number_limit: RowLimit },
    Join { kind: Join, condition: Bound, evidence: Evidence },
    Apply { arguments: Arguments, kind: Apply, output: OptionalField },
    Mark { arguments: Arguments, condition: Bound, comparison: ExprRef, output: FieldRef },
    Aggregate { groups: Projections, aggregates: Aggregates },
    Window { partition_by: Partition, order_by: Order, expressions: Windows, input_order: InputOrder },
    Sort { order_by: Order },
    SortLimit { order_by: Order, offset: Bound, fetch: Bound },
    Limit { offset: Bound, fetch: Bound },
    Distinct,
    Set { operator: Set, all: bool },
    Unnest { expr: ExprRef, element: FieldRef, ordinality: OptionalField, outer: bool },
    PatchGaps { iid: Id, valid_from: Id, valid_to: Id, document: Id, from: Endpoint, to: Endpoint },
    Effect { dispatch: Dispatch, args: Args, output: FieldRef },
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Label<J, A, S, M> {
    Fixed(&'static str),
    Join(J),
    Apply(A),
    Set(S),
    Mark(M),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match op {
        Operator::Values { .. } | Operator::ColumnTable { .. } => Label::Fixed("table"),
        Operator::LiteralPages { .. } | Operator::ArrowLiteralPages { .. } => Label::Fixed("pages"),
        Operator::Scan { .. } => Label::Fixed("scan"),
        Operator::Project { .. } | Operator::Extend { .. } => Label::Fixed("project"),
        Operator::Rename { .. } => Label::Fixed("rename"),
        Operator::Let { .. } => Label::Fixed("let"),
        Operator::Reference { .. } => Label::Fixed("relation"),
        Operator::Filter { .. } => Label::Fixed("select"),
        Operator::Limit { .. } => Label::Fixed("top"),
        Operator::Distinct => Label::Fixed("distinct"),
        Operator::Sort { .. } => Label::Fixed("order-by"),
        Operator::SortLimit { .. } => Label::Fixed("sort"),
        Operator::Aggregate { .. } => Label::Fixed("group-by"),
        Operator::Window { .. } => Label::Fixed("window"),
        Operator::Unnest { .. } => Label::Fixed("unnest"),
        Operator::List { .. } => Label::Fixed("list"),
        Operator::Ordinality { .. } => Label::Fixed("map"),
        Operator::PatchGaps { .. } => Label::Fixed("patch-gaps"),
        Operator::Effect { .. } => Label::Fixed("effect"),
        Operator::Join { kind, .. } => Label::Join(kind),
        Operator::Apply { kind, .. } => Label::Apply(kind),
        Operator::Set { operator, .. } => Label::Set(operator),
        Operator::Mark { arguments, .. } => Label::Mark(arguments),
    },
))]
pub(crate) fn label_step<
    Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, Source, Path, Projections, Prefix,
    Binding, RowLimit, Join, Bound, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
    Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args,
>(op: Operator<
    Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, Source, Path, Projections, Prefix,
    Binding, RowLimit, Join, Bound, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
    Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args,
>) -> Label<Join, Apply, Set, Arguments> {
    use Label::Fixed;
    match op {
        Operator::Values { .. } | Operator::ColumnTable { .. } => Fixed("table"),
        Operator::LiteralPages { .. } | Operator::ArrowLiteralPages { .. } => Fixed("pages"),
        Operator::Scan { .. } => Fixed("scan"),
        Operator::Project { .. } | Operator::Extend { .. } => Fixed("project"),
        Operator::Rename { .. } => Fixed("rename"),
        Operator::Let { .. } => Fixed("let"),
        Operator::Reference { .. } => Fixed("relation"),
        Operator::Filter { .. } => Fixed("select"),
        Operator::Limit { .. } => Fixed("top"),
        Operator::Distinct => Fixed("distinct"),
        Operator::Sort { .. } => Fixed("order-by"),
        Operator::SortLimit { .. } => Fixed("sort"),
        Operator::Aggregate { .. } => Fixed("group-by"),
        Operator::Window { .. } => Fixed("window"),
        Operator::Unnest { .. } => Fixed("unnest"),
        Operator::List { .. } => Fixed("list"),
        Operator::Ordinality { .. } => Fixed("map"),
        Operator::PatchGaps { .. } => Fixed("patch-gaps"),
        Operator::Effect { .. } => Fixed("effect"),
        Operator::Join { kind, .. } => Label::Join(kind),
        Operator::Apply { kind, .. } => Label::Apply(kind),
        Operator::Set { operator, .. } => Label::Set(operator),
        Operator::Mark { arguments, .. } => Label::Mark(arguments),
    }
}

/// A runtime schema reads zero, one or two inputs. Only the dependent input receives parameter bindings.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SchemaRule<S, M, U, P, D, G, A, B> {
    Source(S),
    Map(M),
    Append(U),
    Aggregate(G, A),
    Pair(P),
    Dependent(B, D),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SchemaSource<R, P, S, B, E, F> {
    Declared, Values(R), Pages(P), Scan(S), Reference(B), Elements(E, F),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SchemaMap<P, E, O, I> {
    Project(P, bool), Filter(E), Sort(O), Preserve, Patch(I),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SchemaAppend<W, O, F, A, E, N> {
    Window(W, O), Ordinality(F), Effect(A, F), Unnest(E, F, N, bool),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SchemaPair<J, C> { Let, Join(J, C), Set }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SchemaDependent<C, E, F, A, N> { Mark(C, E, F), Apply(A, N) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match op {
        Operator::ArrowLiteralPages { .. } => SchemaRule::Source(SchemaSource::Declared),
        Operator::Values { rows } => SchemaRule::Source(SchemaSource::Values(rows)),
        Operator::LiteralPages { pages } => SchemaRule::Source(SchemaSource::Pages(pages)),
        Operator::Scan { scan, .. } => SchemaRule::Source(SchemaSource::Scan(scan)),
        Operator::Reference { binding } => SchemaRule::Source(SchemaSource::Reference(binding)),
        Operator::List { expr, element, .. } | Operator::ColumnTable { expr, element } =>
            SchemaRule::Source(SchemaSource::Elements(expr, element)),
        Operator::Project { expressions } | Operator::Rename { expressions, .. } =>
            SchemaRule::Map(SchemaMap::Project(expressions, false)),
        Operator::Extend { expressions } => SchemaRule::Map(SchemaMap::Project(expressions, true)),
        Operator::Filter { predicate, .. } => SchemaRule::Map(SchemaMap::Filter(predicate)),
        Operator::Sort { order_by } | Operator::SortLimit { order_by, .. } => SchemaRule::Map(SchemaMap::Sort(order_by)),
        Operator::Limit { .. } | Operator::Distinct => SchemaRule::Map(SchemaMap::Preserve),
        Operator::PatchGaps { document, .. } => SchemaRule::Map(SchemaMap::Patch(document)),
        Operator::Window { expressions, order_by, .. } => SchemaRule::Append(SchemaAppend::Window(expressions, order_by)),
        Operator::Ordinality { field, .. } => SchemaRule::Append(SchemaAppend::Ordinality(field)),
        Operator::Effect { args, output, .. } => SchemaRule::Append(SchemaAppend::Effect(args, output)),
        Operator::Unnest { expr, element, ordinality, outer } =>
            SchemaRule::Append(SchemaAppend::Unnest(expr, element, ordinality, outer)),
        Operator::Aggregate { groups, aggregates } => SchemaRule::Aggregate(groups, aggregates),
        Operator::Let { .. } => SchemaRule::Pair(SchemaPair::Let),
        Operator::Join { kind, condition, .. } => SchemaRule::Pair(SchemaPair::Join(kind, condition)),
        Operator::Set { .. } => SchemaRule::Pair(SchemaPair::Set),
        Operator::Mark { arguments, condition, comparison, output } =>
            SchemaRule::Dependent(arguments, SchemaDependent::Mark(condition, comparison, output)),
        Operator::Apply { arguments, kind, output } => SchemaRule::Dependent(arguments, SchemaDependent::Apply(kind, output)),
    },
))]
pub fn schema_step<
    Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, SourceTy, Path, Projections, Prefix,
    Binding, RowLimit, Join, Bound, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
    Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args,
>(op: Operator<
    Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, SourceTy, Path, Projections, Prefix,
    Binding, RowLimit, Join, Bound, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
    Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args,
>) -> SchemaRule<
    SchemaSource<Rows, Pages, ScanRef, Binding, ExprRef, FieldRef>,
    SchemaMap<Projections, ExprRef, Order, Id>,
    SchemaAppend<Windows, Order, FieldRef, Args, ExprRef, OptionalField>,
    SchemaPair<Join, Bound>,
    SchemaDependent<Bound, ExprRef, FieldRef, Apply, OptionalField>,
    Projections, Aggregates, Arguments,
> {
    use SchemaRule::{Aggregate, Append, Dependent, Map, Pair, Source};
    match op {
        Operator::ArrowLiteralPages { .. } => Source(SchemaSource::Declared),
        Operator::Values { rows } => Source(SchemaSource::Values(rows)),
        Operator::LiteralPages { pages } => Source(SchemaSource::Pages(pages)),
        Operator::Scan { scan, .. } => Source(SchemaSource::Scan(scan)),
        Operator::Reference { binding } => Source(SchemaSource::Reference(binding)),
        Operator::List { expr, element, .. } | Operator::ColumnTable { expr, element } =>
            Source(SchemaSource::Elements(expr, element)),
        Operator::Project { expressions } | Operator::Rename { expressions, .. } =>
            Map(SchemaMap::Project(expressions, false)),
        Operator::Extend { expressions } => Map(SchemaMap::Project(expressions, true)),
        Operator::Filter { predicate, .. } => Map(SchemaMap::Filter(predicate)),
        Operator::Sort { order_by } | Operator::SortLimit { order_by, .. } => Map(SchemaMap::Sort(order_by)),
        Operator::Limit { .. } | Operator::Distinct => Map(SchemaMap::Preserve),
        Operator::PatchGaps { document, .. } => Map(SchemaMap::Patch(document)),
        Operator::Window { expressions, order_by, .. } => Append(SchemaAppend::Window(expressions, order_by)),
        Operator::Ordinality { field, .. } => Append(SchemaAppend::Ordinality(field)),
        Operator::Effect { args, output, .. } => Append(SchemaAppend::Effect(args, output)),
        Operator::Unnest { expr, element, ordinality, outer } =>
            Append(SchemaAppend::Unnest(expr, element, ordinality, outer)),
        Operator::Aggregate { groups, aggregates } => Aggregate(groups, aggregates),
        Operator::Let { .. } => Pair(SchemaPair::Let),
        Operator::Join { kind, condition, .. } => Pair(SchemaPair::Join(kind, condition)),
        Operator::Set { .. } => Pair(SchemaPair::Set),
        Operator::Mark { arguments, condition, comparison, output } =>
            Dependent(arguments, SchemaDependent::Mark(condition, comparison, output)),
        Operator::Apply { arguments, kind, output } => Dependent(arguments, SchemaDependent::Apply(kind, output)),
    }
}

/// A sort can supply an entire window only when it neither skips nor trims rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!offset && !fetch),
))]
pub(crate) fn is_whole_sort(offset: bool, fetch: bool) -> bool {
    !(offset || fetch)
}

/// What a window can reuse from the operator immediately below it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum OrderStep<P, S> {
    Trace { projections: P, extends: bool },
    Check(S),
}

/// Read through column mappings until an entire sort supplies a candidate key sequence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match op {
        Operator::Project { expressions } | Operator::Rename { expressions, .. } =>
            Some(OrderStep::Trace { projections: expressions, extends: false }),
        Operator::Extend { expressions } => Some(OrderStep::Trace { projections: expressions, extends: true }),
        Operator::Sort { order_by } => Some(OrderStep::Check(order_by)),
        Operator::SortLimit { order_by, offset, fetch } =>
            if (*offset) is None && (*fetch) is None { Some(OrderStep::Check(order_by)) } else { None },
        _ => None,
    },
))]
pub(crate) fn order_step<
    Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, Source, Path, Projections, Prefix,
    Binding, RowLimit, Join, Bound, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
    Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args,
>(op: Operator<
    Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, Source, Path, Projections, Prefix,
    Binding, RowLimit, Join, &Option<Bound>, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
    Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args,
>) -> Option<OrderStep<Projections, Order>> {
    match op {
        Operator::Project { expressions: projections } | Operator::Rename { expressions: projections, .. } =>
            Some(OrderStep::Trace { projections, extends: false }),
        Operator::Extend { expressions: projections } => Some(OrderStep::Trace { projections, extends: true }),
        Operator::Sort { order_by } => Some(OrderStep::Check(order_by)),
        Operator::SortLimit { order_by, offset, fetch } => {
            if is_whole_sort(offset.is_some(), fetch.is_some()) { Some(OrderStep::Check(order_by)) } else { None }
        }
        _ => None,
    }
}

/// Partition keys form the undirected prefix, followed by the order keys in their written order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> at >= partition,
    out matches Some(slot) ==> slot + partition == at,
))]
pub(crate) fn order_slot(at: usize, partition: usize) -> Option<usize> {
    at.checked_sub(partition)
}

/// Partition keys use neutral flags. A missing order key cannot certify a sorted prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at >= partition ==> call_requires(read, ((at - partition) as usize,)),
    ensures
        at < partition ==> out == Some((false, false)),
        at >= partition ==> call_ensures(read, ((at - partition) as usize,), out),
))]
pub(crate) fn order_flags_step<F: FnOnce(usize) -> Option<(bool, bool)>>(
    at: usize, partition: usize, read: F,
) -> Option<(bool, bool)> {
    match order_slot(at, partition) {
        None => Some((false, false)),
        Some(slot) => read(slot),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn partition_flags_do_not_consume_order_keys_or_hide_missing_ones() {
    let keys = [(true, false), (false, true)];
    let read = |slot: usize| keys.get(slot).copied();
    assert_eq!(order_flags_step(1, 2, |_| panic!()), Some((false, false)));
    assert_eq!(order_flags_step(2, 2, read), Some((true, false)));
    assert_eq!(order_flags_step(3, 2, read), Some((false, true)));
    assert_eq!(order_flags_step(4, 2, read), None);
}

/// Stack reserve and fresh stack size for one recursive lowering call, in bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == 131072, out.1 == 2097152, out.1 == 16 * out.0,
))]
pub(crate) fn stack_growth() -> (usize, usize) {
    (128 * 1024, 2 * 1024 * 1024)
}

/// Only an extension carries its input columns without looking through its expressions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (extends && carried),
))]
pub(crate) fn resolve_projection(extends: bool, carried: bool) -> bool {
    !extends || !carried
}

/// Tracing stops when a projected key has no direct source column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        extends ==> call_requires(present, (key,)),
        (!extends || call_ensures(present, (key,), false)) ==> call_requires(source, (key,)),
    ensures
        !extends ==> call_ensures(source, (key,), out),
        extends ==> (call_ensures(present, (key,), true) && out == Some(key))
            || (call_ensures(present, (key,), false) && call_ensures(source, (key,), out)),
))]
pub(crate) fn trace_key_step<T: Copy, P: FnOnce(T) -> bool, F: FnOnce(T) -> Option<T>>(
    key: T, extends: bool, present: P, source: F,
) -> Option<T> {
    let carried = extends && present(key);
    if resolve_projection(extends, carried) { source(key) } else { Some(key) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_carried_extension_keys_bypass_projection_lookup() {
    assert_eq!(trace_key_step(7, true, |id| id == 7, |_| panic!()), Some(7));
    assert_eq!(trace_key_step(7, true, |id| id == 8, |id| Some(id + 1)), Some(8));
    assert_eq!(trace_key_step(7, false, |_| panic!(), |id| Some(id + 2)), Some(9));
    assert_eq!(trace_key_step(7, false, |_| panic!(), |_| None), None);
}

/// Planned numeric column specification for a top-k `ROW_NUMBER()` window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WindowNumericOrderColumn {
    pub position: usize,
    pub float: bool,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Storage { Integer, Float, Other }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (storage is Integer || storage is Float),
    out matches Some(key) ==> key.position == position && key.float == (storage is Float)
        && key.descending == descending && key.nulls_first == nulls_first,
))]
pub(crate) fn numeric_kind(
    storage: Storage, position: usize, descending: bool, nulls_first: bool,
) -> Option<WindowNumericOrderColumn> {
    let float = match storage {
        Storage::Integer => false,
        Storage::Float => true,
        Storage::Other => return None,
    };
    Some(WindowNumericOrderColumn { position, float, descending, nulls_first })
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WindowNumericOrder {
    Single([WindowNumericOrderColumn; 1]),
    Pair([WindowNumericOrderColumn; 2]),
}

/// Retain the complete order in the written order, including both independent null placements.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out matches Some(WindowNumericOrder::Single(_))) <==> (width == 1 && first is Some),
    (out matches Some(WindowNumericOrder::Pair(_))) <==> (width == 2 && first is Some && second is Some),
    out matches Some(WindowNumericOrder::Single(keys)) ==> first == Some(keys@[0]),
    out matches Some(WindowNumericOrder::Pair(keys)) ==> first == Some(keys@[0]) && second == Some(keys@[1]),
))]
pub(crate) fn numeric_order(
    width: usize, first: Option<WindowNumericOrderColumn>, second: Option<WindowNumericOrderColumn>,
) -> Option<WindowNumericOrder> {
    match (width, first, second) {
        (1, Some(key), _) => Some(WindowNumericOrder::Single([key])),
        (2, Some(a), Some(b)) => Some(WindowNumericOrder::Pair([a, b])),
        _ => None,
    }
}

/// Physical planner decision to answer `Filter(Window(ROW_NUMBER()), rn <= k)` with bounded top-k selection.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WindowRowNumberLimit {
    pub count: usize,
    pub order: WindowNumericOrder,
}

/// The heap may run out of memory and reopen its input, so it needs an identical second execution.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> replayable,
    out matches Some(limit) ==> limit.count == count && limit.order == order,
))]
pub(crate) fn replayable_limit(
    count: usize, order: WindowNumericOrder, replayable: bool,
) -> Option<WindowRowNumberLimit> {
    if replayable { Some(WindowRowNumberLimit { count, order }) } else { None }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Operand { Column(u32), Bound(i64), Other }

/// Keep the operand order so that a lower bound cannot be mistaken for an upper bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> ((left is Column && right is Bound) || (left is Bound && right is Column)),
    out matches Some(parts) ==> (if parts.0 {
        left == Operand::Column(parts.1) && right == Operand::Bound(parts.2)
    } else {
        right == Operand::Column(parts.1) && left == Operand::Bound(parts.2)
    }),
))]
pub(crate) fn row_number_key(left: Operand, right: Operand) -> Option<(bool, u32, i64)> {
    match (left, right) {
        (Operand::Column(id), Operand::Bound(n)) => Some((true, id, n)),
        (Operand::Bound(n), Operand::Column(id)) => Some((false, id, n)),
        _ => None,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn can_reopen(stored: bool, plain: bool, predicates: usize) -> bool {
    stored && plain && predicates == 0
}

pub open spec fn repeatable(valid_literal: bool, system_literal: bool) -> bool {
    valid_literal && system_literal
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == can_reopen(stored, plain, predicates),
))]
pub(crate) fn scan_candidate(stored: bool, plain: bool, predicates: usize) -> bool {
    stored && plain && predicates == 0
}

/// Only an eligible scan exposes its valid-time and system-time literal flags.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires can_reopen(stored, plain, predicates) ==> call_requires(valid, ()) && call_requires(system, ()),
    ensures match out {
        None => !can_reopen(stored, plain, predicates),
        Some((v, s)) => can_reopen(stored, plain, predicates)
            && call_ensures(valid, (), v) && call_ensures(system, (), s),
    },
))]
pub(crate) fn scan_bounds_step<V: FnOnce() -> bool, S: FnOnce() -> bool>(
    stored: bool, plain: bool, predicates: usize, valid: V, system: S,
) -> Option<(bool, bool)> {
    if !scan_candidate(stored, plain, predicates) { return None; }
    Some((valid(), system()))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn replay_inspects_both_time_axes_only_for_eligible_scans() {
    assert_eq!(scan_bounds_step(false, true, 0, || panic!(), || panic!()), None);
    assert_eq!(scan_bounds_step(true, false, 0, || panic!(), || panic!()), None);
    assert_eq!(scan_bounds_step(true, true, 1, || panic!(), || panic!()), None);
    assert_eq!(scan_bounds_step(true, true, 0, || false, || true), Some((false, true)));
    assert_eq!(scan_bounds_step(true, true, 0, || true, || false), Some((true, false)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == repeatable(valid_literal, system_literal),
))]
pub(crate) fn scan_replay(valid_literal: bool, system_literal: bool) -> bool {
    valid_literal && system_literal
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ReplaySource<T> {
    Projection { positional: bool, child: Option<T> },
    CandidateScan { valid_literal: bool, system_literal: bool },
    Rows { literal: bool },
    ArrowPages,
    Other,
}

/// Only projections may inherit replayability, and only from their own child.
/// Inspect row contents or scan bounds only for the corresponding source.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match op {
        Operator::Project { expressions } | Operator::Rename { expressions, .. } | Operator::Extend { expressions } =>
            call_requires(positional, (expressions,)),
        Operator::Scan { scan, source, .. } => call_requires(inspect, (scan, source)),
        Operator::Values { rows } => call_requires(literal, (rows,)),
        Operator::LiteralPages { pages } => call_requires(paged, (pages,)),
        _ => true,
    },
    ensures match op {
        Operator::Project { expressions } | Operator::Rename { expressions, .. } | Operator::Extend { expressions } =>
            match out {
                ReplaySource::Projection { positional: direct, child: input } =>
                    input == child && call_ensures(positional, (expressions,), direct),
                _ => false,
            },
        Operator::Scan { scan, source, .. } => match out {
            ReplaySource::CandidateScan { valid_literal, system_literal } =>
                call_ensures(inspect, (scan, source), Some((valid_literal, system_literal))),
            ReplaySource::Other => call_ensures(inspect, (scan, source), None::<(bool, bool)>),
            _ => false,
        },
        Operator::Values { rows } => match out {
            ReplaySource::Rows { literal: all } => call_ensures(literal, (rows,), all),
            _ => false,
        },
        Operator::LiteralPages { pages } => match out {
            ReplaySource::Rows { literal: all } => call_ensures(paged, (pages,), all),
            _ => false,
        },
        Operator::ArrowLiteralPages { .. } => out is ArrowPages,
        _ => out is Other,
    },
))]
pub(crate) fn replay_source_step<
    Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, Source, Path, Projections, Prefix,
    Binding, RowLimit, Join, Bound, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
    Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args, T,
    P: FnOnce(Projections) -> bool, S: FnOnce(ScanRef, Source) -> Option<(bool, bool)>,
    R: FnOnce(Rows) -> bool, L: FnOnce(Pages) -> bool,
>(
    op: Operator<
        Rows, Pages, Arrow, ExprRef, FieldRef, PageSize, Scope, ScanRef, Source, Path, Projections, Prefix,
        Binding, RowLimit, Join, Bound, Evidence, Arguments, Apply, OptionalField, Aggregates, Partition, Order,
        Windows, InputOrder, Set, Id, Endpoint, Dispatch, Args,
    >,
    child: Option<T>, positional: P, inspect: S, literal: R, paged: L,
) -> ReplaySource<T> {
    match op {
        Operator::Project { expressions } | Operator::Rename { expressions, .. } | Operator::Extend { expressions } =>
            ReplaySource::Projection { positional: positional(expressions), child },
        Operator::Scan { scan, source, .. } => match inspect(scan, source) {
            Some((valid_literal, system_literal)) => ReplaySource::CandidateScan { valid_literal, system_literal },
            None => ReplaySource::Other,
        },
        Operator::Values { rows } => ReplaySource::Rows { literal: literal(rows) },
        Operator::LiteralPages { pages } => ReplaySource::Rows { literal: paged(pages) },
        Operator::ArrowLiteralPages { .. } => ReplaySource::ArrowPages,
        Operator::List { .. } | Operator::ColumnTable { .. } | Operator::Ordinality { .. }
        | Operator::Let { .. } | Operator::Reference { .. } | Operator::Filter { .. }
        | Operator::Join { .. } | Operator::Apply { .. } | Operator::Mark { .. }
        | Operator::Aggregate { .. } | Operator::Window { .. } | Operator::Sort { .. }
        | Operator::SortLimit { .. } | Operator::Limit { .. } | Operator::Distinct
        | Operator::Set { .. } | Operator::Unnest { .. } | Operator::PatchGaps { .. }
        | Operator::Effect { .. } => ReplaySource::Other,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Replay<T> { Inspect(T), Answer(bool) }

/// A projection can only inherit replayability from a real child and without computing a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match source {
        ReplaySource::Projection { positional, child } => match child {
            Some(input) => if positional { Replay::Inspect(input) } else { Replay::Answer(false) },
            None => Replay::Answer(false),
        },
        ReplaySource::CandidateScan { valid_literal, system_literal } =>
            Replay::Answer(repeatable(valid_literal, system_literal)),
        ReplaySource::Rows { literal } => Replay::Answer(literal),
        ReplaySource::ArrowPages => Replay::Answer(true),
        ReplaySource::Other => Replay::Answer(false),
    },
))]
pub(crate) fn reread<T>(source: ReplaySource<T>) -> Replay<T> {
    match source {
        ReplaySource::Projection { positional: true, child: Some(input) } => Replay::Inspect(input),
        ReplaySource::Projection { .. } | ReplaySource::Other => Replay::Answer(false),
        ReplaySource::CandidateScan { valid_literal, system_literal } =>
            Replay::Answer(scan_replay(valid_literal, system_literal)),
        ReplaySource::Rows { literal } => Replay::Answer(literal),
        ReplaySource::ArrowPages => Replay::Answer(true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> arguments > 0,
))]
pub(crate) fn correlated_mark(arguments: usize) -> bool {
    arguments != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if arguments == 0 { "mark-join"@ } else { "apply-mark-join"@ },
))]
pub(crate) fn mark_name_step(arguments: usize) -> &'static str {
    if correlated_mark(arguments) { "apply-mark-join" } else { "mark-join" }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn computed_and_missing_inputs_cannot_be_replayed() {
        let project = |positional, child| reread(ReplaySource::Projection { positional, child });
        assert!(matches!(project(true, Some(7)), Replay::Inspect(7)));
        assert!(matches!(project(false, Some(7)), Replay::Answer(false)));
        assert!(matches!(project(true, None), Replay::Answer(false)));
        assert!(matches!(reread::<u32>(ReplaySource::Rows { literal: false }), Replay::Answer(false)));
    }

    #[test]
    fn the_first_order_key_follows_the_entire_partition_prefix() {
        assert_eq!(order_slot(2, 3), None);
        assert_eq!(order_slot(3, 3), Some(0));
        assert_eq!(order_slot(4, 3), Some(1));
        assert!(is_whole_sort(false, false));
        assert!(!is_whole_sort(true, false));
        assert!(!is_whole_sort(false, true));
    }

    #[test]
    fn top_k_requires_the_entire_numeric_order_and_a_replayable_input() {
        let a = WindowNumericOrderColumn { position: 4, float: true, descending: true, nulls_first: false };
        let b = WindowNumericOrderColumn { position: 0, float: false, descending: false, nulls_first: true };
        let order = WindowNumericOrder::Pair([a, b]);
        assert_eq!(numeric_order(0, None, None), None);
        assert_eq!(numeric_order(1, Some(a), None), Some(WindowNumericOrder::Single([a])));
        assert_eq!(numeric_order(2, Some(a), Some(b)), Some(order));
        assert_eq!(numeric_order(2, Some(a), None), None);
        assert_eq!(numeric_order(2, None, Some(b)), None);
        assert_eq!(numeric_order(3, Some(a), Some(b)), None);
        assert_eq!(replayable_limit(7, order, true), Some(WindowRowNumberLimit { count: 7, order }));
        assert_eq!(replayable_limit(7, order, false), None);
    }

    #[test]
    fn only_a_column_and_literal_form_a_number_test() {
        use Operand::{Bound, Column, Other};
        assert_eq!(row_number_key(Bound(-1), Column(7)), Some((false, 7, -1)));
        assert_eq!(row_number_key(Column(7), Bound(5)), Some((true, 7, 5)));
        assert_eq!(row_number_key(Column(7), Column(1)), None);
        assert_eq!(row_number_key(Bound(1), Other), None);
    }

    #[test]
    fn a_reopened_scan_never_recomputes_bounds_or_predicates() {
        assert!(scan_candidate(true, true, 0));
        assert!(!scan_candidate(false, true, 0));
        assert!(!scan_candidate(true, false, 0));
        assert!(!scan_candidate(true, true, 1));
        assert!(scan_replay(true, true));
        assert!(!scan_replay(true, false));
        assert!(!scan_replay(false, true));
    }

    #[test]
    fn binding_preserves_numeric_order_and_rejects_other_storage() {
        assert_eq!(numeric_kind(Storage::Other, 1, true, false), None);
        assert_eq!(numeric_kind(Storage::Float, 1, true, false), Some(WindowNumericOrderColumn {
            position: 1, float: true, descending: true, nulls_first: false,
        }));
        assert!(resolve_projection(false, true));
        assert!(resolve_projection(true, false));
        assert!(!resolve_projection(true, true));
    }
}
