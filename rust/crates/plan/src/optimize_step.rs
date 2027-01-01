//! Selection movement, row estimates and stable greedy join planning.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::binary_op::BinaryOp;
pub use crate::join_evidence::{JoinBuildReason, JoinPlanEvidence};
use rtdb_storage_encoding::logical::ScalarType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Mark candidates must be separated even when decorrelation is disabled.
/// The dependent pass already separates join conditions.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Preparation {
    Marks { decorrelate: bool },
    Applies,
    Conditions,
    Unchanged,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    flags.0 ==> out == (Preparation::Marks { decorrelate }),
    out is Marks <==> flags.0,
    out is Applies <==> (!flags.0 && decorrelate && flags.1),
    out is Conditions <==> (!flags.0 && decorrelate && !flags.1 && flags.2),
    out is Unchanged <==> (!flags.0 && (!decorrelate || (!flags.1 && !flags.2))),
))]
pub(super) fn preparation_step(flags: (bool, bool, bool), decorrelate: bool) -> Preparation {
    let (mark, apply, condition) = flags;
    if mark { Preparation::Marks { decorrelate } }
    else if !decorrelate { Preparation::Unchanged }
    else if apply { Preparation::Applies }
    else if condition { Preparation::Conditions }
    else { Preparation::Unchanged }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn marks_take_priority_and_only_decorrelation_needs_the_other_passes() {
    use Preparation::*;
    for decorrelate in [false, true] {
        assert_eq!(preparation_step((true, true, true), decorrelate), Marks { decorrelate });
        assert_eq!(preparation_step((false, false, false), decorrelate), Unchanged);
    }
    assert_eq!(preparation_step((false, true, true), false), Unchanged);
    assert_eq!(preparation_step((false, true, true), true), Applies);
    assert_eq!(preparation_step((false, false, true), true), Conditions);
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn explains(reason: JoinBuildReason, build: Option<u64>, probe: Option<u64>) -> bool {
    match reason {
        JoinBuildReason::SmallerInput => build is Some && probe is Some && build->0 < probe->0,
        JoinBuildReason::KnownInput => build is Some && probe is None,
        JoinBuildReason::StableTie => build is Some && build == probe,
        JoinBuildReason::UnknownInputs => build is None && probe is None,
        JoinBuildReason::ExistingOrder => probe is Some && (build is None || build->0 > probe->0),
    }
}

pub open spec fn preferred(left: Option<u64>, right: Option<u64>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => a <= b,
        (None, Some(_)) => false,
        (_, None) => true,
    }
}

pub open spec fn rank_of(rows: Option<u64>) -> (bool, u64) {
    match rows {
        Some(n) => (false, n),
        None => (true, 0),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rank_of(rows),
))]
pub(crate) fn input_rank(rows: Option<u64>) -> (bool, u64) {
    match rows {
        None => (true, 0),
        Some(n) => (false, n),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!direct || preferred(left, right)),
))]
pub(crate) fn build_left(direct: bool, left: Option<u64>, right: Option<u64>) -> bool {
    if !direct {
        return true;
    }
    match (left, right) {
        (Some(a), Some(b)) => a <= b,
        (Some(_), None) | (None, None) => true,
        (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left_first { (left, right) } else { (right, left) },
))]
pub(crate) fn order_pair<T>(left_first: bool, left: T, right: T) -> (T, T) {
    if left_first { (left, right) } else { (right, left) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (estimated && inner),
))]
pub(crate) fn record_evidence(estimated: bool, inner: bool) -> bool {
    estimated && inner
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures explains(out, build_rows, probe_rows),
))]
fn build_reason(build_rows: Option<u64>, probe_rows: Option<u64>) -> JoinBuildReason {
    match (build_rows, probe_rows) {
        (Some(build), Some(probe)) if build < probe => JoinBuildReason::SmallerInput,
        (Some(build), Some(probe)) if build == probe => JoinBuildReason::StableTie,
        (Some(_), None) => JoinBuildReason::KnownInput,
        (None, None) => JoinBuildReason::UnknownInputs,
        (None, Some(_)) | (Some(_), Some(_)) => JoinBuildReason::ExistingOrder,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (estimated && inner),
        out is Some ==> {
            let e = out->0;
            &&& e.build_left == (!direct || preferred(left, right))
            &&& e.build_rows == (if e.build_left { left } else { right })
            &&& e.probe_rows == (if e.build_left { right } else { left })
            &&& explains(e.reason, e.build_rows, e.probe_rows)
            &&& (direct ==> !(e.reason is ExistingOrder))
        },
))]
pub(crate) fn join_evidence(
    estimated: bool, inner: bool, direct: bool, left: Option<u64>, right: Option<u64>,
) -> Option<JoinPlanEvidence> {
    if !record_evidence(estimated, inner) { return None; }
    let build_left = build_left(direct, left, right);
    let (build_rows, probe_rows) = order_pair(build_left, left, right);
    let reason = build_reason(build_rows, probe_rows);
    Some(JoinPlanEvidence { build_left, build_rows, probe_rows, reason })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!(parent && child)),
))]
pub(crate) fn outer_join_run(parent: bool, child: bool) -> bool {
    !(parent && child)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (outermost && reorderable),
))]
pub(crate) fn order_run(outermost: bool, reorderable: bool) -> bool {
    outermost && reorderable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (upper_decides && !lower_decides),
))]
pub(crate) fn selection_passes(upper_decides: bool, lower_decides: bool) -> bool {
    upper_decides && !lower_decides
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if total + rows <= u64::MAX { (total + rows) as u64 } else { u64::MAX },
))]
pub(crate) fn literal_total(total: u64, rows: u64) -> u64 {
    total.saturating_add(rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if empty { Some(0u64) } else { rows },
))]
pub(crate) fn scan_estimate(empty: bool, rows: Option<u64>) -> Option<u64> {
    if empty { Some(0) } else { rows }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FilterOperand<T> { Column(T), Constant, Other }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Selectivity<T> { Equality(T), Half, All }

/// Only an equality against a constant needs a distinct-value sketch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (left, right) {
        (FilterOperand::Column(id), FilterOperand::Constant)
        | (FilterOperand::Constant, FilterOperand::Column(id)) => match op {
            BinaryOp::Eq => Selectivity::Equality(id),
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => Selectivity::Half,
            _ => Selectivity::All,
        },
        _ => Selectivity::All,
    },
))]
pub(crate) fn selectivity<T>(op: BinaryOp, left: FilterOperand<T>, right: FilterOperand<T>) -> Selectivity<T> {
    use FilterOperand::{Column, Constant};
    let id = match (left, right) {
        (Column(id), Constant) | (Constant, Column(id)) => id,
        _ => return Selectivity::All,
    };
    match op {
        BinaryOp::Eq => Selectivity::Equality(id),
        BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => Selectivity::Half,
        _ => Selectivity::All,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1,
        match distinct {
            None => out == 4,
            Some(n) => out == if n == 0 { 1u64 } else { n },
        },
))]
pub(crate) fn equality_divisor(distinct: Option<u64>) -> u64 {
    match distinct {
        None => 4,
        Some(0) => 1,
        Some(n) => n,
    }
}

/// A computed operand invalidates the estimate. Only a known null contributes zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match known_null { None => None, Some(true) => Some(0u64), Some(false) => Some(1u64) },
))]
pub(crate) fn membership_choice(known_null: Option<bool>) -> Option<u64> {
    match known_null {
        None => None,
        Some(null) => Some(if null { 0 } else { 1 }),
    }
}

/// One distinct-count sketch can cover only alternatives on the same column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if id != next { None } else if total + count <= u64::MAX {
        Some((total + count) as u64)
    } else { Some(u64::MAX) },
))]
pub(crate) fn membership_total(id: u32, next: u32, total: u64, count: u64) -> Option<u64> {
    if id != next { return None; }
    Some(literal_total(total, count))
}

/// The leaf after removing at most one nullable wrapper.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum KeyType<'a> { Null, Scalar(&'a ScalarType), Other }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn comparable_key(key: KeyType<'_>) -> bool {
    match key {
        KeyType::Null => true,
        KeyType::Scalar(t) => (*t) is I8 || (*t) is I16 || (*t) is I32 || (*t) is I64
            || (*t) is F32 || (*t) is F64 || (*t) is Bool || (*t) is Utf8 || (*t) is Uuid,
        KeyType::Other => false,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> comparable_key(key)))]
fn direct_join_key(key: KeyType<'_>) -> bool {
    matches!(key, KeyType::Null | KeyType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32
        | ScalarType::I64 | ScalarType::F32 | ScalarType::F64 | ScalarType::Bool | ScalarType::Utf8 | ScalarType::Uuid))
}

/// Preserve the written order until the two schemas establish which input owns each key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (op is Eq && comparable_key(left.1) && comparable_key(right.1)),
    out is Some ==> out->0 == (left.0, right.0),
))]
pub(super) fn direct_pair<T>(op: BinaryOp, left: (T, KeyType<'_>), right: (T, KeyType<'_>)) -> Option<(T, T)> {
    if matches!(op, BinaryOp::Eq) && direct_join_key(left.1) && direct_join_key(right.1) {
        Some((left.0, right.0))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (key matches KeyType::Scalar(t) && (*t) is I64),
))]
pub(super) fn is_i64_key(key: KeyType<'_>) -> bool {
    matches!(key, KeyType::Scalar(ScalarType::I64))
}

/// A direct copy can supply exact literal keys only across two type-preserving edges.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_output && same_input { Some(id) } else { None },
))]
pub(super) fn copied_key<T>(id: T, same_output: bool, same_input: bool) -> Option<T> {
    if same_output && same_input { Some(id) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((a_left && b_right) || (b_left && a_right)),
))]
pub(crate) fn opposing_keys(a_left: bool, b_right: bool, b_left: bool, a_right: bool) -> bool {
    (a_left && b_right) || (b_left && a_right)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
const LITERAL_ROWS: usize = 16;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows <= 16),
))]
fn small_literal(rows: usize) -> bool {
    rows <= LITERAL_ROWS
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LiteralCell { Integer(i64), Null, Other }

pub(super) type LiteralKeys = [Option<i64>; LITERAL_ROWS];

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn literal_cell(key: Option<i64>) -> LiteralCell {
    match key {
        Some(n) => LiteralCell::Integer(n),
        None => LiteralCell::Null,
    }
}

/// Each occurrence on the right contributes once to a non-null left key.
pub(super) open spec fn frequency(keys: Seq<Option<i64>>, key: i64, end: nat) -> nat
    decreases end,
{
    if end == 0 { 0 }
    else { frequency(keys, key, (end - 1) as nat) + if keys[end - 1] == Some(key) { 1nat } else { 0nat } }
}

pub(super) open spec fn joined_prefix(left: Seq<Option<i64>>, right: Seq<Option<i64>>, end: nat) -> nat
    decreases end,
{
    if end == 0 { 0 }
    else {
        joined_prefix(left, right, (end - 1) as nat) + match left[end - 1] {
            Some(key) => frequency(right, key, right.len()),
            None => 0nat,
        }
    }
}
}

/// Unused slots act like SQL nulls. A missing or computed cell invalidates the entire estimate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < rows@.len() ==> read.requires((&rows@[i],)),
    ensures
        out matches Some(keys) ==> {
            &&& rows@.len() <= 16
            &&& forall|i: int| 0 <= i < rows@.len() ==> read.ensures((&rows@[i],), literal_cell(#[trigger] keys@[i]))
            &&& forall|i: int| rows@.len() <= i < 16 ==> keys@[i] == None
        },
        out is None ==> rows@.len() > 16 || exists|i: int| 0 <= i < rows@.len()
            && #[trigger] read.ensures((&rows@[i],), LiteralCell::Other),
))]
pub(super) fn literal_keys<T>(rows: &[T], read: impl Fn(&T) -> LiteralCell) -> Option<LiteralKeys> {
    if !small_literal(rows.len()) { return None; }
    let mut keys = [None::<i64>; LITERAL_ROWS];
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len() <= 16,
            forall|i: int| 0 <= i < rows@.len() ==> read.requires((&rows@[i],)),
            forall|i: int| 0 <= i < at ==> read.ensures((&rows@[i],), literal_cell(#[trigger] keys@[i])),
            forall|i: int| at <= i < 16 ==> keys@[i] == None,
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        match read(&rows[at]) {
            LiteralCell::Integer(n) => keys[at] = Some(n),
            LiteralCell::Null => {}
            LiteralCell::Other => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(read.ensures((&rows@[at as int],), LiteralCell::Other)); }
                return None;
            }
        }
        at += 1;
    }
    Some(keys)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == frequency(keys@, key, keys@.len()),
    out <= 16,
))]
fn occurrences(keys: &LiteralKeys, key: i64) -> u64 {
    let mut at = 0;
    let mut hits = 0u64;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            hits <= at <= 16,
            hits == frequency(keys@, key, at as nat),
        decreases 16 - at,
    ))]
    while at < LITERAL_ROWS {
        #[cfg(verus_keep_ghost)]
        proof! { reveal_with_fuel(frequency, 2); }
        if let Some(other) = keys[at] {
            if other == key { hits += 1; }
        }
        at += 1;
    }
    hits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == joined_prefix(left@, right@, left@.len()),
    out <= 256,
))]
pub(super) fn literal_pairs(left: &LiteralKeys, right: &LiteralKeys) -> u64 {
    let mut at = 0;
    let mut pairs = 0u64;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16,
            pairs <= at * 16,
            pairs == joined_prefix(left@, right@, at as nat),
        decreases 16 - at,
    ))]
    while at < LITERAL_ROWS {
        #[cfg(verus_keep_ghost)]
        proof! { reveal_with_fuel(joined_prefix, 2); }
        if let Some(key) = left[at] {
            pairs += occurrences(right, key);
        }
        at += 1;
    }
    pairs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (leaves >= 3),
))]
pub(crate) fn reorder_without_stats(leaves: usize) -> bool {
    leaves >= 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unknown || (!consider_builds && sorted)),
))]
pub(crate) fn keep_order(unknown: bool, consider_builds: bool, sorted: bool) -> bool {
    unknown || (!consider_builds && sorted)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (planned && candidate && covered),
))]
pub(crate) fn joins_sides(planned: bool, candidate: bool, covered: bool) -> bool {
    planned && candidate && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty && covered),
))]
pub(crate) fn consume_condition(empty: bool, covered: bool) -> bool {
    !empty && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (0 <= value <= i64::MAX),
    out matches Some(rows) ==> rows == value,
))]
pub(super) fn fetch_count(value: i128) -> Option<u64> {
    if value >= 0 && value <= i64::MAX as i128 { Some(value as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (upper.0 < lower.0 || (upper.0 == lower.0 && upper.1 < lower.1)),
))]
pub(super) fn cheaper_selection(upper: (usize, usize), lower: (usize, usize)) -> bool {
    if upper.0 == lower.0 { upper.1 < lower.1 } else { upper.0 < lower.0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !same_pointer ==> call_requires(equal, ()),
    ensures
        same_pointer ==> out,
        !same_pointer ==> call_ensures(equal, (), out),
))]
pub(super) fn converged<F: FnOnce() -> bool>(same_pointer: bool, equal: F) -> bool {
    if same_pointer { true } else { equal() }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Stacked { Keep, Merge, Swap }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !blocked ==> call_requires(precedes, ()),
    ensures
        out is Keep <==> blocked,
        !blocked ==> call_ensures(precedes, (), out is Swap),
))]
pub(super) fn stacked<F: FnOnce() -> bool>(blocked: bool, precedes: F) -> Stacked {
    if blocked { return Stacked::Keep; }
    if precedes() { Stacked::Swap } else { Stacked::Merge }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first is None ==> call_requires(next, ()),
    ensures
        first is Some ==> out == Ok(first),
        first is None ==> call_ensures(next, (), out),
))]
pub(crate) fn prefer_rewrite<T, E, F: FnOnce() -> Result<Option<T>, E>>(first: Option<T>, next: F) -> Result<Option<T>, E> {
    match first {
        Some(found) => Ok(Some(found)),
        None => next(),
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum JoinFinish<T, C> { Cross(T), Inner(T, C), Filter(C), Done }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum InputPlan<T> { Skip, Unranked, Estimate(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (crossed, condition) {
        (Some(left), Some(test)) => JoinFinish::Inner(left, test),
        (Some(left), None) => JoinFinish::Cross(left),
        (None, Some(test)) => JoinFinish::Filter(test),
        (None, None) => JoinFinish::Done,
    },
))]
pub(super) fn finish_join<T, C>(crossed: Option<T>, condition: Option<C>) -> JoinFinish<T, C> {
    match (crossed, condition) {
        (Some(left), Some(test)) => JoinFinish::Inner(left, test),
        (Some(left), None) => JoinFinish::Cross(left),
        (None, Some(test)) => JoinFinish::Filter(test),
        (None, None) => JoinFinish::Done,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if has_left { left } else { right },
))]
pub(super) fn origin_input<T>(has_left: bool, left: T, right: T) -> T {
    if has_left { left } else { right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == right,
    out.1 == left,
))]
pub(super) fn condition_push<T>(left: T, right: T) -> (T, T) {
    (right, left)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match stats {
        Some(source) => InputPlan::Estimate(source),
        None => if leaves >= 3 { InputPlan::Unranked } else { InputPlan::Skip },
    },
))]
pub(super) fn input_plan<T>(leaves: usize, stats: Option<T>) -> InputPlan<T> {
    match stats {
        Some(source) => InputPlan::Estimate(source),
        None if reorder_without_stats(leaves) => InputPlan::Unranked,
        None => InputPlan::Skip,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn membership_counts_saturate_only_within_one_column() {
    assert_eq!(membership_total(1, 1, u64::MAX, 1), Some(u64::MAX));
    assert_eq!(membership_total(1, 2, u64::MAX, 1), None);
    assert_eq!(membership_choice(None), None);
    assert_eq!(membership_choice(Some(true)), Some(0));
    assert_eq!(membership_choice(Some(false)), Some(1));
}
