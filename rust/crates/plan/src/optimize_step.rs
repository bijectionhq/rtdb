//! Selection movement, row estimates and stable greedy join planning.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::binary_op::BinaryOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the physical planner chose a join build input.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JoinBuildReason { SmallerInput, KnownInput, StableTie, UnknownInputs, ExistingOrder }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct JoinPlanEvidence {
    pub build_left: bool,
    pub build_rows: Option<u64>,
    pub probe_rows: Option<u64>,
    pub reason: JoinBuildReason,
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((a_left && b_right) || (b_left && a_right)),
))]
pub(crate) fn opposing_keys(a_left: bool, b_right: bool, b_left: bool, a_right: bool) -> bool {
    (a_left && b_right) || (b_left && a_right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows <= 16),
))]
pub(crate) fn small_literal(rows: usize) -> bool {
    rows <= 16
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
