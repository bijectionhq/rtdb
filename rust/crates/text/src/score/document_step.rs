//! Document scoring routes and the scalar specialization of the inline tally.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{score_step, tally_step};

pub(crate) enum Plan<T> {
    Patterns(T),
    Single,
    Inline(usize),
    Vector,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn exact<T>(terms: usize) -> Plan<T> {
    if terms == 1 { Plan::Single }
    else if terms <= 8 { Plan::Inline(terms) }
    else { Plan::Vector }
}

pub(crate) open spec fn route<T>(expanded: Option<T>, terms: usize) -> Plan<T> {
    match expanded {
        Some(table) => Plan::Patterns(table),
        None => exact(terms),
    }
}

pub(crate) open spec fn updated(count: u32, operand: Option<usize>) -> u32 {
    if operand == Some(0usize) { score_step::counted(count) as u32 } else { count }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> width == 1,
))]
pub(crate) fn single(width: usize) -> bool {
    width == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width <= 8,
    ensures out == exact::<T>(width),
))]
pub(crate) fn inline_plan<T>(width: usize) -> Plan<T> {
    if single(width) { Plan::Single } else { Plan::Inline(width) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exact::<T>(terms),
))]
pub(crate) fn exact_plan<T>(terms: usize) -> Plan<T> {
    match tally_step::inline_width(terms) {
        Some(width) => inline_plan(width),
        None => Plan::Vector,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(expanded, terms),
))]
pub(crate) fn plan<T>(expanded: Option<T>, terms: usize) -> Plan<T> {
    match expanded {
        Some(table) => Plan::Patterns(table),
        None => exact_plan(terms),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> operand == Some(0usize),
))]
pub(crate) fn single_hit(operand: Option<usize>) -> bool {
    matches!(operand, Some(0))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == updated(count, operand),
))]
pub(crate) fn single_count(count: u32, operand: Option<usize>) -> u32 {
    if single_hit(operand) { score_step::increment(count) } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == count,
))]
pub(crate) fn single_frequencies(count: u32) -> [u32; 1] {
    [count]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == counts@.subrange(0, if width <= 8 { width as int } else { 8int }),
))]
pub(crate) fn active_counts(counts: &[u32; 8], width: usize) -> &[u32] {
    tally_step::frequencies(counts, tally_step::bounded_width(width))
}
