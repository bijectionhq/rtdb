//! Unit evidence admission, lookup and memory charges.
//! Mounted by `verification/verus/w13_c03_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Probe<U, F> {
    Answer(bool),
    Check(U, F),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ordinary(units: bool, put: bool) -> bool {
    units && put
}

pub open spec fn reads_attachment(put: bool, columns: usize) -> bool {
    columns == 1 && put
}

pub(super) open spec fn query<U, F>(first: Option<U>, filter: Option<F>) -> Probe<U, F> {
    match first {
        None => Probe::Answer(false),
        Some(unit) => match filter {
            None => Probe::Answer(true),
            Some(bytes) => Probe::Check(unit, bytes),
        },
    }
}
}

/// An empty request cannot hit, and a missing filter rules out no requested unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == query(first, filter)))]
pub(super) fn probe<U, F>(first: Option<U>, filter: Option<F>) -> Probe<U, F> {
    match (first, filter) {
        (None, _) => Probe::Answer(false),
        (Some(_), None) => Probe::Answer(true),
        (Some(unit), Some(bytes)) => Probe::Check(unit, bytes),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == ordinary(units, put),
))]
pub(crate) fn ordinary_posting(units: bool, put: bool) -> bool {
    put && units
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == reads_attachment(put, columns),
))]
pub(crate) fn read_attachment(put: bool, columns: usize) -> bool {
    put && columns == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (held >= needed),
))]
pub(crate) fn reservation_covers(held: usize, needed: usize) -> bool {
    held >= needed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= 2097152,
        out == if rounded <= 2097152 { rounded } else { 2097152usize },
))]
pub(crate) fn filter_charge(rounded: usize) -> usize {
    if rounded > 2097152 { 2097152 } else { rounded }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if stored as int + entries as int * 8 <= usize::MAX as int {
            stored as int + entries as int * 8
        } else { usize::MAX as int },
))]
pub(crate) fn recorded_bytes(stored: usize, entries: usize) -> usize {
    stored.saturating_add(entries.saturating_mul(8))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!filter && !set),
))]
pub(crate) fn no_evidence(filter: bool, set: bool) -> bool {
    !filter && !set
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (observed == Some(false)),
))]
pub(crate) fn definitely_absent(observed: Option<bool>) -> bool {
    match observed { Some(hit) => !hit, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (cardinality == 0),
))]
pub(crate) fn empty_filter(cardinality: u64) -> bool {
    cardinality == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (word | 1i32),
))]
pub(crate) fn probe_stride(word: i32) -> i32 {
    word | 1i32
}
