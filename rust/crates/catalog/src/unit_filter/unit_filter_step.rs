//! Unit evidence admission, lookup and memory charges.
//! Mounted by `verification/verus/w13_c03_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tagged(retention_hold: bool, held: bool) -> bool {
    retention_hold || held
}

pub open spec fn ordinary(units: bool, held: bool, put: bool) -> bool {
    units && !held && put
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == tagged(retention_hold, held_postings),
))]
pub(crate) fn needs_tag(retention_hold: bool, held_postings: bool) -> bool {
    retention_hold || held_postings
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == ordinary(units, held, put),
))]
pub(crate) fn ordinary_posting(units: bool, held: bool, put: bool) -> bool {
    put && units && !held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (put && columns == 1),
))]
pub(crate) fn read_attachment(put: bool, columns: usize) -> bool {
    put && columns == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (retention_hold && put),
))]
pub(crate) fn read_source(retention_hold: bool, put: bool) -> bool {
    retention_hold && put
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
