//! Source coordinates and run accounting for nullable column spans.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_charge = RTDB.Read.ColumnCharge.spanRow
pub(super) open spec fn span_row_spec(source: Option<usize>, place: nat) -> nat {
    match source {
        Some(first) => place + (first as nat),
        None => 0,
    }
}

pub(super) open spec fn offset(source: Option<usize>, place: int) -> int {
    match source { None => 0, Some(first) => first + place }
}

pub(super) open spec fn inside(reaches: bool, source: Option<usize>) -> bool {
    reaches && source is Some
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset(source, place as int) <= usize::MAX,
    ensures out == offset(source, place as int), out == span_row_spec(source, place as nat),
))]
pub(super) fn source_row(source: Option<usize>, place: usize) -> usize {
    match source {
        None => 0,
        Some(first) => first + place,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (inside(reaches, source)),
))]
pub(super) fn covered(reaches: bool, source: Option<usize>) -> bool {
    reaches && source.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start < end),
))]
pub(super) fn visits_run(start: usize, end: usize) -> bool {
    start < end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (end <= length),
))]
pub(super) fn arrow_fits(end: usize, length: usize) -> bool {
    end <= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (typed && same),
))]
pub(super) fn compatible_layout(typed: bool, same: bool) -> bool {
    typed && same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires vectors + null_runs <= usize::MAX,
    ensures out == vectors + null_runs,
))]
pub(super) fn run_count(vectors: usize, null_runs: usize) -> usize {
    vectors + null_runs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures if count == 0 { out is None } else { out == Some((count - 1) as usize) },
))]
pub(super) fn last_run(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(count - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match custody { Some(owner) => owner, None => batch },
))]
pub(super) fn source_owner<T>(custody: Option<T>, batch: T) -> T {
    match custody {
        Some(owner) => owner,
        None => batch,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if is_null { None } else { Some(source) },
))]
pub(super) fn lendable<T>(is_null: bool, source: T) -> Option<T> {
    if is_null { None } else { Some(source) }
}
