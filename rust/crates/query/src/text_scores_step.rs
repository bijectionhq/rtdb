//! Exact binding and probe selection for the common single-scorer maps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Lookup { Empty, Only, Many }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound(column: u32, requested: u32, same_analyzer: bool) -> bool {
    column == requested && same_analyzer
}

pub open spec fn selected<T>(hit: bool, value: T) -> Option<T> {
    if hit { Some(value) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (entries == 1),
))]
pub(super) fn singleton(entries: usize) -> bool {
    entries == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if entries == 0 { Lookup::Empty } else if entries == 1 { Lookup::Only } else { Lookup::Many },
))]
pub(super) fn lookup(entries: usize) -> Lookup {
    if entries == 0 { Lookup::Empty } else if singleton(entries) { Lookup::Only } else { Lookup::Many }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (column == requested),
))]
pub(super) fn same_column(column: u32, requested: u32) -> bool {
    column == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(column, requested, same_analyzer),
))]
pub(super) fn binding_matches(column: u32, requested: u32, same_analyzer: bool) -> bool {
    same_column(column, requested) && same_analyzer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (stored@ == requested@),
))]
pub(super) fn same_probe(stored: &str, requested: &str) -> bool {
    stored == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(hit, value),
))]
pub(super) fn select<T>(hit: bool, value: T) -> Option<T> {
    if hit { return Some(value); }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(bound(column, requested, same_analyzer), probes),
))]
pub(super) fn binding<T>(column: u32, requested: u32, same_analyzer: bool, probes: T) -> Option<T> {
    select(binding_matches(column, requested, same_analyzer), probes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(stored@ == requested@, scorer),
))]
pub(super) fn probe<T>(stored: &str, requested: &str, scorer: T) -> Option<T> {
    select(same_probe(stored, requested), scorer)
}
