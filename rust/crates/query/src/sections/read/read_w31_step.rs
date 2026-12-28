//! Where the page after a spatial join begins, and which group and boundary a total reads.
//!
//! `verification/verus/w31_c06_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The left fact at which the next page of a join begins, where this one stopped at `at`.
pub open spec fn resumed_at(dense: bool, at: usize) -> int {
    if dense || at == usize::MAX { at as int } else { at + 1 }
}
}

/// The left fact at which the next page begins. One whose right side has more is read again, and one that is complete is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == resumed_at(dense, at)))]
pub(super) fn next_left(dense: bool, at: usize) -> usize {
    if dense {
        at
    } else if at < usize::MAX {
        at + 1
    } else {
        usize::MAX
    }
}

/// The next page keeps the exact pending probe and revisits that left fact.
/// Only a completed probe advances to the following fact.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 == pending,
    out.0 as int == resumed_at(pending is Some, at),
))]
pub(super) fn stopped_probe_step<T>(at: usize, pending: Option<T>) -> (usize, Option<T>) {
    (next_left(pending.is_some(), at), pending)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_pending_cursor_stays_on_its_fact() {
    assert_eq!(stopped_probe_step(4, Some(7)), (4, Some(7)));
    assert_eq!(stopped_probe_step::<u32>(4, None), (5, None));
    assert_eq!(stopped_probe_step::<u32>(usize::MAX, None), (usize::MAX, None));
}

/// The boundary at which a total has to be read again. A total at a fixed valid time has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moving ==> out == next,
    !moving ==> out is None,
))]
pub(super) fn moving_boundary<T>(moving: bool, next: Option<T>) -> Option<T> {
    if moving { next } else { None }
}

/// A moving total must also admit versions that enter its window later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moving ==> out == all,
    !moving ==> out == selected,
))]
pub(super) fn total_span<T>(moving: bool, selected: T, all: T) -> T {
    if moving { all } else { selected }
}

#[cfg(test)]
#[test]
fn only_moving_totals_look_beyond_the_selected_window() {
    assert_eq!(total_span(true, 5..6, 0..10), 0..10);
    assert_eq!(total_span(false, 5..6, 0..10), 5..6);
}

/// Whether a total reads its group. `admitted` says it of the label in the group key, and is absent where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted != Some(false)))]
pub(super) fn reads_group(admitted: Option<bool>) -> bool {
    match admitted {
        Some(admitted) => admitted,
        None => true,
    }
}
