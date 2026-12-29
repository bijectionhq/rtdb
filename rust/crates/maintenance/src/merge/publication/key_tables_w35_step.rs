//! Which outputs of a rewrite are published, in which form, and which of them takes the entries that no other one does.
//!
//! `verification/verus/w35_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The date of the primary output. A job that parts its rows by date has none, whatever its output slot records.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    preserves ==> out == recorded,
    !preserves ==> out is None,
))]
pub(super) fn primary_date<T>(preserves: bool, recorded: Option<T>) -> Option<T> {
    if preserves { recorded } else { None }
}

/// Whether an output is published. Only a job that takes rows away leaves out a file, and only one without a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (drops_empty && empty)))]
pub(super) fn is_published(drops_empty: bool, empty: bool) -> bool {
    !(drops_empty && empty)
}

/// The form that an output takes where its chosen one cannot hold a value. A graduation has no use but the chosen form.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    graduates ==> out == chosen,
    !graduates ==> out == warm,
))]
pub(super) fn fallback_form<T>(graduates: bool, chosen: T, warm: T) -> T {
    if graduates { chosen } else { warm }
}

/// The output that takes the entries whose writing event no output holds. Without a primary output nothing is carried.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    carries ==> out == primary,
    !carries ==> out is None,
))]
pub(super) fn carry_target(primary: Option<usize>, carries: bool) -> Option<usize> {
    if carries { primary } else { None }
}
