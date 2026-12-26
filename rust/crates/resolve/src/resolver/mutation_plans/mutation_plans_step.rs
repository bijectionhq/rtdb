//! Which plans are kept for later transactions, and which one makes way.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// How many plans are held once a new one is in.
pub open spec fn held_after(held: int, present: bool, evicted: bool) -> int {
    held + (if present { 0int } else { 1int }) - (if evicted { 1int } else { 0int })
}
}

/// Whether a statement is short enough to key its plan and its planning left no memory reserved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained_bytes == 0 && sql_bytes <= maximum),
))]
pub(crate) fn is_keyable(retained_bytes: usize, sql_bytes: usize, maximum: usize) -> bool {
    retained_bytes == 0 && sql_bytes <= maximum
}

/// Whether a plan may outlive its transaction. `literal` says whether the input of its rows holds literal pages, and a
/// statement that writes no rows has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> literal == Some(false),
))]
pub(crate) fn is_shareable(literal: Option<bool>) -> bool {
    match literal { Some(held) => !held, None => false }
}

/// The next instant of the clock of uses. The clock stops at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        clock < u64::MAX ==> out == clock + 1,
        clock == u64::MAX ==> out == clock,
))]
pub(crate) fn ticked(clock: u64) -> u64 {
    if clock < u64::MAX { clock + 1 } else { clock }
}

/// Whether a plan has to make way. One that takes the place of its own older self needs no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held >= maximum && !present),
))]
pub(crate) fn makes_way(held: usize, maximum: usize, present: bool) -> bool {
    held >= maximum && !present
}

/// Whether the plan last used at `one` makes way before that of `other`. Of two alike, neither does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> one < other,
))]
pub(crate) fn is_older(one: u64, other: u64) -> bool {
    one < other
}
