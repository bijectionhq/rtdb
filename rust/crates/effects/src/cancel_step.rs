//! Cancellation budgets and the exhaustive sequence of drop points.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn remaining(left: usize) -> int {
    if left > 0 { left - 1 } else { 0 }
}

pub(crate) open spec fn successor(waits: usize) -> int {
    if waits < usize::MAX { waits + 1 } else { waits as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == 0),
))]
pub(super) fn drop_now(left: usize) -> bool {
    left == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remaining(left),
))]
pub(super) fn after_wait(left: usize) -> usize {
    if left == 0 { 0 } else { left - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == remaining(left), out.1 == (left <= 1),
))]
pub(super) fn pending(left: usize) -> (usize, bool) {
    let next = after_wait(left);
    (next, drop_now(next))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
pub(super) fn first_cut() -> usize {
    0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remaining(waits),
))]
pub(super) fn wait_count(waits: usize) -> usize {
    after_wait(waits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (waits < limit),
))]
pub(super) fn below_limit(waits: usize, limit: usize) -> bool {
    waits < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == successor(waits),
))]
pub(super) fn next_cut(waits: usize) -> usize {
    if waits == usize::MAX { waits } else { waits + 1 }
}

/// How one run of the work ended.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Cut<T> {
    /// It was dropped where it waited.
    Dropped,
    Ended(T),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Cut<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self is Ended,
        out matches Some(answer) ==> self == Cut::Ended(answer),
    ))]
    pub fn ended(self) -> Option<T> {
        match self {
            Self::Dropped => None,
            Self::Ended(answer) => Some(answer),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> *self is Ended,
        out matches Some(count) ==> count == remaining(waits),
    ))]
    pub(super) fn completed(&self, waits: usize) -> Option<usize> {
        match self {
            Self::Dropped => None,
            Self::Ended(_) => Some(wait_count(waits)),
        }
    }
}
