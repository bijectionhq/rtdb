//! Whether a principal may act, and which row an unanswered revocation left behind.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What reading back an unanswered create showed.
pub enum Found<T> {
    /// This create landed.
    Own(T),
    /// This create can no longer land. Another one took the key, if its row is there.
    Other(Option<T>),
    /// Nothing is settled.
    Open,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn acts(member: bool, revoked: bool) -> bool {
    member && !revoked
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> acts(member, revoked),
))]
pub(crate) fn may_act(member: bool, revoked: bool) -> bool {
    !revoked && member
}

/// The row that stands for good at the key. A revocation without one stays unsettled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match found {
        Found::Own(row) => Some(row),
        Found::Other(row) => row,
        Found::Open => None,
    }),
))]
pub(crate) fn settled_row<T>(found: Found<T>) -> Option<T> {
    match found {
        Found::Own(row) => Some(row),
        Found::Other(held) => held,
        Found::Open => None,
    }
}
