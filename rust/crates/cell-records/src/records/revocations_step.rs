//! Whether a principal may act, and which row an unanswered revocation left behind.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What reading back an unanswered create showed.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
// lean-link: principal_revocations = RTDB.Cell.PrincipalRevocations.mayAct
pub open spec fn acts(member: bool, revoked: bool) -> bool {
    member && !revoked
}

// lean-link: principal_revocations = RTDB.Cell.PrincipalRevocations.completePage
pub open spec fn complete_page_spec(unreadable: u64, missing_names: bool, prefixes: usize) -> bool {
    unreadable == 0 && !missing_names && prefixes == 0
}

// lean-link: principal_revocations = RTDB.Cell.PrincipalRevocations.identified
pub open spec fn identified_row_spec(identity: u128, same_cell: bool) -> bool {
    0 < identity && same_cell
}
}

/// An incomplete page cannot establish that a principal is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == complete_page_spec(unreadable, missing_names, prefixes),
))]
pub(crate) fn complete_page(unreadable: u64, missing_names: bool, prefixes: usize) -> bool {
    !(missing_names || unreadable != 0 || prefixes != 0)
}

/// Only an identified row in this cell can be checked against its principal key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> identified_row_spec(identity, same_cell),
        out matches Some(held) ==> held == row,
))]
pub(crate) fn identified_row<T>(identity: u128, same_cell: bool, row: T) -> Option<T> {
    if same_cell && identity != 0 { Some(row) } else { None }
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
