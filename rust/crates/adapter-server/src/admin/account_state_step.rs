//! Which state an operator orders for a member account of the cell. Verus area `account_state`.
//!
//! An account that is open gets node certificates, so a request that does not say Open never opens one.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ordered {
    Open,
    Closed,
}

/// `state` is the number of `CellAccountState` on the wire. `None` for no state and for a number that this build does not know.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(Ordered::Open) <==> state == 1,
        out == Some(Ordered::Closed) <==> state == 2,
))]
pub(super) fn ordered(state: i32) -> Option<Ordered> {
    match state {
        1 => Some(Ordered::Open),
        2 => Some(Ordered::Closed),
        _ => None,
    }
}
