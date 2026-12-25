//! Whether a caller stands where a lifecycle order needs it to stand. Verus area `desk_caller`.
//!
//! The desk writes a receipt and dispatches an act only for a caller that this step holds.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one order needs of its caller.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Stand {
    /// The order acts in one pool, and `in_pool` says that it is the pool of the caller.
    Pool { in_pool: bool },
    /// Only an operator of the cell may give the order.
    Control,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CallerStep {
    Held,
    /// The retry key belongs to another principal.
    AnotherReceipt,
    AnotherPool,
    ControlOnly,
}

/// `control` says that the caller is an operator of the cell, and `own_receipt` that the order has no retry key or one of the
/// caller's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Held == (own_receipt && (control || stand == (Stand::Pool { in_pool: true }))),
        out is AnotherReceipt == !own_receipt,
        out is AnotherPool == (own_receipt && !control && stand == (Stand::Pool { in_pool: false })),
))]
pub(crate) fn caller_step(control: bool, own_receipt: bool, stand: Stand) -> CallerStep {
    if !own_receipt {
        return CallerStep::AnotherReceipt;
    }
    if control {
        return CallerStep::Held;
    }
    match stand {
        Stand::Control => CallerStep::ControlOnly,
        Stand::Pool { in_pool } => if in_pool { CallerStep::Held } else { CallerStep::AnotherPool },
    }
}
