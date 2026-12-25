//! What the disposal of one census member does next. Verus area `unfinished_drop`.
//!
//! A fence rebuild drops the databases of a lost ledger that an operator names. The lost ledger may have been the only place
//! that recorded a legal hold. So a member is first suspended, its holds are looked at again, and only an order over that
//! suspension drops it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the head of the member says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Seen {
    Born,
    Ended,
    /// It was never born, and its birth is closed for good.
    Retired,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MemberWork {
    /// Drop it under the order. The receipt of the Drop says what became of it.
    Drop,
    /// Suspend it, and wait for the order.
    Freeze,
    /// Its Drop was ordered, and only the same order learns whether that Drop ended it.
    AskOrder,
    /// Something else ended it.
    AlreadyEnded,
    RetiredUnborn,
}

/// `ordered`: a call before this one recorded the Drop of the member. `with_order`: this call brings an order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // Nobody loses a database without an order.
    out is Drop ==> with_order,
    // A living member is never settled as it is.
    seen is Born ==> out is Drop || out is Freeze,
    out is Freeze <==> seen is Born && !with_order,
    // An end that can be the work of this disposal is not told as the work of somebody else.
    out is AlreadyEnded ==> seen is Ended && !ordered,
    out is RetiredUnborn ==> seen is Retired,
    // An order that may have been carried out is finished under its own receipt.
    ordered && with_order ==> out is Drop,
    out is AskOrder <==> seen is Ended && ordered && !with_order,
))]
pub(super) fn member_work(ordered: bool, with_order: bool, seen: Seen) -> MemberWork {
    if ordered && with_order { return MemberWork::Drop; }
    match seen {
        Seen::Born => if with_order { MemberWork::Drop } else { MemberWork::Freeze },
        Seen::Ended => if ordered { MemberWork::AskOrder } else { MemberWork::AlreadyEnded },
        Seen::Retired => MemberWork::RetiredUnborn,
    }
}
