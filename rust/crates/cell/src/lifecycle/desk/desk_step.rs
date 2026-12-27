//! Whose pool and receipt an order names, where its receipt lies, and what it makes or rebuilds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The orders that make a database, attach one or take one back. Every other order acts on a database that stands.
#[derive(Clone, Copy)]
pub enum Order {
    Create,
    Fork,
    PrepareFork,
    Attach,
    Restore,
    Other,
}

/// The id that a receipt plans for what its order makes.
#[derive(Clone, Copy)]
pub enum Plan {
    /// The one that the request names.
    Named,
    /// A new one, for the fork that a restore keeps.
    Fresh,
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the order gives a database its first life or its name.
pub open spec fn makes(order: Order) -> bool {
    order is Create || order is Fork || order is PrepareFork || order is Attach
}

}

/// Whether a caller stands in the pool that an order acts in. `own` compares the pool of a pool's caller, and is `None` for an
/// operator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> own == Some(true),
))]
pub(super) fn in_own_pool(own: Option<bool>) -> bool {
    match own {
        Some(same) => same,
        None => false,
    }
}

/// Whether a caller may answer from a receipt. `own` says whether the receipt is the caller's, and is `None` without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> own == Some(false),
))]
pub(super) fn own_receipt(own: Option<bool>) -> bool {
    match own {
        Some(same) => same,
        None => true,
    }
}

/// Whether the receipt of an order lies with the birth of the database that the order names. Any other lies where the route
/// of its database leads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> order is Create || order is Attach,
        out ==> makes(order),
))]
pub(super) fn receipt_at_birth(order: Order) -> bool {
    match order {
        Order::Create | Order::Attach => true,
        Order::Fork | Order::PrepareFork | Order::Restore | Order::Other => false,
    }
}

/// Whether an order makes the state of a database again from an earlier cut of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> order is Fork || order is PrepareFork || order is Restore,
))]
pub(super) fn rebuilds_base(order: Order) -> bool {
    match order {
        Order::Fork | Order::PrepareFork | Order::Restore => true,
        Order::Create | Order::Attach | Order::Other => false,
    }
}

/// The id that the receipt of an order plans. `keeps` says whether a restore keeps what it replaces under a new name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Named <==> makes(order),
        out is Fresh <==> order is Restore && keeps,
))]
pub(super) fn plan(order: Order, keeps: bool) -> Plan {
    match order {
        Order::Create | Order::Fork | Order::PrepareFork | Order::Attach => Plan::Named,
        Order::Restore => if keeps { Plan::Fresh } else { Plan::Nothing },
        Order::Other => Plan::Nothing,
    }
}

/// The seconds of a history window in a fingerprint. An order that states none reads as zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stated matches Some(seconds) ==> out == seconds,
        stated is None ==> out == 0,
))]
pub(super) fn window_seconds(stated: Option<u64>) -> u64 {
    match stated {
        Some(seconds) => seconds,
        None => 0,
    }
}

/// The byte of a database's lineage policy in a fingerprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        immutable ==> out == 1,
        !immutable ==> out == 0,
))]
pub(super) fn lineage_policy_tag(immutable: bool) -> u8 {
    if immutable { 1 } else { 0 }
}

/// The byte of a founder in a fingerprint. `id_chosen` says whether the caller chose the id of a declared founder, and is
/// `None` for one that presents its reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == 0 <==> id_chosen == Some(false),
        out == 1 <==> id_chosen is None,
        out == 2 <==> id_chosen == Some(true),
))]
pub(super) fn founder_tag(id_chosen: Option<bool>) -> u8 {
    match id_chosen {
        Some(chosen) => if chosen { 2 } else { 0 },
        None => 1,
    }
}

/// Whether a pool balance may move a database. `head` says whether its head ended and whether it is quarantined, and is
/// `None` before the birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> head == Some((false, false)),
))]
pub(super) fn may_move(head: Option<(bool, bool)>) -> bool {
    match head {
        Some((ended, quarantined)) => !ended && !quarantined,
        None => false,
    }
}
