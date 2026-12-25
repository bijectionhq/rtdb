//! Whether the chain that a node brought with a birth or an attach admits that order, and which pools the order may use. Verus
//! area `placed_caller`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The actor that the node names, against the member key of the chain.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Actor {
    Key { same: bool },
    /// An account that proved itself to the node. No signature of it reaches Control.
    Account,
    AnotherCell,
}

/// What the verified chain says of the order.
#[derive(Clone, Copy)]
pub struct Shown {
    pub actor: Actor,
    /// The order's receipt is of the member and the actor.
    pub receipt: bool,
    /// The grant orders this verb over what it covers.
    pub ordered: bool,
    /// The grant covers the database to be born, or the parent of the fork.
    pub database: bool,
    /// The grant binds the name of the order.
    pub name: bool,
    /// The audience of the order admits the actor.
    pub audience: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlacedStep {
    Admitted,
    AnotherCaller,
    NotGranted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admitted == (shown.receipt && (shown.actor is Account || shown.actor == Actor::Key { same: true })
            && shown.ordered && shown.database && shown.name && shown.audience),
        out is AnotherCaller == !(shown.receipt && (shown.actor is Account || shown.actor == Actor::Key { same: true })),
))]
pub fn placed_step(shown: Shown) -> PlacedStep {
    match shown.actor {
        Actor::Key { same: false } | Actor::AnotherCell => return PlacedStep::AnotherCaller,
        Actor::Key { same: true } | Actor::Account => {}
    }
    if !shown.receipt {
        return PlacedStep::AnotherCaller;
    }
    if shown.ordered && shown.database && shown.name && shown.audience { PlacedStep::Admitted } else { PlacedStep::NotGranted }
}

/// What the membership of a pool says of its room.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Room {
    Free,
    /// It has a live node that is not draining, and not enough free capacity.
    Full,
    NoNode,
}

/// Whether Control may put the database of an order into a pool. `covered`: the pool ceiling of the caller's chain admits it.
/// `holds_range`: the database is a range of its parent that was forked in this very pool, the only one that the chain covers.
/// Its data is there already, so the attach adds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (covered && (room is Free || (room is Full && holds_range))),
))]
pub fn may_bear(covered: bool, room: Room, holds_range: bool) -> bool {
    covered && match room {
        Room::Free => true,
        Room::Full => holds_range,
        Room::NoNode => false,
    }
}

/// Whether a repeat of an order goes on in the pool that an earlier attempt of it reserved. `recorded`: that attempt took effect,
/// and the repeat only answers it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (recorded || covered)))]
pub fn goes_on(recorded: bool, covered: bool) -> bool {
    recorded || covered
}
