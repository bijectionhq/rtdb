//! Whether the chain that a node brought with a birth or an attach admits that order. Verus area `placed_caller`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The actor that the node names, against the member key of the chain.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
