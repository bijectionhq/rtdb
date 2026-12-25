//! Whether a node takes one more activation, and whether one more wake may begin on it.
//!
//! A capacity that the node lacks refuses, so the caller tries the next node of the ring. A wake refuses past its share of
//! the activations. A recovery waits there instead, and both wait for a pace, up to a bounded queue. The Verus area
//! `admission_step` proves these rules.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Admission dimensions owned by [`Residency`](super::Residency).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ResidencyOverload {
    AwakeState,
    WakesInFlight,
}

/// Which share of the activations a request draws on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Activation {
    /// A parked database woken by a client.
    Wake,
    /// A recovery: the head names a silent writer, or a planned move or handoff names this node.
    Failover,
}

/// A shared resource admission paces.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Paced {
    /// A keeper genesis for the segment an activation seals onto.
    KeeperGenesis,
    /// Reads of the storage prefix an activation opens from.
    StorePrefix,
}

/// One pace as the shell found it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Pace {
    /// A token is there to take.
    Ready,
    /// No token until the pace refills.
    Spent,
}

/// What [`decide`] holds short when it queues.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Short {
    Activations,
    Pace(Paced),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Decision {
    Admit,
    Queue(Short),
    Refuse(ResidencyOverload),
}

/// The node's budgets at one moment, with the limits they are held to.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Budgets {
    /// Execution memory free on the node.
    pub memory_available: u64,
    /// The memory one more open database needs free.
    pub memory_per_open: u64,
    pub open: usize,
    pub max_open: usize,
    /// Splices and calls in flight on the databases the node writes.
    pub writes_in_flight: usize,
    pub max_writes_in_flight: Option<usize>,
    pub activations: usize,
    /// At least one activation is always possible, so zero counts as one.
    pub max_activations: usize,
    /// The activations only failovers may use.
    pub failover_reserved: usize,
    pub genesis: Pace,
    pub prefix: Pace,
    /// Requests queued now, this one excluded.
    pub queued: usize,
    pub max_queued: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn roomy(budgets: Budgets) -> bool {
    budgets.memory_available > budgets.memory_per_open && budgets.open < budgets.max_open
}

pub open spec fn activation_limit(budgets: Budgets) -> int {
    if budgets.max_activations == 0 { 1 } else { budgets.max_activations as int }
}

/// No activation of either kind may start before another ends or a write settles.
pub open spec fn full(budgets: Budgets) -> bool {
    ||| budgets.activations >= activation_limit(budgets)
    ||| budgets.max_writes_in_flight matches Some(max) && budgets.writes_in_flight >= max
}

/// The activations are at the share that wakes may use.
pub open spec fn wakes_full(budgets: Budgets) -> bool {
    full(budgets) || budgets.activations + budgets.failover_reserved >= activation_limit(budgets)
}

pub open spec fn paced(budgets: Budgets) -> bool {
    budgets.genesis is Spent || budgets.prefix is Spent
}

} // verus!

/// What a request does about the order of the queue, before the budgets are looked at.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Turn {
    /// Its turn, or nobody's.
    Decide,
    /// It waits already, and goes on.
    Wait,
    Join,
    /// The queue is full.
    Refuse,
}

/// The freed slot is kept for the waiter that it was given to, so a request that asks in between takes a place behind it.
/// `held_for_another` says that such a waiter still waits and is not this request, `waiting` that this request waits already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Decide <==> !held_for_another,
        out is Wait <==> held_for_another && waiting,
        out is Join <==> held_for_another && !waiting && queued < max_queued,
))]
pub fn turn(held_for_another: bool, waiting: bool, queued: usize, max_queued: usize) -> Turn {
    if !held_for_another { return Turn::Decide; }
    if waiting { return Turn::Wait; }
    if queued >= max_queued { Turn::Refuse } else { Turn::Join }
}

/// Whether the node has the memory and the slot of one more open database: with it open, memory is left and no more are open
/// than may be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> memory_available - memory_per_open > 0 && open + 1 <= max_open,
))]
pub fn has_room(memory_available: u64, memory_per_open: u64, open: usize, max_open: usize) -> bool {
    memory_available > memory_per_open && open < max_open
}

/// Admission. Pure.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Decision::Refuse(ResidencyOverload::AwakeState) <==> !roomy(*budgets),
        out is Admit <==> roomy(*budgets) && !paced(*budgets)
            && (if activation is Wake { !wakes_full(*budgets) } else { !full(*budgets) }),
        out matches Decision::Queue(short) ==> budgets.queued < budgets.max_queued
            && (short is Activations <==> full(*budgets))
            && (activation is Wake ==> !wakes_full(*budgets)),
        activation is Failover && roomy(*budgets) && budgets.queued < budgets.max_queued ==> !(out is Refuse),
))]
pub fn decide(activation: Activation, budgets: &Budgets) -> Decision {
    if !has_room(budgets.memory_available, budgets.memory_per_open, budgets.open, budgets.max_open) {
        return Decision::Refuse(ResidencyOverload::AwakeState);
    }
    let limit = if budgets.max_activations == 0 { 1 } else { budgets.max_activations };
    let writes_full = match budgets.max_writes_in_flight {
        Some(max) => budgets.writes_in_flight >= max,
        None => false,
    };
    let full = writes_full || budgets.activations >= limit;
    let reserved = full || budgets.failover_reserved >= limit - budgets.activations;
    let short = match (activation, full, reserved, budgets.genesis, budgets.prefix) {
        (Activation::Wake, _, true, _, _) => return Decision::Refuse(ResidencyOverload::WakesInFlight),
        (_, true, _, _, _) => Short::Activations,
        (_, false, _, Pace::Spent, _) => Short::Pace(Paced::KeeperGenesis),
        (_, false, _, Pace::Ready, Pace::Spent) => Short::Pace(Paced::StorePrefix),
        (_, false, _, Pace::Ready, Pace::Ready) => return Decision::Admit,
    };
    if budgets.queued >= budgets.max_queued {
        return Decision::Refuse(ResidencyOverload::WakesInFlight);
    }
    Decision::Queue(short)
}

/// Why one more wake may not begin, if it may not. `occupied` says that its database holds a slot already, `held` counts the
/// slots that databases hold, and `waking` the wakes in flight.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !occupied && held >= max_held {
        Some(ResidencyOverload::AwakeState)
    } else if waking >= max_waking {
        Some(ResidencyOverload::WakesInFlight)
    } else {
        None::<ResidencyOverload>
    },
))]
pub(super) fn refused_wake(
    occupied: bool, held: usize, max_held: usize, waking: usize, max_waking: usize,
) -> Option<ResidencyOverload> {
    if !occupied && held >= max_held {
        Some(ResidencyOverload::AwakeState)
    } else if waking >= max_waking {
        Some(ResidencyOverload::WakesInFlight)
    } else {
        None
    }
}
