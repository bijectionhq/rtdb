//! What Control does after one node of a pool gave no answer: whether it asks the next one, and what it holds of an act that it
//! sent. Verus area `repeat_ask`.
//!
//! [`next_ask`] is for a request that every node of the pool may get, one after another: a read, or an order that changes something
//! once however often it is sent. A lifecycle act goes by `ActSends`, which reads each reply by [`act_fate`].

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::outcome::{Fate, Recourse};

/// What one node said instead of an answer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Heard {
    /// The node refused. `for_good` says that the same request is refused again.
    Refused { for_good: bool },
    /// The node answered another request.
    Other,
    /// No answer came, whether or not the node got the request.
    Nothing,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AskNext {
    /// The request ends with what this node said.
    End,
    /// The next node is asked.
    Another,
}

/// A permanent refusal from one replication policy leaves other nodes eligible.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !never || node_only,
))]
pub(super) fn pool_refusal(never: bool, node_only: bool) -> bool {
    never && !node_only
}

/// Choose the requested genesis wait before the caller applies the act timeout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> never && !node_only,
        out is Some ==> out == if advised is Some { advised } else { Some(default_wait) },
))]
pub(super) fn genesis_delay<T>(never: bool, node_only: bool, advised: Option<T>, default_wait: T) -> Option<T> {
    if pool_refusal(never, node_only) {
        return None;
    }
    match advised {
        Some(wait) => Some(wait),
        None => Some(default_wait),
    }
}

/// An immediate redirect never consumes the budget for a delayed retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if later { advised } else { None },
))]
pub(super) fn act_delay<T>(later: bool, advised: Option<T>) -> Option<T> {
    if later { advised } else { None }
}

/// Only a refusal for good speaks for the whole pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is End <==> heard == (Heard::Refused { for_good: true })))]
pub(super) fn next_ask(heard: Heard) -> AskNext {
    match heard {
        Heard::Refused { for_good: true } => AskNext::End,
        Heard::Refused { for_good: false } => AskNext::Another,
        Heard::Other | Heard::Nothing => AskNext::Another,
    }
}

/// What one node said of an act that Control asked it for, where it did not answer it as done.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ActHeard {
    /// The act was never sent.
    Unsent,
    /// It was sent, and no answer of the node says what became of it.
    Unanswered,
    /// The node refused. `of_one_node`: the reason holds for this node alone. `may_stand`: the node sent a write of the act that
    /// can stand. `reason`: what the reason says of an act without such a write.
    Refused { of_one_node: bool, may_stand: bool, reason: Fate },
}

/// What Control holds of the act after that. Another node that gets the same act finishes what stands. So where only this node
/// or only this moment refused, the next one is asked, and the doubt stays with the call.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // What may stand is never told as undone.
    heard is Unanswered || (heard matches ActHeard::Refused { may_stand: true, .. }) ==> out is Unknown,
    // An act that was not sent did nothing.
    heard is Unsent ==> out is Transient,
    // The next node is asked with the same act.
    heard matches ActHeard::Refused { of_one_node, may_stand, reason }
        ==> ((of_one_node || (may_stand && reason is Transient)) ==> out == (Fate::Unknown { recourse: Recourse::SameKey })),
    // The call ends with a reason that every node gives, and with a lost answer.
    heard is Unanswered || (heard matches ActHeard::Refused { of_one_node: false, may_stand: true, reason: Fate::Refused })
        ==> out == (Fate::Unknown { recourse: Recourse::Resolve }),
    // Everything else is what the reason says.
    heard matches ActHeard::Refused { of_one_node: false, may_stand, reason } ==> ((!may_stand || reason is Unknown) ==> out == reason),
))]
pub(super) fn act_fate(heard: ActHeard) -> Fate {
    match heard {
        ActHeard::Unsent => Fate::Transient,
        ActHeard::Unanswered => Fate::Unknown { recourse: Recourse::Resolve },
        ActHeard::Refused { of_one_node: true, .. } => Fate::Unknown { recourse: Recourse::SameKey },
        ActHeard::Refused { of_one_node: false, may_stand: true, reason: Fate::Transient } => Fate::Unknown { recourse: Recourse::SameKey },
        ActHeard::Refused { of_one_node: false, may_stand: true, reason: Fate::Refused } => Fate::Unknown { recourse: Recourse::Resolve },
        ActHeard::Refused { of_one_node: false, reason, .. } => reason,
    }
}
