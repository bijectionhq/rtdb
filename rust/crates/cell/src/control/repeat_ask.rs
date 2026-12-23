//! Whether Control asks the next node of a pool after one node gave no answer. Verus area `repeat_ask`.
//!
//! This is for a request that every node of the pool may get, one after another: a read, or an order that changes something
//! once however often it is sent. An act that a second send could repeat goes by `ActSends`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one node said instead of an answer.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Heard {
    /// The node refused. `for_good` says that the same request is refused again.
    Refused { for_good: bool },
    /// The node answered another request.
    Other,
    /// No answer came, whether or not the node got the request.
    Nothing,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum AskNext {
    /// The request ends with what this node said.
    End,
    /// The next node is asked.
    Another,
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
