//! Which round a fresh read answers from.
//!
//! A round answers for every commit acknowledged before it was sent. So a read may share a round only while nobody has
//! sent it. Verus area `fresh_cut` checks the decision, and its law `the_round_of_a_read_is_sent_after_it` gives what
//! `RTDB.Read.Fresh.CoversAcks` asks of the round.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Join {
    /// Share the round that waits to be sent.
    Share,
    /// Open a round that is sent once the one in flight has landed.
    Queue,
    /// Open a round and send it.
    Send,
}

/// `waiting` says that an open round is not sent yet, and `in_flight` that a sent one has not landed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Share <==> waiting,
        out is Queue <==> !waiting && in_flight,
))]
pub const fn join(waiting: bool, in_flight: bool) -> Join {
    if waiting {
        Join::Share
    } else if in_flight {
        Join::Queue
    } else {
        Join::Send
    }
}
