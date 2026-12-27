//! What a node answers when another one asks whether the pool's keepers take a new segment.
//!
//! Many nodes can ask one healthy node at once, so it asks its keepers at most once a minute and gives each of them the
//! same answer with its age. A roll that began and has no answer yet, or whose question was cut off, counts as a failed
//! one. `verification/verus/served_exit` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long one roll of the probe log answers for.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const ROLL_EVERY_MILLIS: u64 = 60_000;

/// The last roll of the probe log.
#[derive(Clone, Copy)]
pub struct LastRoll {
    /// How long ago it began.
    pub age: u64,
    /// A quorum created the segment and the head names it.
    pub took: bool,
}

/// What the asked node does.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reply {
    /// Its own served log doesn't work, so its word on the keepers is worth nothing.
    Refuse,
    /// The last roll answers.
    Repeat { took: bool },
    Roll,
}

/// `works`: the node's own served log takes records.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !works ==> out is Refuse,
        works ==> out == match last {
            Some(roll) => if roll.age < ROLL_EVERY_MILLIS { Reply::Repeat { took: roll.took } } else { Reply::Roll },
            None => Reply::Roll,
        },
))]
pub fn reply(works: bool, last: Option<LastRoll>) -> Reply {
    if !works {
        return Reply::Refuse;
    }
    match last {
        Some(LastRoll { age, took }) if age < ROLL_EVERY_MILLIS => Reply::Repeat { took },
        _ => Reply::Roll,
    }
}
