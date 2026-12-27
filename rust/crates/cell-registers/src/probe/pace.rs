//! What a node answers when another one asks whether a new segment of the pool would find what it needs.
//!
//! Many nodes can ask one healthy node at once, so it asks its keepers at most once a minute and gives each of them the
//! same answer with its age. A probe that began and has no answer yet, or whose question was cut off, counts as a failed
//! one. `verification/verus/served_exit` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long one probe answers for.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const PROBE_EVERY_MILLIS: u64 = 60_000;

/// The last probe.
#[derive(Clone, Copy)]
pub struct LastProbe {
    /// How long ago it began.
    pub age: u64,
    /// The keepers, the head store and the key home answered.
    pub answered: bool,
}

/// What the asked node does.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reply {
    /// Its own served log doesn't work, so its word on the keepers is worth nothing.
    Refuse,
    /// The last probe answers.
    Repeat { answered: bool },
    Probe,
}

/// `works`: the node's own served log takes records.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !works ==> out is Refuse,
        works ==> out == match last {
            Some(probe) => if probe.age < PROBE_EVERY_MILLIS { Reply::Repeat { answered: probe.answered } } else { Reply::Probe },
            None => Reply::Probe,
        },
))]
pub fn reply(works: bool, last: Option<LastProbe>) -> Reply {
    if !works {
        return Reply::Refuse;
    }
    match last {
        Some(LastProbe { age, answered }) if age < PROBE_EVERY_MILLIS => Reply::Repeat { answered },
        _ => Reply::Probe,
    }
}
