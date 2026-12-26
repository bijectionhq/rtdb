//! What a peer answers a follower, and the lengths that it states for the bodies of that answer.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::exchange_step::stated_length;
#[cfg(verus_keep_ghost)]
use super::exchange_step::statable;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The answer of a peer that holds the membership `V`.
pub(crate) enum Answer<V> {
    /// The peer has no membership that is still fresh.
    Unavailable,
    /// The follower holds the summary already.
    Unchanged,
    /// The bodies out of this membership.
    Bodies(V),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each body that the answer has may be sent.
pub open spec fn all_statable(summary: usize, log: Option<usize>, limit: usize) -> bool {
    statable(summary as int, limit as int) && match log {
        Some(bytes) => statable(bytes as int, limit as int),
        None => true,
    }
}

}

/// `fresh` and `holds` speak of `view`: whether it is fresh, and whether the follower holds its summary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match view {
        Some(held) => if !fresh { Answer::Unavailable } else if holds { Answer::Unchanged } else { Answer::Bodies(held) },
        None => Answer::Unavailable,
    },
))]
pub(crate) fn answer<V>(view: Option<V>, fresh: bool, holds: bool) -> Answer<V> {
    match view {
        None => Answer::Unavailable,
        Some(view) => {
            if !fresh {
                Answer::Unavailable
            } else if holds {
                Answer::Unchanged
            } else {
                Answer::Bodies(view)
            }
        }
    }
}

/// The lengths of the summary and of the log if there is one, or none where one of them may not be sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> all_statable(summary, log, limit),
        out matches Some(stated) ==> stated.0 == summary && match log {
            Some(bytes) => stated.1 == Some(bytes as u32),
            None => stated.1 is None,
        },
))]
pub(crate) fn stated_bodies(summary: usize, log: Option<usize>, limit: usize) -> Option<(u32, Option<u32>)> {
    match stated_length(summary, limit) {
        None => None,
        Some(first) => match log {
            None => Some((first, None)),
            Some(bytes) => match stated_length(bytes, limit) {
                None => None,
                Some(second) => Some((first, Some(second))),
            },
        },
    }
}
