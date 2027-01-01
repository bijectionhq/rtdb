//! What one gossip exchange may carry, and when an answer fits what the follower holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A body of this length may be sent, and its length may be stated.
pub open spec fn statable(bytes: int, limit: int) -> bool { bytes <= limit && bytes <= u32::MAX }

/// The log goes on right after the version that the follower holds.
pub open spec fn goes_on(first: Option<u64>, through: u64) -> bool {
    first matches Some(first) ==> first == through + 1
}

}

/// The time of an exchange. A clock before the epoch reads as the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if ms < 0 { 0 } else { ms }))]
pub(crate) fn exchange_time(ms: i64) -> i64 {
    if ms < 0 { 0 } else { ms }
}

/// Whether the peer told a tag for its summary, by the length of the tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tag > 0))]
pub(crate) fn tells_tag(tag: usize) -> bool {
    tag > 0
}

/// Whether a follower reads a body of the length that the peer states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stated as int <= limit))]
pub(crate) fn takes_body(stated: u32, limit: usize) -> bool {
    stated as usize <= limit
}

/// The length that a peer states for a body, or none for one that no exchange carries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> statable(bytes as int, limit as int),
        out matches Some(stated) ==> stated == bytes,
))]
pub(crate) fn stated_length(bytes: usize, limit: usize) -> Option<u32> {
    if bytes <= limit && bytes <= u32::MAX as usize { Some(bytes as u32) } else { None }
}

/// Whether log entries that start with the version `first` follow a membership that stands at `through`. No entries do.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> goes_on(first, through)))]
pub(crate) fn follows_held(first: Option<u64>, through: u64) -> bool {
    match first {
        Some(first) => through < first && first - through == 1,
        None => true,
    }
}

/// Whether the follower already holds the summary that the peer would send.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == Some(version)))]
pub(crate) fn holds_summary(held: Option<u64>, version: u64) -> bool {
    match held {
        Some(held) => held == version,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match refresh_by { Some(until) => now < until, None => false }),
))]
pub(crate) fn unchanged_view(refresh_by: Option<i64>, now: i64) -> bool {
    match refresh_by { Some(until) => now < until, None => false }
}
