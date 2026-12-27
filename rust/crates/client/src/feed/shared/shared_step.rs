//! Where an interest joins a shared feed, and whether the end of one ends the feed.
//!
//! `verification/verus/w39_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an answer to a registration says.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Joined {
    /// Nobody asked for it.
    Unasked,
    /// It joined at another cursor than that of the feed.
    Elsewhere,
    Here,
}

/// What the end of an interest ends.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ends {
    /// The authority that all interests share has lapsed.
    Feed,
    /// The interest is not on the feed.
    Unknown,
    Interest,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn joined_at(asked: bool, at: u64, cursor: u64) -> Joined {
    if !asked { Joined::Unasked } else if at != cursor { Joined::Elsewhere } else { Joined::Here }
}

pub(crate) open spec fn ending(lapsed: bool, followed: bool) -> Ends {
    if lapsed { Ends::Feed } else if !followed { Ends::Unknown } else { Ends::Interest }
}

}

/// Every later page covers an interest only where it joined at the cursor of the feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined_at(asked, at, cursor),
))]
pub(super) fn joined(asked: bool, at: u64, cursor: u64) -> Joined {
    if !asked { return Joined::Unasked; }
    if at == cursor { Joined::Here } else { Joined::Elsewhere }
}

/// A lapsed authority ends the feed, whichever interest its notice names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ending(lapsed, followed),
))]
pub(super) fn ended(lapsed: bool, followed: bool) -> Ends {
    if lapsed {
        Ends::Feed
    } else if followed {
        Ends::Interest
    } else {
        Ends::Unknown
    }
}

/// Whether an answer is due: only a registration waits for one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> asked > 0,
))]
pub(super) fn is_awaiting(asked: usize) -> bool {
    asked != 0
}
