//! How an installation is followed, protected, excluded and closed.
//!
//! `verification/verus/w31_c08_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the chain of a private installation goes on.
pub(super) enum Link {
    Refused,
    /// The installation stands on the marked base, which ends the chain.
    Last,
    /// The predecessor was installed at this version.
    Before(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// An installation is a link of a restore's chain at `version`: it is of the same turn and roster, and it names a
/// predecessor exactly where it stands above the base.
pub open spec fn linked(same_turn: bool, own_roster: bool, previous: bool, expected: u64, version: u64, base: u64) -> bool {
    &&& same_turn
    &&& own_roster
    &&& expected == version
    &&& base <= version
    &&& previous <==> base < version
}

/// The versions that a cursor below the tip can wait at.
pub open spec fn within(expected: u64, base: u64, version: u64) -> bool {
    base <= expected && expected < version
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refused <==> !linked(same_turn, own_roster, previous, expected, version, base),
    out is Last <==> linked(same_turn, own_roster, previous, expected, version, base) && version == base,
    out matches Link::Before(before) ==> before + 1 == version && within(before, base, version),
))]
pub(super) fn link(same_turn: bool, own_roster: bool, previous: bool, expected: u64, version: u64, base: u64) -> Link {
    if !same_turn || !own_roster || expected != version || version < base || previous != (version > base) {
        Link::Refused
    } else if version > base {
        Link::Before(version - 1)
    } else {
        Link::Last
    }
}

/// Whether the cursor that a tip holds lies on the chain below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within(expected, base, version)))]
pub(super) fn resumes(expected: u64, base: u64, version: u64) -> bool {
    expected >= base && expected < version
}

/// Whether a local candidate is due. `stale` is what the head says of it, and none if it is no local candidate. Age only
/// schedules work, so a stale one is due at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> stale == Some(true) || (stale is Some && issued_by <= issued_through),
))]
pub(super) fn is_due(stale: Option<bool>, issued_by: u64, issued_through: u64) -> bool {
    match stale {
        Some(stale) => stale || issued_by <= issued_through,
        None => false,
    }
}

/// Whether an entry ended at the very version that is asked for. `held` is none if it did not end that way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == Some(version)))]
pub(super) fn names_version(held: Option<u64>, version: u64) -> bool {
    match held {
        Some(held) => held == version,
        None => false,
    }
}

/// What a close does to an entry: true writes it, false finds it closed, and none refuses an entry that was not withdrawn
/// at this version with this roster.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(false) <==> closed,
    out == Some(true) <==> !closed && withdrawn && same_roster,
))]
pub(super) fn closes(closed: bool, withdrawn: bool, same_roster: bool) -> Option<bool> {
    if closed {
        Some(false)
    } else if withdrawn && same_roster {
        Some(true)
    } else {
        None
    }
}

/// Whether the tag of an admitted write has to be closed: true if the head still stands under it, false if another write
/// replaced it, and none if the head under that tag is not the one that the write was admitted over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(false) <==> !same_tag,
    out == Some(true) <==> same_tag && same_database && version == expected,
))]
pub(super) fn fences(same_tag: bool, same_database: bool, version: u64, expected: u64) -> Option<bool> {
    if !same_tag {
        Some(false)
    } else if same_database && version == expected {
        Some(true)
    } else {
        None
    }
}

/// Whether the public head keeps an attempt from being excluded: it ended, or it stands on the segment itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ended || current == Some(segment)))]
pub(super) fn head_protects(ended: bool, current: Option<u128>, segment: u128) -> bool {
    match current {
        Some(current) => ended || current == segment,
        None => ended,
    }
}

/// A caller may abandon only its own preparation. Closing and a repeated
/// withdrawal at that version need no write. Later phases need exclusion.
pub(super) enum Attempt {
    Preparing(u64),
    Withdrawn(u64),
    Closed,
    Advanced,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> held == Attempt::Preparing(expected),
    out == Some(false) <==> (held == Attempt::Closed || held == Attempt::Withdrawn(expected)),
    out == None <==> (held != Attempt::Preparing(expected) && held != Attempt::Closed && held != Attempt::Withdrawn(expected)),
))]
pub(super) fn withdrawal(held: Attempt, expected: u64) -> Option<bool> {
    match held {
        Attempt::Preparing(version) if version == expected => Some(true),
        Attempt::Withdrawn(version) if version == expected => Some(false),
        Attempt::Closed => Some(false),
        Attempt::Preparing(_) | Attempt::Withdrawn(_) | Attempt::Advanced => None,
    }
}
