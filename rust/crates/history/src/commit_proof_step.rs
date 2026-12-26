//! What a commit proof may carry, and what its verified parts show together.
//!
//! `verification/verus/w29_c11_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What stands in the two fields that name the continuing segment.
pub(super) enum Successor {
    Absent,
    Present,
    /// One field without the other.
    Torn,
}

#[cfg(verus_keep_ghost)]
verus! {
/// How many seals may stand before votes that already carry `used` of the `most` links.
pub(crate) open spec fn left(most: usize, used: usize) -> Option<usize> {
    if used <= most { Some((most - used) as usize) } else { None }
}

pub(crate) open spec fn fits(links: usize, budget: Option<usize>) -> bool {
    budget is Some && links <= budget->Some_0
}

/// Verified votes that do not reach the position refute the proof. Without votes the same reading is a weaker answer.
pub(crate) open spec fn grade<T>(shown: Option<bool>, votes: bool, keepers: T, writer: T, signed: T) -> Option<T> {
    match shown {
        None => None,
        Some(committed) =>
            if committed { Some(if votes { keepers } else { writer }) }
            else if votes { None }
            else { Some(signed) },
    }
}
}

/// The requirement that a reply asks of its proof.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if keepers_only { keepers } else { standard },
))]
pub(super) fn requirement<T>(keepers_only: bool, keepers: T, standard: T) -> T {
    if keepers_only { keepers } else { standard }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left(most, used),
))]
pub(super) fn budget(most: usize, used: usize) -> Option<usize> {
    if used <= most { Some(most - used) } else { None }
}

/// Votes over their own limit leave no budget, and then not even an empty path fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(links, budget),
))]
pub(super) fn links_fit(links: usize, budget: Option<usize>) -> bool {
    match budget {
        Some(room) => links <= room,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Absent) == (no_genesis && no_seal),
        (out is Present) == (!no_genesis && !no_seal),
        (out is Torn) == (no_genesis != no_seal),
))]
pub(super) fn successor_form(no_genesis: bool, no_seal: bool) -> Successor {
    if no_genesis && no_seal {
        Successor::Absent
    } else if no_genesis || no_seal {
        Successor::Torn
    } else {
        Successor::Present
    }
}

/// A continuing segment under another replication policy is told as one whose writer does not verify.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if other_replication { writer } else { refused },
))]
pub(super) fn writer_refusal<E>(other_replication: bool, writer: E, refused: E) -> E {
    if other_replication { writer } else { refused }
}

/// The evidence of a proof whose signatures verified. `shown` is `None` where they contradict each other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == grade(shown, votes, keepers, writer, signed),
))]
pub(super) fn graded<T>(shown: Option<bool>, votes: bool, keepers: T, writer: T, signed: T) -> Option<T> {
    match shown {
        None => None,
        Some(true) => Some(if votes { keepers } else { writer }),
        Some(false) => if votes { None } else { Some(signed) },
    }
}
