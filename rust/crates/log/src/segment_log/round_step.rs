//! What one fresh head round says of the seat that asked for it.
//!
//! A round names the segment of the head. The seat's own segment answers. A segment that the seat rolled off was the head
//! before that roll, so the round is asked again, and after the last round it stays open. Only a segment that this seat
//! never held, or no open segment at all, shows another writer.
//!
//! `verification/verus/head_round` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Round {
    /// The head is on the segment on which the seat stands.
    Own,
    /// The seat rolled off that segment. Another round is due.
    Again,
    /// The seat rolled off that segment and no round is left.
    Open,
    /// Another writer holds the head, or it has no open segment.
    Foreign,
}

/// Judges a round that named `named`, against the stand after it: the seat's segment is `own`, and `held` says that the seat
/// stands on the named segment or rolled off it. `left` is how many rounds may follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Own <==> named == Some(own),
        out is Foreign <==> named is None || (named != Some(own) && !held),
        out is Again ==> left > 0,
        out is Open ==> left == 0,
))]
pub(super) fn judged(named: Option<u128>, own: u128, held: bool, left: u8) -> Round {
    match named {
        None => Round::Foreign,
        Some(segment) => {
            if segment == own { Round::Own }
            else if !held { Round::Foreign }
            else if left > 0 { Round::Again }
            else { Round::Open }
        }
    }
}

pub(super) enum Silence {
    /// The seat's segment is fenced, and the seat did not roll off it.
    Fenced,
    /// The segment holds records above its commit.
    Uncommitted,
    Open,
}

/// Why no round answered, by the state of the seat's segment. `stands` says that the seat is still on that segment once no
/// roll is in flight. A fence of a segment that the seat left is the seat's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fenced <==> fenced && stands,
        out is Uncommitted <==> !fenced && !committed,
))]
pub(super) fn silent(fenced: bool, stands: bool, committed: bool) -> Silence {
    if fenced {
        if stands { Silence::Fenced } else { Silence::Open }
    } else if committed {
        Silence::Open
    } else {
        Silence::Uncommitted
    }
}

/// Whether a head that is committed through `committed` reads every cut at or below it as the head of `round` does, whose
/// last masking record is at `last_masking`. None if that round ends before `committed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> round < committed,
        out matches Some(agrees) ==> agrees == (last_masking <= committed),
))]
pub(super) fn agrees(round: u64, last_masking: u64, committed: u64) -> Option<bool> {
    if round < committed { None } else { Some(last_masking <= committed) }
}
