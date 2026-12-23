// What an audited read cannot count as proof.
use crate::bound_step::{anchor_holds, frame_shows, proves_every_row, Shows};
use vstd::prelude::*;

verus! {

/// Whatever a frame is there to show, it is no later than the cut of the answer.
pub fn no_frame_after_the_cut_shows_anything(shows: Shows, version: u64, cut: u64)
    requires version > cut,
{
    let out = frame_shows(shows, version, cut);
    assert(!out);
}

/// A row is bound to the write that it names, so one frame does not stand for rows of two origins.
pub fn a_frame_shows_one_origin(version: u64, cut: u64, one: u64, other: u64)
    requires one != other,
{
    let first = frame_shows(Shows::Origin(one), version, cut);
    let second = frame_shows(Shows::Origin(other), version, cut);
    assert(!(first && second));
}

/// An answer with nothing to prove is not proved, and neither is one with a row left over.
pub fn nothing_to_prove_is_no_proof(proofs: usize, rows: usize)
    requires proofs != rows,
{
    let empty = proves_every_row(0, proofs);
    let short = proves_every_row(rows, proofs);
    assert(!empty && !short);
}

/// A quorum that closed another segment, or this one before the cut, does not hold the cut.
pub fn a_foreign_anchor_holds_nothing(closed: u128, through: u64, segment: u128, at: u64)
    requires closed != segment || through < at,
{
    let out = anchor_holds(closed, through, segment, at);
    assert(!out);
}

}
