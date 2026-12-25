//! What follows from the way that a restore goes on: positions are given once, and an erased value stays away.

use crate::{path_step::*, replay_order::following};
use vstd::prelude::*;

verus! {

/// The positions that a log gave out, in their order. Each one follows the last position of the head that it was given over.
spec fn climbs(given: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < given.len() ==> given[i] < given[j]
}

/// The record of a restore stands above every position that was given before, so no position is given twice. A restore takes
/// none back: its record is one more, whatever cut it goes to.
fn a_restore_stands_above_every_position(recorded: u64, given: Ghost<Seq<u64>>) -> (at: Option<u64>)
    requires
        climbs(given@),
        given@.len() > 0 ==> given@.last() <= recorded,
    ensures
        at matches Some(at) ==> climbs(given@.push(at)) && !given@.contains(at),
{
    let at = following(recorded);
    proof {
        assert(given@.len() > 0 ==> given@.last() == given@[given@.len() - 1]);
    }
    at
}

/// A finisher that goes on from a receipt reads no value that an erase took. `applied` holds the values of the erases that
/// the receipt names, `reading` those of the erases read now, which also has every one accepted since.
fn a_finished_restore_brings_no_erased_value_back(
    receipt: Over, base: Over, same_root: bool, erases: bool,
    applied: Ghost<Set<int>>, reading: Ghost<Set<int>>, value: Ghost<int>,
) -> (out: Fit)
    requires
        erases ==> applied@.subset_of(reading@),
        applied@.contains(value@),
    ensures
        out is Fits ==> reading@.contains(value@),
{
    fit(receipt, base, same_root, erases)
}

/// A restore that was given up is only released: its word alone decides it, and no order is read for it.
fn a_given_up_restore_is_only_released(segment: bool) -> (out: (bool, LeftOrder))
    ensures out.0, out.1 is GivenUp,
{
    (decided(KeyWord::GivenUp), left(KeyWord::GivenUp, segment))
}

}
