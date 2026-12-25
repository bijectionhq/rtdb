//! An erase of a whole row and the versions around it, on a history that may not share the erase.

use crate::mark_step::{EraseMark, takes, takes_effect_at};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// MARK-ORDER-1: at the time of the erase itself, a version from before the place where the erase took effect is taken, and one
/// that was written from there on stays. So a row that was written again is not lost, whatever the clocks showed.
fn only_what_stood_before_the_erase_is_taken(
    t_e: Timestamp, position: u64, last: u64, here: bool, reflected: Option<u64>, version: u64, ordinal: u64,
) -> (out: (u64, bool))
    ensures
        version < out.0 ==> out.1,
        out.0 <= version < u64::MAX && (here && version == position ==> last < ordinal) ==> !out.1,
{
    let effect = takes_effect_at(position, here, reflected);
    let mark = EraseMark::of_row(t_e, position, last, here, reflected);
    let taken = match mark {
        Some(mark) => mark.covers(t_e, version, ordinal),
        None => false,
    };
    proof {
        assert(takes(t_e, position, last, here, reflected, t_e, version, ordinal)
            == (mark matches Some(held) && held.reaches(t_e, version, ordinal)));
    }
    (effect, taken)
}

/// MARK-ORDER-2: the place of an erase tells whether it took effect above a cut. The premises: no row has as many events in one
/// record as an ordinal can count, and no record at version zero reflects an erase.
fn the_place_tells_what_a_cut_had_not_seen(
    t_e: Timestamp, position: u64, last: u64, here: bool, reflected: Option<u64>, cut: u64,
)
    requires last < u64::MAX, cut < u64::MAX, reflected != Some(0u64),
{
    let effect = takes_effect_at(position, here, reflected);
    let mark = EraseMark::of_row(t_e, position, last, here, reflected);
    assert(mark is Some);
    if let Some(mark) = mark {
        let since = mark.is_since(cut);
        assert(since == (effect > cut));
    }
}

}
