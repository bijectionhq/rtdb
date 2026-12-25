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

/// The premise `reflects_above`. `through` is the last version that the reader's history shares with the issuer of an erase, and
/// `reflected` the version of the reader's record that first reflected the erase. Such a record is folded on a line that already
/// left the issuer's, so it stands above every shared version. It is read, not proved: `record_lineage_masks` gets the version of
/// the record that is being folded, and a fork takes over only the reflections at or below its birth cut (`fork_child.rs`), each
/// of which was made on a line that had left the issuer's before.
spec fn reflects_above(through: u64, reflected: Option<u64>) -> bool { reflected matches Some(at) ==> through < at }

/// MARK-ORDER-3: an erase that the reader's history doesn't share takes every version of its time that the two histories do share.
/// So a guard that asks whether the version or the erase is shared, and a read that asks for the erase alone, answer the same.
fn an_erase_beyond_the_shared_prefix_takes_all_of_it(
    t_e: Timestamp, position: u64, last: u64, through: u64, reflected: Option<u64>, version: u64, ordinal: u64,
)
    requires reflects_above(through, reflected), through < position, version <= through,
{
    let mark = EraseMark::of_row(t_e, position, last, false, reflected);
    assert(takes(t_e, position, last, false, reflected, t_e, version, ordinal));
    assert(mark is Some);
    if let Some(mark) = mark {
        let taken = mark.covers(t_e, version, ordinal);
        assert(taken);
    }
}

}
