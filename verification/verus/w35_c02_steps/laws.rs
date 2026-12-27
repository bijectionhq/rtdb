//! Composition laws for the parks, the page sweep, the family manifest and the expiry indexes.

use crate::{expiry_w35_step, manifest_w35_step, page_sweep_w35_step, parking_w35_step};
use vstd::prelude::*;

verus! {

/// Each pause of a park is longer than the one before it, by the same step.
proof fn each_pause_is_longer(attempt: int)
    ensures parking_w35_step::waited(attempt + 1) == parking_w35_step::waited(attempt) + parking_w35_step::waited(1),
{
}

/// A park never goes on over a refused roll without a writer to stop.
proof fn a_lost_writer_is_not_spent(exhausted: bool)
    ensures !parking_w35_step::spent(exhausted, false),
{
}

/// A listing that stops because its round is full is followed by a delete, never by a rest that would lose what it found.
proof fn a_full_round_is_deleted(found: usize, round: usize, continues: bool)
    requires round > 0, page_sweep_w35_step::full(found, round),
    ensures page_sweep_w35_step::followed(found, continues) is Delete,
{
}

/// The sweep rests only behind the end of the listing.
proof fn a_rest_follows_the_end(found: usize, continues: bool)
    requires page_sweep_w35_step::followed(found, continues) is Rest,
    ensures !continues, found == 0,
{
}

/// Each beat that deletes leaves less, so a round ends.
proof fn a_beat_leaves_less(listed: usize, most: usize)
    requires listed > 0, most > 0,
    ensures page_sweep_w35_step::left(listed, most) < listed,
{
}

/// A member that no image holds never has its edits taken for its whole history.
proof fn an_unknown_member_is_put_whole<T>(detached: Option<T>)
    ensures !(manifest_w35_step::sourced(detached, false) is Edited),
{
}

/// A copied member is compared with what it was copied with, whether an image holds it or not.
proof fn a_copy_goes_by_its_entries<T>(entries: T, one: bool, other: bool)
    ensures manifest_w35_step::sourced(Some(entries), one) == manifest_w35_step::sourced(Some(entries), other),
{
}

/// A flush moves rows out of memory, and the index still counts as one with rows.
proof fn a_flush_hides_no_index(live: bool, flushed: bool, tries: bool)
    requires expiry_w35_step::stored(live, flushed, tries),
    ensures expiry_w35_step::stored(false, true, tries),
{
}

}
