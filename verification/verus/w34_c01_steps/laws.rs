//! Composition laws for the checkpoints of a derivation and for the room that its registry keeps.

use crate::{checkpoint_step, derivation_w34_step as step};
use vstd::prelude::*;

verus! {

/// A checkpoint that is sent again never goes on from itself, so a lost answer cannot publish it twice.
proof fn a_checkpoint_never_succeeds_itself(same_source: bool, covers: bool, position: u64)
    ensures !checkpoint_step::later(same_source, covers, position, position),
{
}

/// What goes on from a successor goes on from the first tip too.
proof fn a_later_successor_succeeds_the_first(first: u64, second: u64, third: u64)
    requires checkpoint_step::later(true, true, first, second), checkpoint_step::later(true, true, second, third),
    ensures checkpoint_step::later(true, true, first, third),
{
}

/// A prepared publication names a generation that the destination can still reach.
proof fn a_prepared_publication_has_a_successor(admitted: bool, held: u64, generation: u64, retired: bool)
    requires step::preparable(admitted, held, generation, retired),
    ensures held + 1 <= u64::MAX, !retired,
{
}

/// A cursor grows within the room that its registration reserved, whatever the other routes hold.
proof fn a_growing_cursor_keeps_the_room(used: int, others: int, before: int, after: int, most: int)
    requires
        0 <= before <= after <= 1024,
        step::roomy(used, others + step::reserve(before), most),
    ensures step::roomy(used + after - before, others + step::reserve(after), most),
{
}

/// A full cursor still leaves room for the receipt of a retirement.
proof fn a_full_cursor_leaves_room_for_a_receipt(progress: int)
    requires 0 <= progress,
    ensures step::reserve(progress) >= 128,
{
}

/// An image that is no longer than one that fits makes a checkpoint that fits.
proof fn a_shorter_image_fits_too(registration: int, image: int, shorter: int, most: int)
    requires shorter <= image, checkpoint_step::framed(registration, image) <= most,
    ensures checkpoint_step::framed(registration, shorter) <= most,
{
}

}
