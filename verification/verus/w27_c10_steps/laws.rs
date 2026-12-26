//! What the decisions of the production callers hold together.

use crate::ended_label_step::{Left, Taking, part_spec};
use crate::{fences_enrolled_step as fences, otlp_step as otlp};
use vstd::prelude::*;

verus! {

/// An image is its shared start, its own middle and the end of its predecessor, so a delta that writes these loses nothing.
proof fn an_image_is_rebuilt_from_its_shared_ends(old: Seq<u8>, new: Seq<u8>, prefix: int, suffix: int)
    requires
        agree(old, new, prefix),
        agree_back(old.skip(prefix), new.skip(prefix), suffix),
    ensures
        new == old.take(prefix) + new.subrange(prefix, new.len() - suffix) + old.skip(old.len() - suffix),
{
    let (one, other) = (old.skip(prefix), new.skip(prefix));
    let built = old.take(prefix) + new.subrange(prefix, new.len() - suffix) + old.skip(old.len() - suffix);
    assert(built.len() == new.len());
    assert forall|at: int| 0 <= at < new.len() implies new[at] == #[trigger] built[at] by {
        if at < prefix {
            assert(old[at] == new[at]);
        } else if at >= new.len() - suffix {
            let from = at - new.len() + old.len() - prefix;
            assert(one[from] == other[from - one.len() + other.len()]);
        }
    }
    assert(new =~= built);
}

/// A match that a writer extends in both directions is a copy that its reader takes from the same predecessor.
proof fn a_match_is_a_copy_inside_the_predecessor(old: Seq<u8>, new: Seq<u8>, source: int, same: int, back: int)
    requires
        0 <= back <= source <= old.len(),
        agree(old.skip(source), new, same),
        old.len() <= usize::MAX,
    ensures
        copied(source - back, same + back, old.len() as int)
            == Some(((source - back) as usize, (source + same) as usize)),
{
}

/// One enrollment belongs to no two incarnations of a database.
proof fn an_enrollment_has_one_incarnation(named: u64, one: u64, other: u64)
    requires fences::own(true, named, one), fences::own(true, named, other),
    ensures one == other,
{
}

/// Each backoff is twice the one before it, up to the last attempt.
proof fn each_backoff_doubles(attempt: u32)
    requires attempt < 4,
    ensures otlp::backoff((attempt + 1) as u32) == 2 * otlp::backoff(attempt),
{
}

/// Without a wait that the endpoint states, the deadline of ten seconds ends a delivery before its fifth attempt.
proof fn the_deadline_ends_a_delivery_before_its_last_attempt()
    ensures
        otlp::waits(0, None) + otlp::waits(1, None) + otlp::waits(2, None) <= 10,
        otlp::waits(0, None) + otlp::waits(1, None) + otlp::waits(2, None) + otlp::waits(3, None) > 10,
{
}

/// An erase never leaves a version that hides older ones without naming its label, so its versions need no order.
proof fn an_erase_takes_place_only_with_a_label(taking: Taking, put: bool, left: Left, earlier: bool, named: bool)
    requires !(taking is Slice),
    ensures !(part_spec(taking, put, left, earlier, named) is Covers),
{
}

/// A version of an earlier table takes no place in a slice, whatever its erases left of it.
proof fn a_slice_passes_over_an_earlier_table(left: Left, named: bool)
    ensures part_spec(Taking::Slice, true, left, true, named) is Out,
{
}

}
