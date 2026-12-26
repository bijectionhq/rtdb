//! Composition laws for the decisions used by the three production callers.

use crate::{ended_step, raster_step, stray_keys_step};
use vstd::prelude::*;

verus! {

/// However many keys are handled, at least the last one is kept and no more than the limit.
proof fn the_kept_keys_stay_bounded(known: bool, held: int, limit: int)
    requires 1 <= limit, 0 <= held <= limit, known ==> 0 < held,
    ensures 1 <= stray_keys_step::kept(stray_keys_step::told(known, held, limit), held) <= limit,
{
}

/// A key that is still kept is not told again, also when there is no room.
proof fn a_kept_key_is_told_once(held: int, limit: int)
    ensures stray_keys_step::told(true, held, limit) is Repeated,
{
}

/// No band has a name that starts like a number.
proof fn a_name_starts_with_no_digit(name: Seq<u8>)
    requires raster_step::identifier(name),
    ensures !raster_step::digit(name[0]),
{
    assert(raster_step::stands(0, name[0]));
}

/// A name that is cut short is still a name.
proof fn a_prefix_of_a_name_is_a_name(name: Seq<u8>, length: int)
    requires raster_step::identifier(name), 1 <= length <= name.len(),
    ensures raster_step::identifier(name.take(length)),
{
    assert forall|i: int| 0 <= i < length implies raster_step::stands(i, #[trigger] name.take(length)[i]) by {
        assert(name.take(length)[i] == name[i]);
    }
}

/// Only a band without any fault is admitted.
proof fn an_admitted_band_has_no_fault(named: bool, distinct: bool, measured: bool)
    ensures raster_step::fault_of(named, distinct, measured) is None <==> (named && distinct && measured),
{
}

/// The parts that survive an edit over `[lo, hi)` are listed in ascending order, and none of them meets it.
proof fn the_parts_around_an_edit_ascend(left: (i64, i64), right: (i64, i64), lo: i64, hi: i64)
    requires left.0 < left.1 <= lo < hi <= right.0 < right.1,
    ensures
        ended_step::listed(Some(left), Some(right)) == seq![left, right],
        ended_step::listed(Some(left), None) == seq![left],
        ended_step::listed(None, Some(right)) == seq![right],
        left.1 < right.0,
{
    assert(ended_step::listed(Some(left), Some(right)) =~= seq![left, right]);
    assert(ended_step::listed(Some(left), None) =~= seq![left]);
    assert(ended_step::listed(None, Some(right)) =~= seq![right]);
}

}
