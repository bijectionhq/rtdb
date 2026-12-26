//! Laws over the decisions that the four production callers take from their steps.

use crate::{auth_step, bind_step, layout_visibility};
use vstd::prelude::*;

verus! {

proof fn a_name_has_one_first_dot(bytes: Seq<u8>, left: int, right: int)
    requires crate::cells_step::first_dot(bytes, left), crate::cells_step::first_dot(bytes, right),
    ensures left == right,
{
    if left < right { assert(bytes[left] != 46u8); }
    if right < left { assert(bytes[right] != 46u8); }
}

fn bound_parent_keeps_the_suffix(bytes: &[u8], dot: usize)
    requires crate::cells_step::first_dot(bytes@, dot as int),
{
    let found = crate::cells_step::qualified(bytes);
    if let Some((end, start)) = found {
        proof { a_name_has_one_first_dot(bytes@, end as int, dot as int); }
        assert(end == dot && start == dot + 1);
        assert(bytes@ =~= bytes@.take(end as int) + seq![46u8] + bytes@.skip(start as int));
    } else {
        assert(bytes@[dot as int] != 46u8);
        assert(false);
    }
}

/// A search begins with nothing behind it.
proof fn nothing_is_passed_before_the_header(bytes: Seq<u8>, name: Seq<u8>)
    ensures auth_step::none_before(bytes, name, 0),
{
}

/// No session goes on into the next cookie of its header.
proof fn a_value_ends_with_its_cookie(bytes: Seq<u8>, name: Seq<u8>, from: int, limit: int, start: int, end: int, at: int)
    requires
        auth_step::cookie_at(bytes, from, limit),
        auth_step::is_value(bytes, name, from, limit, start, end),
        start <= at < end,
    ensures bytes[at] != 59,
{
    assert(from <= at < limit);
}

/// The days that a column holds have no gap.
proof fn a_day_between_two_that_fit_fits(earlier: i64, day: i64, later: i64)
    requires bind_step::fits_column(earlier), bind_step::fits_column(later), earlier <= day <= later,
    ensures bind_step::fits_column(day),
{
}

fn a_later_cut_still_sees_a_layout(id: u128, generation: u64, read: u64, later: u64)
    requires read <= later,
{
    let before = layout_visibility::visible_layout(id, generation, read);
    let after = layout_visibility::visible_layout(id, generation, later);
    assert(before ==> after);
    assert(!before && after ==> read < generation && generation <= later);
}

fn the_nil_id_names_no_enrollment(generation: u64, observed: u64) {
    let unnamed = layout_visibility::visible_layout(0, generation, observed);
    assert(!unnamed);
}

} // verus!
