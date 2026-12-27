//! Composition laws for the login and the keys of an account, the window of a feed, the objects beside a head and the stored
//! values of a series.

use crate::{admin_step, archive_step, head_objects_step, numeric_w40_step as numeric, window_step};
use vstd::prelude::*;

verus! {

/// A sweep that goes on from a cursor asks for the page that the cursor names, and only a new one can ask for the first.
proof fn a_later_page_has_a_cursor(at: Option<u64>)
    ensures archive_step::ordinal_after(at) > 0 ==> at is Some,
{
}

/// A key made later never begins with an earlier millisecond.
proof fn keys_keep_the_order_of_their_times(earlier: int, later: int)
    requires earlier <= later, admin_step::millis_of(earlier) is Some,
    ensures
        admin_step::millis_of(later) is Some,
        admin_step::millis_of(earlier)->0 <= admin_step::millis_of(later)->0,
{
}

/// Only a registration at the cursor, of an interest that is waited for, brings a window nearer to its first page.
proof fn a_gap_takes_nothing_from_a_window(at_cursor: bool, awaited: bool)
    ensures window_step::registration_spec(at_cursor, awaited) is Take <==> at_cursor && awaited,
{
}

/// A key lies in two folders only where the longer one lies in the shorter. So folders side by side share no object.
proof fn an_object_has_one_line_of_folders(key: Seq<u8>, outer: Seq<u8>, inner: Seq<u8>)
    requires
        head_objects_step::below(key, outer),
        head_objects_step::below(key, inner),
        outer.len() < inner.len(),
    ensures head_objects_step::below(inner, outer),
{
    assert(key[outer.len() as int] == inner[outer.len() as int]);
    assert forall|j: int| 0 <= j < outer.len() implies #[trigger] inner[j] == outer[j] by {
        assert(key[j] == inner[j]);
        assert(key[j] == outer[j]);
    }
}

/// A read leaves no doubt, and a write is called free of one only where no request left or the store judged it.
proof fn only_a_write_leaves_a_doubt(failure: head_objects_step::Failure)
    ensures
        !(head_objects_step::told_of_read(failure) is Ambiguous),
        head_objects_step::told_of_write(failure) is Ambiguous <==> failure is Unknown,
        !(failure is Unknown) ==> head_objects_step::told_of_read(failure) == head_objects_step::told_of_write(failure),
{
}

proof fn a_tag_names_one_value(one: numeric::Stored, other: numeric::Stored)
    requires numeric::tag_of(one) == numeric::tag_of(other),
    ensures one == other,
{
}

proof fn a_tag_names_one_spacing(one: numeric::Spaced, other: numeric::Spaced)
    requires numeric::spacing_of(one) == numeric::spacing_of(other),
    ensures one == other,
{
}

}
