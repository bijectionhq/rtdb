//! Composition laws for the login and the keys of an account, the window of a feed, the objects beside a head and the stored
//! values of a series.

use crate::{admin_step, numeric_w40_step as numeric, window_step};
use vstd::prelude::*;

verus! {

/// A key made later never begins with an earlier millisecond.
proof fn keys_keep_the_order_of_their_times(earlier: int, later: int)
    requires earlier <= later, admin_step::millis_of(earlier) is Some,
    ensures
        admin_step::millis_of(later) is Some,
        admin_step::millis_of(earlier)->0 <= admin_step::millis_of(later)->0,
{
}

/// RTDB takes the time of every key that a client makes.
proof fn a_made_key_is_dated(micros: int)
    requires admin_step::millis_of(micros) is Some,
    ensures admin_step::after_1970(admin_step::millis_of(micros)->0),
{
}

/// Only a registration at the cursor, of an interest that is waited for, brings a window nearer to its first page.
proof fn a_gap_takes_nothing_from_a_window(at_cursor: bool, awaited: bool)
    ensures window_step::registration_spec(at_cursor, awaited) is Take <==> at_cursor && awaited,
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
