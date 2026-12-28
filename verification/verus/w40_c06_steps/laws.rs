//! Client evidence, stored series values, failover certificates and takeover decisions.

use crate::{evidence_w40_step, numeric_w40_step, takeover_w40_step, verifier_w40_step};
use vstd::prelude::*;

verus! {

/// What an unsigned certificate says of its cell changes nothing.
proof fn an_unsigned_takeover_says_nothing(one: bool, other: bool)
    ensures verifier_w40_step::takeover_of(false, one) == verifier_w40_step::takeover_of(false, other),
{
}

/// A key that joined does not join again.
proof fn a_key_joins_once(here: bool)
    ensures !(evidence_w40_step::key_step(here, true) is New),
{
}

/// No two values, and no two spacings, are stored under one tag.
proof fn a_series_tag_names_one_form(
    one: numeric_w40_step::Stored, other: numeric_w40_step::Stored, first: numeric_w40_step::Spaced, second: numeric_w40_step::Spaced,
)
    ensures
        numeric_w40_step::tag_of(one) == numeric_w40_step::tag_of(other) ==> one == other,
        numeric_w40_step::spacing_of(first) == numeric_w40_step::spacing_of(second) ==> first == second,
{
}

/// What several parts cost does not depend on which are added first, also beyond the largest cost.
proof fn costs_add_up_in_any_order(one: int, two: int, three: int)
    requires one >= 0, two >= 0, three >= 0,
    ensures
        numeric_w40_step::capped(numeric_w40_step::capped(one + two) + three)
            == numeric_w40_step::capped(one + numeric_w40_step::capped(two + three)),
{
}

/// A column costs at least what its field alone does.
proof fn a_column_costs_no_less_than_its_field(field: int, samples: int)
    requires field >= 0, samples >= 0,
    ensures numeric_w40_step::capped(field) <= numeric_w40_step::capped(field + 8 * samples),
{
}

/// A list of one part of a certificate is never read as another part.
proof fn a_width_names_one_part(one: takeover_w40_step::Layout, other: takeover_w40_step::Layout)
    ensures takeover_w40_step::width(one) == takeover_w40_step::width(other) ==> one == other,
{
}

}
