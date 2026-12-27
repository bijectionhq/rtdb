//! Composition laws for registered retirements, bound parameters, shared attachments and projected floors.

use crate::{argument_step, attached_session_step, listed_retirement_step, pg_type_step::PgType, retention_w36_step};
use vstd::prelude::*;

verus! {

/// One registration covers one retirement, so it can never stand for two that differ.
proof fn a_registration_covers_one_retirement(
    registered: listed_retirement_step::Bounds, one: listed_retirement_step::Bounds, other: listed_retirement_step::Bounds,
)
    requires
        listed_retirement_step::same_retirement(true, registered, one),
        listed_retirement_step::same_retirement(true, registered, other),
    ensures one == other,
{
}

/// A value of fixed width has a column of its own type, whichever format it comes in.
proof fn a_fixed_value_keeps_its_type(ty: PgType, text: bool)
    requires argument_step::width(ty) is Some,
    ensures argument_step::stated(ty, text) == Some(ty),
{
}

/// Binary text goes to a text column, so the bytes of no other stated type are taken as text.
proof fn only_text_is_taken_as_text(ty: PgType)
    requires argument_step::stated(ty, false) is Some, argument_step::filled(ty, false) is Utf8,
    ensures argument_step::textual(ty), argument_step::stated(ty, false) == Some(PgType::Text),
{
}

/// An attachment that no longer continues the placement never displaces the one that did.
proof fn a_session_stays_where_it_went_on<T>(next: T, held: T)
    ensures
        attached_session_step::shares(None, attached_session_step::shares(Some(next), held)) == next,
{
}

/// No recorded time lies before the one from which an undated lane holds.
proof fn an_undated_lane_holds_all_history(recorded: Option<i64>)
    ensures retention_w36_step::holds_from(None) <= retention_w36_step::holds_from(recorded),
{
}

/// A lane stands at one position, so it tells the time of no other floor.
proof fn a_lane_tells_the_time_of_one_floor(lane: Option<(u64, Option<i64>)>, one: u64, other: u64)
    requires retention_w36_step::stands_at(lane, one), retention_w36_step::stands_at(lane, other),
    ensures one == other,
{
}

}
