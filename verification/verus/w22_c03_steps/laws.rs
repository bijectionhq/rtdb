//! Composition laws for the decisions used by the six production callers.

use crate::{basis_step, iso_step, procedure_step, publication_step};
use crate::publication_step::{Edit, edit_address, mention, known_place, owes_description, span_write};
use vstd::prelude::*;

verus! {

/// Only definitions discharge a row's description obligation, even when the answer is Home.
fn publication_placement_sources(table: u32, placed: bool, described: Option<bool>) {
    let definition = edit_address(Edit::Define(table, placed));
    let row = edit_address(Edit::Row(table));
    assert(definition is Some && row is Some);
    if let (Some(d), Some(r)) = (definition, row) {
        let stated = mention(d);
        let asked = mention(r);
        assert(stated == Some((table, Some(placed))));
        assert(asked == Some((table, None)));
        if let (Some((_, fact)), Some((_, request))) = (stated, asked) {
            let from_request = known_place(request, fact);
            let final_place = known_place(from_request, described);
            let owes = owes_description(from_request);
            let blocked = span_write(table, placed);
            assert(!owes && final_place == Some(placed));
            assert(blocked is Some <==> final_place == Some(true));
        }
    }
}

/// Only one of the two choice sections can carry a condition.
/// A condition without fallback edits still announces the alternative in its own cell.
fn routed_condition<T: Copy>(placed: Option<bool>, condition: Option<T>)
    -> (out: (Option<T>, Option<T>, bool, bool))
    ensures
        out.0 == if placed == Some(true) { None } else { condition },
        out.1 == if placed == Some(true) { condition } else { None },
        out.2 == (out.0 is Some),
        out.3 == (out.1 is Some),
        (out.2 || out.3) == (condition is Some),
        !(out.2 && out.3),
{
    let choice = publication_step::choice_cells(placed, condition, None);
    let sections = publication_step::sections(false, true, None, (None, None), choice, (None, None));
    let home = sections[2].1;
    let span = sections[5].1;
    (home, span, publication_step::has_second_arm(home.is_some(), 0), publication_step::has_second_arm(span.is_some(), 0))
}

/// A later edit that says nothing of a table leaves what an earlier one said, and a description never replaces either.
proof fn a_description_never_replaces_a_definition(stated: Option<bool>, held: Option<bool>, described: Option<bool>)
    requires stated is Some || held is Some,
    ensures
        publication_step::first_of(publication_step::first_of(stated, held), described)
            == publication_step::first_of(stated, held),
{
}

/// The state that an enabled step leads to has its own place in the same table, so a table never leads out of itself.
proof fn an_enabled_step_stays_in_its_table(state: int, delta: int, first: int, last: int)
    requires procedure_step::lands(state, delta, first, last),
    ensures 0 <= state + delta - first < procedure_step::states(first, last),
{
}

/// A plan with one more cell leaves strictly less of both limits.
proof fn a_wider_plan_costs_more(encoded: int, longer: int, cells: int)
    requires encoded <= longer,
    ensures
        procedure_step::plan_fuel(cells) < procedure_step::plan_fuel(cells + 1),
        procedure_step::plan_bytes(encoded, cells) < procedure_step::plan_bytes(longer, cells + 1),
{
}

/// A basis holds exactly the instants that have a text.
proof fn a_basis_holds_what_has_a_text(seconds: int)
    ensures basis_step::held(seconds) <==> iso_step::supported(seconds),
{
}

/// A second has one cycle and one place in it, so what is written is what is read back.
proof fn a_second_has_one_cycle(one: int, other: int, cycles: int, others: int)
    requires
        -719_528 * 86_400 <= one < (3_652_425 - 719_528) * 86_400,
        -719_528 * 86_400 <= other < (3_652_425 - 719_528) * 86_400,
        iso_step::cycled(one, cycles) == iso_step::cycled(other, others),
    ensures one == other, cycles == others,
{
}

/// No time of day is past the midnight that ends the day.
proof fn a_clock_ends_with_its_day(hour: int, minute: int, second: int, nanos: int)
    requires iso_step::on_clock(hour, minute, second, nanos),
    ensures iso_step::since_midnight(hour, minute, second) <= 86_400,
{
}

/// Two times within a day that lie on the same second show the same clock.
proof fn a_second_of_the_day_has_one_clock(one: (int, int, int), other: (int, int, int))
    requires
        0 <= one.1 < 60, 0 <= one.2 < 60, 0 <= other.1 < 60, 0 <= other.2 < 60,
        iso_step::since_midnight(one.0, one.1, one.2) == iso_step::since_midnight(other.0, other.1, other.2),
    ensures one == other,
{
}

}
