//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;
use crate::{access_step, ranges_step};

verus! {

fn home_after_inventory_still_needs_all_places(prior: Option<access_step::PlaceDemand>) {
    let inventory = access_step::system_demand(prior, access_step::PlaceDemand::EveryPlace);
    let both = access_step::system_demand(Some(inventory), access_step::PlaceDemand::Home);
    assert(both is EveryPlace);
}

fn parsed_uuid_requires_plain_nonnull_text(
    tag: access_step::IdentityTag, width: Option<i32>, utf8: bool, cast: bool, null: bool,
) {
    let read = access_step::identity_read(width, utf8, tag);
    let cell = access_step::uuid_cell(read, cast, null);
    assert(cell is Parse <==> (utf8 && tag is Plain && cast && !null));
}

/// A clock that goes on leaves no due tried for a shorter time.
proof fn a_later_clock_waits_no_shorter(one: i64, other: i64, wait: i64)
    requires one <= other,
    ensures ranges_step::moved(one, wait) <= ranges_step::moved(other, wait),
{
}

/// A desk whose clock goes on and whose dues stand near looks for no wrong one.
proof fn a_steady_clock_looks_for_nothing(now: i64, read_at: i64)
    requires read_at <= now,
    ensures !ranges_step::looks(false, now, read_at),
{
}

/// Even a later nonterminal argument cannot restore projection demand after a known answer.
fn a_skipped_suffix_cannot_attach_sleep(index: usize, selected_later: bool) {
    let closed = crate::expression_step::still_reaches(true, true);
    let later = crate::expression_step::still_reaches(closed, selected_later);
    let rule = crate::expression_step::argument_rule(crate::expression_step::ArgumentUse::Coalesce, index, later);
    let demand = crate::expression_step::argument_demand(crate::expression_step::EffectDemand::Projection, rule);
    let answer = crate::expression_step::sleep_answer(demand, false, true);
    assert(answer is Null);
}

/// Of the catalog constants, only PG_GET_EXPR accepts two arguments and also a bare reference.
fn only_a_bare_form_takes_two_arguments(name: crate::expression_step::CatalogName) {
    let two = crate::expression_step::arity_ok(name, Some(2));
    let bare = crate::expression_step::arity_ok(name, None);
    assert(two ==> (bare && name is GetExpr));
}

/// Adding the optional third argument keeps every accepted two-argument call.
fn an_optional_argument_takes_nothing_away(name: crate::expression_step::CatalogName) {
    let two = crate::expression_step::arity_ok(name, Some(2));
    let three = crate::expression_step::arity_ok(name, Some(3));
    assert(two ==> three);
}

}
