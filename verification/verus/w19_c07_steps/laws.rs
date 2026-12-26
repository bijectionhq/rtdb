//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;
use crate::{access_step, ranges_step};
use crate::settings_step::{Unit, fixed_bytes, micros_per_unit, with_guc};
use crate::{change_step, delivery, page_end::{PageBound, page_bound}};

verus! {

/// Advancing a head cannot remove a position from an already admitted interval.
fn an_interval_grows_with_the_head(
    cursor: Option<u64>, floor: u64, until: Option<u64>, head: u64, later: u64,
)
    requires head <= later,
{
    let after = change_step::starts_after(cursor, floor);
    let expired = delivery::expired_by_version(after, floor);
    assert(expired == (cursor matches Some(at) && at < floor));
    let first = page_bound(after, until, head);
    let next = page_bound(after, until, later);
    if let PageBound::Through(end) = first {
        assert(next matches PageBound::Through(upper) && end <= upper);
    }
}

fn a_drop_is_later_than_all_before(generation: u64, drop_at: u64, after: u64, upper: u64, written: u64) {
    let ends = change_step::drops_within(generation, drop_at, after, upper);
    let before = change_step::before_drop(written, drop_at);
    let limit = change_step::image_limit(upper, generation, drop_at, Some(written));
    assert(ends && before ==> (after < generation && written < generation && generation <= upper));
    assert(ends && before ==> written <= limit < generation);
}

fn units_grow_in_their_order() {
    let us = micros_per_unit(Unit::Micros);
    let ms = micros_per_unit(Unit::Millis);
    let seconds = micros_per_unit(Unit::Seconds);
    let minutes = micros_per_unit(Unit::Minutes);
    let hours = micros_per_unit(Unit::Hours);
    let days = micros_per_unit(Unit::Days);
    assert(0 < us < ms < seconds < minutes < hours < days);
}

fn a_setting_outweighs_its_texts(database: usize, zone: usize, app: usize, name: usize, value: usize) {
    let charged = match fixed_bytes(database, zone, Some(app)) {
        Some(base) => with_guc(base, name, value),
        None => None,
    };
    assert(charged is None <==> database + zone + app + name + value + 1088 > usize::MAX);
    assert(charged matches Some(total) ==> total == database + zone + app + name + value + 1088);
}

/// A selection within budget also fits at every prefix of both input lists.
fn a_fitting_selection_fitted_before(existing: usize, incoming: usize, prefix: usize, part: usize)
    requires prefix <= existing, part <= incoming,
{
    let fits = access_step::selection_fits(existing, incoming);
    let earlier = access_step::selection_fits(prefix, part);
    let reversed = access_step::selection_fits(incoming, existing);
    assert(fits ==> earlier);
    assert(fits == reversed);
}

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

/// Permitting argument ordering and permitting an explicit set quantifier are disjoint.
fn an_ordered_aggregate_takes_no_quantifier(form: crate::expression_step::AggregateForm, distinct: bool) {
    let ordered = crate::expression_step::aggregate_order_allowed(form, 1);
    let explicit = crate::expression_step::quantifier(form, Some(distinct));
    let omitted = crate::expression_step::quantifier(form, None);
    assert(ordered ==> explicit is Invalid);
    assert(omitted is All);
}

/// Widening depends on the kinds present, independently of leg order and grouping.
fn sum_widening_is_order_independent(
    a: crate::expression_step::SumInputs,
    b: crate::expression_step::SumInputs,
    c: crate::expression_step::SumInputs,
) {
    let ab = crate::expression_step::sum_widens(a, b);
    let ba = crate::expression_step::sum_widens(b, a);
    let bc = crate::expression_step::sum_widens(b, c);
    let left = crate::expression_step::sum_widens(ab, c);
    let right = crate::expression_step::sum_widens(a, bc);
    assert(ab == ba);
    assert(left == right);
}

}
