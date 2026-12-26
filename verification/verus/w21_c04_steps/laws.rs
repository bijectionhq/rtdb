//! Composition laws for the decisions used by the six production callers.

use crate::{cut_step, ending_step, fork_page_step, loss_step, section_step, size_step};
use vstd::prelude::*;

verus! {

fn a_hidden_suffix_is_charged_at_the_next_visible_fork(prefix: u64, suffix: u64, last: u64, next: u64) {
    let hidden = fork_page_step::count_fork(prefix, suffix, false);
    let cursor = fork_page_step::finish_page(true, Some(last), hidden.0, hidden.1);
    assert(cursor == Some((prefix, Some(last))));
    let visible = fork_page_step::count_fork(hidden.0, hidden.1, true);
    let advanced = fork_page_step::finish_page(true, Some(next), visible.0, visible.1);
    assert(advanced == Some((fork_page_step::total(prefix, hidden.1) as u64, Some(next))));
    assert(visible.1 == 0);
}

/// M59. Both the decision and any accepted wire tag survive the reverse trip.
fn a_told_basis_is_read_back(basis: loss_step::Basis, tag: i32) {
    let written = loss_step::basis_number(basis);
    let read = loss_step::basis_read(written);
    assert(read == Some(basis));
    if let Some(decoded) = loss_step::basis_read(tag) {
        let canonical = loss_step::basis_number(decoded);
        assert(canonical == tag);
    } else {
        assert(tag != 1 && tag != 2);
    }
}

/// A statement, even an all-zero one, has a different width from either database identifier.
fn a_digest_names_no_database(bytes: &[u8]) {
    let database = loss_step::names_database(bytes);
    let statement = loss_step::is_statement_digest(bytes);
    assert(statement is Some <==> bytes@.len() == 32);
    assert(database ==> statement is None);
    if let Some(digest) = statement {
        assert(!database && digest@ == bytes@);
    }
}

/// The continuation and the last page together count every withheld name exactly once.
fn finishing_two_fork_pages<T>(last: T, prefix: u64, trailing: u64) {
    let first = fork_page_step::finish_page(true, Some(last), prefix, trailing);
    let second = fork_page_step::finish_page(false, None::<T>, 0, trailing);
    assert(first == Some((prefix, Some(last))));
    assert(second == Some((trailing, None::<T>)));
    let never_disclosed = fork_page_step::finish_page(true, None::<T>, prefix, trailing);
    assert(never_disclosed is None);
}

/// The page that ends at a cursor and the count that the next page takes up lose no fork between them.
proof fn a_cursor_hands_its_trailing_forks_on(named_over: u64, trailing: u64)
    requires named_over + trailing <= u64::MAX,
    ensures fork_page_step::total(named_over, trailing) == named_over + fork_page_step::total(0, trailing),
{
}

/// The first of three failures stands, however the other two follow.
fn the_first_of_three_failures_stands(first: u8, second: Option<u8>, third: Option<u8>) -> (kept: Option<u8>)
    ensures kept == Some(first),
{
    ending_step::first_failure(ending_step::first_failure(Some(first), second), third)
}

/// A process with a failure never ends as one that only recorded a cause.
fn a_failure_outranks_the_recorded_cause(failure: u8, cause: Option<u8>) -> (end: ending_step::Ending<u8, u8>)
    ensures end == ending_step::Ending::<u8, u8>::Failed(failure),
{
    ending_step::ending(Some(failure), cause)
}

/// Sections add up to the same bytes in every order, also where the sum meets its limit.
proof fn sections_add_up_in_any_order(held: usize, one: usize, other: usize)
    ensures
        section_step::sum(section_step::sum(held, one), other) == section_step::sum(section_step::sum(held, other), one),
{
}

/// No section that takes something is lost against one that takes nothing.
fn an_empty_section_is_never_the_largest(held: section_step::RootSection, bytes: usize, empty: section_step::RootSection, page: section_step::RootPage) -> (largest: Option<(section_step::RootSection, usize)>)
    ensures largest == Some((held, bytes)),
{
    section_step::larger(Some((held, bytes)), section_step::takes_of(empty, 0, page))
}

/// Either stage of charging a field can refuse, including a value after a key that just fits.
fn a_field_charges_one_tag_then_its_name_and_value(total: u64, key: u64, value: u64) -> (out: Option<u64>)
    ensures size_step::exact(out, total + 1 + key + value),
{
    match size_step::field_grown(total, key) {
        Some(named) => size_step::grown(named, value),
        None => None,
    }
}

/// Two exact answers about one sum are the same, refusals included.
proof fn an_exact_total_is_the_only_one(one: Option<u64>, other: Option<u64>, sum: int)
    requires size_step::exact(one, sum), size_step::exact(other, sum),
    ensures one == other,
{
}

/// A local read retains its identity without confirmation, and only absence can trigger a fallback.
fn local_reads_preserve_the_cut_and_refusal(local: Result<Option<u64>, u8>) -> (out: Result<Option<(u64, bool)>, u8>)
    ensures out == match local {
        Ok(Some(read)) => Ok(Some((read, false))),
        Ok(None) => Ok(None),
        Err(error) => Err(error),
    },
{
    match cut_step::from_local(local) {
        Ok(Some(read)) => Ok(Some(read.into_read())),
        Ok(None) => Ok(None),
        Err(error) => Err(error),
    }
}

/// A longer time is never reported as a shorter one.
proof fn a_longer_cut_reports_no_less(short: u128, long: u128)
    requires short <= long,
    ensures cut_step::reported(short) <= cut_step::reported(long),
{
}

}
