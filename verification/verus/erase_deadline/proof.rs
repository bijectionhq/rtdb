#[path = "../../../rust/crates/erasure/src/passes/erasure/deadline.rs"]
mod production;

use vstd::prelude::*;

verus! {

/// A review armed by `next_review` is due by the start of paging. Served late, at a true time past that start, it pages
/// under any witness of that time and under none.
fn a_review_served_in_the_margin_pages(regular: Option<i64>, from: i64, Ghost(now): Ghost<int>, upper: Option<i64>)
    requires
        from <= now,
        upper matches Some(upper) ==> now <= upper,
{
    let review = production::next_review(regular, from);
    assert(review <= from);
    let paged = production::pages(Some(from), upper);
    assert(paged);
}

/// Where the work starts before the paging, the review stops at that start until the work is driven, and never after the
/// start of paging.
fn a_review_stops_at_the_work_and_then_at_the_page(regular: Option<i64>, start: i64, from: i64, upper: i64)
    requires
        start <= from,
{
    let driven = production::pages(Some(start), Some(upper));
    let review = production::next_review(regular, production::next_stop(driven, start, from));
    assert(review <= from);
    assert(upper < start ==> !driven && review <= start);
}

/// The wait for a member's next instant is shorter than one period.
fn an_instant_is_less_than_a_period_away(after: u64, phase: u64, period: u64)
    requires
        phase < period,
{
    let wait = production::until_instant(after, phase, period);
    assert(wait < period);
}

}

fn main() {}
