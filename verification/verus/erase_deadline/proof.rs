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

}

fn main() {}
