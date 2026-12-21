#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/count_contributors/cursor.rs"]
mod cursor;

use cursor::{Coordinate, Projection, advances, before, ordered, shared, smaller};
use vstd::prelude::*;

verus! {

proof fn transitive(a: Coordinate, b: Coordinate, c: Coordinate)
    requires before(a, b), before(b, c),
    ensures before(a, c),
{
    let i = choose|i: int| #[trigger] shared(a.0, b.0, i) && smaller(a, b, i);
    let j = choose|j: int| #[trigger] shared(b.0, c.0, j) && smaller(b, c, j);
    let k = if i < j { i } else { j };
    assert forall|n: int| 0 <= n < k implies a.0[n] == c.0[n] by {
        assert(a.0[n] == b.0[n] && b.0[n] == c.0[n]);
    }
    assert(shared(a.0, c.0, k));
    if i < j { assert(b.0[i] == c.0[i]); }
    if j < i { assert(a.0[j] == b.0[j]); }
    assert(smaller(a, c, k));
}

// Induction from the page boundary (index -1) and from any earlier
// contributor. The identity deliberately contains no occurrence tag or end.
proof fn strict_page<T>(prior: Option<Coordinate>, page: Seq<T>, project: Projection<T>, i: int, j: int)
    requires
        ordered(prior, page, project, page.len() as int),
        -1 <= i < j < page.len(),
        i == -1 ==> prior is Some,
    ensures
        before(if i == -1 { prior.unwrap() } else { project(page[i]) }, project(page[j])),
        (if i == -1 { prior.unwrap() } else { project(page[i]) }) != project(page[j]),
    decreases j - i,
{
    let a = if i == -1 { prior.unwrap() } else { project(page[i]) };
    let b = project(page[j]);
    assert(advances(prior, page, project, j));
    if i + 1 < j {
        strict_page(prior, page, project, i, j - 1);
        transitive(a, project(page[j - 1]), b);
    }
    assert(before(a, b));
    let k = choose|k: int| #[trigger] shared(a.0, b.0, k) && smaller(a, b, k);
    assert(a != b);
}

}

fn main() {}
