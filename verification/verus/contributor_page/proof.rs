#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/expiry.rs"]
mod expiry;
#[path = "../../../rust/crates/typed/src/primary_order.rs"]
mod primary_order;
#[path = "../../../rust/crates/typed/src/count_contributors/cursor.rs"]
mod cursor;

use cursor::{Projection, advances, ordered};
use primary_order::{Coordinate, before, first_difference, precedes_in, shared, smaller};
use vstd::prelude::*;

// The typed constructors and row liveness come from production. The
// evaluator below projects the timestamp, comparison and null clauses
// of Filter::matches_columns. Other expressions do not form live terms.
pub mod model {
    pub struct Row { pub expires: Option<i64> }
    pub enum Value { Timestamp(i64), Null }
}

pub mod filter {
    use crate::model::Value;
    use vstd::prelude::*;

    pub enum Column { Expires, ValidTo }
    pub enum Compare { Gt, Ge }
    pub enum Filter {
        IsNull(Column),
        Compare { column: Column, op: Compare, value: Value },
        Or(Vec<Filter>),
        Other,
    }

    verus! {
    impl Filter {
        pub open spec fn live_term(&self) -> Option<i64> {
            match self {
                Filter::Or(terms) if terms@.len() == 2 => match (terms@[0], terms@[1]) {
                    (Filter::IsNull(Column::Expires), Filter::Compare {
                        column: Column::Expires, op: Compare::Gt, value: Value::Timestamp(t),
                    }) => Some(t),
                    _ => None,
                },
                _ => None,
            }
        }

        pub open spec fn atom(&self, expires: Option<i64>) -> bool {
            match self {
                Filter::IsNull(Column::Expires) => expires.is_none(),
                Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(t) } =>
                    expires matches Some(end) && match op {
                        Compare::Gt => end > *t,
                        Compare::Ge => end >= *t,
                    },
                _ => false,
            }
        }

        pub open spec fn matches_expiry(&self, expires: Option<i64>) -> bool {
            match self {
                Filter::Or(terms) if terms@.len() == 2 =>
                    terms@[0].atom(expires) || terms@[1].atom(expires),
                _ => false,
            }
        }
    }
    }
}

verus! {

fn expiry_agrees(row: &model::Row, now: i64) -> (out: (filter::Filter, bool))
    ensures
        out.0.live_term() == Some(now),
        out.1 == out.0.matches_expiry(row.expires),
        out.1 == (row.expires.is_none() || (row.expires matches Some(end) && end > now)),
{
    let filter = filter::Filter::live_at(now);
    let visible = row.live_at(now);
    (filter, visible)
}

// A read need only guard rows whose expiry falls in this half-open
// interval. The comparison also covers reversed clocks and equal ends.
fn expiry_transition(row: &model::Row, now: i64, commit: i64) -> (out: bool)
    ensures out == (row.expires matches Some(end) && now < end && end <= commit),
{
    row.live_at(now) && !row.live_at(commit)
}

// Every unequal pair of query instants has a representable expiry witness.
fn clock_witness(a: i64, b: i64) -> (out: Option<i64>)
    ensures (a != b) == (expiry::live(out, a) != expiry::live(out, b)),
{
    Some(if a < b { b } else { a })
}

// Only adjacent primary comparisons are given. At a single key a future
// first slice rules out every later start, even in reverse key order.
proof fn future_slice(reverse: bool, key: Seq<u8>, starts: Seq<i64>, now: i64, i: int)
    requires
        0 <= i < starts.len(),
        now < starts[0],
        forall|j: int| 0 < j < starts.len() ==>
            #[trigger] precedes_in(reverse, (key, starts[j - 1]), (key, starts[j])),
    ensures
        now < starts[i],
        i > 0 ==> starts[0] < starts[i],
    decreases i,
{
    if i > 0 {
        future_slice(reverse, key, starts, now, i - 1);
        assert(precedes_in(reverse, (key, starts[i - 1]), (key, starts[i])));
        first_difference((key, starts[i - 1]), (key, starts[i]), key.len() as int);
    }
}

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
