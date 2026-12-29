#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;
extern crate self as rtdb_storage_encoding;
#[path = "../../../rust/crates/schema/src/expiry.rs"]
mod row_expiry;

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;

#[path = "../../../rust/crates/read/src/expiry.rs"]
mod expiry;
#[path = "../../../rust/crates/domain/src/liveness.rs"]
mod liveness;
#[path = "../../../rust/crates/storage-encoding/src/primary_order.rs"]
mod primary_order;
#[path = "../../../rust/crates/read/src/count_contributors/cursor.rs"]
mod cursor;
#[path = "../../../rust/crates/read/src/count_contributors/frame.rs"]
mod frame;

use cursor::{Measure, PAGE_OCCURRENCES, Projection, advances, measured, ordered};
use frame::Frame;
use primary_order::{Coordinate, before, precedes_in};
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
    ensures (a != b) == (liveness::live(out, a) != liveness::live(out, b)),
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
        lex::order(key, key);
    }
}

proof fn transitive(a: Coordinate, b: Coordinate, c: Coordinate)
    requires before(a, b), before(b, c),
    ensures before(a, c),
{
    if lex::before(a.0, b.0) && lex::before(b.0, c.0) {
        lex::transitive(a.0, b.0, c.0);
    }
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
    lex::order(a.0, b.0);
    assert(a != b);
}

// The same pieces, counted and kept. A row's charge is therefore the length
// of its frame, whatever the pieces are and wherever the count overflows.
fn same_charge(pieces: &[&[u8]]) -> (out: Option<(u64, Vec<u8>)>)
    ensures out matches Some((charge, bytes)) ==> bytes@.len() == charge,
{
    let mut counted = Frame::counting();
    let mut kept = Frame::keeping();
    let mut i = 0usize;
    while i < pieces.len()
        invariant
            i <= pieces@.len(), counted.exact(), kept.exact(),
            counted.used() == kept.used(), kept.kept() is Some,
        decreases pieces@.len() - i,
    {
        let count = counted.put(pieces[i]);
        let keep = kept.put(pieces[i]);
        assert(count.is_some() == keep.is_some());
        if count.is_none() || keep.is_none() { return None; }
        i += 1;
    }
    Some((counted.charge(), kept.into_bytes()))
}

#[verifier::opaque]
spec fn spent<T, E>(rows: Seq<T>, cost: Measure<T, E>, from: int, to: int) -> int
    decreases to - from,
{
    if from >= to { 0 } else {
        (match cost(rows[from]) { Ok(bytes) => bytes as int, Err(_) => 0 }) + spent(rows, cost, from + 1, to)
    }
}

// What a page is charged is the sum of its own rows, with nothing for the
// row that ended it.
proof fn prefix_charge<T, E>(rows: Seq<T>, cost: Measure<T, E>, limit: u64, remaining: u64, i: usize)
    requires remaining <= limit, i <= rows.len(), rows.len() <= usize::MAX,
    ensures measured(rows, cost, limit, remaining, i) matches Ok(Some((taken, bytes))) ==> {
        &&& i <= taken <= rows.len()
        &&& bytes == limit - remaining + spent(rows, cost, i as int, taken as int)
    },
    decreases rows.len() - i,
{
    reveal(measured);
    reveal(spent);
    if i < rows.len() && i < PAGE_OCCURRENCES {
        if let Ok(bytes) = cost(rows[i as int]) {
            if bytes <= remaining {
                prefix_charge(rows, cost, limit, (remaining - bytes) as u64, (i + 1) as usize);
            }
        }
    }
}

// An estimate one byte short of the encoding admits a row that does not fit.
proof fn one_byte_short<T, E>(row: T, estimate: Measure<T, E>, encoded: Measure<T, E>, limit: u64)
    requires
        limit < u64::MAX,
        estimate(row) == Ok::<u64, E>(limit),
        encoded(row) == Ok::<u64, E>((limit + 1) as u64),
    ensures
        measured(seq![row], estimate, limit, limit, 0) == Ok::<Option<(usize, u64)>, E>(Some((1usize, limit))),
        measured(seq![row], encoded, limit, limit, 0) == Ok::<Option<(usize, u64)>, E>(None),
{
    assert(seq![row].len() == 1 && seq![row][0] == row);
    reveal_with_fuel(measured, 2);
}

}

fn main() {}
