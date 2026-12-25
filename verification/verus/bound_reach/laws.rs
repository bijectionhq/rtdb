//! Why the first rows are enough for a page.

use crate::bound_reach::{Step, beneath};
use vstd::prelude::*;

verus! {

spec fn first<T>(rows: Seq<T>, count: nat) -> Seq<T> { if count <= rows.len() { rows.take(count as int) } else { rows } }

/// At most `fetch` rows after the first `offset`.
spec fn page<T>(rows: Seq<T>, offset: nat, fetch: nat) -> Seq<T> {
    if offset <= rows.len() { first(rows.skip(offset as int), fetch) } else { Seq::empty() }
}

/// BOUND-REACH-1. A page over a projection of sorted rows is the same page over the first `offset + fetch` of them.
proof fn a_page_reads_no_later_row<T, U>(rows: Seq<T>, copy: spec_fn(T) -> U, offset: nat, fetch: nat)
    ensures page(rows.map_values(copy), offset, fetch) =~= page(first(rows, offset + fetch).map_values(copy), offset, fetch),
{
}

/// Nothing stops early beneath a filter.
fn a_filter_wants_every_row(wanted: Option<usize>) -> (out: Option<usize>)
    ensures out is None,
{
    beneath(Step::Filter, wanted)
}

}
