//! What a test reads beneath a projection, and how often a volatile output is drawn.

use crate::output_sources::*;
use vstd::prelude::*;

verus! {

/// A row by the value of each column.
pub type Row = spec_fn(u32) -> int;

/// `shown` is the output row of the projection for the input row `below`, as far as its copies say.
pub open spec fn shows(outputs: Seq<Output>, inputs: Seq<u32>, passes: bool, below: Row, shown: Row) -> bool {
    &&& forall|at: int| 0 <= at < outputs.len() ==>
        ((#[trigger] outputs[at]).copy_of matches Some(source) ==> shown(outputs[at].id) == below(source))
    &&& passes ==> forall|at: int| 0 <= at < inputs.len() && !names(outputs, inputs[at]) ==>
        shown(#[trigger] inputs[at]) == below(inputs[at])
}

/// Two rows that agree on the columns `reads` have one answer.
pub open spec fn depends_on<T>(test: spec_fn(Row) -> T, reads: Seq<u32>) -> bool {
    forall|one: Row, other: Row| (forall|at: int| 0 <= at < reads.len() ==> one(#[trigger] reads[at]) == other(reads[at]))
        ==> #[trigger] test(one) == #[trigger] test(other)
}

/// The row that a test reads whose columns have been replaced by their sources.
pub open spec fn renamed(found: Seq<(u32, u32)>, below: Row) -> Row {
    |id: u32| if exists|at: int| 0 <= at < found.len() && (#[trigger] found[at]).0 == id {
        below(found[choose|at: int| 0 <= at < found.len() && (#[trigger] found[at]).0 == id].1)
    } else {
        below(id)
    }
}

/// SOURCES-1. A test over the sources answers for an input row what it answered for the output row.
pub proof fn a_test_answers_the_same_beneath<T>(
    test: spec_fn(Row) -> T, reads: Seq<u32>, outputs: Seq<Output>, inputs: Seq<u32>, passes: bool, found: Seq<(u32, u32)>,
    below: Row, shown: Row,
)
    requires
        finds(outputs, inputs, passes, reads, found),
        shows(outputs, inputs, passes, below, shown),
        depends_on(test, reads),
    ensures test(shown) == test(renamed(found, below)),
{
    let moved = renamed(found, below);
    assert forall|at: int| 0 <= at < reads.len() implies shown(#[trigger] reads[at]) == moved(reads[at]) by {
        assert(found[at].0 == reads[at]);
        let first = choose|i: int| 0 <= i < found.len() && (#[trigger] found[i]).0 == reads[at];
        assert(found[first].0 == reads[first]);
        assert(stands_for(outputs, inputs, passes, reads[at], found[first].1));
        assert(moved(reads[at]) == below(found[first].1));
    }
}

/// SOURCES-2. A projection that is part of the one beneath it computes each volatile output of that one exactly once.
pub proof fn each_draw_is_made_once(drawn: Seq<Drawn>, wanted: Seq<Option<u32>>, read: Seq<u32>, inner: Seq<u32>, places: Seq<usize>, at: int)
    requires
        inner.no_duplicates(),
        inner == drawn.map_values(|output: Drawn| output.id),
        forall|id: u32| #[trigger] read.contains(id) ==> wanted.contains(Some(id)),
        draws_are_read(drawn, read),
        picks(wanted, inner, places),
        0 <= at < drawn.len(),
        drawn[at].volatile,
    ensures
        exists|by: int| 0 <= by < places.len() && #[trigger] places[by] == at,
        forall|one: int, other: int| 0 <= one < places.len() && 0 <= other < places.len()
            && #[trigger] places[one] == at && #[trigger] places[other] == at ==> one == other,
{
    assert(read.contains(drawn[at].id));
    let by = choose|by: int| 0 <= by < wanted.len() && wanted[by] == Some(drawn[at].id);
    assert(places[by] < inner.len() && wanted[by] == Some(inner[places[by] as int]));
    assert(inner[at] == drawn[at].id);
    assert(places[by] == at);
}

} // verus!
