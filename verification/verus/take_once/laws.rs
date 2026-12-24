//! What a caller of a search gets. The loop is the one of `Positions::find`, with the answers of its comparison given.

use crate::row_chains::{Chains, Runs};
use crate::take_once::{Held, Search, Step, take};
use vstd::prelude::*;

verus! {

/// The row stands and equals the key.
pub open spec fn answers<T>(rows: Chains<Held<T>>, all: bool, equal: Seq<bool>, row: int) -> bool {
    (!all || !rows.kept(row).taken) && equal[row]
}

/// The search finds the first row of its bucket that stands and is equal, and takes it when a row answers once.
pub fn the_first_equal_row_that_stands_is_taken<T: Copy>(
    rows: &mut Runs<Held<T>>, first: Option<usize>, all: bool, equal: &[bool],
) -> (out: Option<usize>)
    requires
        old(rows).sound(), first matches Some(row) ==> row < old(rows).chains().count(),
        equal@.len() == old(rows).chains().count(),
    ensures
        final(rows).sound(),
        ({
            let (before, now) = (old(rows).chains(), final(rows).chains());
            let bucket = Search { next: first, all }.left(before);
            match out {
                None => {
                    &&& now == before
                    &&& forall|at: int| 0 <= at < bucket.len() ==> !answers(before, all, equal@, #[trigger] bucket[at])
                },
                Some(row) => {
                    &&& exists|at: int| 0 <= at < bucket.len() && #[trigger] bucket[at] == row
                        && forall|sooner: int| 0 <= sooner < at
                            ==> !answers(before, all, equal@, #[trigger] bucket[sooner])
                    &&& answers(before, all, equal@, row as int)
                    &&& now.kept(row as int).item == before.kept(row as int).item
                    &&& now.kept(row as int).taken == (all || before.kept(row as int).taken)
                    &&& forall|other: int| 0 <= other < before.count() && other != row
                        ==> #[trigger] now.kept(other) == before.kept(other)
                },
            }
        }),
{
    let mut search = Search { next: first, all };
    proof { rows.its_chains_are_sound(); }
    let ghost bucket = search.left(rows.chains());
    let ghost mut passed: int = 0;
    loop
        invariant_except_break
            *rows == *old(rows), rows.sound(), search.fits(rows.chains()), search.all == all,
            equal@.len() == rows.chains().count(),
            bucket == (Search { next: first, all }).left(old(rows).chains()),
            0 <= passed <= bucket.len(), search.left(rows.chains()) =~= bucket.subrange(passed, bucket.len() as int),
            forall|at: int| 0 <= at < passed ==> !answers(rows.chains(), all, equal@, #[trigger] bucket[at]),
        ensures
            *rows == *old(rows), rows.sound(), passed == bucket.len(),
            bucket == (Search { next: first, all }).left(old(rows).chains()),
            forall|at: int| 0 <= at < passed ==> !answers(rows.chains(), all, equal@, #[trigger] bucket[at]),
        decreases search.left(rows.chains()).len(),
    {
        let ghost left = search.left(rows.chains());
        match search.step(rows.rows()) {
            Step::Done => { break; }
            Step::Passed => {
                proof {
                    assert(left[0] == bucket[passed]);
                    assert(left.drop_first() =~= bucket.subrange(passed + 1, bucket.len() as int));
                    passed = passed + 1;
                }
            }
            Step::Ask(row) => {
                proof { assert(left[0] == bucket[passed]); }
                if equal[row] {
                    take(rows, row, all);
                    return Some(row);
                }
                proof {
                    assert(left.drop_first() =~= bucket.subrange(passed + 1, bucket.len() as int));
                    passed = passed + 1;
                }
            }
        }
    }
    None
}

}
