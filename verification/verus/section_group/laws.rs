//! Laws of the marks that a group of writes leaves on the sections of a live segment.

use crate::section_mark::{over, run, stepped, told, Mark, Seen};
use vstd::prelude::*;

verus! {

proof fn a_run_splits_anywhere(mark: Mark, first: Seq<Seen>, then: Seq<Seen>, generation: u64)
    ensures run(mark, first + then, generation) == run(run(mark, first, generation), then, generation),
    decreases then.len(),
{
    if then.len() == 0 {
        assert(first + then =~= first);
    } else {
        a_run_splits_anywhere(mark, first, then.drop_last(), generation);
        assert((first + then).drop_last() =~= first + then.drop_last());
        assert((first + then).last() == then.last());
    }
}

/// The mark after a group whose writes are listed.
fn over_all(mark: Mark, writes: &Vec<Seen>, generation: u64) -> (out: Mark)
    ensures out == run(mark, writes@, generation),
{
    let see = |write: &Seen| -> (seen: Seen) ensures seen == *write { *write };
    let ghost shown = see;
    let out = over(mark, generation, writes.as_slice(), see);
    proof {
        let seen = choose|seen: Seq<Seen>| #[trigger] told(writes@, shown, seen) && out == run(mark, seen, generation);
        assert forall|i: int| 0 <= i < writes@.len() implies seen[i] == writes@[i] by {
            assert(call_ensures(shown, (&writes@[i],), seen[i]));
        }
        assert(seen =~= writes@);
    }
    out
}

/// SECTION-GROUP-1: a head that took a group has the marks of a head that took the group in two parts. So a promoted group and
/// the replay of its records one by one agree.
fn a_group_is_its_parts(mark: Mark, writes: &Vec<Seen>, first: &Vec<Seen>, then: &Vec<Seen>, generation: u64) -> (out: (Mark, Mark))
    requires writes@ == first@ + then@,
    ensures out.0 == out.1,
{
    let whole = over_all(mark, writes, generation);
    let part = over_all(mark, first, generation);
    let parts = over_all(part, then, generation);
    proof { a_run_splits_anywhere(mark, first@, then@, generation); }
    (whole, parts)
}

/// The writes of a group stand in the order of their positions.
spec fn in_order(seen: Seq<Seen>) -> bool {
    forall|i: int, j: int| 0 <= i < j < seen.len() ==> (#[trigger] seen[i]).position < (#[trigger] seen[j]).position
}

/// `seen[i]` wrote rows of the generation and did not derive the section.
spec fn is_gap(seen: Seen, generation: u64) -> bool { seen.wrote_rows && !seen.indexed && generation <= seen.position }

proof fn a_gap_lasts(mark: Mark, seen: Seq<Seen>, generation: u64, i: int)
    requires in_order(seen), 0 <= i < seen.len(), is_gap(seen[i], generation),
    ensures ({
        let out = run(mark, seen, generation);
        !out.complete && (out.last_rows_at matches Some(last) && generation <= last)
    }),
    decreases seen.len(),
{
    let before = seen.drop_last();
    if i < seen.len() - 1 {
        assert(before[i] == seen[i]);
        assert forall|j: int, k: int| 0 <= j < k < before.len() implies (#[trigger] before[j]).position < (#[trigger] before[k]).position by {
            assert(before[j] == seen[j] && before[k] == seen[k]);
        }
        a_gap_lasts(mark, before, generation, i);
        assert(seen[i].position < seen[seen.len() - 1].position);
    }
    assert(run(mark, seen, generation) == stepped(run(mark, before, generation), seen.last(), generation));
}

/// SECTION-GROUP-2: a section whose mark is complete after a group was derived by every write of the group that wrote rows of its
/// generation. So a flush that publishes the section leaves out no row of the group.
fn a_complete_section_misses_no_write(mark: Mark, writes: &Vec<Seen>, generation: u64) -> (out: Mark)
    requires in_order(writes@),
    ensures out.complete ==> forall|i: int| 0 <= i < writes@.len() ==> !is_gap(#[trigger] writes@[i], generation),
{
    let out = over_all(mark, writes, generation);
    proof {
        assert forall|i: int| 0 <= i < writes@.len() && out.complete implies !is_gap(#[trigger] writes@[i], generation) by {
            if is_gap(writes@[i], generation) { a_gap_lasts(mark, writes@, generation, i); }
        }
    }
    out
}

}
