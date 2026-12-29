//! Laws of the marks that a group of writes leaves on the sections of a live segment.

use crate::section_mark::{asked, joined, over, run, stepped, told, Mark, Seen};
use crate::section_status::segment_covers_spec;
use vstd::prelude::*;

verus! {

proof fn a_run_splits_anywhere(mark: Mark, first: Seq<Seen>, then: Seq<Seen>, generation: u64)
    ensures run(mark, first + then, generation) == run(run(mark, first, generation), then, generation),
    decreases then.len(),
{
    reveal(run);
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
    reveal(run);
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

spec fn no_gap(seen: Seq<Seen>, generation: u64) -> bool {
    forall|i: int| 0 <= i < seen.len() ==> !is_gap(#[trigger] seen[i], generation)
}

/// The mark of a segment that took no write.
spec fn fresh() -> Mark { Mark { complete: false, last_rows_at: None } }

spec fn covers(mark: Mark, generation: u64) -> bool { segment_covers_spec(mark.last_rows_at, mark.complete, generation) }

proof fn a_segment_covers_without_a_gap(seen: Seq<Seen>, generation: u64)
    requires in_order(seen),
    ensures ({
        let out = run(fresh(), seen, generation);
        &&& covers(out, generation) == no_gap(seen, generation)
        &&& out.last_rows_at is Some ==> seen.len() > 0 && out.last_rows_at->0 <= seen.last().position
    }),
    decreases seen.len(),
{
    reveal(run);
    if seen.len() > 0 {
        let before = seen.drop_last();
        let last = seen.last();
        assert forall|j: int, k: int| 0 <= j < k < before.len() implies (#[trigger] before[j]).position < (#[trigger] before[k]).position by {
            assert(before[j] == seen[j] && before[k] == seen[k]);
        }
        a_segment_covers_without_a_gap(before, generation);
        if before.len() > 0 {
            assert(before.last() == seen[seen.len() - 2]);
            assert(seen[seen.len() - 2].position < seen[seen.len() - 1].position);
        }
        if no_gap(seen, generation) {
            assert forall|i: int| 0 <= i < before.len() implies !is_gap(#[trigger] before[i], generation) by {
                assert(before[i] == seen[i]);
            }
            assert(!is_gap(seen[seen.len() - 1], generation));
        }
        if no_gap(before, generation) && !is_gap(last, generation) {
            assert forall|i: int| 0 <= i < seen.len() implies !is_gap(#[trigger] seen[i], generation) by {
                if i < seen.len() - 1 { assert(seen[i] == before[i]); }
            }
        }
        assert(no_gap(seen, generation) == (no_gap(before, generation) && !is_gap(last, generation)));
        assert(run(fresh(), seen, generation) == stepped(run(fresh(), before, generation), last, generation));
    }
}

/// SECTION-GROUP-3: two segments merged into one answer for a section exactly where one segment that took all their writes
/// would. So a boundary cut that merges the live segments publishes no section with a gap, and drops none that is whole.
fn a_merged_segment_is_one_that_took_all(writes: &Vec<Seen>, first: &Vec<Seen>, then: &Vec<Seen>, generation: u64) -> (out: bool)
    requires writes@ == first@ + then@, in_order(writes@),
    ensures out == covers(run(fresh(), writes@, generation), generation),
{
    let empty = Mark { complete: false, last_rows_at: None };
    let older = over_all(empty, first, generation);
    let newer = over_all(empty, then, generation);
    let out = joined(older, newer, generation);
    proof {
        let count = first@.len() as int;
        assert forall|j: int, k: int| 0 <= j < k < first@.len() implies (#[trigger] first@[j]).position < (#[trigger] first@[k]).position by {
            assert(first@[j] == writes@[j] && first@[k] == writes@[k]);
        }
        assert forall|j: int, k: int| 0 <= j < k < then@.len() implies (#[trigger] then@[j]).position < (#[trigger] then@[k]).position by {
            assert(then@[j] == writes@[count + j] && then@[k] == writes@[count + k]);
        }
        a_segment_covers_without_a_gap(first@, generation);
        a_segment_covers_without_a_gap(then@, generation);
        a_segment_covers_without_a_gap(writes@, generation);
        if no_gap(writes@, generation) {
            assert forall|i: int| 0 <= i < first@.len() implies !is_gap(#[trigger] first@[i], generation) by {
                assert(first@[i] == writes@[i]);
            }
            assert forall|i: int| 0 <= i < then@.len() implies !is_gap(#[trigger] then@[i], generation) by {
                assert(then@[i] == writes@[count + i]);
            }
        }
        if no_gap(first@, generation) && no_gap(then@, generation) {
            assert forall|i: int| 0 <= i < writes@.len() implies !is_gap(#[trigger] writes@[i], generation) by {
                if i < count { assert(writes@[i] == first@[i]); } else { assert(writes@[i] == then@[i - count]); }
            }
        }
    }
    out
}

proof fn the_last_rows_are_noted(mark: Mark, seen: Seq<Seen>, generation: u64, i: int)
    requires in_order(seen), 0 <= i < seen.len(), seen[i].wrote_rows,
    ensures ({
        let out = run(mark, seen, generation);
        out.last_rows_at is Some && seen[i].position <= out.last_rows_at->0
    }),
    decreases seen.len(),
{
    reveal(run);
    let before = seen.drop_last();
    if i < seen.len() - 1 {
        assert(before[i] == seen[i]);
        assert forall|j: int, k: int| 0 <= j < k < before.len() implies (#[trigger] before[j]).position < (#[trigger] before[k]).position by {
            assert(before[j] == seen[j] && before[k] == seen[k]);
        }
        the_last_rows_are_noted(mark, before, generation, i);
        assert(seen[i].position < seen[seen.len() - 1].position);
    }
    assert(run(mark, seen, generation) == stepped(run(mark, before, generation), seen.last(), generation));
}

/// SECTION-GROUP-4: a segment that a read of a section does not ask took no row of the generation at or below the cut.
fn a_segment_not_asked_has_no_row(writes: &Vec<Seen>, first: Option<u64>, generation: u64, cut: u64) -> (out: bool)
    requires
        in_order(writes@),
        forall|i: int| 0 <= i < writes@.len() ==> first is Some && first->0 <= (#[trigger] writes@[i]).position,
    ensures !out ==> forall|i: int| 0 <= i < writes@.len() && (#[trigger] writes@[i]).wrote_rows ==>
        !(generation <= writes@[i].position <= cut),
{
    let mark = over_all(Mark { complete: false, last_rows_at: None }, writes, generation);
    let out = asked(first, mark, generation, cut);
    proof {
        assert forall|i: int| 0 <= i < writes@.len() && (#[trigger] writes@[i]).wrote_rows implies
            mark.last_rows_at is Some && writes@[i].position <= mark.last_rows_at->0 by {
            the_last_rows_are_noted(fresh(), writes@, generation, i);
        }
    }
    out
}

}
