//! What the writes of a page do to the rows that the page nominates.
//!
//! A sweep or a reclamation reads its page before it is ordered, so by its turn some rows may have changed. Its writes may
//! then leave a row alone, and may touch no row that the page does not name. The Verus area `page_step` proves both rules
//! over this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type Names = spec_fn(int, int) -> bool;

/// Only pairs in the supplied page and write list can be inspected.
pub open spec fn answers<F: Fn(usize, usize) -> bool>(names: F, rows: usize, writes: usize, says: Names) -> bool {
    forall|row: usize, write: usize, said: bool| row < rows && write < writes
        && #[trigger] names.ensures((row, write), said) ==> said == says(row as int, write as int)
}

/// `at` gives each write the row that it names, in the order of the page and never the same row twice.
pub open spec fn placed(at: Seq<int>, rows: int, writes: int, says: spec_fn(int, int) -> bool) -> bool {
    &&& at.len() == writes
    &&& forall|i: int| 0 <= i < at.len() ==> 0 <= #[trigger] at[i] < rows && says(at[i], i)
    &&& forall|i: int, j: int| 0 <= i < j < at.len() ==> #[trigger] at[i] < #[trigger] at[j]
}

/// The first row that no write of `at` has passed.
pub open spec fn past(at: Seq<int>) -> int {
    if at.len() == 0 { 0 } else { at.last() + 1 }
}

proof fn shorter(at: Seq<int>, rows: int, writes: int, says: spec_fn(int, int) -> bool, first: int)
    requires placed(at, rows, writes, says), 0 <= first <= writes,
    ensures placed(at.take(first), rows, first, says),
{
    let part = at.take(first);
    assert forall|i: int| 0 <= i < part.len() implies 0 <= #[trigger] part[i] < rows && says(part[i], i) by {
        assert(part[i] == at[i]);
    }
    assert forall|i: int, j: int| 0 <= i < j < part.len() implies #[trigger] part[i] < #[trigger] part[j] by {
        assert(part[i] == at[i] && part[j] == at[j]);
    }
}

/// Every placing of one more write gives it a row at or past `next`, where the rows from `from` up to `next` are not its.
proof fn no_earlier(
    at: Seq<int>, rows: int, write: int, says: spec_fn(int, int) -> bool, from: int, next: int,
)
    requires
        placed(at, rows, write + 1, says), 0 <= write,
        forall|other: Seq<int>| #[trigger] placed(other, rows, write, says) ==> from <= past(other),
        forall|row: int| from <= row < next ==> !#[trigger] says(row, write),
    ensures next <= at[write] < rows,
{
    let before = at.take(write);
    shorter(at, rows, write + 1, says, write);
    assert(from <= past(before));
    if write > 0 {
        assert(before.last() == at[write - 1]);
        assert(at[write - 1] < at[write]);
    }
    assert(says(at[write], write));
}

/// What a sweep may do to one row whose `held` expiry postings the page nominates. `ended` counts the postings that it
/// ends, and `nominated` says that the page names each of them.
pub open spec fn sweeps_spec(deleted: bool, ended: Option<usize>, nominated: bool, held: usize) -> bool {
    match ended {
        None => !deleted,
        Some(ended) => ended > 0 && nominated && (deleted ==> ended == held),
    }
}

} // verus!

/// Whether a sweep may write this to one nominated row: nothing, the end of some of its postings, or its delete with the
/// end of every one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sweeps_spec(deleted, ended, nominated, held)))]
pub(super) fn sweeps(deleted: bool, ended: Option<usize>, nominated: bool, held: usize) -> bool {
    match ended {
        None => !deleted,
        Some(ended) => ended > 0 && nominated && (!deleted || ended == held),
    }
}

/// Whether each of `writes` writes names a row of the page, in the page's order, and no two the same row. `names` says
/// whether the write at the second index names the row at the first. The walk takes the first row that fits, so it refuses
/// only where no placing exists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|row: usize, write: usize| row < rows && write < writes ==> #[trigger] names.requires((row, write)),
        exists|says: Names| #[trigger] answers(names, rows, writes, says),
    ensures forall|says: Names| #[trigger] answers(names, rows, writes, says) ==>
        out == (exists|at: Seq<int>| #[trigger] placed(at, rows as int, writes as int, says)),
))]
pub(super) fn names_in_order<F: Fn(usize, usize) -> bool>(rows: usize, writes: usize, names: F) -> bool {
    let mut next: usize = 0;
    let mut write: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost mut at: Seq<int> = Seq::empty();
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|row: usize, write: usize| row < rows && write < writes ==> #[trigger] names.requires((row, write)),
            next <= rows, write <= writes, next == past(at),
            forall|says: Names| #[trigger] answers(names, rows, writes, says) ==>
                placed(at, rows as int, write as int, says)
                && (forall|other: Seq<int>| #[trigger] placed(other, rows as int, write as int, says) ==> next <= past(other)),
        decreases writes - write,
    ))]
    while write < writes {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost from = next as int;
        }
        let mut found = false;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                forall|row: usize, write: usize| row < rows && write < writes ==> #[trigger] names.requires((row, write)),
                from <= next <= rows, write < writes,
                found ==> next < rows,
                forall|says: Names| #[trigger] answers(names, rows, writes, says) ==>
                    (found ==> says(next as int, write as int))
                    && (forall|row: int| from <= row < next ==> !#[trigger] says(row, write as int)),
            decreases rows - next, if found { 0int } else { 1int },
        ))]
        while next < rows && !found {
            let said = names(next, write);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(names.ensures((next, write), said));
                assert forall|says: Names| #[trigger] answers(names, rows, writes, says) implies
                    said == says(next as int, write as int) by {}
            }
            if said { found = true; } else { next += 1; }
        }
        if !found {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|says: Names| #[trigger] answers(names, rows, writes, says) implies
                    !(exists|other: Seq<int>| #[trigger] placed(other, rows as int, writes as int, says)) by {
                    assert forall|other: Seq<int>| !#[trigger] placed(other, rows as int, writes as int, says) by {
                        if placed(other, rows as int, writes as int, says) {
                            shorter(other, rows as int, writes as int, says, write + 1);
                            no_earlier(other.take(write + 1), rows as int, write as int, says, from, next as int);
                        }
                    }
                }
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let longer = at.push(next as int);
            assert forall|says: Names| #[trigger] answers(names, rows, writes, says) implies
                placed(longer, rows as int, write + 1, says)
                && (forall|other: Seq<int>| #[trigger] placed(other, rows as int, write + 1, says)
                    ==> next + 1 <= past(other)) by {
                assert forall|i: int| 0 <= i < longer.len() implies 0 <= #[trigger] longer[i] < rows && says(longer[i], i) by {
                    if i < at.len() { assert(longer[i] == at[i]); }
                }
                assert forall|i: int, j: int| 0 <= i < j < longer.len() implies #[trigger] longer[i] < #[trigger] longer[j] by {
                    assert(longer[i] == at[i]);
                    if j < at.len() {
                        assert(longer[j] == at[j]);
                    } else if i < at.len() - 1 {
                        assert(at[i] < at[at.len() - 1]);
                    }
                }
                assert forall|other: Seq<int>| #[trigger] placed(other, rows as int, write + 1, says)
                    implies next + 1 <= past(other) by {
                    no_earlier(other, rows as int, write as int, says, from, next as int);
                    assert(other.last() == other[write as int]);
                }
            }
            at = longer;
        }
        next += 1;
        write += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|says: Names| #[trigger] answers(names, rows, writes, says) implies
            (exists|all: Seq<int>| #[trigger] placed(all, rows as int, writes as int, says)) by {
            assert(placed(at, rows as int, writes as int, says));
        }
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::names_in_order;

    #[test]
    fn a_page_admits_its_rows_in_order_and_once() {
        assert!(names_in_order(0, 0, |_, _| panic!("empty page")));
        assert!(!names_in_order(0, 1, |_, _| panic!("empty page")));
        let page = [3, 5, 5, 8];
        let admits = |writes: &[i32]| names_in_order(page.len(), writes.len(), |row, write| page[row] == writes[write]);
        for writes in [&[][..], &[3], &[5, 8], &[5, 5], &[3, 5, 5, 8]] { assert!(admits(writes), "{writes:?}"); }
        for writes in [&[4][..], &[8, 3], &[3, 3], &[5, 5, 5], &[3, 5, 8, 8]] { assert!(!admits(writes), "{writes:?}"); }
    }
}
