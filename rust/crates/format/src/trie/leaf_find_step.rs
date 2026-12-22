//! The rows one IID has in a leaf.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::leaf_merge_step::compare_row_keys;
use super::leaf_sort_step::{merge_pending_rows, KeyedRow};

#[cfg(verus_keep_ghost)]
use super::laws::{rank_is_unsigned_iid_then_descending_index, row_rank};
#[cfg(verus_keep_ghost)]
use super::leaf_merge_step::{iid_rank, iid_rank_exposes_the_row_key, ordered, IidAt};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The leaf holds the row: in its ordered part, or in the log of rows added since.
pub(crate) open spec fn leaf_holds(stored: Seq<u32>, pending: Seq<KeyedRow>, row: u32) -> bool {
    stored.contains(row) || exists|i: int| 0 <= i < pending.len() && (#[trigger] pending[i]).1 == row
}

pub(crate) open spec fn keyed(pending: Seq<KeyedRow>, iid_at: IidAt) -> bool {
    forall|i: int| 0 <= i < pending.len() ==> (#[trigger] pending[i]).0@ == iid_at(pending[i].1)
}

/// In a leaf's order, a row at or after the first possible row of `iid` that has another IID follows every row of `iid`.
proof fn another_iid_ends_the_run(stored: Seq<u32>, iid_at: IidAt, iid: Seq<u8>, at: int, later: int)
    requires
        ordered(stored, iid_rank(iid_at)),
        0 <= at < later < stored.len(),
        iid.len() == 16, iid_at(stored[at]).len() == 16,
        row_rank(iid_at(stored[at]), stored[at]) >= row_rank(iid, u32::MAX),
        iid_at(stored[at]) != iid,
    ensures iid_at(stored[later]) != iid,
{
    let (row, last) = (stored[at], stored[later]);
    iid_rank_exposes_the_row_key(iid_at, row);
    iid_rank_exposes_the_row_key(iid_at, last);
    rank_is_unsigned_iid_then_descending_index(iid_at(row), iid, row, u32::MAX);
    if iid_at(last) == iid {
        assert(iid_rank(iid_at)(row) <= iid_rank(iid_at)(last));
        rank_is_unsigned_iid_then_descending_index(iid_at(row), iid, row, last);
    }
}

}

/// The first place in `stored` whose row may have `iid`: every row before it has a smaller IID.
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    with Ghost(iid_at): Ghost<IidAt>
    requires
        ordered(stored@, iid_rank(iid_at)),
        forall |row: u32| #[trigger] read_iid.requires((row,)),
        forall |row: u32, found: Result<[u8; 16], E>|
            #[trigger] read_iid.ensures((row,), found) && found is Ok ==> found->Ok_0@ == iid_at(row),
    ensures result matches Ok(first) ==> {
        &&& first <= stored@.len()
        &&& forall|i: int| 0 <= i < first ==> iid_rank(iid_at)(#[trigger] stored@[i]) < row_rank(iid@, u32::MAX)
        &&& forall|i: int| first <= i < stored@.len() ==> iid_rank(iid_at)(#[trigger] stored@[i]) >= row_rank(iid@, u32::MAX)
    },
))]
fn first_candidate<F, E>(stored: &[u32], iid: &[u8; 16], read_iid: F) -> Result<usize, E>
where
    F: Copy + Fn(u32) -> Result<[u8; 16], E>,
{
    let mut low: usize = 0;
    let mut high: usize = stored.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= stored@.len(),
            ordered(stored@, iid_rank(iid_at)),
            forall|i: int| 0 <= i < low ==> iid_rank(iid_at)(#[trigger] stored@[i]) < row_rank(iid@, u32::MAX),
            forall|i: int| high <= i < stored@.len() ==> iid_rank(iid_at)(#[trigger] stored@[i]) >= row_rank(iid@, u32::MAX),
            forall |row: u32| #[trigger] read_iid.requires((row,)),
            forall |row: u32, found: Result<[u8; 16], E>|
                #[trigger] read_iid.ensures((row,), found) && found is Ok ==> found->Ok_0@ == iid_at(row),
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        let row = stored[middle];
        let found = match read_iid(row) { Ok(found) => found, Err(error) => return Err(error) };
        #[cfg(verus_keep_ghost)]
        proof! { iid_rank_exposes_the_row_key(iid_at, row); }
        if matches!(compare_row_keys(&found, row, iid, u32::MAX), Ordering::Less) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| 0 <= i <= middle implies
                    iid_rank(iid_at)(#[trigger] stored@[i]) < row_rank(iid@, u32::MAX) by {
                    if i < middle { assert(iid_rank(iid_at)(stored@[i]) <= iid_rank(iid_at)(stored@[middle as int])); }
                }
            }
            low = middle + 1;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| middle <= i < stored@.len() implies
                    iid_rank(iid_at)(#[trigger] stored@[i]) >= row_rank(iid@, u32::MAX) by {
                    if middle < i { assert(iid_rank(iid_at)(stored@[middle as int]) <= iid_rank(iid_at)(stored@[i])); }
                }
            }
            high = middle;
        }
    }
    Ok(low)
}

/// The rows of `iid` in a leaf, newest first: exactly the leaf's rows that have it.
///
/// `stored` is the leaf's ordered part, `pending` its log with each row's IID.
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    with Ghost(iid_at): Ghost<IidAt>
    requires
        ordered(stored@, iid_rank(iid_at)),
        keyed(pending@, iid_at),
        stored@.len() + pending@.len() <= usize::MAX,
        forall |row: u32| (#[trigger] iid_at(row)).len() == 16,
        forall |row: u32| #[trigger] read_iid.requires((row,)),
        forall |row: u32, found: Result<[u8; 16], E>|
            #[trigger] read_iid.ensures((row,), found) && found is Ok ==> found->Ok_0@ == iid_at(row),
    ensures result matches Ok(rows) ==> {
        &&& forall|row: u32| #[trigger] rows@.contains(row)
            <==> leaf_holds(stored@, pending@, row) && iid_at(row) == iid@
        &&& forall|i: int, j: int| 0 <= i < j < rows@.len() ==> #[trigger] rows@[i] >= #[trigger] rows@[j]
    },
))]
pub(crate) fn rows_of_iid<F, E>(
    stored: &[u32], pending: &[KeyedRow], iid: &[u8; 16], read_iid: F,
) -> Result<Vec<u32>, E>
where
    F: Copy + Fn(u32) -> Result<[u8; 16], E>,
{
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(iid_at) }
    let searched = first_candidate(stored, iid, read_iid);
    let first = match searched { Ok(first) => first, Err(error) => return Err(error) };
    let mut run: Vec<u32> = Vec::new();
    let mut next = first;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first <= next <= stored@.len(),
            run@ == stored@.subrange(first as int, next as int),
            forall|i: int| first <= i < next ==> iid_at(#[trigger] stored@[i]) == iid@,
            forall |row: u32| #[trigger] read_iid.requires((row,)),
            forall |row: u32, found: Result<[u8; 16], E>|
                #[trigger] read_iid.ensures((row,), found) && found is Ok ==> found->Ok_0@ == iid_at(row),
        ensures
            first <= next <= stored@.len(),
            run@ == stored@.subrange(first as int, next as int),
            forall|i: int| first <= i < next ==> iid_at(#[trigger] stored@[i]) == iid@,
            next < stored@.len() ==> iid_at(stored@[next as int]) != iid@,
        decreases stored@.len() - next,
    ))]
    while next < stored.len() {
        let row = stored[next];
        let found = match read_iid(row) { Ok(found) => found, Err(error) => return Err(error) };
        if !matches!(compare_row_keys(&found, row, iid, row), Ordering::Equal) { break; }
        run.push(row);
        next += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(run@ =~= stored@.subrange(first as int, next as int)); }
    }
    let mut logged: Vec<u32> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= pending@.len(),
            keyed(pending@, iid_at),
            logged@.len() <= at,
            forall|row: u32| #[trigger] logged@.contains(row)
                <==> iid_at(row) == iid@ && exists|i: int| 0 <= i < at && (#[trigger] pending@[i]).1 == row,
        decreases pending@.len() - at,
    ))]
    while at < pending.len() {
        let KeyedRow(found, row) = pending[at];
        let ours = matches!(compare_row_keys(&found, row, iid, row), Ordering::Equal);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = logged@; }
        if ours { logged.push(row); }
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(pending@[at - 1].1 == row && iid_at(row) == found@);
            assert forall|r: u32| #[trigger] logged@.contains(r)
                <==> iid_at(r) == iid@ && exists|i: int| 0 <= i < at && (#[trigger] pending@[i]).1 == r by {
                if ours {
                    assert(logged@ == before.push(row));
                    assert(logged@[before.len() as int] == row);
                    if before.contains(r) {
                        let i = choose|i: int| 0 <= i < before.len() && before[i] == r;
                        assert(logged@[i] == r);
                    }
                    if logged@.contains(r) && r != row {
                        let i = choose|i: int| 0 <= i < logged@.len() && logged@[i] == r;
                        assert(before[i] == r);
                    }
                }
                if exists|i: int| 0 <= i < at && (#[trigger] pending@[i]).1 == r {
                    let i = choose|i: int| 0 <= i < at && (#[trigger] pending@[i]).1 == r;
                    if i < at - 1 { assert(before.contains(r) || iid_at(r) != iid@); }
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost ours: IidAt = |row: u32| iid@;
        let ghost held = run@;
        let ghost added = logged@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < run@.len() implies
            iid_rank(ours)(#[trigger] run@[i]) <= iid_rank(ours)(#[trigger] run@[j]) by {
            let (left, right) = (stored@[first + i], stored@[first + j]);
            assert(iid_rank(iid_at)(left) <= iid_rank(iid_at)(right));
            iid_rank_exposes_the_row_key(iid_at, left);
            iid_rank_exposes_the_row_key(iid_at, right);
            iid_rank_exposes_the_row_key(ours, left);
            iid_rank_exposes_the_row_key(ours, right);
        }
        assert forall|row: u32| #[trigger] run@.contains(row) <==> stored@.contains(row) && iid_at(row) == iid@ by {
            if run@.contains(row) {
                let i = choose|i: int| 0 <= i < run@.len() && run@[i] == row;
                assert(stored@[first + i] == row);
            }
            if stored@.contains(row) && iid_at(row) == iid@ {
                let i = choose|i: int| 0 <= i < stored@.len() && stored@[i] == row;
                iid_rank_exposes_the_row_key(iid_at, row);
                rank_is_unsigned_iid_then_descending_index(iid@, iid@, row, u32::MAX);
                if i < first { assert(iid_rank(iid_at)(stored@[i]) < row_rank(iid@, u32::MAX)); }
                if next < i {
                    iid_rank_exposes_the_row_key(iid_at, stored@[next as int]);
                    assert(iid_rank(iid_at)(stored@[next as int]) >= row_rank(iid@, u32::MAX));
                    another_iid_ends_the_run(stored@, iid_at, iid@, next as int, i);
                }
                assert(run@[i - first] == row);
            }
        }
    }
    let same = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Ok(found) && found@ == iid@))]
        |_row: u32| -> Result<[u8; 16], E> { Ok(*iid) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(added), Ghost(ours) }
    let merged = merge_pending_rows(&run, logged.into_iter(), same);
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Ok(rows) = merged {
            rows@.to_multiset_ensures();
            (held + added).to_multiset_ensures();
            assert forall|row: u32| #[trigger] rows@.contains(row)
                <==> leaf_holds(stored@, pending@, row) && iid_at(row) == iid@ by {
                assert(rows@.to_multiset().count(row) == (held + added).to_multiset().count(row));
                assert((held + added).contains(row) <==> held.contains(row) || added.contains(row)) by {
                    if held.contains(row) {
                        let i = choose|i: int| 0 <= i < held.len() && held[i] == row;
                        assert((held + added)[i] == row);
                    }
                    if added.contains(row) {
                        let i = choose|i: int| 0 <= i < added.len() && added[i] == row;
                        assert((held + added)[held.len() + i] == row);
                    }
                }
            }
            assert forall|i: int, j: int| 0 <= i < j < rows@.len() implies
                #[trigger] rows@[i] >= #[trigger] rows@[j] by {
                assert(iid_rank(ours)(rows@[i]) <= iid_rank(ours)(rows@[j]));
                iid_rank_exposes_the_row_key(ours, rows@[i]);
                iid_rank_exposes_the_row_key(ours, rows@[j]);
                rank_is_unsigned_iid_then_descending_index(iid@, iid@, rows@[j], rows@[i]);
            }
        }
    }
    merged
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_iid_has_its_rows_of_the_ordered_part_and_the_log_newest_first() {
        let iid = |row: u32| [[1u8; 16], [2; 16], [3; 16]][row as usize % 3];
        let read = |row: u32| Ok::<_, ()>(iid(row));
        let stored = [6, 3, 0, 4, 1, 5, 2];
        let pending = [8u32, 7, 10].map(|row| KeyedRow(iid(row), row));
        assert_eq!(rows_of_iid(&stored, &pending, &[2; 16], read), Ok(vec![10, 7, 4, 1]));
        assert_eq!(rows_of_iid(&stored, &pending, &[1; 16], read), Ok(vec![6, 3, 0]));
        assert_eq!(rows_of_iid(&stored, &pending, &[3; 16], read), Ok(vec![8, 5, 2]));
        assert_eq!(rows_of_iid(&stored, &pending, &[4; 16], read), Ok(vec![]));
        assert_eq!(rows_of_iid(&stored, &pending, &[2; 16], |_| Err::<[u8; 16], _>(7)), Err(7));
    }
}
