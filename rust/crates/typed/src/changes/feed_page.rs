//! What one page of a feed says of the changes that it leaves out, and which changes of a row it keeps.
//!
//! The Verus area is `feed_page`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a scan leaves out, as far as a reader has to know.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Gap {
    Nothing,
    /// Changes through this version.
    Through(u64),
    /// Changes at versions that nobody recorded.
    Unrecorded,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Side { Left, Right }

#[cfg(verus_keep_ghost)]
verus! {

/// A change at this version may be missing from the scan.
pub(super) open spec fn may_miss(gap: Gap, version: u64) -> bool {
    match gap {
        Gap::Nothing => false,
        Gap::Through(end) => version <= end,
        Gap::Unrecorded => true,
    }
}

/// No later change of the page is on the same row.
pub open spec fn is_last(rows: Seq<Option<usize>>, i: int) -> bool {
    rows[i] is Some ==> forall|j: int| i < j < rows.len() ==> #[trigger] rows[j] != rows[i]
}

/// The changes from `at` on tell of the row.
pub open spec fn told_from(rows: Seq<Option<usize>>, at: int, row: int) -> bool {
    exists|j: int| at <= j < rows.len() && 0 <= j && (#[trigger] rows[j] matches Some(held) && held == row)
}

}

/// Which of two statements a page makes that two scans filled. Whoever follows it takes nothing for complete that either scan
/// left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|version: u64| #[trigger] may_miss(left, version) || may_miss(right, version) ==>
            may_miss(if out is Left { left } else { right }, version),
        // A page never calls a version recorded where one scan has none.
        left is Unrecorded || right is Unrecorded ==> (if out is Left { left } else { right }) is Unrecorded,
))]
pub(super) fn standing(left: Gap, right: Gap) -> Side {
    match (left, right) {
        (Gap::Unrecorded, _) => Side::Left,
        (_, Gap::Unrecorded) => Side::Right,
        (Gap::Through(left), Gap::Through(right)) => if left < right { Side::Right } else { Side::Left },
        (Gap::Through(_), Gap::Nothing) => Side::Left,
        (Gap::Nothing, _) => Side::Right,
    }
}

/// Which changes a page keeps that shows only the last one of each row. `rows` numbers the row of each change, or has none
/// where the change stands for no row. Such a change stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == rows@.len(),
        forall|i: int| 0 <= i < rows@.len() ==> #[trigger] out@[i] == is_last(rows@, i),
))]
pub(super) fn last_of_each(rows: &[Option<usize>]) -> Vec<bool> {
    let mut keep: Vec<bool> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant keep@.len() <= rows@.len(),
        decreases rows@.len() - keep@.len(),
    ))]
    while keep.len() < rows.len() { keep.push(false); }
    // Whether a later change is on the row of that number.
    let mut told: Vec<bool> = Vec::new();
    let mut at = rows.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(),
            keep@.len() == rows@.len(),
            forall|row: int| 0 <= row < told@.len() ==> #[trigger] told@[row] == told_from(rows@, at as int, row),
            forall|j: int| at <= j < rows@.len() ==> (#[trigger] rows@[j] matches Some(row) ==> row < told@.len()),
            forall|i: int| at <= i < rows@.len() ==> #[trigger] keep@[i] == is_last(rows@, i),
        decreases at,
    ))]
    while at > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost later = at as int; }
        at -= 1;
        let last = match rows[at] {
            None => true,
            Some(row) => {
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        later == at + 1, later <= rows@.len(),
                        forall|held: int| 0 <= held < told@.len() ==> #[trigger] told@[held] == told_from(rows@, later, held),
                        forall|j: int| later <= j < rows@.len() ==> (#[trigger] rows@[j] matches Some(held) ==> held < told@.len()),
                    decreases row + 1 - told@.len(),
                ))]
                while told.len() <= row { told.push(false); }
                let last = !told[row];
                told[row] = true;
                last
            }
        };
        keep[at] = last;
        #[cfg(verus_keep_ghost)]
        proof! {
            let here = rows@[at as int];
            assert forall|held: int| 0 <= held < told@.len() implies #[trigger] told@[held] == told_from(rows@, at as int, held) by {
                if told_from(rows@, later, held) {
                    let j = choose|j: int| later <= j < rows@.len() && 0 <= j && (#[trigger] rows@[j] matches Some(other) && other == held);
                    assert(rows@[j] is Some);
                }
                if told_from(rows@, at as int, held) && !(here matches Some(other) && other == held) {
                    let j = choose|j: int| at <= j < rows@.len() && 0 <= j && (#[trigger] rows@[j] matches Some(other) && other == held);
                    assert(j != at);
                    assert(told_from(rows@, later, held));
                }
            }
            assert(last == is_last(rows@, at as int)) by {
                if let Some(row) = here {
                    if last {
                        assert(!told_from(rows@, later, row as int));
                    } else {
                        let j = choose|j: int| later <= j < rows@.len() && 0 <= j
                            && (#[trigger] rows@[j] matches Some(other) && other == row);
                        assert(rows@[j] == rows@[at as int]);
                    }
                }
            }
        }
    }
    keep
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_keeps_the_last_change_of_each_row_and_every_change_without_one() {
        assert_eq!(last_of_each(&[Some(0), None, Some(1), Some(0), None, Some(1)]), [false, true, false, true, true, true]);
        assert_eq!(last_of_each(&[Some(7), Some(2)]), [true, true]);
        assert!(last_of_each(&[]).is_empty());
    }

    #[test]
    fn the_wider_statement_stands() {
        assert_eq!(standing(Gap::Through(3), Gap::Through(5)), Side::Right);
        assert_eq!(standing(Gap::Through(5), Gap::Nothing), Side::Left);
        assert_eq!(standing(Gap::Through(5), Gap::Unrecorded), Side::Right);
        assert_eq!(standing(Gap::Unrecorded, Gap::Nothing), Side::Left);
    }
}
