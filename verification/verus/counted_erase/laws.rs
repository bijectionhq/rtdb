// What a guard "unchanged since" relies on when it asks for the erases of a row.
use crate::counted_erase::*;
use vstd::prelude::*;

verus! {

/// A guard never passes over an erase that took something it selects and was committed after its basis.
pub(crate) fn a_later_erase_is_never_unchanged(erases: &[RowErase], taken: Ghost<int>, since: u64, latest: u64) -> (unchanged: bool)
    requires
        0 <= taken@ < erases@.len(),
        counts(erases@[taken@], since),
    ensures !unchanged,
{
    proof { assert(counts(erases@[taken@], since)); }
    let answer = first_after(erases, since, latest);
    let borrowed = &answer;
    let reported = *borrowed;
    matches!(reported, Ok(None))
}

/// An erase that the basis has seen fails no guard, so whoever reads again gets through.
pub(crate) fn a_guard_from_the_erase_on_passes(erases: &[RowErase], since: u64, latest: u64) -> (unchanged: bool)
    requires
        since <= latest,
        forall|i: int| 0 <= i < erases@.len() ==> ((#[trigger] erases@[i]).at matches Some(at) && at <= since),
    ensures unchanged,
{
    match first_after(erases, since, latest) {
        Ok(None) => true,
        _ => false,
    }
}

}
