//! When the erases of a row change it, for a guard that read the row at a basis. `verification/verus/counted_erase` mounts this
//! file.
//!
//! An erase counts at the position of its own commit, however much of the row it took. What the store holds of the row is no part
//! of the question, since a pass empties the versions and a merge leaves them out.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One erase of a row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RowErase {
    /// Its position on this history, or none where this history has not reflected it.
    pub at: Option<u64>,
    /// Whether the guard selects an address that it took.
    pub selected: bool,
}

/// A selected erase has no position through the version that is judged, so nobody can say whether the basis knew of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Unplaced;

#[cfg(verus_keep_ghost)]
verus! {

/// The erase has a position that `latest` reaches.
pub open spec fn placed(erase: RowErase, latest: u64) -> bool { erase.at matches Some(at) && at <= latest }

/// The guard selects the erase, which was committed after `since`.
pub open spec fn counts(erase: RowErase, since: u64) -> bool { erase.selected && (erase.at matches Some(at) && since < at) }

}

/// The first position after the basis `since` at which an erase took something that the guard selects. `latest` is the version
/// that the guard is judged at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Err <==> exists|i: int| 0 <= i < erases@.len() && (#[trigger] erases@[i]).selected && !placed(erases@[i], latest),
        out matches Ok(None) ==> forall|i: int| 0 <= i < erases@.len() ==> !counts(#[trigger] erases@[i], since),
        out matches Ok(Some(first)) ==> {
            &&& exists|i: int| 0 <= i < erases@.len() && counts(#[trigger] erases@[i], since) && erases@[i].at == Some(first)
            &&& forall|i: int| 0 <= i < erases@.len() && counts(#[trigger] erases@[i], since) ==> first <= erases@[i].at->0
        },
))]
pub fn first_after(erases: &[RowErase], since: u64, latest: u64) -> Result<Option<u64>, Unplaced> {
    let mut first: Option<u64> = None;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= erases.len(),
            forall|j: int| 0 <= j < i && (#[trigger] erases@[j]).selected ==> placed(erases@[j], latest),
            first is None ==> forall|j: int| 0 <= j < i ==> !counts(#[trigger] erases@[j], since),
            first matches Some(least) ==> {
                &&& exists|j: int| 0 <= j < i && counts(#[trigger] erases@[j], since) && erases@[j].at == Some(least)
                &&& forall|j: int| 0 <= j < i && counts(#[trigger] erases@[j], since) ==> least <= erases@[j].at->0
            },
        decreases erases.len() - i,
    ))]
    while i < erases.len() {
        let erase = erases[i];
        if erase.selected {
            let Some(at) = erase.at else { return Err(Unplaced); };
            if at > latest { return Err(Unplaced); }
            if since < at {
                first = match first {
                    Some(least) if least <= at => Some(least),
                    _ => Some(at),
                };
            }
        }
        i += 1;
    }
    Ok(first)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(position: u64) -> RowErase { RowErase { at: Some(position), selected: true } }

    #[test]
    fn a_selected_erase_after_the_basis_counts_at_its_own_commit() {
        assert_eq!(first_after(&[], 6, 9), Ok(None));
        assert_eq!(first_after(&[at(9), at(6), at(7)], 6, 9), Ok(Some(7)));
        assert_eq!(first_after(&[at(5), RowErase { selected: false, ..at(7) }], 6, 9), Ok(None));
    }

    #[test]
    fn a_selected_erase_without_a_position_that_is_judged_leaves_the_answer_open() {
        for position in [None, Some(10)] {
            let selected = RowErase { at: position, selected: true };
            let answer = first_after(&[selected], 6, 9);
            let reported = answer;
            assert_eq!(reported, Err(Unplaced));
            assert_eq!(first_after(&[at(7), selected], 6, 9), answer);
            assert_eq!(first_after(&[RowErase { selected: false, ..selected }], 6, 9), Ok(None));
        }
    }
}
