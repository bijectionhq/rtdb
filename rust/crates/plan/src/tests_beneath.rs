//! Two tests that a rule writes anew: that of a mark as equalities, and that of a backfilled column over its stored cell.
//!
//! [`needle`] names the column that the comparison of a mark holds against the candidate. The mark is then true just where
//! the column equals some candidate (TESTS-BENEATH-1). [`beneath`] says which test of the stored cell each row passes whose
//! shown cell passes the test above (TESTS-BENEATH-2). The laws are in Verus area `tests_beneath`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A test of the stored cells beneath the projection that shows the backfill.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Beneath {
    /// The cell is absent and the backfill passes.
    Missing,
    /// The stored cell passes, or it is absent and the backfill passes.
    StoredOrMissing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `left = right` compares the column `asked` with `candidate`, whichever stands first.
pub open spec fn compares(left: Option<u32>, right: Option<u32>, asked: u32, candidate: u32) -> bool {
    ||| left == Some(asked) && right == Some(candidate)
    ||| left == Some(candidate) && right == Some(asked)
}

} // verus!

/// The column that an equality of two columns holds against `candidate`. An operand that is no column is `None`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(asked) ==> asked != candidate && compares(left, right, asked, candidate),
))]
pub fn needle(left: Option<u32>, right: Option<u32>, candidate: u32) -> Option<u32> {
    let (Some(left), Some(right)) = (left, right) else { return None };
    if left != candidate && right == candidate {
        Some(left)
    } else if left == candidate && right != candidate {
        Some(right)
    } else {
        None
    }
}

/// The test beneath, where some version `stores` the column or none does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if stores { Beneath::StoredOrMissing } else { Beneath::Missing })))]
pub fn beneath(stores: bool) -> Beneath {
    if stores { Beneath::StoredOrMissing } else { Beneath::Missing }
}

#[cfg(test)]
mod tests {
    use super::needle;

    #[test]
    fn the_needle_is_the_column_beside_the_candidate() {
        assert_eq!((needle(Some(1), Some(9), 9), needle(Some(9), Some(1), 9)), (Some(1), Some(1)));
        for (left, right) in [(Some(9), Some(9)), (Some(1), Some(2)), (None, Some(9)), (Some(9), None)] {
            assert_eq!(needle(left, right, 9), None);
        }
    }
}
