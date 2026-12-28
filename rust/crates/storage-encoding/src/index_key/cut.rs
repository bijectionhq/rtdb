//! Where a comparison cuts the keys of one column.
//!
//! The entries of one value lie together in key order, so a range over a column starts and stops before or after the
//! entries of its bound. `lower_cut` and `upper_cut` place the two ends for a comparison. A seek over several
//! comparisons takes the last lower cut and the first upper one.
//!
//! Lean `RTDB.Query.Relational` states both (`Comparison.lowerCut`, `Comparison.upperCut`) and proves that a value
//! between the cuts is one the comparison holds for (`Comparison.cuts_answer`). `<>` cuts nothing, so its range is the
//! whole column and it stays a residual. Verus area `range_cut` checks the code against the specs, and link area
//! `range_cut` proves the code equal to the Lean definitions.

#![allow(unexpected_cfgs)]

use rtdb_scalar::truth::Relation;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::truth::{Order, holds};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One end of a range, against the entries of the bound.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RangeCut {
    /// The comparison does not limit this end.
    Nowhere,
    Before,
    After,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a value in this order to the bound lies above the cut.
// lean-link: range_cut = RTDB.Query.Relational.RangeCut.keepsAbove
pub open spec fn keeps_above(cut: RangeCut, order: Order) -> bool {
    match cut {
        RangeCut::Nowhere => true,
        RangeCut::Before => match order {
            Order::Less => false,
            _ => true,
        },
        RangeCut::After => match order {
            Order::Greater => true,
            _ => false,
        },
    }
}

/// Whether a value in this order to the bound lies below the cut.
// lean-link: range_cut = RTDB.Query.Relational.RangeCut.keepsBelow
pub open spec fn keeps_below(cut: RangeCut, order: Order) -> bool {
    match cut {
        RangeCut::Nowhere => true,
        RangeCut::Before => match order {
            Order::Less => true,
            _ => false,
        },
        RangeCut::After => match order {
            Order::Greater => false,
            _ => true,
        },
    }
}

// lean-link: range_cut
pub open spec fn lower_of(relation: Relation) -> RangeCut {
    match relation {
        Relation::Eq => RangeCut::Before,
        Relation::Gt => RangeCut::After,
        Relation::GtEq => RangeCut::Before,
        _ => RangeCut::Nowhere,
    }
}

// lean-link: range_cut
pub open spec fn upper_of(relation: Relation) -> RangeCut {
    match relation {
        Relation::Eq => RangeCut::After,
        Relation::Lt => RangeCut::Before,
        Relation::LtEq => RangeCut::After,
        _ => RangeCut::Nowhere,
    }
}

/// Between its cuts lie exactly the values a comparison holds for.
pub proof fn cuts_answer(relation: Relation, order: Order)
    requires !(relation is NotEq),
    ensures
        (keeps_above(lower_of(relation), order) && keeps_below(upper_of(relation), order)) == holds(relation, order),
{
}

}

/// Where the range of `column relation bound` starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lower_of(relation),
))]
// lean-link: range_cut = RTDB.Query.Relational.Comparison.lowerCut
pub fn lower_cut(relation: Relation) -> RangeCut {
    match relation {
        Relation::Eq => RangeCut::Before,
        Relation::Gt => RangeCut::After,
        Relation::GtEq => RangeCut::Before,
        _ => RangeCut::Nowhere,
    }
}

/// Where the range of `column relation bound` stops.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == upper_of(relation),
))]
// lean-link: range_cut = RTDB.Query.Relational.Comparison.upperCut
pub fn upper_cut(relation: Relation) -> RangeCut {
    match relation {
        Relation::Eq => RangeCut::After,
        Relation::Lt => RangeCut::Before,
        Relation::LtEq => RangeCut::After,
        _ => RangeCut::Nowhere,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_comparison_cuts_before_or_after_the_entries_of_its_bound() {
        use RangeCut::{After, Before, Nowhere};
        for (relation, cuts) in [
            (Relation::Eq, (Before, After)),
            (Relation::NotEq, (Nowhere, Nowhere)),
            (Relation::Lt, (Nowhere, Before)),
            (Relation::LtEq, (Nowhere, After)),
            (Relation::Gt, (After, Nowhere)),
            (Relation::GtEq, (Before, Nowhere)),
        ] {
            assert_eq!((lower_cut(relation), upper_cut(relation)), cuts, "{relation:?}");
        }
    }
}
