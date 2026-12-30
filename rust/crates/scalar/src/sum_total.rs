//! The integer SUM rules: when a linear measure answers NULL, and when an INTEGER or BIGINT result refuses overflow.
//!
//! A linear measure (`exact_sum::LinearSum`) keeps the net count of its non-null contributors and the exact sum of its
//! integer ones. With no floating contributor its value is NULL exactly when it counts no contributor, and otherwise
//! the exact sum (`measured`, `exact_sum::LinearSum::total`). An INTEGER or BIGINT result narrows that exact sum once:
//! it answers the sum when it lies in the result range and refuses overflow otherwise (`fits`,
//! `rtdb_query::operators::reduction::linear_value` and the vectorized SUM), so a signed intermediate never refuses.
//!
//! Lean `RTDB.Query.Aggregates` states the same rules (`measured`, `fits`, `narrow`) and proves `SUM` is `measured`
//! over the count and exact total of the present inputs (`sum_measured`), NULL exactly over no present input
//! (`sum_none_iff`), and that the narrowed answer and its refusal depend on the final exact sum alone, never on row
//! order (`sumNarrowed_perm`). Verus area `sum_total` checks the code against the specs, and link area `sum_total`
//! proves the specs equal to the Lean rules.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An integer measure's value: NULL with no net contributor, else the exact sum.
// lean-link: sum_total = RTDB.Query.Aggregates.measured
pub open spec fn measured(contributors: int, sum: int) -> Option<int> {
    if contributors == 0 { None } else { Some(sum) }
}

/// An exact sum fits the result range `[low, high]`.
// lean-link: sum_total = RTDB.Query.Aggregates.fits
pub open spec fn fits(sum: int, low: int, high: int) -> bool {
    low <= sum && sum <= high
}

}

/// The value of an integer-only measure with `contributors` net non-null contributors and exact sum `sum`: `None`
/// (NULL) when it counts none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            None => measured(contributors as int, sum as int) == Option::<int>::None,
            Some(value) => measured(contributors as int, sum as int) == Some(value as int),
        },
))]
pub fn integer_total(contributors: i128, sum: i128) -> Option<i128> {
    if contributors == 0 { None } else { Some(sum) }
}

/// The once-narrowed integer result: the exact sum when it lies in `[low, high]`, `None` for the overflow refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            None => !fits(sum as int, low as int, high as int),
            Some(value) => fits(sum as int, low as int, high as int) && value == sum,
        },
))]
pub fn narrow(sum: i128, low: i128, high: i128) -> Option<i128> {
    if low <= sum && sum <= high { Some(sum) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_empty_measure_is_null_and_only_the_final_sum_narrows() {
        assert_eq!(integer_total(0, 0), None);
        assert_eq!(integer_total(0, 5), None);
        assert_eq!(integer_total(2, 0), Some(0));
        let (low, high) = (i128::from(i64::MIN), i128::from(i64::MAX));
        assert_eq!(narrow(high, low, high), Some(high));
        assert_eq!(narrow(high + 1, low, high), None);
        assert_eq!(narrow(low - 1, low, high), None);
    }
}
