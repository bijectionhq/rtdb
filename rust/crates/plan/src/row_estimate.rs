//! How many rows a filter or a join is guessed to give. A guess chooses between plans of one answer. The Verus area is
//! `row_estimate`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn product(left: u64, right: u64) -> int {
    if left * right > u64::MAX { u64::MAX as int } else { left * right }
}

/// `rows` shared out over `values`, rounded up.
pub(crate) open spec fn shared(rows: int, values: int) -> int { if rows == 0 { 0 } else { (rows - 1) / values + 1 } }

pub(crate) open spec fn shared_product(left: u64, right: u64, values: u64) -> int {
    let rows = shared(left * right, if values == 0 { 1 } else { values as int });
    if rows > u64::MAX { u64::MAX as int } else { rows }
}

}

/// A missing grouping sketch leaves the product unknown, even when another sketch is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (groups is Some && values is Some),
    out is Some ==> out->0 == product(groups->0, values->0),
))]
pub(crate) fn group_product(groups: Option<u64>, values: Option<u64>) -> Option<u64> {
    match (groups, values) {
        (Some(count), Some(distinct)) => Some(count.saturating_mul(distinct)),
        _ => None,
    }
}

/// Join selectivity uses the larger known key cardinality.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (left is None && right is None),
    out is Some ==> (out == left || out == right),
    left is Some ==> out->0 >= left->0,
    right is Some ==> out->0 >= right->0,
))]
pub(crate) fn join_cardinality(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(a), Some(b)) => Some(if a > b { a } else { b }),
        (Some(n), None) | (None, Some(n)) => Some(n),
        (None, None) => None,
    }
}

/// The smaller of two guesses, or the one that is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> first is None && second is None,
    out is Some ==> out == first || out == second,
    out is Some && first is Some ==> out->0 <= first->0,
    out is Some && second is Some ==> out->0 <= second->0,
))]
pub(crate) fn smaller_estimate(first: Option<u64>, second: Option<u64>) -> Option<u64> {
    match (first, second) {
        (Some(first), Some(second)) => Some(if second < first { second } else { first }),
        (Some(rows), None) | (None, Some(rows)) => Some(rows),
        (None, None) => None,
    }
}

/// An equality join of inputs whose key has `key_values` distinct values, the larger side's, matches each row of one
/// input with `rows / key_values` of the other.
/// Only the quotient saturates. Two large inputs with unique keys can have a small answer.
/// Without a sketch of either key the estimate holds the larger input's rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    left == Some(0u64) || right == Some(0u64) ==> out == Some(0u64),
    left != Some(0u64) && right != Some(0u64) ==> (out is Some <==> left is Some && right is Some),
    left is Some && right is Some && left->0 > 0 && right->0 > 0 ==> out->0 == (
        if !equijoin { product(left->0, right->0) }
        else if key_values is None { if left->0 < right->0 { right->0 as int } else { left->0 as int } }
        else { shared_product(left->0, right->0, key_values->0) }
    ),
))]
pub(crate) fn joined_rows(left: Option<u64>, right: Option<u64>, equijoin: bool, key_values: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(0), _) | (_, Some(0)) => Some(0),
        (Some(left), Some(right)) => {
            if !equijoin { return Some(left.saturating_mul(right)); }
            match key_values {
                Some(values) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(0 < left * right <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
                            requires 0 < left <= 0xffff_ffff_ffff_ffff, 0 < right <= 0xffff_ffff_ffff_ffff;
                    }
                    let pairs = left as u128 * right as u128;
                    let divisor = if values == 0 { 1 } else { values as u128 };
                    let below = (pairs - 1) / divisor;
                    Some(if below >= u64::MAX as u128 { u64::MAX } else { below as u64 + 1 })
                }
                None => Some(if left < right { right } else { left }),
            }
        }
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires values > 0,
    ensures out == shared(rows as int, values as int),
))]
pub(crate) fn share(rows: u64, values: u64) -> u64 {
    if rows == 0 { return 0; }
    #[cfg(verus_keep_ghost)]
    proof! { assert((rows - 1) / values as int <= rows - 1) by (nonlinear_arith) requires rows >= 1, values >= 1; }
    (rows - 1) / values + 1
}
