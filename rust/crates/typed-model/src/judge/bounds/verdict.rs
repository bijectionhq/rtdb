#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_credit_absorbs_a_debit_and_a_deep_refund_becomes_credit() {
        for (spent, credit, delta, expected) in [
            (0, 5, 3, Some((2, 0))), (0, 5, 8, Some((0, 3))), (4, 0, -9, Some((5, -4))), (4, 0, -4, Some((0, -4))), (4, 0, 2, Some((0, 2))),
            (0, 1 << 63, -1, None), (0, 0, i128::from(i64::MAX) + 1, None), (1 << 63, 0, -1, None),
        ] {
            assert_eq!(netted(spent, credit, delta).map(|netted| (netted.credit, netted.delta)), expected);
        }
        assert_eq!(netted(0, 0, i128::from(i64::MIN)).map(|netted| netted.credit), Some(1 << 63));
    }
}
