//! Three-valued expression volatility (Pass I §3.3, M12).
//!
//! Totally ordered: `Immutable < Stable < Volatile`.
//! - `Immutable`: depends solely on its operands (eligible for unconditional literal folding at bind).
//! - `Stable`: fixed by its operands and the run's [`EvalContext`](crate::context::EvalContext)
//!   (never folded at bind; eligible for lazy per-run memoisation in `ProgramRun`).
//! - `Volatile`: may differ between two evaluations in the same run (never folded, never memoised,
//!   never duplicated or moved by rewrites).

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Volatility {
    Immutable,
    Stable,
    Volatile,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Volatility {
    /// Returns the least upper bound (maximum) of two volatilities.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Immutable <==> (self is Immutable && other is Immutable),
            out is Volatile <==> (self is Volatile || other is Volatile),
            out is Stable <==> (!(self is Volatile) && !(other is Volatile)
                && (self is Stable || other is Stable)),
    ))]
    pub const fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Volatile, _) | (_, Self::Volatile) => Self::Volatile,
            (Self::Stable, _) | (_, Self::Stable) => Self::Stable,
            (Self::Immutable, Self::Immutable) => Self::Immutable,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> (self is Immutable || self is Stable),
    ))]
    pub const fn is_stable_or_less(self) -> bool {
        !matches!(self, Self::Volatile)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Volatile)))]
    pub const fn is_volatile(self) -> bool {
        matches!(self, Self::Volatile)
    }
}

#[cfg(test)]
mod tests {
    use super::Volatility;

    #[test]
    fn volatility_is_totally_ordered_and_combines_by_max() {
        assert!(Volatility::Immutable < Volatility::Stable);
        assert!(Volatility::Stable < Volatility::Volatile);
        assert_eq!(Volatility::Immutable.combine(Volatility::Immutable), Volatility::Immutable);
        assert_eq!(Volatility::Immutable.combine(Volatility::Stable), Volatility::Stable);
        assert_eq!(Volatility::Stable.combine(Volatility::Volatile), Volatility::Volatile);
        assert!(Volatility::Stable.is_stable_or_less());
        assert!(!Volatility::Volatile.is_stable_or_less());
    }
}
