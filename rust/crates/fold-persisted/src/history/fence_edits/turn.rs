//! What the fold of a fence edit does with one operation once its issuer is recorded. The Verus area is `fence_turn`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Turn {
    /// The whole fence is sealed, which holds more than a raise can say. The operation leaves no other trace.
    Dominated,
    /// The operation names no enrolled issuer, so the edit is refused.
    Unenrolled,
    Applies,
}

/// `sealed` says that the operation is a raise of a fence that is sealed. A raise of a sealed fence is no error, enrolled or not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Dominated <==> sealed,
    out is Applies <==> !sealed && enrolled,
))]
pub(super) fn turn(sealed: bool, enrolled: bool) -> Turn {
    if sealed { Turn::Dominated } else if enrolled { Turn::Applies } else { Turn::Unenrolled }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_seal_dominates_a_raise_and_every_other_operation_needs_an_issuer() {
        assert_eq!([turn(true, false), turn(true, true), turn(false, false), turn(false, true)],
            [Turn::Dominated, Turn::Dominated, Turn::Unenrolled, Turn::Applies]);
    }
}
