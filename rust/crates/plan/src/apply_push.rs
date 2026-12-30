//! When a selection above an apply moves beneath it.
//!
//! An apply evaluates its dependent relation once for each input row, and every row it emits carries that input row. So a
//! selection on the input's columns keeps the same rows beneath the apply. It stays above an apply that refuses a second
//! dependent row, because the input row that it leaves out can be the refused one.
//! A selection on the dependent's columns moves beneath an inner apply only: any other apply answers an input row that
//! has no dependent row, and the selection would make such rows.
//!
//! Lean `RTDB.Query.OuterJoin` states the decision (`ApplyKind.selectionMoves`), and `RTDB.Query.Semantics` proves
//! for the answer of each kind that a move it allows keeps the answer (`selection_on_apply_input`,
//! `selection_on_apply_dependent`). Verus area `apply_push` checks the code, and link area `apply_push` proves its
//! contract equal to the Lean definition.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Evaluates the dependent relation for each input row with apply-local argument bindings.
/// Scalar and Pull reject multiple dependent rows; Scalar, Pull, and PullMany yield null on no rows.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ApplyKind {
    Inner,
    Left,
    Single,
    Semi,
    Anti,
    Mark,
    Scalar,
    Exists,
    Pull,
    PullMany,
    /// Left Apply with page-batched expansion of a captured list when the reached layouts are compatible.
    LeftUnnest,
}

/// Whether a selection that reads only the input's columns (`outer`) or only the dependent's moves beneath the apply.
/// It also stays above a `PullMany` and a `LeftUnnest`, where moving it would be sound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (kind is Inner
        || (outer && (kind is Left || kind is Semi || kind is Anti || kind is Exists || kind is Mark))),
))]
// lean-link: apply_push = RTDB.Query.OuterJoin.ApplyKind.selectionMoves
pub fn selection_moves(kind: ApplyKind, outer: bool) -> bool {
    match kind {
        ApplyKind::Inner => true,
        ApplyKind::Left | ApplyKind::Semi | ApplyKind::Anti | ApplyKind::Exists | ApplyKind::Mark => outer,
        ApplyKind::Single | ApplyKind::Scalar | ApplyKind::Pull | ApplyKind::PullMany | ApplyKind::LeftUnnest => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match kind {
        ApplyKind::Inner => "apply-cross-join"@,
        ApplyKind::Left | ApplyKind::LeftUnnest => "apply-left-join"@,
        ApplyKind::Semi => "apply-semi-join"@,
        ApplyKind::Anti => "apply-anti-join"@,
        ApplyKind::Exists | ApplyKind::Mark => "apply-mark-join"@,
        ApplyKind::Single | ApplyKind::Scalar | ApplyKind::Pull | ApplyKind::PullMany => "apply-single-join"@,
    },
))]
pub(crate) fn apply_name_step(kind: ApplyKind) -> &'static str {
    match kind {
        ApplyKind::Inner => "apply-cross-join",
        ApplyKind::Left | ApplyKind::LeftUnnest => "apply-left-join",
        ApplyKind::Semi => "apply-semi-join",
        ApplyKind::Anti => "apply-anti-join",
        ApplyKind::Exists | ApplyKind::Mark => "apply-mark-join",
        ApplyKind::Single | ApplyKind::Scalar | ApplyKind::Pull | ApplyKind::PullMany => "apply-single-join",
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn no_selection_moves_beneath_an_apply_that_refuses_a_second_row() {
        for kind in [ApplyKind::Single, ApplyKind::Scalar, ApplyKind::Pull] {
            assert!(!selection_moves(kind, true) && !selection_moves(kind, false), "{kind:?}");
        }
    }

    #[test]
    fn a_selection_on_the_dependent_moves_beneath_an_inner_apply_only() {
        for kind in [ApplyKind::Left, ApplyKind::Semi, ApplyKind::Anti, ApplyKind::Exists, ApplyKind::Mark] {
            assert!(selection_moves(kind, true) && !selection_moves(kind, false), "{kind:?}");
        }
        assert!(selection_moves(ApplyKind::Inner, true) && selection_moves(ApplyKind::Inner, false));
    }
}
