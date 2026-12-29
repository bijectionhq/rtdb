//! Where the birth record is that names the database behind another one.
//!
//! `verification/verus/w29_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the birth record is that names whoever stands behind the listed ancestors.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BirthAt {
    /// With the listed ancestor of this number, the most distant one.
    Listed(usize),
    /// With the database itself, which succeeds a loss.
    Own,
    /// Nowhere: the database began its own history.
    Nowhere,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches BirthAt::Listed(at) ==> at + 1 == listed,
        out is Listed <==> listed > 0,
        out is Own <==> listed == 0 && succeeds_loss,
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
pub(super) fn birth_at(listed: usize, succeeds_loss: bool) -> BirthAt {
    if listed > 0 {
        BirthAt::Listed(listed - 1)
    } else if succeeds_loss {
        BirthAt::Own
    } else {
        BirthAt::Nowhere
    }
}

/// Whether a search for a birth asks for this database's own record and not for that of an ancestor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked == own))]
pub(super) fn is_own_birth(asked: u128, own: u128) -> bool {
    asked == own
}
