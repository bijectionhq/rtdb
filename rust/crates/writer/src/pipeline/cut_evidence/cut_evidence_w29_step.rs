//! Which pages, openings and births the evidence of a cut may rest on.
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

/// Whether a page answers for a pack: it holds something, of the segment that was asked, from the position that was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (records == 0 || !same_segment || !same_start)))]
pub(super) fn page_answers(records: usize, same_segment: bool, same_start: bool) -> bool {
    records > 0 && same_segment && same_start
}

/// Whether an error of the keepers or the archive leaves the votes merely unread for now. Any other error is an answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!unreachable && !busy && !incomplete)))]
pub(super) fn is_unread(unreachable: bool, busy: bool, incomplete: bool) -> bool {
    unreachable || busy || incomplete
}
