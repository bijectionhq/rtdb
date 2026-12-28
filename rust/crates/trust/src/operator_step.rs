//! Whether an operator's certificate and the cell's revocations let an operation go on.
//!
//! The Verus area `operator_permit` proves this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an operation can change durable state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OperatorEffect {
    Read,
    Write,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OperatorEffect {
    /// Whether this effect can change durable state.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Write)))]
    pub const fn is_write(self) -> bool {
        matches!(self, Self::Write)
    }
}

/// What a use of an operator's permit finds.
#[derive(Clone, Copy)]
pub(crate) enum Use {
    /// The certificate has ended, or can have ended.
    Ended,
    /// The operator is revoked, or the revocations are those of another cell, which say nothing of this operator.
    Withdrawn,
    Stands,
}

/// An operation grant is local to the operator's certified cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_cell && granted)))]
pub(crate) fn operator_admitted(same_cell: bool, granted: bool) -> bool {
    same_cell && granted
}

/// Whether a certificate that counts as ended from `cutoff` on is live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now < cutoff)))]
pub(crate) fn is_live(now: i64, cutoff: i64) -> bool { now < cutoff }

/// What a use finds, given whether the revocations are of the operator's own cell and whether they name the operator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> now < cutoff && of_its_cell && !revoked,
        out is Ended <==> now >= cutoff,
))]
pub(crate) fn permit_use(now: i64, cutoff: i64, of_its_cell: bool, revoked: bool) -> Use {
    if !is_live(now, cutoff) {
        Use::Ended
    } else if !of_its_cell || revoked {
        Use::Withdrawn
    } else {
        Use::Stands
    }
}
