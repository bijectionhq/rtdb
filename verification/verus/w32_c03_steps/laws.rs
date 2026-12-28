//! Decision log tips.

use crate::decision_log_step;
use vstd::prelude::*;

verus! {

/// Every decision takes the next place in the log, whatever it does to the version.
proof fn a_decision_takes_the_next_place(sequence: u64, held: u64, ordinal: u32, next: u64)
    ensures decision_log_step::counted(sequence, held, ordinal, next) matches Some(at) ==> at.0 == sequence + 1,
{
}

/// The version and the ordinal of a tip grow together: a later decision stands at a later version, or behind the last one at
/// the same version. So the two name one decision.
proof fn a_later_decision_stands_later(sequence: u64, held: u64, ordinal: u32, next: u64)
    ensures decision_log_step::counted(sequence, held, ordinal, next) matches Some(at) ==>
        held < next || (held == next && ordinal < at.1),
{
}

/// No decision follows one that took the version back.
proof fn no_decision_goes_back(sequence: u64, held: u64, ordinal: u32, next: u64)
    requires decision_log_step::moved(held, next) is Back,
    ensures decision_log_step::counted(sequence, held, ordinal, next) is None,
{
}

/// The first decision of a version starts its count again.
proof fn a_new_version_counts_from_zero(sequence: u64, held: u64, ordinal: u32, next: u64)
    requires decision_log_step::moved(held, next) is Forward, sequence < u64::MAX,
    ensures decision_log_step::counted(sequence, held, ordinal, next) == Some((sequence + 1, 0int)),
{
}

}
