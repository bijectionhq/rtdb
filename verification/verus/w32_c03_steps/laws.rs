//! Composition laws for the decisions of decision logs and family directories.

use crate::{decision_log_step, family_w32_step};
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

/// A discard takes no copy that is attached, since a copy has one route.
proof fn an_attached_copy_is_never_discarded(held: bool, reserved: bool, attached: bool)
    requires attached, !(reserved && attached),
    ensures !(family_w32_step::found(held, reserved, attached) is Born),
{
}

/// A longer image never takes a shorter checkpoint, and none is as short as having no image.
proof fn a_checkpoint_grows_with_its_records(digest: int, one: usize, other: usize)
    requires 0 < digest, one <= other,
    ensures
        family_w32_step::stored(digest, None) < family_w32_step::stored(digest, Some(one)),
        family_w32_step::stored(digest, Some(one)) <= family_w32_step::stored(digest, Some(other)),
{
}

}
