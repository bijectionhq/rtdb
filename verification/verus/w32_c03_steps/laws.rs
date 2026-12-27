//! Composition laws for the decisions of relational reads, decision logs and family directories.

use crate::{decision_log_step, family_w32_step, relations_step};
use vstd::prelude::*;

verus! {

/// A page that keeps to its limit brings the end of the read nearer once it has a row, so the read ends.
proof fn a_page_within_its_limit_shortens_the_read(left: int, most: int, taken: int)
    requires 0 < taken <= relations_step::least(left, most),
    ensures 0 <= left - taken < left,
{
}

/// A read goes on only to a place where the page did not begin, so it never asks for one page twice.
proof fn a_read_goes_on_only_where_it_advanced(resumes: bool, repeats: bool)
    ensures relations_step::follows(resumes, repeats) is Next <==> resumes && !repeats,
{
}

/// A prefix cuts the rows of one input, whose tuples have no partner to wait for.
proof fn a_prefix_cuts_one_input(scans: int, keys: int)
    requires relations_step::driven(scans, keys, true),
    ensures scans == 1, relations_step::paired(keys > 0, false) is Alone,
{
}

/// The inputs that a plan takes are the first one and one for each key, so one count never fits two plans.
proof fn one_count_of_inputs_fits_one_plan(scans: int, one: int, other: int, prefix: bool)
    requires relations_step::driven(scans, one, prefix), relations_step::driven(scans, other, prefix),
    ensures one == other,
{
}

/// A tuple that has a partner is never counted as one that joins nothing.
proof fn a_partner_is_never_left_out(joins: bool)
    ensures !(relations_step::paired(joins, true) is Alone), !(relations_step::paired(true, joins) is Alone),
{
}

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
