//! Composition laws for the decisions used by the four production callers.

use crate::{access_path_step, compared_step, position_step, recovery_point_step};
use vstd::prelude::*;

verus! {

/// A cursor is read back with an end key exactly if it was written with one.
proof fn a_written_end_is_read_back(present: bool)
    ensures position_step::told(position_step::tagged(present)) == Some(present),
{
}

/// Of each cursor there is one form: no reader takes a tag that the writer does not write.
proof fn only_written_tags_are_read(tag: u8, present: bool)
    requires position_step::told(tag) == Some(present),
    ensures tag == position_step::tagged(present),
{
}

/// It does not matter which of the two bounds is the one behind, and a wider bound never narrows the spread.
proof fn a_spread_is_symmetric_and_monotone(behind: u64, ahead: u64, wider: u64)
    requires behind <= wider,
    ensures
        position_step::spread(behind, ahead) == position_step::spread(ahead, behind),
        position_step::spread(behind, ahead) <= position_step::spread(wider, ahead),
{
}

/// A time scan says that there is no batch only where the segment starts no later than what was asked for.
proof fn a_scan_is_whole_only_within_its_segment(before: u64, start: u64)
    ensures
        position_step::whole(before, position_step::floor_of(before, start)) <==> start <= before,
        position_step::floor_of(before, start) >= start,
{
}

/// Two records of one kind and one digest are the same record, so a copy is remembered under nothing else.
proof fn a_mark_names_one_record(
    one: recovery_point_step::Recorded, other: recovery_point_step::Recorded, none: [u8; 32],
)
    requires
        recovery_point_step::numbered(one) == recovery_point_step::numbered(other),
        recovery_point_step::digested(one, none) == recovery_point_step::digested(other, none),
    ensures one == other,
{
}

/// Forgetting all copies at the bound always makes room for the next one.
proof fn a_forgotten_set_has_room(most: usize)
    requires most > 0,
    ensures !recovery_point_step::filled(0, most),
{
}

/// A family is told exactly if it differs and is not the section of the cut.
proof fn every_other_difference_is_told(cut: bool, same: bool, holds: bool)
    ensures !(compared_step::told_as_spec(cut, same, holds) is Nothing) <==> (!cut && !same),
{
}

/// A scan that keeps its declared path is not read as one of points, whatever its predicate says.
proof fn no_other_scan_becomes_one_of_points(full: bool, stored: bool, permitted: bool, known: bool)
    requires !full || !stored || !permitted,
    ensures
        !access_path_step::chosen(access_path_step::may_infer(full, stored, permitted) && known, true, false),
{
}

/// A gather is neither empty nor larger than its bound.
proof fn a_gather_is_bounded(keys: usize)
    ensures access_path_step::gathered(keys) ==> keys != 0 && keys < 129,
{
}

}
