//! What a released position rests on.

use crate::served_step::*;
use vstd::prelude::*;

verus! {

/// After a roll that recorded a lower end, a loss may have moved the base of the next segment below the position.
fn a_position_past_the_recorded_end_is_not_released(position: u64, base: u64, end: u64)
    requires
        base <= position,
        end < position,
{
    let standing = after_read(position, base, false, Some(end));
    assert(standing is Ambiguous);
}

/// A seat that left the segment without a recorded end releases nothing it read there.
fn an_unknown_end_releases_nothing(position: u64, base: u64)
    requires
        base <= position,
{
    let standing = after_read(position, base, false, None);
    assert(standing is Ambiguous);
}

/// A segment ends at or after the last append that a quorum acknowledged on it. So a read and the append agree there.
fn a_read_and_its_append_agree(position: u64, base: u64, acknowledged: u64, recorded: u64)
    requires
        base <= position <= acknowledged,
        acknowledged <= recorded,
{
    let append = after_append(position, base, acknowledged);
    let read = after_read(position, base, false, Some(recorded));
    assert(append is Observed);
    assert(read is Observed);
}

}
