//! Composition laws for the embedded log and the instants of a witness.

use crate::{log_w33_step as log, memory_w33_step as memory};
use vstd::prelude::*;

verus! {

/// A segment that holds only its opening leaves the tip that the opening names.
proof fn an_opening_alone_moves_no_tip(opens: u64, base: u64)
    ensures log::sequence_at(opens, base, base) == Some(opens),
{
}

/// Each further record adds one decision.
proof fn one_more_record_is_one_more_decision(opens: u64, base: u64, last: u64)
    requires
        last < u64::MAX,
        log::sequence_at(opens, base, last) matches Some(held) && held < u64::MAX,
    ensures
        log::sequence_at(opens, base, (last + 1) as u64) == Some((log::sequence_at(opens, base, last)->Some_0 + 1) as u64),
{
}

/// A segment that holds a record reaches the next one by the count of its records.
proof fn a_segment_reaches_the_next_one(start: u64, next: u64)
    requires log::reaches(start, next) is Holds,
    ensures log::next_at(start as int, next - start) == Some(next),
{
}

/// Behind the first position, a record in its place is a decision and never a second opening.
proof fn a_segment_opens_once(at: u64, next: u64, base: u64)
    requires base < at < next,
    ensures log::delivered(at, next, at, base) is Decision,
{
}

/// A replay never goes past the end that it was given.
proof fn nothing_is_delivered_at_the_end(next: u64, found: u64, base: u64)
    ensures log::delivered(next, next, found, base) is Behind,
{
}

/// A sum that stopped at the top of its counter passes no limit that the exact sum does not pass.
proof fn a_stopped_sum_passes_no_limit(sum: int, limit: int)
    requires limit < usize::MAX, log::least(sum, usize::MAX as int) <= limit,
    ensures sum <= limit,
{
}

/// What is too large for an append does not fit with more bytes.
proof fn more_bytes_fit_no_better(full: bool, bytes: usize, more: usize, most: usize)
    requires bytes <= more, log::admitted(true, true, full, bytes, most) is TooLarge,
    ensures log::admitted(true, true, full, more, most) is TooLarge,
{
}

/// A handover can neither skip a tail nor cover a record of the successor.
proof fn a_handover_of_a_part_is_no_root(through: u64, end: u64)
    requires log::full_handover(through, end),
    ensures through == end, log::next_at(through as int, 1) == log::next_at(end as int, 1),
{
}

/// The first position that no root covers is the one behind the root.
proof fn a_segment_behind_its_root_leaves_no_hole(through: u64, base: u64)
    requires log::next_at(through as int, 1) == Some(base),
    ensures log::reaches(through, base) is Holds,
{
}

/// The next instant does not depend on which of its two causes is asked first.
proof fn two_instants_have_one_first(one: Option<i64>, other: Option<i64>, first: Option<i64>, again: Option<i64>)
    requires memory::earlier(one, other, first), memory::earlier(other, one, again),
    ensures first == again,
{
}

/// A witness that wakes at the next instant misses neither cause.
proof fn the_next_instant_misses_no_cause(one: i64, other: Option<i64>, first: Option<i64>)
    requires memory::earlier(Some(one), other, first),
    ensures first matches Some(at) && at <= one && (other matches Some(late) ==> at <= late),
{
}

}
