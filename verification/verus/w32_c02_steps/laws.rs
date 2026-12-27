//! Composition laws for the embedded log and for the copies in a family image.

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
        log::sequence_at(opens, base, last) is Some,
        log::sequence_at(opens, base, last)->Some_0 < u64::MAX,
    ensures
        log::sequence_at(opens, base, (last + 1) as u64)
            == Some((log::sequence_at(opens, base, last)->Some_0 + 1) as u64),
{
}

/// A segment that holds a record reaches the next one by the count of its records.
proof fn a_segment_reaches_the_next_one(start: u64, next: u64)
    requires log::reaches(start, next) is Holds,
    ensures log::next_at(start, (next - start) as u64) == Some(next),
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

/// Recovery starts only from a handover that covers all that it replaces.
proof fn a_handover_of_a_part_is_no_root(end: Option<u64>, checkpoint: Option<u64>)
    requires log::rests(false, end, checkpoint) is Root,
    ensures end is Some, checkpoint == end,
{
}

/// A sum that stopped at the top of its counter passes no limit that the exact sum does not pass.
proof fn a_stopped_sum_passes_no_limit(sum: int, limit: int)
    requires limit < usize::MAX, log::least(sum, usize::MAX as int) <= limit,
    ensures sum <= limit,
{
}

/// What is too large for an append does not fit with more bytes.
proof fn more_bytes_fit_no_better(held: usize, records: usize, bytes: usize, more: usize, most: usize)
    requires bytes <= more, log::admitted(true, true, held, records, bytes, most) is TooLarge,
    ensures log::admitted(true, true, held, records, more, most) is TooLarge,
{
}

/// A copy that keeps its positions was taken at one position only.
proof fn a_kept_root_names_one_position(root: u64, one: u64, other: u64)
    requires image::rooted(Some(root), one), image::rooted(Some(root), other),
    ensures one == other,
{
}

/// A history that is gone refuses no copy.
proof fn a_history_that_is_gone_refuses_nothing()
    ensures image::agrees(None),
{
}

}
