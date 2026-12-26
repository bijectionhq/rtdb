//! Laws across the steps that recovery, the opener, series windows, served claims, metrics and text use.

use crate::{bucket_step, opener_step, recovery_step, registry_step, served_step, text_step};
use vstd::prelude::*;

verus! {

/// What a seat looks through is never short of the root that it opens from: a root that covers the look covers the segments below.
proof fn a_root_over_the_look_covers_the_segments_below(last: Option<u64>, below: u64, through: u64)
    requires recovery_step::holds(through, recovery_step::looked(last, below)),
    ensures recovery_step::holds(through, below),
{
}

/// A root that does not reach the end of the records below a segment holds no position that needs a claim in that segment.
proof fn a_root_short_of_a_segment_holds_no_claimed_position(position: u64, base: u64, through: u64)
    requires
        base > 0,
        served_step::unended(position, base),
        !recovery_step::holds(through, (base - 1) as u64),
    ensures !recovery_step::holds(through, position),
{
}

/// The order in which a walk over a lineage meets two ceilings does not change the allowance that it ends with.
proof fn lineage_ceilings_commute(current: Option<u128>, first: u128, second: u128)
    ensures
        opener_step::widest(Some(opener_step::widest(current, first)), second)
            == opener_step::widest(Some(opener_step::widest(current, second)), first),
{
}

/// Each window that is counted has all its panes in the range.
proof fn a_counted_window_lies_in_the_range(count: int, span: int, start: int, index: int)
    requires
        1 <= span <= count,
        0 <= start < bucket_step::whole_windows(count, span),
        bucket_step::in_window(index, start, span),
    ensures 0 <= index < count,
{
}

/// A charge that is known is the only one, so two snapshots of one size reserve the same bytes.
proof fn a_charge_is_one_number(first: Option<usize>, second: Option<usize>, total: int)
    requires registry_step::held(first, total), registry_step::held(second, total),
    ensures first == second,
{
}

/// Every character fits in a token that has just begun, so a cut always makes room.
proof fn a_new_token_takes_every_character(width: int)
    requires 1 <= width <= 4,
    ensures text_step::fits(0, width),
{
}

/// An analyzer that keeps stop words is silent about empty words alone.
proof fn only_empty_words_are_silent_without_a_filter(empty: bool, listed: bool)
    ensures text_step::silent(empty, false, listed) == empty,
{
}

/// All encodable byte strings round-trip, even before UTF-8 and analyzer validation.
fn declaration_round_trip(history: bool, name: &[u8])
    requires name@.len() <= u8::MAX,
{
    let bytes = text_step::write_header(history, name);
    let decoded = text_step::read_header(&bytes);
    assert(decoded is Ok);
    assert(decoded matches Ok(fields) && fields.0 == history && fields.1@ == name@);
}

}
