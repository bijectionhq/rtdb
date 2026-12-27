//! Composition laws for the decisions used by the production callers.

use crate::{basis_codec_step, join_step, schema_step, succession_step, unborn_step};
use vstd::prelude::*;

verus! {

/// A place that has a form on the wire comes back as itself.
proof fn a_place_comes_back_from_the_wire(at: usize)
    requires join_step::has_word(at),
    ensures (at as u32) as usize == at,
{
}

/// A caller that follows an answer to the next one has gone at least one row further.
proof fn an_answer_that_goes_on_shows_a_row(rows: usize, limit: u32, wide: bool)
    requires join_step::standing(rows, limit, wide, true) is Taken,
    ensures 0 < rows <= limit, wide,
{
}

/// A higher limit refuses no answer that a lower one takes.
proof fn a_higher_limit_takes_no_less(rows: usize, low: u32, high: u32, wide: bool, more: bool)
    requires low <= high, join_step::standing(rows, low, wide, more) is Taken,
    ensures join_step::standing(rows, high, wide, more) is Taken,
{
}

/// A run prepares nothing for a table that stands as it is wanted.
proof fn a_standing_table_is_never_prepared(labels: bool, contested: bool, own: Option<(i64, bool)>, renew: i64)
    ensures !(schema_step::due(true, labels, contested, own, renew) is Prepare),
{
}

/// A run waits for its own build only under a lease that it need not take again.
proof fn a_run_waits_only_under_a_long_lease(labels: bool, contested: bool, own: Option<(i64, bool)>, renew: i64)
    requires schema_step::due(false, labels, contested, own, renew) is Wait,
    ensures schema_step::held(own, renew),
{
}

/// A lease that was taken just now is not taken again at the same time.
proof fn a_new_lease_is_long_enough(now: i64, lease: i64, renew: i64, whole: bool)
    requires 0 <= renew <= lease, now + lease <= i64::MAX,
    ensures ({
        let end = schema_step::clamped(now + lease);
        schema_step::held(Some((schema_step::clamped(end - now), whole)), renew)
    }),
{
}

/// Only a database that does not answer ends a run, and one that does not answer is never asked again at once.
proof fn only_silence_ends_a_run(moved: bool, lost: u32, most: u32)
    requires 0 < most,
    ensures
        !(schema_step::between(moved, false, schema_step::lost_after(lost, false), most) is GiveUp),
        !(schema_step::between(moved, true, schema_step::lost_after(lost, true), most) is Skip),
{
}

/// A run that waits again waits no shorter, up to the longest pause.
proof fn a_pause_never_shrinks(pause: u64, longest: u64)
    requires pause <= longest,
    ensures pause <= schema_step::doubled(pause, longest) <= longest,
{
}

/// No two kinds of succession share a tag.
proof fn a_succession_is_never_mistaken(one: succession_step::Told, other: succession_step::Told)
    requires succession_step::tag(one) == succession_step::tag(other),
    ensures one == other,
{
}

/// The children of a split that was admitted can be counted in one byte.
proof fn an_admitted_split_is_counted_whole(children: usize, distinct: usize, most: usize)
    requires succession_step::splits(children, distinct, most), most <= 255,
    ensures (children as u8) as usize == children,
{
}

/// A length has one form.
proof fn a_length_has_one_form(high: u8, low: u8, other_high: u8, other_low: u8)
    requires unborn_step::length(high, low) == unborn_step::length(other_high, other_low),
    ensures high == other_high, low == other_low,
{
}

/// No two kinds of basis share a tag.
proof fn a_basis_is_never_mistaken(one: basis_codec_step::Stated, other: basis_codec_step::Stated)
    requires basis_codec_step::tag(one) == basis_codec_step::tag(other),
    ensures one == other,
{
}

}
