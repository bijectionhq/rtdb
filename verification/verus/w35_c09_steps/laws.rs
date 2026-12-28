//! Composition laws for the page of a scoped feed, the age of a login proof and the offsets of a moved frame.

use crate::{aligned_w35_step as aligned, authentication_w35_step as login, text_w35_step as text};
use vstd::prelude::*;

verus! {

/// A configured age of a proof is at least a second and at most a day.
proof fn a_proof_age_is_a_positive_day(stated: Option<i32>, age: u64)
    requires call_ensures(login::proof_age, (stated,), Some(age)),
    ensures 1 <= age <= 86_400, stated == Some(age as i32),
{
}

/// A longer key is never charged less.
proof fn a_longer_key_is_never_charged_less(short: usize, long: usize, less: u64, more: u64)
    requires
        short <= long,
        call_ensures(text::lookup_charge, (short,), less),
        call_ensures(text::lookup_charge, (long,), more),
    ensures less <= more,
{
}

/// Different positions of a frame have different offsets on the wire.
proof fn an_offset_names_one_position(left: usize, right: usize, offset: u32)
    requires
        call_ensures(aligned::wire_offset, (left,), Some(offset)),
        call_ensures(aligned::wire_offset, (right,), Some(offset)),
    ensures left == right,
{
}

/// A moved frame keeps its length.
proof fn a_moved_frame_keeps_its_length(held: usize, from: usize, to: usize, moved: aligned::Relocation)
    requires call_ensures(aligned::relocation, (held, from, to), Some(moved)),
    ensures moved.end - to == held - from, moved.end <= moved.grown,
{
}

}
