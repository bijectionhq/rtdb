//! Composition laws for the page of a scoped feed, the age of a login proof and the offsets of a moved frame.

use crate::{aligned_w35_step as aligned, authentication_w35_step as login, text_w35_step as text, visibility_w35_step as page};
use vstd::prelude::*;

verus! {

/// An interval that a feed takes is not inverted once its end is clipped to the head.
proof fn a_clipped_page_never_ends_before_it_starts(after: Option<u64>, until: Option<u64>, head: u64, from: u64, upper: u64)
    requires
        call_ensures(page::asked, (after, until, head), page::Asked::After(from)),
        call_ensures(page::capped_at, (until, head), upper),
    ensures from <= upper <= head,
{
}

/// A page is held where it started or ends no later than the asked interval, whatever a restore does to it.
proof fn a_restore_never_extends_a_page(upper: u64, restored: Option<u64>, stop: Option<u64>, at: u64, end: u64)
    requires
        call_ensures(page::page_cap::<u64>, (upper, restored, stop), page::PageCap::Stopped(at)),
        call_ensures(page::capped_at, (Some(at), upper), end),
    ensures end <= upper, end <= at, stop == Some(at),
{
}

/// Once a feed ended, no later batch is shown.
proof fn a_feed_stays_ended(stop: Option<u64>, early: u64, late: u64, ended: bool, later: bool)
    requires
        early <= late,
        call_ensures(page::past_stop, (stop, early), ended),
        call_ensures(page::past_stop, (stop, late), later),
    ensures ended ==> later,
{
}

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
