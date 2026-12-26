//! Consequences of composing the decisions in the mounted callers.

use crate::{client_input_step, edits::edits_step, patch_step, scan_admission_step, terminal_step, time_step};
use vstd::prelude::*;

verus! {

proof fn editing_lanes_never_conflicts_with_an_advance(registered: bool, again: bool)
    requires edits_step::can_edit_lanes(registered, again),
    ensures edits_step::can_advance(registered),
{
}

proof fn a_moved_layout_still_covers_enrollment(old: u64, enrolled: u64, at: u64, same: bool)
    requires edits_step::current(old, enrolled), edits_step::moves(same, old, at),
    ensures edits_step::current(at, enrolled), !edits_step::moves(same, at, at),
{
}

proof fn high_bytes_decide_before_low_bytes(a: u64, b: u64, low: u64, other: u64)
    requires a < b,
    ensures time_step::joined(a as int, low as int, 18446744073709551616)
        < time_step::joined(b as int, other as int, 18446744073709551616),
{
}

/// Every normalized instant survives a round trip through its signed PATCH nanosecond count.
fn patch_recovers_instant(seconds: i64, fraction: u32) -> (out: Option<(i64, u32)>)
    requires fraction < 1_000_000_000,
    ensures out == Some((seconds, fraction)),
{
    patch_step::timestamp_parts((seconds as i128) * 1_000_000_000 + fraction as i128)
}

proof fn explicit_points_survive_every_live_admission(before: Option<bool>, captured: bool)
    requires scan_admission_step::live(before),
    ensures !scan_admission_step::infer(true, captured), before != Some(false),
{
}

proof fn a_reported_zero_settles_only_zero(count: u128)
    ensures (terminal_step::reported(count as int) == 0) == (count == 0),
        terminal_step::fits(terminal_step::reported(count as int)),
{
}

proof fn the_selected_leg_conflicts_only_with_another_type(member: bool)
    ensures client_input_step::matched::<()>(Ok(true)) && client_input_step::conflict(member) == !member,
        !client_input_step::matched::<()>(Err(())),
{
}

}
