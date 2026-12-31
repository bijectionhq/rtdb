use vstd::prelude::*;

use crate::plaintext_hold::{LONGEST_HOLD_SECONDS, PlaintextPlace, hold_seconds, longest_hold_seconds};

verus! {

/// Once `window` and the shipped hold have passed since the erase, a copy made inside the window is past its limit.
/// `made` is when the last copy was made: the gate refuses one after the window (`EraseInflight::require_within`).
/// `limit` is what the place set on it.
proof fn a_copy_is_gone_after_the_window_and_its_hold(
    place: PlaintextPlace, erased: nat, window: nat, made: nat, limit: nat, now: nat,
)
    requires
        made <= erased + window,
        limit <= made + hold_seconds(place),
        erased + window + hold_seconds(PlaintextPlace::WriterRows) < now,
    ensures limit < now,
{
}

} // verus!

/// Every place releases its copy within the published hold.
#[verus_spec(out =>
    ensures out,
)]
fn no_place_holds_past_the_published_number(place: PlaintextPlace) -> bool {
    longest_hold_seconds(place) <= LONGEST_HOLD_SECONDS
}
