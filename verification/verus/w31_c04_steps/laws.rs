//! Staging room for rebuilt wave payloads.

use crate::decisions_w31_step::fits_room;
use vstd::prelude::*;

verus! {

/// A payload that fit before rebuilding still fits if it did not grow.
fn rebuilt_payload_fits_its_grant(original: u64, rebuilt: u64, room: u64) -> (fits: bool)
    ensures
        fits <==> rebuilt <= room,
        rebuilt <= original <= room ==> fits,
{
    fits_room(rebuilt, room)
}

}
