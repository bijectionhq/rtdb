//! Which recovery images a barrier may name, and which databases it still has to tell of.
//!
//! `verification/verus/w17_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A bucket takes images from its start until its keys end.
pub(crate) open spec fn open_at(start: i64, now: i64, expires: i64) -> bool {
    start <= now && now < expires
}

}

/// Whether a barrier can be written: its two regions differ, and its root is a literal prefix without a separator at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> no_source || same_region || no_root || open_root,
))]
pub(super) fn placement_stands(no_source: bool, same_region: bool, no_root: bool, open_root: bool) -> bool {
    !no_source && !same_region && !no_root && !open_root
}

/// Whether a bucket takes images now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> open_at(start, now, expires)))]
fn is_open(start: i64, now: i64, expires: i64) -> bool {
    start <= now && now < expires
}

/// Whether a bucket takes the place of the one that holds an image. `same_line`: both are of one database and class.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_line && held_epoch < epoch && open_at(start, now, expires)),
))]
pub(super) fn takes_over(same_line: bool, epoch: u64, held_epoch: u64, start: i64, now: i64, expires: i64) -> bool {
    same_line && epoch > held_epoch && is_open(start, now, expires)
}

/// Whether an image still covers what a restore may select.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> covered < floor))]
pub(super) fn reaches_floor(covered: u64, floor: u64) -> bool {
    covered >= floor
}

/// Whether an import accepts an image now. An erase that is open in it keeps imports from it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!erasing && live)))]
pub(super) fn is_importable(erasing: bool, live: bool) -> bool {
    !erasing && live
}

/// Whether a database without an image has to be told. One that can't be read counts as one that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> stands == Some(false)))]
pub(super) fn is_owed_an_image(stands: Option<bool>) -> bool {
    match stands {
        Some(stands) => stands,
        None => true,
    }
}

/// Whether a database without a log still stands. Only one that was never born does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!ended && !unborn)))]
pub(super) fn still_stands(ended: bool, unborn: bool) -> bool {
    !ended && !unborn
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !same_database || !same_class,
))]
pub(super) fn same_bucket_line(same_database: bool, same_class: bool) -> bool {
    same_database && same_class
}

/// Whether the recorded cut of a parked database still serves. `live` says that its bucket still holds the image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (floor <= covered && live),
))]
pub(super) fn keeps_park(covered: u64, floor: u64, live: bool) -> bool {
    reaches_floor(covered, floor) && live
}
