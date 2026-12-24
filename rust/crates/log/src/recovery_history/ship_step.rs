//! What stands under a name of the recovery history, and which page of a keeper may be copied there.
//!
//! A name takes one object for good. Its retirement leaves an empty one, so a copy that was still on its way when the name
//! was retired never lands.
//!
//! `verification/verus/shipped_copy` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Stands {
    Nothing,
    Retired,
    /// The copy that was looked for.
    Shipped,
    /// Another object.
    Other,
}

/// `object` holds whether the stored object is empty and whether it is equal to the copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> object is None,
        out is Retired <==> (object matches Some((empty, _)) && empty),
        out is Shipped <==> object == Some((false, true)),
))]
pub(super) fn stands(object: Option<(bool, bool)>) -> Stands {
    match object {
        None => Stands::Nothing,
        Some((true, _)) => Stands::Retired,
        Some((false, true)) => Stands::Shipped,
        Some((false, false)) => Stands::Other,
    }
}

/// Whether a page is the next part of the chain. `continues` says that it names the chain digest read so far, `asked` is how
/// many records may come at most, and `in_order` that each one has the next position and its own masking flag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (continues && 0 < records <= asked && in_order)))]
pub(super) fn continues(continues: bool, records: usize, asked: usize, in_order: bool) -> bool {
    continues && records > 0 && records <= asked && in_order
}

/// Whether the installed successor speaks for a segment and its fence for its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (sound && linked && same_end)))]
pub(super) fn may_ship(sound: bool, linked: bool, same_end: bool) -> bool { sound && linked && same_end }
