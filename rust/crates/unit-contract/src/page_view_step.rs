//! How the patches of an overlay are numbered, in the order of their first use, and found again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The place of a patch in the list of an overlay.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Slot {
    /// An entry before names the patch.
    Known(usize),
    /// This entry is its first use, so it goes to the end of the list.
    Next(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn place(slot: Slot) -> usize {
    match slot { Slot::Known(place) => place, Slot::Next(place) => place }
}

/// How many patches are listed once the slot is taken.
pub open spec fn listed(slot: Slot, held: int) -> int { if slot is Next { held + 1 } else { held } }

}

/// Whether an overlay replaces no page, and so is no view.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> pages > 0,
))]
pub(crate) fn is_empty_overlay(pages: usize) -> bool {
    pages == 0
}

/// The slot of a patch that is `known` at a place among `held` ones, or that is new.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match known { Some(at) => Slot::Known(at), None => Slot::Next(held) },
        (known matches Some(at) ==> at < held) ==> place(out) < listed(out, held as int),
))]
pub(crate) fn patch_slot(known: Option<usize>, held: usize) -> Slot {
    match known {
        Some(at) => Slot::Known(at),
        None => Slot::Next(held),
    }
}

/// The number that an entry gives the patch at a place, or none where two bytes do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> at > 65_535, out matches Some(number) ==> number == at,
))]
pub(crate) fn patch_number(at: usize) -> Option<u16> {
    if at <= 65_535 { Some(at as u16) } else { None }
}

/// The place of the patch with this number among `held` ones, or none where it names no patch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> number >= held, out matches Some(at) ==> at == number && at < held,
))]
pub(crate) fn named_patch(number: u16, held: usize) -> Option<usize> {
    let at = number as usize;
    if at < held { Some(at) } else { None }
}
