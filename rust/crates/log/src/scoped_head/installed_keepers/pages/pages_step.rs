//! How a changed page takes its slot, and what a writer does after its publication of the directory.
//!
//! `verification/verus/w30_c01_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a page stands in its slot.
pub(super) enum Slot {
    /// This writer or a helper with the same redo data put it there.
    Installed,
    /// A later edit took the slot, so the redo data is out of date.
    Taken,
    /// The error of the put is told.
    Failed,
}

/// What a writer does after it sent its directory.
pub(super) enum Published { Superseded, Owing, Complete }

/// What the answer to the conditional put of a page says of its slot. `lost` says that its condition didn't hold. The
/// bytes that are there settle such a put.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Installed <==> landed || (lost && same_bytes),
    out is Taken <==> !landed && lost && !same_bytes,
    out is Failed <==> !landed && !lost,
))]
pub(super) fn slot_after(landed: bool, lost: bool, same_bytes: bool) -> Slot {
    if landed || (lost && same_bytes) {
        Slot::Installed
    } else if lost {
        Slot::Taken
    } else {
        Slot::Failed
    }
}

/// What follows a publication. Only the one that landed installs its pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Superseded <==> !landed,
    out is Owing <==> landed && owes_pages,
    out is Complete <==> landed && !owes_pages,
))]
pub(super) fn publication(landed: bool, owes_pages: bool) -> Published {
    if !landed {
        Published::Superseded
    } else if owes_pages {
        Published::Owing
    } else {
        Published::Complete
    }
}
