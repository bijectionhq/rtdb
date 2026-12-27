//! Which decision an append writes, and what a journal must show once it holds a write.
//!
//! `verification/verus/w32_c08_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The position after `end`. The last one has none.
pub open spec fn after(end: u64) -> Option<u64> {
    if end < u64::MAX { Some((end + 1) as u64) } else { None }
}

pub open spec fn covered(root: u64, through: u64, same_image: bool) -> bool {
    root == through && same_image
}

}

/// The position that an append takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after(end)))]
pub(super) fn next_decision(end: u64) -> Option<u64> {
    if end < u64::MAX { Some(end + 1) } else { None }
}

/// Whether the journal ends with the decision that was appended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> end == appended))]
pub(super) fn ends_with(end: u64, appended: u64) -> bool {
    end == appended
}

/// Whether the root is the image that was written, for the prefix that it was written for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered(root, through, same_image)))]
pub(super) fn is_root(root: u64, through: u64, same_image: bool) -> bool {
    root == through && same_image
}

/// Whether a journal holds a checkpoint: it is the root, and the write moved no decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered(root, through, same_image) && before == after))]
pub(super) fn holds_checkpoint(root: u64, through: u64, same_image: bool, before: u64, after: u64) -> bool {
    is_root(root, through, same_image) && ends_with(after, before)
}

/// Whether a receipt names the write that was sent. Each names whether it is a checkpoint, and its position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> receipt == sent))]
pub(super) fn names_write(receipt: (bool, u64), sent: (bool, u64)) -> bool {
    receipt.0 == sent.0 && receipt.1 == sent.1
}
