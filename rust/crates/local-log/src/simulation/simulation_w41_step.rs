//! Which files a creation may find on a simulated disk.
//!
//! `verification/verus/w41_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// No embedded database makes a file that is none of the three.
pub(super) open spec fn foreign(images: bool, creating: bool, image: bool) -> bool {
    !(images || creating || image)
}

}

/// Whether a file belongs to something else, so that no creation may clear the disk. It says whether the name is that of the
/// images directory, the mark of an unfinished creation, or an image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> foreign(images, creating, image)))]
pub(super) fn is_foreign(images: bool, creating: bool, image: bool) -> bool {
    !images && !creating && !image
}
