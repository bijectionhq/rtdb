//! Which files a creation may find on a simulated disk.
//!
//! `verification/verus/w41_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An image is a file beside the marker of the site.
pub(super) const IMAGE_PREFIX: &str = "images-";

#[cfg(verus_keep_ghost)]
verus! {

/// No embedded database makes a file that is none of the three.
pub(super) open spec fn foreign(ready: bool, creating: bool, image: bool) -> bool {
    !(ready || creating || image)
}

}

/// Only the requested profile's two markers and image files belong to this creation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> foreign(ready, creating, image)))]
pub(super) fn is_foreign(ready: bool, creating: bool, image: bool) -> bool {
    !ready && !creating && !image
}

/// Keep the entire name under the image prefix used by listing and retirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == "images-"@ + name@))]
pub(super) fn image(name: &str) -> String {
    let mut path = String::new();
    path.push_str(IMAGE_PREFIX);
    #[cfg(verus_keep_ghost)]
    proof! { assert(path@ =~= "images-"@); }
    path.push_str(name);
    path
}
