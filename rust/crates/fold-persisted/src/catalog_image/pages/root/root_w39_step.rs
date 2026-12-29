//! How the schema image of a root is cut into slices.
//!
//! `verification/verus/w39_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `count` slices of `width` hold an image of `bytes`, and none of them is empty.
pub(super) open spec fn holds(count: int, bytes: int, width: int) -> bool {
    if count == 0 { bytes == 0 } else { (count - 1) * width < bytes && bytes - (count - 1) * width <= width }
}

/// Where a slice begins and ends. One behind the image is empty.
pub(super) open spec fn slice(slot: int, bytes: int, width: int) -> (int, int) {
    if slot * width < bytes {
        (slot * width, if slot * width + width <= bytes { slot * width + width } else { bytes })
    } else {
        (bytes, bytes)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> holds(count as int, bytes as int, width as int)))]
pub(super) fn slices_hold(count: usize, bytes: usize, width: usize) -> bool {
    if count == 0 {
        return bytes == 0;
    }
    match (count - 1).checked_mul(width) {
        Some(before) => before < bytes && bytes - before <= width,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out.0 as int, out.1 as int) == slice(slot as int, bytes as int, width as int),
    out.0 <= out.1 <= bytes,
))]
pub(super) fn slice_of(slot: usize, bytes: usize, width: usize) -> (usize, usize) {
    match slot.checked_mul(width) {
        Some(start) if start < bytes => (start, if width <= bytes - start { start + width } else { bytes }),
        _ => (bytes, bytes),
    }
}
