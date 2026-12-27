//! Which bytes can be the key of a request.
//!
//! `verification/verus/w37_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn within(len: int, least: int, most: int) -> bool { least <= len <= most }

pub(super) open spec fn nonzero(bytes: Seq<u8>) -> bool {
    exists|k: int| 0 <= k < bytes.len() && #[trigger] bytes[k] != 0
}

/// The bytes tell one request from another: there are enough of them, not too many, and not all of them are zero.
pub(super) open spec fn names_request(bytes: Seq<u8>, least: int, most: int) -> bool {
    within(bytes.len() as int, least, most) && nonzero(bytes)
}

}

/// Whether a key has a length from `least` to `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within(len as int, least as int, most as int)))]
pub(super) fn has_length(len: usize, least: usize, most: usize) -> bool {
    least <= len && len <= most
}

/// Whether some byte is not zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nonzero(bytes@)))]
pub(super) fn has_content(bytes: &[u8]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|k: int| 0 <= k < at ==> #[trigger] bytes@[k] == 0,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[at as int] != 0); };
            return true;
        }
        at += 1;
    }
    false
}

/// Whether the bytes can be a key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == names_request(bytes@, least as int, most as int)))]
pub(super) fn is_key(bytes: &[u8], least: usize, most: usize) -> bool {
    has_length(bytes.len(), least, most) && has_content(bytes)
}
