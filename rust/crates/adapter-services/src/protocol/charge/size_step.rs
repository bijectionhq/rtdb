//! How many bytes a call charges for its request. The Verus area `request_charge` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a call holds beside its request.
const CALL_BYTES: usize = 512;

/// The bytes of a request as decoded, `expansion` times its size on the wire. A charge past `usize::MAX` stays there, so no
/// budget admits it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bytes * expansion + 512 <= usize::MAX ==> out == bytes * expansion + 512,
        bytes * expansion + 512 > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn request_charge(bytes: usize, expansion: usize) -> usize {
    match bytes.checked_mul(expansion) {
        Some(decoded) => if decoded <= usize::MAX - CALL_BYTES { decoded + CALL_BYTES } else { usize::MAX },
        None => usize::MAX,
    }
}
