//! Admission of a wire lineage name before constructing a typed fence namespace.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn alphabetic(b: u8) -> bool {
    65 <= b <= 90 || 97 <= b <= 122
}

pub open spec fn allowed(b: u8) -> bool {
    alphabetic(b) || 48 <= b <= 57 || b == 45 || b == 46 || b == 95
}

pub open spec fn accepted(bytes: Seq<u8>, limit: usize) -> bool {
    0 < bytes.len() <= limit
        && (forall|i: int| 0 <= i < bytes.len() ==> allowed(#[trigger] bytes[i]))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (48 <= b <= 57),
))]
pub(crate) fn digit(b: u8) -> bool {
    b >= b'0' && b <= b'9'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (65 <= b <= 90),
))]
pub(crate) fn uppercase(b: u8) -> bool {
    b >= b'A' && b <= b'Z'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (97 <= b <= 122),
))]
pub(crate) fn lowercase(b: u8) -> bool {
    b >= b'a' && b <= b'z'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == alphabetic(b),
))]
pub(crate) fn letter(b: u8) -> bool {
    uppercase(b) || lowercase(b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (b == 45 || b == 46 || b == 95),
))]
pub(crate) fn separator(b: u8) -> bool {
    b == b'.' || b == b'_' || b == b'-'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allowed(b),
))]
pub(crate) fn name_byte(b: u8) -> bool {
    letter(b) || digit(b) || separator(b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < length <= limit),
))]
pub(crate) fn name_length(length: usize, limit: usize) -> bool {
    length != 0 && length <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(bytes@, limit),
))]
pub(crate) fn valid_name(bytes: &[u8], limit: usize) -> bool {
    if !name_length(bytes.len(), limit) {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < bytes@.len() <= limit,
            i <= bytes@.len(),
            forall|j: int| 0 <= j < i ==> allowed(#[trigger] bytes@[j]),
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if !name_byte(bytes[i]) {
            return false;
        }
        i += 1;
    }
    true
}
