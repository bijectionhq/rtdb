//! DNS label admission for advertised peer endpoints and the minimum exchange timeout.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn dns_octet(byte: u8) -> bool {
        48 <= byte <= 57 || 65 <= byte <= 90 || 97 <= byte <= 122 || byte == 45
    }

    pub(crate) open spec fn label_size(len: usize) -> bool {
        1 <= len <= 63
    }

    pub(crate) open spec fn host_size(len: usize) -> bool {
        1 <= len <= 253
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (48 <= byte <= 57),
))]
pub(crate) fn digit(byte: u8) -> bool {
    byte >= 48 && byte <= 57
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (65 <= byte <= 90),
))]
pub(crate) fn uppercase(byte: u8) -> bool {
    byte >= 65 && byte <= 90
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (97 <= byte <= 122),
))]
pub(crate) fn lowercase(byte: u8) -> bool {
    byte >= 97 && byte <= 122
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == dns_octet(byte),
))]
pub(crate) fn label_byte(byte: u8) -> bool {
    digit(byte) || uppercase(byte) || lowercase(byte) || byte == 45
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < bytes@.len() ==> dns_octet(#[trigger] bytes@[i])),
))]
pub(crate) fn label_body(bytes: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes.len(),
            forall|j: int| 0 <= j < i ==> dns_octet(#[trigger] bytes@[j]),
        decreases bytes.len() - i,
    ))]
    while i < bytes.len() {
        if !label_byte(bytes[i]) { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == label_size(len),
))]
pub(crate) fn label_length(len: usize) -> bool {
    len > 0 && len <= 63
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes.len() > 0,
    ensures out == (bytes@[0] != 45 && bytes@[bytes@.len() - 1] != 45),
))]
pub(crate) fn label_edges(bytes: &[u8]) -> bool {
    bytes[0] != 45 && bytes[bytes.len() - 1] != 45
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (label_size(bytes.len()) && bytes@[0] != 45 && bytes@[bytes@.len() - 1] != 45
        && (forall|i: int| 0 <= i < bytes@.len() ==> dns_octet(#[trigger] bytes@[i]))),
))]
pub(crate) fn valid_label(bytes: &[u8]) -> bool {
    label_length(bytes.len()) && label_edges(bytes) && label_body(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == host_size(len),
))]
pub(crate) fn host_length(len: usize) -> bool {
    len > 0 && len <= 253
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (timeout < floor),
))]
pub(crate) fn use_request_floor(timeout: u128, floor: u128) -> bool {
    timeout < floor
}
