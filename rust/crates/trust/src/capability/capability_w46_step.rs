//! Assignment-root genesis, configured policy observations and database token bounds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PolicyCheck {
    Unavailable,
    Missing,
    Drift,
    Current,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn installation(version: u64) -> Option<u64> {
    if version == 0 { Some(1) } else { None }
}

pub(super) open spec fn observation(in_stream: bool, agrees: Option<bool>) -> PolicyCheck {
    if !in_stream {
        PolicyCheck::Unavailable
    } else if agrees == Some(true) {
        PolicyCheck::Current
    } else if agrees == Some(false) {
        PolicyCheck::Drift
    } else {
        PolicyCheck::Missing
    }
}

pub(super) open spec fn fits_signed(len: usize, limit: usize) -> bool {
    limit >= len
}

pub(super) open spec fn fits_wire(len: usize, limit: usize) -> bool {
    0 < len && limit >= len
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == installation(version),
))]
pub(super) fn issuer_version(version: u64) -> Option<u64> {
    if version == 0 { Some(version + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == observation(in_stream, agrees),
))]
pub(super) fn check_policy(in_stream: bool, agrees: Option<bool>) -> PolicyCheck {
    if !in_stream {
        return PolicyCheck::Unavailable;
    }
    match agrees {
        None => PolicyCheck::Missing,
        Some(false) => PolicyCheck::Drift,
        Some(true) => PolicyCheck::Current,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits_signed(len, limit),
))]
pub(super) fn signed_size(len: usize, limit: usize) -> bool {
    len <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits_wire(len, limit),
))]
pub(super) fn wire_size(len: usize, limit: usize) -> bool {
    len != 0 && signed_size(len, limit)
}
