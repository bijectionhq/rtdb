//! When a read and its bytes fit the memory that was reserved for them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn span(start: u64, end: u64) -> Option<u64> {
    if start <= end { Some((end - start) as u64) } else { None }
}

pub open spec fn whole(received: usize, reserved: usize) -> bool {
    received == reserved
}
}

/// The bytes of a range, `None` where it ends before it starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == span(start, end),
))]
pub(crate) fn range_bytes(start: u64, end: u64) -> Option<u64> {
    if start <= end { Some(end - start) } else { None }
}

/// Whether a range asks for exactly the reserved bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> span(start, end) == Some(reserved as u64),
))]
pub(crate) fn range_fits(start: u64, end: u64, reserved: usize) -> bool {
    match range_bytes(start, end) { Some(bytes) => bytes == reserved as u64, None => false }
}

/// The temporary bytes to reserve. A read that needs none makes no reservation for them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes == 0 { None } else { Some(bytes) },
))]
pub(crate) fn scratch_request(bytes: usize) -> Option<usize> {
    if bytes > 0 { Some(bytes) } else { None }
}

/// Whether a read gave the reserved count of bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == whole(received, reserved),
))]
pub(crate) fn is_whole(received: usize, reserved: usize) -> bool {
    reserved == received
}

/// The charge that passes to the bytes of a read, `None` where their count is not the reserved one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if whole(received, reserved) { Some(charge) } else { None },
))]
pub(crate) fn passed_on<T>(charge: T, received: usize, reserved: usize) -> Option<T> {
    if is_whole(received, reserved) { Some(charge) } else { None }
}
