//! A zero metadata length terminates the stream before any decoder reservation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn payload(length: usize) -> Option<usize> {
    if length == 0 { None } else { Some(length) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == payload(length),
        out is None <==> length == 0,
        out matches Some(bytes) ==> bytes > 0 && bytes == length,
))]
pub(super) fn metadata_size(length: usize) -> Option<usize> {
    if length > 0 { Some(length) } else { None }
}
