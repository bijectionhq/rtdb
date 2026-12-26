//! How a digest reads a value that may be absent.
//!
//! One mark says whether the value is there, and its bytes follow only if it is. So the bytes that are digested say which
//! values there were, and in which place.
//!
//! `verification/verus/w28_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn seen(value: Option<&[u8; 32]>) -> Option<Seq<u8>> {
    match value {
        Some(bytes) => Some(bytes@),
        None => None,
    }
}

pub open spec fn marked(value: Option<Seq<u8>>) -> u8 {
    if value is Some { 1 } else { 0 }
}

pub open spec fn held(value: Option<Seq<u8>>) -> Seq<u8> {
    match value {
        Some(bytes) => bytes,
        None => Seq::empty(),
    }
}

/// What the digest reads for one value.
pub open spec fn stated(value: Option<Seq<u8>>) -> Seq<u8> {
    seq![marked(value)] + held(value)
}

}

/// Says whether the value is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == marked(seen(value))))]
pub(super) fn mark(value: Option<&[u8; 32]>) -> u8 {
    match value {
        Some(_) => 1,
        None => 0,
    }
}

/// The bytes that follow the mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= held(seen(value))))]
pub(super) fn payload(value: Option<&[u8; 32]>) -> &[u8] {
    match value {
        Some(bytes) => bytes.as_slice(),
        None => &[],
    }
}
