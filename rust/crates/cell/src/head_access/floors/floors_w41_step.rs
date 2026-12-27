//! Which head can be that of a parked fork which never wrote.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `sealed` is where the segment of a sealed head ends, and none for a head that is not sealed. A database that wrote ends past
/// zero, and its head has its signed birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    sealed is None ==> !out,
    sealed matches Some(through) ==> (out <==> through == 0),
))]
pub(super) fn wrote_nothing(sealed: Option<u64>) -> bool {
    match sealed {
        Some(through) => through == 0,
        None => false,
    }
}
