//! The lengths by which an issuer register is judged.
//!
//! `verification/verus/w37_c04_steps` mounts this file and Cargo Verus checks it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the headers of a record declare a length, and that length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> declared is Some,
    out.1 == match declared { Some(len) => len, None => 0i64 },
))]
pub(super) fn declared_len(declared: Option<i64>) -> (bool, i64) {
    match declared {
        Some(len) => (true, len),
        None => (false, 0),
    }
}

/// The bytes that have arrived, as the limit counts them. A length above its range counts as the largest one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if read <= i64::MAX { read as int } else { i64::MAX as int },
))]
pub(super) fn arrived_len(read: usize) -> i64 {
    if read as u64 <= i64::MAX as u64 {
        read as i64
    } else {
        i64::MAX
    }
}
