//! How the leading bytes of a data file are gathered before its magic is read.
//!
//! `verification/verus/w18_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the prefix still lacks bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> filled < most))]
pub(crate) fn lacks_bytes(filled: usize, most: usize) -> bool {
    filled < most
}

/// The bytes held after a read of `read` more, or none at the end of the file. A reader that states more than it was
/// given room for fills the prefix and no more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires filled <= most,
    ensures
        out is None <==> read == 0,
        out matches Some(held) ==> held == if filled + read <= most { filled + read } else { most as int },
        out matches Some(held) ==> held <= most,
))]
pub(crate) fn filled_after(filled: usize, read: usize, most: usize) -> Option<usize> {
    if read == 0 {
        None
    } else if read <= most - filled {
        Some(filled + read)
    } else {
        Some(most)
    }
}
