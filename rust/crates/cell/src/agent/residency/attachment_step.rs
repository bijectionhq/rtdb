//! Checks on the writer attachment and the standing named by a key probe.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !scope || !holding,
))]
pub(super) fn active_attachment(scope: bool, holding: bool) -> bool {
    scope && holding
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> version != asked || !writer_matches,
))]
pub(super) fn probe_matches(version: u64, asked: u64, writer_matches: bool) -> bool {
    version == asked && writer_matches
}

/// Never redirect a request to the writer that is handing off.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match seated {
        Some((key, here)) => if here { None } else { Some(key) },
        None => None,
    },
))]
pub(super) fn successor_key(seated: Option<([u8; 32], bool)>) -> Option<[u8; 32]> {
    match seated {
        Some((key, false)) => Some(key),
        Some((_, true)) | None => None,
    }
}
