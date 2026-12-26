//! Whom an error of stored bytes blames, and what a read that failed says of its file.
//!
//! `verification/verus/w26_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a read that ended without an anomaly of its own says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: stored_damage
pub(crate) enum FailedRead {
    /// The bytes end too early, which is a matter of the file.
    Short,
    /// The bytes were not seen, and the next read may succeed.
    Unseen,
}

/// Whether the code of a decoder blames the caller that gave the bytes. Each argument says that the error has one of the
/// codes of a decoder that ingested bytes pass too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (event || (arrow || rtdb_arrow))))]
// lean-link: stored_damage = RTDB.Read.PageBytes.sharedDecoder
pub(crate) fn blames_caller(event: bool, arrow: bool, rtdb_arrow: bool) -> bool {
    event || arrow || rtdb_arrow
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: stored_damage = RTDB.Read.PageBytes.unreadAs
pub(crate) open spec fn failed_read_spec(ended_early: bool) -> FailedRead {
    if !ended_early { FailedRead::Unseen } else { FailedRead::Short }
}
}

/// Only an unexpected end of the bytes is a matter of the file.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == failed_read_spec(ended_early),
    out is Short <==> ended_early,
    out is Unseen <==> !ended_early,
))]
pub(crate) fn failed_read(ended_early: bool) -> FailedRead {
    if ended_early { FailedRead::Short } else { FailedRead::Unseen }
}

/// An embedded anomaly is authoritative even when its I/O wrapper says the bytes ended early.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match opened {
        Ok(anomaly) => out == Ok(anomaly),
        Err(error) => out == Err((failed_read_spec(ended_early), error)),
    },
))]
pub(super) fn read_failure<A, E>(opened: Result<A, E>, ended_early: bool) -> Result<A, (FailedRead, E)> {
    match opened {
        Ok(anomaly) => Ok(anomaly),
        Err(error) => Err((failed_read(ended_early), error)),
    }
}
