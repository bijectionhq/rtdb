//! What the rows of one level-0 file at one system time leave of each other.
//!
//! The newest row written at a time decides each instant it covers, so an older one keeps only the instants no newer row of
//! that time covers. `verification/verus/compaction_step` mounts this file. Its law
//! `a_same_time_row_goes_only_where_a_newer_one_decides` says what the reads get.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a row stays whole although newer rows of its time cover it. A cut can fall between two positions of one time,
/// so a row with a position may be the newest a read admits. A redaction has no payload to split.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (positioned || commit_position != 0 || redacted)))]
pub(crate) fn stays_whole(positioned: bool, commit_position: u32, redacted: bool) -> bool {
    positioned || commit_position != 0 || redacted
}

/// Whether a part of a row's valid time stays, where the rows of its time met before it end it at `system_to`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (system_from < system_to)))]
pub(crate) fn part_stays(system_from: i64, system_to: i64) -> bool {
    system_from < system_to
}
