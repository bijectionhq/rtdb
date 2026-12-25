//! Which executions of one write are kept as one operation with more argument rows.
//!
//! `verification/verus/names_once` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the next execution of the same write can join the one before it. Each says whether its statement reads stored rows,
/// and `None` if nobody looked. The names of one operation are looked up once for all its rows, and two executions are two
/// statements: the second reads a table that the first made. So only writes that look no name up are joined.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> earlier == Some(false) && next == Some(false)))]
pub(super) fn joins(earlier: Option<bool>, next: Option<bool>) -> bool {
    match (earlier, next) {
        (Some(earlier), Some(next)) => !earlier && !next,
        _ => false,
    }
}

#[cfg(test)]
#[test]
fn only_executions_that_read_no_rows_are_joined() {
    assert!(joins(Some(false), Some(false)));
    for (earlier, next) in [(Some(true), Some(true)), (Some(false), None), (None, Some(false)), (None, None)] { assert!(!joins(earlier, next)); }
}
