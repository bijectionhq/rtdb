//! How many rows an index counts wrong after one more.
//!
//! `verification/verus/w38_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A full count stays full, so an operator is never told of fewer rows than before.
pub(super) open spec fn counted(rows: int) -> int { if rows >= u64::MAX { u64::MAX as int } else { rows + 1 } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(rows as int)))]
pub(super) fn one_more(rows: u64) -> u64 {
    if rows == u64::MAX { rows } else { rows + 1 }
}
