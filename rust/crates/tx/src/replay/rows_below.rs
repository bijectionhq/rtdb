//! How many of the retained records a floor leaves behind.
//!
//! `verification/verus/retained_rows` mounts this file; the link area `retained_rows` proves `removed` equal to Lean
//! `RTDB.Writer.RetainedRelease.Prefix.removed`, whose laws say what a trim frees.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Of `rows` consecutive records from position `floor`, those below `base`.
// lean-link: retained_rows = RTDB.Writer.RetainedRelease.Prefix.removed
pub open spec fn removed(floor: u64, base: u64, rows: nat) -> int {
    if base <= floor { 0 } else if base - floor <= rows { base - floor } else { rows as int }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == removed(floor, base, rows as nat), out <= rows))]
pub fn rows_below(floor: u64, base: u64, rows: usize) -> usize {
    if base <= floor { return 0; }
    let below = base - floor;
    if below <= rows as u64 { below as usize } else { rows }
}
