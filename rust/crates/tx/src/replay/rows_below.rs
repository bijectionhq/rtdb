//! Which of the retained records a floor leaves behind, and where a range of positions lies among them.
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

/// Where the records from `first` through `last` lie among `rows` consecutive records from position `floor`, or `None`
/// where some of them are not held. A range that ends just below its start is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(held) ==> held.0 == first - floor && held.1 == last - floor + 1 && held.0 <= held.1 <= rows,
    out is Some <==> floor <= first && floor <= last && first <= last + 1 && last - floor < rows,
))]
pub fn resident(floor: u64, first: u64, last: u64, rows: usize) -> Option<(usize, usize)> {
    if first < floor || last < floor { return None; }
    let (from, to) = (first - floor, last - floor);
    if to >= rows as u64 { return None; }
    let end = to + 1;
    if from > end { return None; }
    Some((from as usize, end as usize))
}
