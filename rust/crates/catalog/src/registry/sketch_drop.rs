//! When a table's column sketches must be dropped again for an erase that another database of the lineage issued.
//!
//! `verification/verus/sketch_drop` mounts this file; the link area `sketch_drop` proves `stale` and `raised` equal to Lean
//! `RTDB.Multi.RootSketches.stale` and `raised`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The table's last drop, covering erases through `dropped`, does not cover the erase admitted at `erase`.
// lean-link: sketch_drop = RTDB.Multi.RootSketches.stale
pub open spec fn stale(dropped: Option<i64>, erase: i64) -> bool {
    match dropped {
        None => true,
        Some(through) => through < erase,
    }
}

/// How far the table's drops cover once one through `through` follows the last.
// lean-link: sketch_drop = RTDB.Multi.RootSketches.raised
pub open spec fn raised(dropped: Option<i64>, through: i64) -> int {
    match dropped {
        None => through as int,
        Some(last) => if last < through { through as int } else { last as int },
    }
}

/// The sketches taken since the drop at `dropped` can hold a version that the restore marked at `undone` undid.
pub open spec fn spans(dropped: Option<u64>, undone: Option<u64>) -> bool {
    match undone {
        None => false,
        Some(marker) => match dropped {
            None => true,
            Some(at) => at <= marker,
        },
    }
}

} // verus!

/// Whether a table whose last drop covers erases through `dropped` still holds sketches the erase at `erase` must drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stale(dropped, erase)))]
pub fn must_drop(dropped: Option<i64>, erase: i64) -> bool {
    match dropped {
        None => true,
        Some(through) => through < erase,
    }
}

/// Whether the sketches of a table last dropped at `dropped` may hold a version that the restore marked at `undone` undid. A
/// sketch taken after a drop holds only rows applied after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spans(dropped, undone)))]
pub fn holds_undone(dropped: Option<u64>, undone: Option<u64>) -> bool {
    match (undone, dropped) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(marker), Some(at)) => at <= marker,
    }
}

/// The time a table's drops cover after one through `through`: never less than before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == raised(dropped, through)))]
pub fn covered_through(dropped: Option<i64>, through: i64) -> i64 {
    match dropped {
        Some(last) if last >= through => last,
        _ => through,
    }
}
