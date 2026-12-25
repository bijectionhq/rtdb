//! The room that a page keeps for the nulls that an erase writes into it.
//!
//! The page of an erase takes the place of the page as it was stored, so it must not be longer. An erase takes rows out of
//! the values, and it empties the evidence of the rows that it leaves. Only the second makes a null where the page had none,
//! so the bitmap of such a column is stored even where it has no null yet.
//! `verification/verus/patch_room` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a page has a bitmap for a column with this many nulls.
pub open spec fn marked(nulls: int, gains_nulls: bool) -> bool { nulls > 0 || gains_nulls }

}

/// Whether a page stores the bitmap of a column with this many nulls, where an erase may add some.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == marked(nulls as int, gains_nulls)))]
pub(super) fn stores_bitmap(nulls: usize, gains_nulls: bool) -> bool { nulls > 0 || gains_nulls }
