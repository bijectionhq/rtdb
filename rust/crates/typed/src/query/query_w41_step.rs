//! Which request is a page that one scan of one place answers exactly.
//!
//! `verification/verus/w41_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// One place and no family of places, over committed rows alone, from the start of its section.
pub(super) open spec fn exact_page(places: usize, families: usize, staged: bool, section: bool) -> bool {
    &&& places == 1
    &&& families == 0
    &&& !staged
    &&& !section
}

}

/// Whether a page of primary rows is exact. `staged`: it lies over edits that are not committed. `section`: it goes on inside a
/// physical section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == exact_page(places, families, staged, section)))]
pub(super) fn is_exact_page(places: usize, families: usize, staged: bool, section: bool) -> bool {
    places == 1 && families == 0 && !staged && !section
}
