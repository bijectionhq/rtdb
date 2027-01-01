//! Which readers see external tables, and which catalog names mean them.
//!
//! `verification/verus/w39_c05_steps` mounts this file and `rust/crates/query` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An external row has no label to judge, so a reader whose rows are `restricted` sees none. Neither does a read that can
/// decide a write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(restricted || decides_write)))]
pub(super) fn sees_externals(restricted: bool, decides_write: bool) -> bool {
    !restricted && !decides_write
}

/// A database of the read keeps its name from every external catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (external && !stored),
))]
pub(super) fn names_external(stored: bool, external: bool) -> bool {
    !stored && external
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_map && captured == current),
))]
pub(super) fn reusable_bindings(same_map: bool, captured: bool, current: bool) -> bool {
    captured == current && same_map
}
