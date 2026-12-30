//! The window the history floor trails each published root by.
//!
//! A database that never folded a history window reads with the default one, never with a zero window: a zero window
//! would put the floor at the published root and refuse every exact cut below it. Lean
//! `RTDB.Core.FoldMetaLaws.readableWindow` states the rule; `verification/verus/readable_window` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The default history window, seven days, in microseconds ([`rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW`]).
pub(crate) const DEFAULT_WINDOW_MICROS: u64 = 7 * 24 * 60 * 60 * 1_000_000;

#[cfg(verus_keep_ghost)]
verus! {
    /// The folded window, or `unset` while none is set (link area `readable_window`).
    // lean-link: readable_window = RTDB.Core.FoldMetaLaws.readableWindow
    pub open spec fn readable(window: u64, unset: u64) -> u64 { if window == 0 { unset } else { window } }
}

/// The readable window for a folded `window_micros`: that window, or the default while none is set.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == readable(window_micros, DEFAULT_WINDOW_MICROS),
    out > 0,
))]
pub(crate) fn readable_window_micros(window_micros: u64) -> u64 {
    if window_micros == 0 { DEFAULT_WINDOW_MICROS } else { window_micros }
}
