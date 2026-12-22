// The readable history window (Lean `RTDB.Core.FoldMetaLaws.readableWindow`): what the history floor, receipt
// retention and replay callers of `Retention::readable_window` rely on.
use crate::readable_window::{readable_window_micros, DEFAULT_WINDOW_MICROS};
use vstd::prelude::*;

verus! {

/// A folded window is read as folded.
pub fn a_folded_window_is_kept(window_micros: u64)
    requires window_micros > 0,
{
    let window = readable_window_micros(window_micros);
    assert(window == window_micros);
}

/// An unset window reads as the default one.
pub fn an_unset_window_reads_as_the_default() {
    let window = readable_window_micros(0);
    assert(window == DEFAULT_WINDOW_MICROS);
}

/// The floor trails every published root strictly: the window is never zero.
pub fn the_floor_trails_every_root(window_micros: u64, root: u64)
    requires root > 0,
{
    let window = readable_window_micros(window_micros);
    assert(window > 0);
    assert((root as int) - (window as int) < root as int);
}

}
