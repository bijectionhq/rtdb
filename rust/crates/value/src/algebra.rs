//! Laws proved once for every type that satisfies their premises, and the functions that rest on them.
//!
//! An owner states its own order or test and calls the one function here instead of repeating the loop and its
//! invariant. The Verus area `algebra` proves these files. Lean `RTDB.Algebra.Cut` states the laws of [`cut`],
//! and `Heap`, `Join` and `Fold` beside it those of [`heap`], [`join`] and [`fold`]. [`members`] holds the lemmas that a list which grows needs. Lean `RTDB.Repr.Heap` states what a merge emits that always takes a least
//! head.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod fold;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod heap;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod join;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod members;
