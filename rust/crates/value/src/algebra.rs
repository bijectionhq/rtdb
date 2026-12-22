//! Laws proved once for every type that satisfies their premises, and the functions that rest on them.
//!
//! An owner states its own order or test and calls the one function here instead of repeating the loop and its
//! invariant. The Verus area `algebra` proves these files. Lean `RTDB.Algebra.Cut` states the laws of [`cut`], and Lean
//! `RTDB.Repr.Heap` what a merge emits that always takes a least head of [`heap`].

pub mod cut;
pub mod heap;
