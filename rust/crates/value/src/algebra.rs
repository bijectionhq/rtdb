//! Laws proved once for every type that satisfies their premises, and the functions that rest on them.
//!
//! An owner states its own order or test and calls the one function here instead of repeating the loop and its
//! invariant. The Verus area `algebra` mounts these files, and Lean `RTDB.Algebra` states the same laws.

pub mod cut;
pub mod heap;
