//! Which record the cut of a state's head names, once a record of the log is folded.
//!
//! A head remembers the decisions of its log through its own cut (`verification/verus/decided_once`). It may be used
//! for the whole log only if no record above that cut decided a transaction. Every fold therefore ends here: a record
//! that decided moves the cut to itself, or an opened image already covers it. A restore to the head that carries a
//! custody dependency moves it in the same way and decides nothing. Any other record leaves the cut.
//! [`super::standing::Standing`] carries that cut over the whole replay and refuses a head at another one.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn moves_to(moves_cut: bool, at: u64, before: u64) -> u64 {
        if moves_cut && before < at { at } else { before }
    }
}

/// The cut a head at `before` must have once the record at `at` is folded. An image that covers `at` but stops below it
/// has lost what that record decided or stamped, so its head is not at this cut and the replay refuses it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == moves_to(moves_cut, at, before)))]
pub(super) fn moved(moves_cut: bool, at: u64, before: u64) -> u64 {
    if moves_cut && before < at { at } else { before }
}
