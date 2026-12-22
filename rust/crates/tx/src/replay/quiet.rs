//! Which record the cut of a state's head names, once a record of the log is folded.
//!
//! A head remembers the decisions of its log through its own cut (`verification/verus/decided_once`). It may be used
//! for the whole log only if no record above that cut decided a transaction. Every fold therefore ends here: a record
//! that decided moves the cut to itself, or an opened image already covers it, and any other record leaves the cut.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `after` is the cut a head at `before` has once the record at `at` is folded. An image that covers `at` but
/// stops below it has lost that record's decision, so the replay refuses it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (after == if decides && before < at { at } else { before }),
))]
pub(super) fn reaches_its_decision(decides: bool, at: u64, before: u64, after: u64) -> bool {
    if decides && before < at { after == at } else { after == before }
}
