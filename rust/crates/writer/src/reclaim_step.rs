//! Where the decision on one candidate of a cold garbage-collection pass is kept.
//!
//! `verification/verus/w28_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The deletions and the kept objects of a pass after one more decision.
pub open spec fn recorded<D, K>(lists: (Seq<D>, Seq<K>), decision: Result<D, K>) -> (Seq<D>, Seq<K>) {
    match decision {
        Ok(deleted) => (lists.0.push(deleted), lists.1),
        Err(kept) => (lists.0, lists.1.push(kept)),
    }
}

}

/// Adds a decision to the end of its own list, and to no other. `Ok` deletes and `Err` keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures (final(delete)@, final(keep)@) == recorded((old(delete)@, old(keep)@), decision),
))]
pub(crate) fn record<D, K>(delete: &mut Vec<D>, keep: &mut Vec<K>, decision: Result<D, K>) {
    match decision {
        Ok(deleted) => delete.push(deleted),
        Err(kept) => keep.push(kept),
    }
}
