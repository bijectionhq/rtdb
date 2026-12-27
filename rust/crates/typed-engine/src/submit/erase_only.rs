//! Whether a submit asks only erasure.
//!
//! This is the one classification of erasure. The writer admits a submit as `RequestKind::Erasure` by it, and pool ingress
//! wakes a parked suspended database for a submit by it, so a submit the writer would record while suspended always wakes
//! the database to record it.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::submit::Mutation;

#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
// lean-link: erase_only = RTDB.Writer.SuspensionKind.erasesOnly
pub open spec fn erasure(names: bool, erases: bool) -> bool { names && erases }

pub open spec fn every_erases(ops: Seq<Mutation>) -> bool {
    forall|i: int| 0 <= i < ops.len() ==> (#[trigger] ops[i]) is Erase
}
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == every_erases(ops@)))]
fn every(ops: &[Mutation]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= ops@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] ops@[i]) is Erase,
        decreases ops@.len() - at,
    ))]
    while at < ops.len() {
        if !matches!(ops[at], Mutation::Erase(_)) {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { assert(!(ops@[at as int] is Erase)); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out == erasure(ops@.len() > 0, every_erases(ops@)),
))]
pub fn erases_only(ops: &[Mutation]) -> bool {
    !ops.is_empty() && every(ops)
}
