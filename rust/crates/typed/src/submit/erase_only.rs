//! Whether a submit asks only erasure.
//!
//! This is the one classification of erasure. The writer admits a submit as `RequestKind::Erasure` by it, and pool ingress
//! wakes a parked suspended database for a submit by it, so a submit the writer would record while suspended always wakes
//! the database to record it.

#![allow(unexpected_cfgs)]

use super::{Alternative, Condition, Mutation};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// A submit is an erasure where its condition adds nothing, it `names` an operation in either branch and every operation
/// it names `erases`. Lean `RTDB.Writer.SuspensionKind.erasesOnly`.
// lean-link: erase_only = RTDB.Writer.SuspensionKind.erasesOnly
pub open spec fn erasure(adds: bool, names: bool, erases: bool) -> bool { !adds && names && erases }

pub open spec fn condition_adds(alternative: Option<&Alternative>) -> bool {
    match alternative { Some(held) => held.condition is Adds, None => false }
}

/// The operations of both branches.
pub open spec fn all_ops(ops: Seq<Mutation>, alternative: Option<&Alternative>) -> Seq<Mutation> {
    match alternative { Some(held) => ops + held.on_false@, None => ops }
}

pub open spec fn every_erases(ops: Seq<Mutation>) -> bool {
    forall|i: int| 0 <= i < ops.len() ==> (#[trigger] ops[i]) is Erase
}

/// Every operation of two lists erases exactly when every one of each does.
proof fn both_erase(first: Seq<Mutation>, second: Seq<Mutation>)
    ensures every_erases(first + second) == (every_erases(first) && every_erases(second)),
{
    let both = first + second;
    if every_erases(both) {
        assert forall|i: int| 0 <= i < first.len() implies (#[trigger] first[i]) is Erase by {
            assert(both[i] is Erase);
        }
        assert forall|i: int| 0 <= i < second.len() implies (#[trigger] second[i]) is Erase by {
            assert(both[first.len() + i] is Erase);
        }
    }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == every_erases(ops@)))]
fn every(ops: &[Mutation]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= ops@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] ops@[i]) is Erase,
        decreases ops@.len() - at,
    ))]
    while at < ops.len() {
        if !matches!(ops[at], Mutation::Erase(_)) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(!(ops@[at as int] is Erase)); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether a submit of these branches asks only erasure: it has an operation, every operation of either branch is an
/// erase, and its condition adds nothing.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == erasure(
        condition_adds(alternative),
        all_ops(ops@, alternative).len() > 0,
        every_erases(all_ops(ops@, alternative)),
    ),
))]
pub fn erases_only(ops: &[Mutation], alternative: Option<&Alternative>) -> bool {
    match alternative {
        None => !ops.is_empty() && every(ops),
        Some(held) => {
            let on_false = held.on_false.as_slice();
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { both_erase(ops@, on_false@); }
            !matches!(held.condition, Condition::Adds(_)) && !(ops.is_empty() && on_false.is_empty()) && every(ops) && every(on_false)
        }
    }
}
