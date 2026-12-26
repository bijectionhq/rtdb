//! A retry identifies a receipt by lifetime class and the entire principal-bound ledger word.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same_slot(bounded: bool, word: Seq<u8>, held_bounded: bool, held: Seq<u8>) -> bool {
    bounded == held_bounded && word == held
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
fn same_width(left: usize, right: usize) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (submitted != recorded)))]
fn differs_at(submitted: u8, recorded: u8) -> bool {
    submitted != recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires word@.len() == held@.len(),
    ensures out == (word@ == held@),
))]
fn equal_contents(word: &[u8], held: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= word@.len(),
            word@.len() == held@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] word@[j] == held@[j],
        decreases word@.len() - i,
    ))]
    while i < word.len() {
        if differs_at(word[i], held[i]) { return false; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(word@ =~= held@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (word@ == held@)))]
fn same_word(word: &[u8], held: &[u8]) -> bool {
    same_width(word.len(), held.len()) && equal_contents(word, held)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (submitted@ != observed@)))]
pub(super) fn wrong_log(submitted: [u8; 32], observed: [u8; 32]) -> bool {
    let same = submitted == observed;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(submitted@ =~= observed@); } }
    !same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bounded == held_bounded)))]
fn same_class(bounded: bool, held_bounded: bool) -> bool {
    bounded == held_bounded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_slot(bounded, word@, held_bounded, held@),
))]
pub(super) fn matches_slot(bounded: bool, word: &[u8], held_bounded: bool, held: &[u8]) -> bool {
    same_class(bounded, held_bounded) && same_word(word, held)
}

/// Report the entire observed head, including its assigned time, for a foreign log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (log, through, Some(time))))]
pub(super) fn regressed_head<L, V, T>(log: L, through: V, time: T) -> (L, V, Option<T>) {
    (log, through, Some(time))
}
