#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/passes/erasure/retained.rs"]
mod production;

use production::{Retained, Root};
use vstd::prelude::*;

verus! {

fn registration_cannot_release_an_unresolved_newest_root(turn: Option<bool>, registered: bool) {
    let owed = production::needs_writer(turn);
    let hold = production::member_hold(true, registered);
    assert(!owed <==> turn == Some(false));
    assert(owed ==> hold is Newest);
}

/// An upload at or past the bounds' version is at or past the version every retained root is clean from.
fn an_accepted_upload_follows_every_reflection(roots: &[Root], projected: u64) {
    if let Some(kept) = Retained::of(roots) {
        if projected >= kept.reflected_at() {
            assert(forall|i: int| 0 <= i < roots@.len() ==> (#[trigger] roots@[i]).clean_from->0 <= projected);
        }
    }
}

/// An accepted retirement lies past a root of the member's own that reflects the erase.
fn an_accepted_retirement_follows_a_clean_root(roots: &[Root], at: u64) {
    if let Some(kept) = Retained::of(roots) {
        if kept.follows(at) {
            assert(exists|i: int| 0 <= i < roots@.len() && (#[trigger] roots@[i]).own
                && roots@[i].clean_from.is_some() && roots@[i].through < at);
        }
    }
}

/// A member with no retained root of its own accepts no retirement, so each of its records must be settled first.
fn a_member_with_no_root_accepts_no_retirement(at: u64) {
    let none: [Root; 0] = [];
    if let Some(kept) = Retained::of(&none) {
        let accepted = kept.follows(at);
        assert(!accepted);
    }
}

}

fn main() {}
