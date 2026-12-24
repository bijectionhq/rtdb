//! From which lower bound on now a writer goes on after a replay.
//!
//! A replay knows two bounds. The head folds the bound of every witness that a frame carried and stores it in every root. The
//! newest fact of the frames themselves is kept beside it, only for the frames that the replay read, so a replay from a later
//! root knows an older one, or none. The writer goes on from the later of the two, and so no decision depends on where its
//! replay began. `verification/verus/replayed_witness` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// The later of two bounds. Silence says nothing.
    pub open spec fn later(one: Option<i64>, other: Option<i64>) -> Option<i64> {
        match (one, other) {
            (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
            (Some(_), None) => one,
            (None, _) => other,
        }
    }

    /// The fact is no later than the bound that the head folded, as every fact is that a frame gave to both.
    pub open spec fn within(fact: Option<i64>, head: Option<i64>) -> bool {
        fact matches Some(fact) ==> (head matches Some(head) && fact <= head)
    }
}

/// The lower bound that a writer goes on from, where its replay kept `fact` and its head folded `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(fact, head)))]
pub fn floor(fact: Option<i64>, head: Option<i64>) -> Option<i64> {
    match (fact, head) {
        (Some(fact), Some(head)) => Some(if fact >= head { fact } else { head }),
        (Some(fact), None) => Some(fact),
        (None, head) => head,
    }
}
