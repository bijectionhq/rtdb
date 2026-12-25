//! When the keys of segments older than the chain of a live database may go, and which segments keep theirs.
//!
//! A deleted key can't come back. So the pass needs a walk that ended, a root that the register published, and a segment
//! below the walk that is gone in both regions and from its keepers. Whatever the chain still names keeps its key.
//!
//! `verification/verus/older_keys` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::key_step::{Barrier, Key};

/// Why the checkpoint of the pass counts as published.
#[derive(Clone, Copy)]
pub(super) enum Root {
    /// The register names a root, and `of_checkpoint` says that it is the one of the checkpoint.
    Registered { of_checkpoint: bool },
    /// The register gave none. `in_chain` says that a segment of the walk begins at the checkpoint.
    Unregistered { in_chain: bool },
}

/// What one look at the head and the walk gave.
#[derive(Clone, Copy)]
pub(super) struct Seen {
    /// The head was read from the public register, not through a restore.
    pub public: bool,
    /// The head is a declared loss.
    pub lost: bool,
    /// The head, the checkpoint and the oldest segment of the walk are of this database.
    pub same_database: bool,
    /// The walk is one chain from the head to its oldest segment, with none left out.
    pub whole: bool,
    pub root: Root,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn published(root: Root) -> bool {
    match root {
        Root::Registered { of_checkpoint } => of_checkpoint,
        Root::Unregistered { in_chain } => in_chain,
    }
}
}

/// Whether the pass may ask on. A root that the register names is never replaced by one that only the chain names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seen.public && !seen.lost && seen.same_database && seen.whole && published(seen.root)),
))]
pub(super) fn stands(seen: Seen) -> bool {
    let published = match seen.root {
        Root::Registered { of_checkpoint } => of_checkpoint,
        Root::Unregistered { in_chain } => in_chain,
    };
    seen.public && !seen.lost && seen.same_database && seen.whole && published
}

/// What the oldest segment of the walk begins at.
#[derive(Clone, Copy)]
pub(super) enum Below {
    Segment { base: u64, end: u64 },
    /// A checkpoint of the segment that starts at `base`.
    Checkpoint { base: u64, through: u64, same_database: bool },
    /// The log begins here.
    Nothing,
}

/// The segment right below a walk whose oldest segment starts at `next_base`. The parent of a fork is never one: its keys
/// are its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(barrier) ==> barrier.next_base == next_base && match below {
            Below::Segment { base, end } => barrier.base == base && barrier.end == end,
            Below::Checkpoint { base, through, same_database } =>
                same_database && barrier.base == base && barrier.end == through,
            Below::Nothing => false,
        },
        below is Segment ==> out is Some,
))]
pub(super) fn barrier(below: Below, next_base: u64) -> Option<Barrier> {
    match below {
        Below::Segment { base, end } => Some(Barrier { base, end, next_base }),
        Below::Checkpoint { base, through, same_database: true } => Some(Barrier { base, end: through, next_base }),
        Below::Checkpoint { same_database: false, .. } | Below::Nothing => None,
    }
}

/// What the keepers of the barrier answered.
#[derive(Clone, Copy)]
pub(super) enum Keepers {
    /// They were asked and no longer have it.
    Without,
    /// One still describes it, or they can't tell now.
    Other,
}

/// Whether the barrier is gone for good. A tombstone alone doesn't show that a walk ended: the keepers can still have the
/// segment, and an answer that failed shows nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (key is Tombstoned && keepers is Without)))]
pub(super) fn purged(key: Key, keepers: Keepers) -> bool {
    matches!(key, Key::Tombstoned) && matches!(keepers, Keepers::Without)
}

/// A segment of the walk, and the one that a checkpoint inside its link names.
#[derive(Clone, Copy)]
pub(super) struct Walked {
    pub id: u128,
    pub names: Option<u128>,
}

/// The segments that keep their keys: each one of the walk, each one that a checkpoint in it names, and `more`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|j: int| 0 <= j < walked@.len() ==> out@.contains((#[trigger] walked@[j]).id),
        forall|j: int| 0 <= j < walked@.len() ==>
            ((#[trigger] walked@[j]).names matches Some(named) ==> out@.contains(named)),
        forall|j: int| 0 <= j < more@.len() ==> out@.contains(#[trigger] more@[j]),
))]
pub(super) fn protected(walked: &[Walked], more: &[u128]) -> Vec<u128> {
    let mut kept: Vec<u128> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= walked@.len(),
            forall|j: int| 0 <= j < at ==> kept@.contains((#[trigger] walked@[j]).id),
            forall|j: int| 0 <= j < at ==> ((#[trigger] walked@[j]).names matches Some(named) ==> kept@.contains(named)),
        decreases walked@.len() - at,
    ))]
    while at < walked.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = kept@; }
        let segment = walked[at];
        kept.push(segment.id);
        #[cfg(verus_keep_ghost)]
        proof! { assert(kept@[before.len() as int] == segment.id); }
        if let Some(named) = segment.names {
            kept.push(named);
            #[cfg(verus_keep_ghost)]
            proof! { assert(kept@[(before.len() + 1) as int] == named); }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(kept@[before.len() as int] == segment.id);
            assert forall|id: u128| #[trigger] before.contains(id) implies kept@.contains(id) by {
                let k = choose|k: int| 0 <= k < before.len() && #[trigger] before[k] == id;
                assert(kept@[k] == id);
            }
        }
        at += 1;
    }
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= more@.len(),
            forall|j: int| 0 <= j < walked@.len() ==> kept@.contains((#[trigger] walked@[j]).id),
            forall|j: int| 0 <= j < walked@.len() ==>
                ((#[trigger] walked@[j]).names matches Some(named) ==> kept@.contains(named)),
            forall|j: int| 0 <= j < next ==> kept@.contains(#[trigger] more@[j]),
        decreases more@.len() - next,
    ))]
    while next < more.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = kept@; }
        let id = more[next];
        kept.push(id);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(kept@[before.len() as int] == id);
            assert forall|id: u128| #[trigger] before.contains(id) implies kept@.contains(id) by {
                let k = choose|k: int| 0 <= k < before.len() && #[trigger] before[k] == id;
                assert(kept@[k] == id);
            }
        }
        next += 1;
    }
    kept
}
