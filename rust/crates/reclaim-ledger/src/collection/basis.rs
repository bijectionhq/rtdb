//! The one decision that lets log records go. A basis rests on a covered
//! entry of the register. No edit lowers the newest covered cut, so some
//! covered root answers for the records whenever the deletion lands, whoever
//! sent it and however often.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{Checkpoint, DbRef, Lsn};

use super::register::RootRegister;
#[cfg(verus_keep_ghost)]
use super::{boundary::{answers, reaches}, register::{RegisteredEntry, allows}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the root register protects the checkpoint a trim rests on.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug))]
pub enum TrimEvidence {
    /// A root this log published. The register names its catalog, and its object too once one was sealed.
    Published { catalog: [u8; 32], checkpoint: Checkpoint },
    /// A park's seal, which has no publication of its own. Only its exact sealed object counts.
    Parked(Checkpoint),
}

/// A checkpoint that the register selects. Its object has not been opened yet.
pub(super) struct Selected { checkpoint: Checkpoint }

/// The register's half of [`super::TrimBasis`]: the selected checkpoint and the last record that may go below it.
#[cfg_attr(not(verus_keep_ghost), derive(Clone))]
pub(super) struct TrimCut {
    checkpoint: Checkpoint,
    through: Lsn,
}

#[cfg(verus_keep_ghost)]
verus! {
impl TrimEvidence {
    pub open spec fn named(self) -> Checkpoint {
        match self {
            TrimEvidence::Published { checkpoint, .. } => checkpoint,
            TrimEvidence::Parked(checkpoint) => checkpoint,
        }
    }

    pub(super) open spec fn selected_by(self, register: RootRegister) -> bool {
        match self {
            TrimEvidence::Published { catalog, checkpoint } =>
                allows(register.lookup((checkpoint.through.0, catalog)), checkpoint.root),
            TrimEvidence::Parked(checkpoint) => register.seals(checkpoint.through.0, checkpoint.root),
        }
    }
}

impl Selected {
    pub(super) closed spec fn named(self) -> Checkpoint { self.checkpoint }
}

impl TrimCut {
    pub(super) closed spec fn named(self) -> Checkpoint { self.checkpoint }
    pub(super) closed spec fn end(self) -> u64 { self.through.0 }
}

pub(super) proof fn lower(entries: Seq<RegisteredEntry>, at: u64, below: u64)
    requires answers(entries, Some(at)), below <= at,
    ensures answers(entries, Some(below)),
{
    let j = choose|j: int| 0 <= j < entries.len() && at <= (#[trigger] entries[j]).root.0;
    assert(below <= entries[j].root.0);
}

pub(super) proof fn carried_on(before: Seq<RegisteredEntry>, after: Seq<RegisteredEntry>, at: u64)
    requires answers(before, Some(at)), reaches(before, after),
    ensures answers(after, Some(at)),
{
    let i = choose|i: int| 0 <= i < before.len() && at <= (#[trigger] before[i]).root.0;
    let j = choose|j: int| 0 <= j < after.len() && before[i].root.0 <= (#[trigger] after[j]).root.0;
    assert(at <= after[j].root.0);
}

// Any number of edits by any writers can lie between the decision and
// the moment the deletion lands. This is `reachingStable` in Lean.
pub(super) proof fn stands(edits: Seq<Seq<RegisteredEntry>>, at: u64)
    requires
        edits.len() > 0, answers(edits[0], Some(at)),
        forall|k: int| 0 <= k < edits.len() - 1 ==> reaches(#[trigger] edits[k], edits[k + 1]),
    ensures answers(edits.last(), Some(at)),
    decreases edits.len(),
{
    if edits.len() > 1 {
        let head = edits.drop_last();
        assert(head[0] == edits[0]);
        assert forall|k: int| 0 <= k < head.len() - 1 implies reaches(#[trigger] head[k], head[k + 1]) by {
            assert(head[k] == edits[k] && head[k + 1] == edits[k + 1]);
        }
        stands(head, at);
        let k = edits.len() - 2;
        assert(head.last() == edits[k]);
        assert(reaches(edits[k], edits[k + 1]));
        carried_on(edits[k], edits.last(), at);
    }
}
}

impl TrimEvidence {
    pub fn checkpoint(&self) -> &Checkpoint {
        match self { Self::Published { checkpoint, .. } => checkpoint, Self::Parked(checkpoint) => checkpoint }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootRegister {
    /// Whether this register covers the checkpoint `evidence` names. A pending root protects files and covers nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == evidence.selected_by(*self),
        out matches Some(selected) ==> selected.named() == evidence.named()
            && answers(self.covered@, Some(evidence.named().through.0)),
    ))]
    pub(super) fn select(&self, evidence: TrimEvidence) -> Option<Selected> {
        match evidence {
            TrimEvidence::Published { catalog, checkpoint } => {
                let root = (checkpoint.through.0, catalog);
                #[cfg(verus_keep_ghost)]
                let mut inspected = verus_exec_expr! { Ghost(0nat) };
                if self.published_image(root, &checkpoint.root, #[cfg(verus_keep_ghost)] &mut inspected).is_none() {
                    return None;
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    self.occurrence(root);
                    let i = choose|i: int| 0 <= i < self.covered@.len() && self.covered@[i].root == root;
                    assert(checkpoint.through.0 <= self.covered@[i].root.0);
                }
                Some(Selected { checkpoint })
            }
            TrimEvidence::Parked(checkpoint) => {
                if !self.selects_seal(&checkpoint) { return None; }
                #[cfg(verus_keep_ghost)]
                proof! {
                    self.seal_covers(checkpoint.through.0, checkpoint.root);
                    let i = choose|i: int| 0 <= i < self.covered@.len()
                        && (#[trigger] self.covered@[i]).root.0 == checkpoint.through.0;
                    assert(checkpoint.through.0 <= self.covered@[i].root.0);
                }
                Some(Selected { checkpoint })
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Selected {
    /// `opened` is the cut that the checkpoint's stored object holds. Nothing past it can be recovered from there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.named() == self.named(),
        out.end() == if opened.0 < self.named().through.0 { opened.0 } else { self.named().through.0 },
    ))]
    pub(super) fn basis(self, opened: Lsn) -> TrimCut {
        let through = if opened.0 < self.checkpoint.through.0 { opened } else { self.checkpoint.through };
        TrimCut { checkpoint: self.checkpoint, through }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TrimCut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.named()))]
    pub(super) fn checkpoint(&self) -> &Checkpoint { &self.checkpoint }

    /// Whether `db`'s records through `through` may go.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.named().db.database() == db.database() && through.0 <= self.end()),
    ))]
    pub(super) fn covers(&self, db: &DbRef, through: Lsn) -> bool {
        self.checkpoint.db.same_database(db) && through.0 <= self.through.0
    }

    /// The last position at or below `most` whose record may go.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if most.0 < self.end() { most.0 } else { self.end() },
    ))]
    pub(super) fn limit(&self, most: Lsn) -> Lsn {
        if most.0 < self.through.0 { most } else { self.through }
    }
}
