//! The one decision that lets log records go. A basis rests on a covered
//! entry of the register. No edit lowers the newest covered cut, so some
//! covered root answers for the records whenever the deletion lands, whoever
//! sent it and however often.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{Checkpoint, Lsn};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_log::release_evidence::trim_cut::{self, TrimCut};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::trim_cut::{self, TrimCut};

use super::register::RootRegister;
#[cfg(verus_keep_ghost)]
use super::{boundary::{answers, reaches}, register::{RegisteredEntry, allows}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the root register protects the checkpoint a trim rests on.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TrimEvidence {
    /// A root this log published. The register names its catalog, and its object too once one was sealed.
    Published { catalog: [u8; 32], checkpoint: Checkpoint },
    /// A park's seal, which has no publication of its own. Only its exact sealed object counts.
    Parked(Checkpoint),
}

/// A checkpoint that the register selects. Its object has not been opened yet.
pub(super) struct Selected { checkpoint: Checkpoint }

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
                allows(register.lookup((checkpoint.through.0, catalog)), checkpoint.opaque_root_digest),
            TrimEvidence::Parked(checkpoint) => register.seals(checkpoint.through.0, checkpoint.opaque_root_digest),
        }
    }
}

impl Selected {
    pub(super) closed spec fn named(self) -> Checkpoint { self.checkpoint }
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

pub(super) open spec fn covers_cut(entries: Seq<RegisteredEntry>, cut: u64) -> bool {
    exists|j: int| 0 <= j < entries.len() && (#[trigger] entries[j]).root.0 == cut
}

proof fn stands_between(edits: Seq<Seq<RegisteredEntry>>, from: int, to: int, at: u64)
    requires
        0 <= from <= to < edits.len(), answers(edits[from], Some(at)),
        forall|k: int| 0 <= k < edits.len() - 1 ==> reaches(#[trigger] edits[k], edits[k + 1]),
    ensures answers(edits[to], Some(at)),
{
    let part = edits.subrange(from, to + 1);
    assert(part[0] == edits[from]);
    assert forall|k: int| 0 <= k < part.len() - 1 implies reaches(#[trigger] part[k], part[k + 1]) by {
        assert(part[k] == edits[from + k] && part[k + 1] == edits[from + k + 1]);
    }
    stands(part, at);
    assert(part.last() == edits[to]);
}

// A cut that some edit left without a covered root lies strictly below a
// covered root ever after. So the newest covered root was never released,
// and it is the one that `stands` finds. This is `Trim.root` in Lean.
pub(super) proof fn never_released(edits: Seq<Seq<RegisteredEntry>>, held: int, without: int, cut: u64)
    requires
        0 <= held <= without < edits.len(), covers_cut(edits[held], cut), !covers_cut(edits[without], cut),
        forall|k: int| 0 <= k < edits.len() - 1 ==> reaches(#[trigger] edits[k], edits[k + 1]),
    ensures exists|j: int| 0 <= j < edits.last().len() && cut < (#[trigger] edits.last()[j]).root.0,
{
    let i = choose|i: int| 0 <= i < edits[held].len() && (#[trigger] edits[held][i]).root.0 == cut;
    assert(cut <= edits[held][i].root.0);
    stands_between(edits, held, without, cut);
    let j = choose|j: int| 0 <= j < edits[without].len() && cut <= (#[trigger] edits[without][j]).root.0;
    let past = edits[without][j].root.0;
    assert(past != cut);
    assert(past <= edits[without][j].root.0);
    stands_between(edits, without, edits.len() - 1, past);
    let last = choose|l: int| 0 <= l < edits.last().len() && past <= (#[trigger] edits.last()[l]).root.0;
    assert(cut < edits.last()[last].root.0);
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TrimEvidence {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.named()))]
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
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                let mut inspected = verus_exec_expr! { Ghost(0nat) };
                if self.published_image(root, &checkpoint.opaque_root_digest, #[cfg(all(verus_keep_ghost, not(feature = "verus")))] &mut inspected).is_none() {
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
                    self.seal_covers(checkpoint.through.0, checkpoint.opaque_root_digest);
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.named()))]
    pub(super) fn checkpoint(&self) -> &Checkpoint { &self.checkpoint }

    /// The one call of [`trim_cut::held`]. `opened` is the cut that the checkpoint's stored object holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (opened.0 == self.named().through.0),
        out matches Some(cut) ==> cut.named() == self.named(),
    ))]
    pub(super) fn basis(self, opened: Lsn) -> Option<TrimCut> { trim_cut::held(self.checkpoint, opened) }
}
