//! Where a database stands in its fork family: the lineage that seals its keyrings, the fork that made it, its
//! ancestors and their caps, the loss it succeeds and the restores done in place.

use rtdb_history::basis::RestoreLink;
use rtdb_history::lineage::UndoneReceipt;
use {rtdb_value::{coord::Version, id::Iid, timestamp::Timestamp}, rtdb_catalog::publish::ForkEdge, rtdb_keys::names::LineageId};

use rtdb_history::lineage::fork_pins::ForkPins;

use rtdb_fold_core::ancestry::Ancestor;

use rtdb_catalog::ForkCap;
use crate::meta::Map;

use super::Restore;

#[derive(Clone, Debug)]
pub(crate) struct Lineage {
    /// The fork family whose lineage key seals this database's keyrings: its own id at genesis, its parent's in a fork.
    pub(crate) id: LineageId,
    pub(crate) edge: Option<ForkEdge>,
    /// The number of fork edges since the last materialized ancestor.
    pub(crate) depth: u32,
    /// The database this one succeeds as its declared loss: it serves only once that database's checked `End` names it
    /// as its lost successor. A successor of a fork child that never flushed reads the child's fork parent's root, and
    /// its birth lists the child ahead of that parent ([`DbHead::inheriting_losses`](crate::history::DbHead)).
    pub(crate) succeeds_loss: Option<[u8; 16]>,
    /// The databases whose line this one inherits, nearest first: its fork ancestors and the lost databases between.
    pub(crate) ancestors: Vec<Ancestor>,
    /// The caps of the forks this database id descends from at a cut below their basis root, until every file they
    /// cap has been rewritten.
    pub(crate) caps: Vec<ForkCap>,
    pub(crate) fork_pins: ForkPins,
    /// The newest in-place restores of this database id, oldest first, at most [`super::MAX_RESTORES`].
    pub(crate) restores: Vec<Restore>,
    /// Compact restore links outliving their feed records, oldest first.
    pub(crate) evicted_restore: Vec<RestoreLink>,
    /// The name each kept restore's fork is bound to, by the fork.
    pub(crate) kept_names: Map<[u8; 16], String>,
    /// Each `rtdb$receipts` row an in-place restore undid, by iid, with the use it records ([`UndoneUse`]): durable evidence
    /// that its key was used before that restore's marker, which a lookup missing the row on the surviving line answers
    /// exactly as it answers a redacted row (X-E1, `spec/history.allium` `UndoneReceiptReadsAsRedacted`). Body-free: it
    /// names no key, namespace, fingerprint or outcome. Kept for the life of the id, as a receipt row is, whatever restore
    /// links eviction drops.
    pub(crate) undone_receipts: Map<Iid, UndoneUse>,
}

/// The use an in-place restore undid of one `rtdb$receipts` row: the marker of the first restore that undid it, and the
/// position and system time of its recording, which a retry under its key answers as [`crate::persisted::ReceiptVersion::Redacted`]
/// answers a redacted row's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UndoneUse {
    pub marker: u64,
    pub position: u64,
    pub system_time: Timestamp,
}

impl Lineage {
    pub(crate) fn genesis(database_id: [u8; 16]) -> Self {
        Self {
            id: LineageId(database_id), edge: None, depth: 0, succeeds_loss: None, ancestors: Vec::new(), caps: Vec::new(),
            fork_pins: ForkPins::default(), restores: Vec::new(), evicted_restore: Vec::new(), kept_names: Map::new(),
            undone_receipts: Map::new(),
        }
    }

    /// Records the receipts the restore whose marker is `marker` undid. A receipt an earlier restore undid keeps that
    /// restore's use: its row was already absent from the line the later restore undid.
    pub(crate) fn record_undone_receipts(&mut self, marker: u64, undone: &[UndoneReceipt]) {
        for receipt in undone {
            if !self.undone_receipts.contains_key(&receipt.iid) {
                self.undone_receipts.insert(receipt.iid, UndoneUse {
                    marker, position: receipt.position, system_time: Timestamp(receipt.system_time),
                });
            }
        }
    }


    pub(crate) fn clear_caps(&mut self, at: u64) { self.caps.retain(|cap| cap.at > at); }

    pub(crate) fn materialize(&mut self, at: u64) {
        self.clear_caps(at);
        if self.caps.is_empty() && self.birth_edge().is_some_and(|edge| edge.through.0 <= at) {
            self.depth = 0;
        }
    }

    pub fn id(&self) -> LineageId { self.id }

    pub fn edge(&self) -> Option<ForkEdge> {
        self.birth_edge().filter(|_| self.depth != 0)
    }

    pub fn birth_edge(&self) -> Option<ForkEdge> { self.edge }

    /// How many forks deep this database is; a fork of it is one deeper.
    pub fn fork_depth(&self) -> u32 { self.depth }

    /// The database this one succeeds as a declared loss, if it is a loss successor.
    pub fn succeeds_loss(&self) -> Option<[u8; 16]> { self.succeeds_loss }

    pub fn ancestors(&self) -> &[Ancestor] { &self.ancestors }

    pub fn fork_caps(&self) -> &[ForkCap] { &self.caps }

    /// The tightest `(system_time, position, valid_time)` cut of every fork or restore whose basis root holds this file.
    pub fn inherited_cap(&self, capped_at: Version) -> Option<ForkCap> {
        let mut iter = self.caps.iter().filter(|cap| capped_at.0 <= cap.at);
        let first = *iter.next()?;
        Some(iter.fold(first, |acc, cap| {
            let tighter_system = if (cap.system_time, cap.position) < (acc.system_time, acc.position) {
                *cap
            } else {
                acc
            };
            let valid_time = match (acc.valid_time, cap.valid_time) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            ForkCap { valid_time, ..tighter_system }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn inherited_cap_combines_tightest_system_time_and_valid_time_across_nested_caps() {
        let mut lineage = Lineage::genesis([1; 16]);
        lineage.caps.push(ForkCap { at: 5, position: 4, system_time: Timestamp(200), valid_time: Some(Timestamp(100)) });
        lineage.caps.push(ForkCap { at: 8, position: 3, system_time: Timestamp(150), valid_time: Some(Timestamp(300)) });

        let for_ancestor = lineage.inherited_cap(Version(4)).unwrap();
        assert_eq!(for_ancestor.system_time, Timestamp(150));
        assert_eq!(for_ancestor.position, 3);
        assert_eq!(for_ancestor.valid_time, Some(Timestamp(100)));

        let for_middle = lineage.inherited_cap(Version(6)).unwrap();
        assert_eq!(for_middle.system_time, Timestamp(150));
        assert_eq!(for_middle.valid_time, Some(Timestamp(300)));

        assert!(lineage.inherited_cap(Version(9)).is_none(), "child files above all caps are uncapped");
    }
}
