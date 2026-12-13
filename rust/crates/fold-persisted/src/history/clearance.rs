//! Owner-local Total clearance at the same cut as the rows that maintain it.

use std::sync::Arc;

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_index::{section::SectionKey, total::clearance::ClearanceIndex};
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::DbHead;

#[derive(Clone, Debug, Default)]
pub(crate) struct TotalClearance {
    routing_generation: Option<u64>,
    index: ClearanceIndex,
    admitted: Option<Admitted>,
    /// SHARD-v2 R85: the exact contributions a `Place` moved off this owner, by the `Place`'s version, kept for the receiver's
    /// carry until the `Adopted` releases them. If this live image is absent, the receiver opens its signed base and tail.
    handed: std::collections::BTreeMap<u64, ClearanceIndex>,
    /// SHARD-v2 R85: the `Place`s that give this owner cells whose contributions its carry has not installed yet. While any is
    /// pending the image answers no reader; the commits in between still maintain it ([`DbHead::maintained_total_clearance`]).
    /// Each is marked whether this owner held no cell before it (`fresh`): its own share of every section was then exactly zero.
    receiving: std::collections::BTreeMap<u64, bool>,
}

#[derive(Clone, Debug)]
struct Admitted {
    mask: Arc<LineageErasures>,
    index: ClearanceIndex,
}

static EMPTY: std::sync::OnceLock<ClearanceIndex> = std::sync::OnceLock::new();

impl DbHead {
    /// The owner image a reader may judge: recorded at the current placement, with no received contribution still owed.
    pub fn total_clearance(&self) -> &ClearanceIndex {
        let held = &self.index.total_clearance;
        if held.routing_generation == None && held.receiving.is_empty() { &held.index } else { EMPTY.get_or_init(Default::default) }
    }

    /// The owner image a commit maintains: recorded at the current placement, received contributions owed or not, so the
    /// edits between a receiving `Place` and its carry are not lost (SHARD-v2 R85). Never a reader's answer.
    pub fn maintained_total_clearance(&self) -> &ClearanceIndex {
        let held = &self.index.total_clearance;
        if held.routing_generation == None { &held.index } else { EMPTY.get_or_init(Default::default) }
    }

    pub(super) fn total_clearance_mut(&mut self) -> &mut ClearanceIndex {
        let routing_generation = None;
        let held = &mut self.index_mut().total_clearance;
        if held.routing_generation != routing_generation {
            *held = TotalClearance { routing_generation, ..TotalClearance::default() };
        }
        held.admitted = None;
        &mut held.index
    }

    /// Records the image a commit maintained. The contributions handed for a receiver and the receptions still owed stand.
    pub fn record_total_clearance(
        &mut self, index: ClearanceIndex, admitted: Option<(Arc<LineageErasures>, ClearanceIndex)>,
    ) {
        let routing_generation = None;
        let held = &mut self.index_mut().total_clearance;
        let (handed, receiving) = (std::mem::take(&mut held.handed), std::mem::take(&mut held.receiving));
        *held = TotalClearance {
            routing_generation, index, admitted: admitted.map(|(mask, index)| Admitted { mask, index }), handed, receiving,
        };
    }








    /// Apply exact and whole-entity versions and unit attachments through their update indexes.
    pub(crate) fn mask_total_clearance(&self, erasures: &Arc<LineageErasures>) -> Result<ClearanceIndex> {
        let held = &self.index.total_clearance;
        if held.routing_generation == None && held.receiving.is_empty()
            && let Some(admitted) = &held.admitted
            && Arc::ptr_eq(&admitted.mask, erasures)
        {
            return Ok(admitted.index.clone());
        }
        let mut next = self.total_clearance().clone();
        if erasures.is_empty() { return Ok(next); }
        for unit in erasures.closed_units() { next.close_unit(&unit)?; }
        for key in self.total_clearance().keys() {
            let Some(masks) = erasures.table(&key.table) else { continue };
            let section = next.section_mut(key.clone());
            for (iid, _) in masks.marks() {
                section.mask_entity(iid.0, |version| {
                    masks.erases(iid, Timestamp(version.system_from), version.version, version.ordinal)
                })?;
            }
            for (iid, version, _) in masks.exact() {
                section.mask_entity(iid.0, |held| {
                    (held.system_from, held.version, held.ordinal) == (version.time.0, version.version, version.ordinal)
                })?;
            }
        }
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::{projection::VersionId, section::{Sign, SignedEntry, Summary}};
    use rtdb_value::{id::TableRef, index_key::ordered_place, labels::ReaderScopeToken};


    #[test]
    fn a_committed_clearance_view_is_reused_only_for_its_erasure_capture() -> Result<()> {
        let key = SectionKey { table: TableRef::new("app", "charges"), identity: [2; 32], generation: 1 };
        let token = ReaderScopeToken([3; 32]);
        let unit = [4; 32];
        let mut source = ClearanceIndex::default();
        let section = source.section_mut(key.clone());
        for slot in [vec![0], [vec![1], token.0.to_vec()].concat()] {
            section.apply(&SignedEntry {
                key: [ordered_place(b"group"), slot].concat(),
                version: VersionId { iid: [1; 16], system_from: 1, version: 1, ordinal: 0 },
                at: 1,
                time: 1,
                sign: Sign::Plus,
                payload: [unit.as_slice(), i64::MAX.to_be_bytes().as_slice()].concat(),
                summary: Summary { rows: 1, length: 0, sums: Vec::new() },
            })?;
        }
        let mut mask = LineageErasures::default();
        mask.close_units([unit], Timestamp(5));
        let mask = Arc::new(mask);
        let mut admitted = source.clone();
        admitted.close_unit(&unit)?;
        let mut head = DbHead::genesis([1; 16]);
        head.record_total_clearance(source, Some((Arc::clone(&mask), admitted)));

        assert!(!head.mask_total_clearance(&mask)?.section(&key).unwrap().support(b"group", token, Timestamp(6)).clears());
        assert!(head.mask_total_clearance(&LineageErasures::none())?.section(&key).unwrap().support(b"group", token, Timestamp(6)).clears());
        Ok(())
    }
}
