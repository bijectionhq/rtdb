//! The receipt of an erase whose issuer was lost with its region.
//!
//! The ledger and the progress of the issuer are gone, so no line says what became of a file or a log there. The replacement
//! knows the erase from its image ([`rtdb_erase_ledger::carried`]) and holds nothing of it: it was born masked under it, and its
//! birth wrote no erased row. What is left is the lost region alone. So the receipt rests on the operator's signed
//! statement that the storage of each lost region is destroyed, and it says so in `lost_regions`. Until each statement is
//! on record here the erase stays pending.

use crate::purge::{ErasureState, PurgeFacts};
use {rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut}, rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_history::settle::record_at};
use uuid::Uuid;

use super::{ErasureRecords, RetiredErase, lost_regions::{LostRegions, outstanding_since}, source_region::carried_observation};

impl ErasureRecords<'_> {
    /// The erase of this issuer at `position` as `replacement` can answer for it, a database of the family that an import bore
    /// here. `None` where no image brought the erase.
    pub async fn carried(&self, position: u64, replacement: Uuid) -> Result<Option<RetiredErase>> {
        let Some(marks) = self.marks else { return Ok(None) };
        let Some(erase) = marks.carried().read(self.issuer, position).await? else { return Ok(None) };
        let erased = TimedCut { basis: Cut::new(self.issuer.into_bytes(), position), system_time: erase.t_e };
        let erase_by = erase.erase_by;
        let target = super::settlement_step::target(rtdb_domain::erasure_time::purge_target(erase.t_e), erase_by);
        let lost = LostRegions::read(self.store, replacement).await?;
        let state = self.carried_state(erased, target, erase_by, lost);
        Ok(Some(RetiredErase { state, erase_ordinals: erase.erase_ordinals }))
    }

    fn carried_state(&self, erased: TimedCut, target: Timestamp, erase_by: Timestamp, lost: LostRegions) -> ErasureState {
        let destroyed = !lost.destroyed.is_empty();
        let pending = !lost.outstanding.is_empty();
        let stated = record_at(lost.destroyed.iter().map(|region| Some(region.recorded_at)));
        let mut evidence = PurgeFacts {
            erased, databases: vec![DatabaseId::from_uuid(self.issuer)],
            backups: 0, pages: 0, derived: 0, sections: 0,
            settled: carried_observation(destroyed, pending, stated.map(|at| at.0)).map(Timestamp),
            audited: &Default::default(), routers: &Default::default(), routers_at: None, kept_totals: Default::default(),
            durable: None, family_mask_digest: None,
        }.evidence();
        evidence.lost_regions = lost.destroyed;
        match carried_observation(destroyed, pending, evidence.record_at().map(|at| at.0)) {
            Some(at) => ErasureState::Purged { erased, observed: Timestamp(at), target, erase_by, evidence },
            None => ErasureState::Pending {
                erased, target, erase_by, family_masked: true,
                replica_unavailable_regions: outstanding_since(lost.outstanding),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_carried_receipt_requires_every_statement_and_its_own_record_time() {
        for (destroyed, pending) in [(false, false), (false, true), (true, true)] {
            assert_eq!(carried_observation(destroyed, pending, Some(11)), None);
        }
        assert_eq!(carried_observation(true, false, None), None);
        for at in [i64::MIN, 0, i64::MAX] {
            assert_eq!(carried_observation(true, false, Some(at)), Some(at));
        }
    }
}
