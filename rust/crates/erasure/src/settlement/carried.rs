//! The receipt of an erase whose issuer was lost with its region.
//!
//! The ledger and the progress of the issuer are gone, so no line says what became of a file or a log there. The replacement
//! knows the erase from its image ([`rtdb_erase_ledger::carried`]) and holds nothing of it: it was born masked under it, and its
//! birth wrote no erased row. What is left is the lost region alone. So the receipt rests on the operator's signed
//! statement that the storage of each lost region is destroyed, which names the decision about legal holds, and it says so in
//! `lost_regions`. Until each statement is on record here the erase stays pending.

use rtdb_typed::purge::{ErasureState, PurgeFacts};
use rtdb_value::{
    coord::{Cut, DatabaseId, TimedCut},
    error::Result,
    settle::record_at,
};
use uuid::Uuid;

use super::{ErasureRecords, RetiredErase, lost_regions::{LostRegions, outstanding_since}, source_region::{PurgeStanding, purge_standing}};

impl ErasureRecords<'_> {
    /// The erase of this issuer at `position` as `replacement` can answer for it, a database of the family that an import bore
    /// here. `None` where no image brought the erase.
    pub async fn carried(&self, position: u64, replacement: Uuid) -> Result<Option<RetiredErase>> {
        let Some(marks) = self.marks else { return Ok(None) };
        let Some(erase) = marks.carried().read(self.issuer, position).await? else { return Ok(None) };
        let erased = TimedCut { basis: Cut::new(self.issuer.into_bytes(), position), system_time: erase.t_e };
        let (requested_at, erase_by) = (erase.requested_at, erase.erase_by);
        let target = rtdb_history::erasure_time::purge_target(erase.t_e).unwrap_or(erase_by);
        let lost = LostRegions::read(self.store, replacement).await?;
        let stated = record_at(lost.destroyed.iter().map(|region| Some(region.recorded_at)));
        let mut evidence = PurgeFacts {
            erased, databases: vec![DatabaseId::from_uuid(self.issuer)], held: rtdb_typed::held_losses::copies_of(&erase.held_losses),
            backups: 0, pages: 0, derived: 0, sections: 0, settled: stated.filter(|_| lost.outstanding.is_empty()),
            audited: &Default::default(), routers: &Default::default(), routers_at: None, kept_totals: Default::default(),
            durable: None, family_mask_digest: None,
        }.evidence();
        evidence.lost_regions = lost.destroyed;
        // This storage domain owes nothing as soon as it knows a lost region: a family without one was never imported.
        let imported = !lost.outstanding.is_empty() || !evidence.lost_regions.is_empty();
        let state = match (purge_standing(imported, !lost.outstanding.is_empty()), evidence.record_at()) {
            (PurgeStanding::Purged, Some(observed)) => ErasureState::Purged { erased, requested_at, observed, target, erase_by, evidence },
            (standing, _) => ErasureState::Pending {
                erased, requested_at, target, erase_by, family_masked: true,
                replica_unavailable_regions: if standing == PurgeStanding::SourceOutstanding { outstanding_since(lost.outstanding) } else { Default::default() },
            },
        };
        Ok(Some(RetiredErase { state, erase_ordinals: erase.erase_ordinals, held_losses: erase.held_losses }))
    }
}
