use rtdb_types::{Result, Timestamp};
use uuid::Uuid;

use super::{collection::Reclamation, erasure::plan::ErasePlan};

/// Passive: coordinates the domain's erase and disposal passes over its storage.
/// Each pass recomputes from what the store holds, so it keeps nothing between calls but the domain it runs over.
#[derive(Clone)]
pub struct Collector {
    pub(super) storage: crate::erasure_writer::domain::DomainStorage,
}

impl Collector {
    /// The disposal and erase passes over `storage`'s domain.
    pub fn over(storage: &crate::erasure_writer::domain::DomainStorage) -> Self {
        Self { storage: storage.clone() }
    }

    /// Records everything the roots of the database whose log `ended` reached as retired, marks it disposed, and runs its
    /// first disposal pass; repeatable. Refuses [`DISPOSAL_AWAITS_RESOLUTION`](super::erasure::DISPOSAL_AWAITS_RESOLUTION)
    /// until it has resolved every predicate erase whose scope names it, which it records first.
    /// The record goes before the tombstone, so a tombstone means the record was written, and a repeat never recomputes
    /// it from roots whose pages a pass has deleted since. An id whose tombstone has already gone with the rest of its
    /// disposal is done.
    /// Its own roots are deregistered at once. A live fork child's pin, which `db_id`'s writer registered with its
    /// roots, keeps every page of it the child can name: a pin whose child is neither disposed nor registered stays
    /// registered, and the disposal pass deregisters it once the child is either. What a pass cannot delete yet, the
    /// `dispose` item's later passes do ([`Reclamation::collect_disposed`]).
    pub async fn dispose(&self, ended: rtdb_store::directory::log_ended::LogEnded) -> Result<()> {
        let db_id = ended.db();
        let store = self.storage.store().as_ref();
        let reclamation = Reclamation::over(&self.storage);
        match super::collection::disposal(store, db_id).await? {
            super::collection::Disposal::Absent => return Ok(()),
            super::collection::Disposal::Undisposed => {
                ErasePlan::over(&self.storage).resolve_before_disposal(ended.into()).await?;
                let parent = rtdb_keys::storage::crypt::lineage::lineage(store, db_id).await?.parent();
                reclamation.record_disposal(db_id).await?;
                rtdb_keys::storage::disposal::DisposalTombstone::write(store, db_id, parent).await?;
            }
            super::collection::Disposal::Disposing => {}
        }
        reclamation.collect_disposed(db_id).await?;
        Ok(())
    }

    /// Raises [`ErasureIncident::DropUnreadableLate`](super::erasure::ErasureIncident::DropUnreadableLate) for the
    /// dropped `database`, whose disposal its caller found unfinished, once [`within_margin`](super::erasure::within_margin)
    /// of `unreadable_by`, its drop's legal deadline; whether it did. A deadline its caller could not read
    /// (`None`) cannot be judged clear of the margin, so it pages.
    pub async fn page_unfinished_drop(&self, database: Uuid, unreadable_by: Option<Timestamp>) -> bool {
        let late = match unreadable_by {
            Some(unreadable_by) => super::erasure::within_margin(&self.storage, unreadable_by).await,
            None => true,
        };
        if late { super::erasure::ErasureIncident::DropUnreadableLate { database, unreadable_by }.raise(); }
        late
    }
}
