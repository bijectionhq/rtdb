use rtdb_reclaim::collection::disposal::{DisposalEffects, authorize_disposal, dispose};
use rtdb_store::directory::log_ended::{EndKind, LogEnded};
use rtdb_log::WitnessSource as _;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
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

    pub(super) async fn retained_disposal_until(&self, ended: LogEnded) -> Option<Timestamp> {
        if ended.retain_until().is_some()
            && (matches!(self.storage.disposed(ended.db()).await, Ok(true))
                || matches!(self.storage.families().database_destroyed(ended.db()).await, Ok(true)))
        {
            return None;
        }
        let until = ended.retain_until()?;
        if let Some(clock) = self.storage.collection_clock()
            && let Ok(now) = clock.bounded_time().await
            && now.lower >= until
        {
            return None;
        }
        Some(until)
    }

    /// Records everything the roots of the database whose log `ended` reached as retired, marks it disposed, and runs its
    /// first disposal pass; repeatable. Refuses [`DISPOSAL_AWAITS_RESOLUTION`](super::erasure::DISPOSAL_AWAITS_RESOLUTION)
    /// until it has resolved every predicate erase whose scope names it, including for an unborn child.
    /// The record goes before the tombstone, so a tombstone means the record was written, and a repeat never recomputes
    /// it from roots whose pages a pass has deleted since. An id whose tombstone has already gone with the rest of its
    /// disposal is done.
    /// Its own roots are deregistered at once. A live fork child's pin, which `db_id`'s writer registered with its
    /// roots, keeps every page of it the child can name: a pin whose child is neither disposed nor registered stays
    /// registered, and the disposal pass deregisters it once the child is either. What a pass cannot delete yet, the
    /// `dispose` item's later passes do ([`Reclamation::collect_disposed`]).
    pub async fn dispose(&self, ended: LogEnded) -> Result<()> {
        if self.retained_disposal_until(ended).await.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/disposal-retained",
                "The database's terminal retention hold has not expired"));
        }
        let stored = super::collection::disposal(self.storage.store().as_ref(), ended.db()).await?;
        if let Some(authorized) = authorize_disposal(ended, stored) {
            let store = self.storage.store().as_ref();
            let checkpoint = match ended.kind() {
                EndKind::Dropped => rtdb_fold_persisted::placed_roots::newest_root(store, ended.db()).await?
                    .map(|root| (root.root_publish.through.0, root.root_publish.root)),
                EndKind::Unborn | EndKind::UnsealedFork => None,
            };
            self.storage.placed_reclaim(ended.db())?.authorize_disposal(ended.into(), checkpoint).await?;
            dispose(authorized, self).await?;
        }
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

impl DisposalEffects for Collector {
    async fn resolve_predicates(&self, ended: LogEnded) -> Result<()> {
        ErasePlan::over(&self.storage).resolve_before_disposal(ended.into()).await
    }

    async fn parent(&self, database: Uuid) -> Result<Option<Uuid>> {
        Ok(rtdb_unit_store::crypt::lineage::lineage(self.storage.store().as_ref(), database).await?.parent())
    }

    async fn record_retirement(&self, database: Uuid) -> Result<()> {
        Reclamation::over(&self.storage).record_disposal(database).await
    }

    async fn mark_disposed(&self, database: Uuid, parent: Option<Uuid>) -> Result<()> {
        rtdb_unit_store::collection::CollectionRecords::new(self.storage.store().as_ref()).write_tombstone(database, parent).await
    }

    async fn collect(&self, database: Uuid) -> Result<()> {
        Reclamation::over(&self.storage).collect_disposed(database).await.map(drop)
    }
}
