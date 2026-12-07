use rtdb_keys::KeyRetirement;
use rtdb_log::KeeperTime;
use rtdb_reclaim::{
    CheckedEnding, CondemnedSeries, Coverage, DisposalEvidence, DisposalVerdict, LineageEvidence,
    TombstoneEvidence, disposal_verdict,
};
use rtdb_store::directory::log_ended::{EndKind, LogEnded};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::{collection::{Disposal, Reclamation}, erasure::plan::ErasePlan};

/// Passive: coordinates the domain's erase and disposal passes over its storage.
/// Each pass recomputes from what the store holds, so it keeps nothing between calls but the domain it runs over.
#[derive(Clone)]
pub struct Collector {
    pub(super) storage: crate::ErasureStorage,
    pub(super) time: KeeperTime,
}

impl Collector {
    /// The disposal and erase passes over `storage`'s domain, judging deadlines on `time`.
    pub fn over(storage: &crate::ErasureStorage, time: KeeperTime) -> Self {
        Self { storage: storage.clone(), time }
    }

    pub(super) async fn retained_disposal_until(&self, ended: LogEnded) -> Option<Timestamp> {
        if ended.retain_until().is_some()
            && (matches!(self.storage.disposed(ended.db()).await, Ok(true))
                || matches!(self.storage.families().database_destroyed(ended.db()).await, Ok(true)))
        {
            return None;
        }
        let until = ended.retain_until()?;
        if let Ok(now) = self.time.bounded().await
            && now.lower() >= until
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
        self.drive_disposal(ended, stored, None).await
    }

    pub(super) async fn drive_disposal(
        &self,
        ended: LogEnded,
        stored: Disposal,
        retirement: Option<&KeyRetirement<CondemnedSeries>>,
    ) -> Result<()> {
        let database = ended.db();
        let ending = match ended.kind() {
            EndKind::Dropped => CheckedEnding::dropped(database, ended.end().0, None),
            EndKind::Unborn => CheckedEnding::unborn(database),
            EndKind::UnsealedFork => CheckedEnding::unsealed_fork(database, ended.end().0, ended.end().0)
                .ok_or_else(|| Anomaly::incorrect(rtdb_store::directory::log_ended::NOT_ENDED, "UnsealedFork end must match inherited cut"))?,
        };
        let evidence = DisposalEvidence {
            ending,
            witness: None,
            lineage_destroyed: false,
            successor_rooted_or_ended: true,
            predicates_resolved: true,
            coverage: Coverage::Known,
            has_root_objects: matches!(stored, Disposal::Undisposed),
            has_root_register: matches!(stored, Disposal::Undisposed),
            has_final_retirement: false,
            tombstone: TombstoneEvidence {
                present: matches!(stored, Disposal::Disposing),
                parent: None,
            },
            has_fork_staging_writers: false,
            lineage: LineageEvidence::default(),
            remaining_objects: !matches!(stored, Disposal::Absent),
            condemned_until: None,
            progress_swept: matches!(stored, Disposal::Absent),
            ledger_swept: matches!(stored, Disposal::Absent),
        };
        match disposal_verdict(&evidence) {
            DisposalVerdict::Gone(condemned) => {
                if let Some(retirement) = retirement {
                    let db_keys = rtdb_unit_store::crypt::database_keys::DatabaseKeys::new(
                        std::sync::Arc::clone(self.storage.keys()),
                        database,
                        rtdb_fold_persisted::catalog::database_id(database),
                    );
                    db_keys.destroy_series(retirement, &condemned).await?;
                }
            }
            DisposalVerdict::Await(_) => {}
            DisposalVerdict::Retire(plan) => {
                ErasePlan::over(&self.storage).resolve_before_disposal(ended.into(), &self.time).await?;
                let parent = rtdb_unit_store::crypt::lineage::lineage(self.storage.store().as_ref(), plan.database).await?.parent();
                Reclamation::over(&self.storage, self.time.clone()).record_disposal(plan.database).await?;
                rtdb_unit_store::collection::CollectionRecords::new(self.storage.store().as_ref()).write_tombstone(plan.database, parent).await?;
                Reclamation::over(&self.storage, self.time.clone()).with_retirement_opt(retirement).collect_disposed(plan.database).await?;
            }
            DisposalVerdict::Sweep => {
                Reclamation::over(&self.storage, self.time.clone()).with_retirement_opt(retirement).collect_disposed(database).await?;
            }
        }
        Ok(())
    }

    /// Raises [`ErasureIncident::DropUnreadableLate`](super::erasure::ErasureIncident::DropUnreadableLate) for the
    /// dropped `database`, whose disposal its caller found unfinished, once [`within_margin`](super::erasure::within_margin)
    /// of `unreadable_by`, its drop's legal deadline; whether it did. A deadline its caller could not read
    /// (`None`) cannot be judged clear of the margin, so it pages.
    pub async fn page_unfinished_drop(&self, database: Uuid, unreadable_by: Option<Timestamp>) -> bool {
        let late = match unreadable_by {
            Some(unreadable_by) => super::erasure::within_margin(&self.time, unreadable_by).await,
            None => true,
        };
        if late { super::erasure::ErasureIncident::DropUnreadableLate { database, unreadable_by }.raise(self.storage.incidents()); }
        late
    }
}
