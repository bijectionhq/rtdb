use rtdb_keys::KeyRetirement;
use rtdb_log::KeeperTime;
use rtdb_reclaim::{
    AwaitReason, CheckedEnding, CondemnedSeries, DisposalEvidence, DisposalVerdict, LineageEvidence,
    TombstoneEvidence, Witness, disposal_verdict, retention_hold_active,
};
use rtdb_store::directory::log_ended::{EndKind, LogEnded};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::{collection::{Disposal, Reclamation}, erasure::plan::ErasePlan};

/// The code of a disposal the kernel awaits because a generation of the ended database's range is uncertified.
pub(crate) const UNCERTIFIED_COVERAGE: &str = "rtdb.reclaim/uncertified-coverage";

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

    fn checked_ending(ended: LogEnded) -> Result<CheckedEnding> {
        let database = ended.db();
        match ended.kind() {
            EndKind::Dropped => Ok(CheckedEnding::dropped(database, ended.end().0, ended.retain_until())),
            EndKind::Unborn => Ok(CheckedEnding::unborn(database)),
            EndKind::UnsealedFork => CheckedEnding::unsealed_fork(database, ended.end().0, ended.end().0)
                .ok_or_else(|| Anomaly::incorrect(rtdb_store::directory::log_ended::NOT_ENDED, "UnsealedFork end must match inherited cut")),
        }
    }

    /// The terminal retention hold still in force on the database whose log `ended`; `None` once released or for an
    /// ending that carries none. The one hold judge is the kernel's [`retention_hold_active`] (over
    /// `kernel_step::retention_hold_step`), the same call `disposal_verdict` makes on the evidence `drive_disposal`
    /// passes it: this executor only gathers the tombstone, destroy and keeper-witness evidence and never compares
    /// times itself.
    pub(super) async fn retained_disposal_until(&self, ended: LogEnded) -> Option<Timestamp> {
        let ending = Self::checked_ending(ended).ok()?;
        let tombstone_present = matches!(self.storage.disposed(ended.db()).await, Ok(true));
        let (lineage_destroyed, witness) = self.hold_evidence(ended, tombstone_present).await;
        retention_hold_active(&ending, tombstone_present, lineage_destroyed, witness)
    }

    /// What a drop's retention hold is judged on besides its tombstone: whether the whole database's keys are destroyed
    /// and, while neither released it, a keeper-witnessed bound on now (never a local clock). Read only for an ending
    /// that carries a hold.
    async fn hold_evidence(&self, ended: LogEnded, tombstone_present: bool) -> (bool, Option<Witness>) {
        if ended.retain_until().is_none() {
            return (false, None);
        }
        let lineage_destroyed = matches!(self.storage.families().database_destroyed(ended.db()).await, Ok(true));
        let witness = if tombstone_present || lineage_destroyed {
            None
        } else {
            self.time.bounded().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })
        };
        (lineage_destroyed, witness)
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
        let ending = Self::checked_ending(ended)?;
        let tombstone_present = matches!(stored, Disposal::Disposing);
        let (lineage_destroyed, witness) = self.hold_evidence(ended, tombstone_present).await;
        // Before its tombstone, the ending's whole range through its checked end must be certified; once the sweep has
        // begun, what is still stored must be.
        let generations = super::collection::coverage::StoredGenerations::read(
            self.storage.store().as_ref(), self.storage.domain_name(), database,
        ).await?;
        let coverage = match stored {
            Disposal::Undisposed => generations.through_end(ending.end_position),
            Disposal::Disposing | Disposal::Absent => generations.stored(),
        };
        let evidence = DisposalEvidence {
            ending,
            witness,
            lineage_destroyed,
            successor_rooted_or_ended: true,
            predicates_resolved: true,
            coverage,
            has_root_objects: matches!(stored, Disposal::Undisposed),
            has_root_register: matches!(stored, Disposal::Undisposed),
            has_final_retirement: false,
            tombstone: TombstoneEvidence {
                present: tombstone_present,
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
            DisposalVerdict::Await(AwaitReason::RetentionHeld { .. }) => {
                return Err(Anomaly::new(
                    AnomalyCategory::Busy,
                    "rtdb.multi/disposal-retained",
                    "The database's terminal retention hold has not expired",
                ));
            }
            DisposalVerdict::Await(AwaitReason::UncertifiedCoverage) => {
                tracing::warn!(%database, "A dropped database's generations are not all certified; it is kept");
                return Err(Anomaly::new(AnomalyCategory::Busy, UNCERTIFIED_COVERAGE,
                    "The database's generation range is not certified for disposal"));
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
