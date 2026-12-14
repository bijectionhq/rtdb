use rtdb_keys::KeyRetirement;
use rtdb_log::{DatabaseLog, KeeperTime};
use rtdb_unit_store::reclaim_ledger::{CollectionRecords, DisposalEnd};
use rtdb_reclaim::{
    AwaitReason, CheckedEnding, DisposalEvidence, DisposalVerdict, LineageEvidence,
    TombstoneEvidence, Witness, disposal_verdict, retention_hold_active,
};
use rtdb_log::ended::{EndKind, LogEnded};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::collection::{Disposal, DisposalProgress, Reclamation};

/// The code of a disposal the kernel awaits because a generation of the ended database's range is uncertified.

/// Passive: coordinates the domain's erase and disposal passes over its storage.
/// Each pass recomputes from what the store holds, so it keeps nothing between calls but the domain it runs over.
#[derive(Clone)]
pub struct Collector {
    pub(super) storage: crate::ErasureStorage,
    pub(super) time: KeeperTime,
    pub(super) rewrite_due: Option<std::sync::Arc<dyn crate::CondemnedRewriteDues>>,
}

impl Collector {
    /// The disposal and erase passes over `storage`'s domain, judging deadlines on `time`.
    pub fn over(storage: &crate::ErasureStorage, time: KeeperTime) -> Self {
        Self { storage: storage.clone(), time, rewrite_due: None }
    }

    pub fn with_rewrite_due(mut self, due: std::sync::Arc<dyn crate::CondemnedRewriteDues>) -> Self {
        self.rewrite_due = Some(due);
        self
    }

    fn checked_ending(ended: LogEnded) -> Result<CheckedEnding> {
        let database = ended.db();
        match ended.kind() {
            EndKind::Dropped => Ok(CheckedEnding::dropped(database, ended.end().0, ended.retain_until())),
            EndKind::Unborn => Ok(CheckedEnding::unborn(database)),
            EndKind::UnsealedFork => CheckedEnding::unsealed_fork(database, ended.end().0, ended.end().0)
                .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::NOT_ENDED, "UnsealedFork end must match inherited cut")),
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
            self.time.witness_scope().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })
        };
        (lineage_destroyed, witness)
    }

    /// Records everything the roots of the database whose log `ended` reached as retired, marks it disposed, and runs its
    /// first disposal pass; repeatable.
    /// The record goes before the tombstone, so a tombstone means the record was written, and a repeat never recomputes
    /// it from roots whose pages a pass has deleted since. A finished disposal is recorded separately from its tombstone.
    /// Its own roots are deregistered at once. A live fork child's pin, which `db_id`'s writer registered with its
    /// roots, keeps every page of it the child can name: a pin whose child is neither disposed nor registered stays
    /// registered, and the disposal pass deregisters it once the child is either. What a pass cannot delete yet, the
    /// `dispose` item's later passes do ([`Reclamation::collect_disposed`]).
    pub async fn dispose(&self, log: &DatabaseLog, ended: LogEnded) -> Result<()> {
        if self.retained_disposal_until(ended).await.is_some() {
            return Err(Anomaly::from_code(crate::errors::DISPOSAL_RETAINED,
                "The database's terminal retention hold has not expired"));
        }
        let stored = super::collection::disposal(self.storage.store().as_ref(), ended.db()).await?;
        self.drive_disposal(log, ended, stored, None).await.map(drop)
    }

    pub(super) async fn drive_disposal(
        &self,
        log: &DatabaseLog,
        ended: LogEnded,
        stored: Disposal,
        retirement: Option<&KeyRetirement>,
    ) -> Result<DisposalProgress> {
        let database = ended.db();
        if log.database() != database {
            return Err(Anomaly::from_code(rtdb_log::errors::NOT_ENDED, "The disposal witness names another database"));
        }
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let reclamation = Reclamation::over(&self.storage, self.time.clone()).with_retirement_opt(retirement);
        if records.finish_disposal(database).await?.is_some() {
            return reclamation.disposal_progress(database).await;
        }
        let ending = Self::checked_ending(ended)?;
        let tombstone_present = matches!(stored, Disposal::Disposing);
        let (lineage_destroyed, witness) = self.hold_evidence(ended, tombstone_present).await;
        // Before its tombstone, the ending's whole range through its checked end must be certified; once the sweep has
        // begun, what is still stored must be.
        let generations = super::collection::coverage::StoredGenerations::read(
            self.storage.store().as_ref(), self.storage.domain_name(), database,
        ).await?;
        let coverage = match stored {
            Disposal::Undisposed | Disposal::Absent => generations.through_end(ending.end_position),
            Disposal::Disposing => generations.stored(),
        };
        let evidence = DisposalEvidence {
            ending,
            witness,
            lineage_destroyed,
            successor_rooted_or_ended: true,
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
            remaining_objects: true,
            condemned_until: None,
            progress_swept: false,
            ledger_swept: false,
        };
        match disposal_verdict(&evidence) {
            DisposalVerdict::Gone(_) => {}
            DisposalVerdict::Await(AwaitReason::RetentionHeld { .. }) => {
                return Err(Anomaly::from_code(
                    crate::errors::DISPOSAL_RETAINED,
                    "The database's terminal retention hold has not expired",
                ));
            }
            DisposalVerdict::Await(AwaitReason::UncertifiedCoverage) => {
                tracing::warn!(%database, "A dropped database's generations are not all certified; it is kept");
                return Err(Anomaly::from_code(crate::errors::UNCERTIFIED_COVERAGE,
                    "The database's generation range is not certified for disposal"));
            }
            DisposalVerdict::Await(_) => {}
            DisposalVerdict::Retire(plan) => {
                let parent = rtdb_unit_store::crypt::lineage::lineage(self.storage.store().as_ref(), plan.database).await?.parent();
                let log_end = match ended.kind() {
                    EndKind::Unborn => DisposalEnd::Unborn,
                    EndKind::Dropped | EndKind::UnsealedFork => DisposalEnd::Dropped { end: ended.end().0 },
                };
                reclamation.record_disposal(plan.database, log_end).await?;
                records.write_tombstone(plan.database, parent, log_end).await?;
                return reclamation.collect_disposed(log).await;
            }
            DisposalVerdict::Sweep => {
                return reclamation.collect_disposed(log).await;
            }
        }
        reclamation.disposal_progress(database).await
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

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn retained_disposal_until_for_test(&self, ended: LogEnded) -> Option<Timestamp> {
        self.retained_disposal_until(ended).await
    }
}
