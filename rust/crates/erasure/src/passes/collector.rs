use rtdb_keys::KeyRetirement;
use rtdb_log::{DatabaseLog, KeeperTime};
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::DisposalEnd};
use rtdb_reclaim::{AwaitReason, CheckedEnding, DisposalVerdict, Witness, retention_hold_active};
use rtdb_log::ended::{EndKind, LogEnded};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::collection::{DisposalProgress, Reclamation, disposal_evidence::{self, Ending}};

/// Passive: coordinates the domain's erase and disposal passes over its storage.
/// Each pass recomputes from what the store holds, so it keeps nothing between calls but the domain it runs over.
#[derive(Clone)]
pub struct Collector {
    pub(super) storage: crate::ErasureStorage,
    pub(super) time: KeeperTime,
    pub(super) follow_ups: Option<std::sync::Arc<dyn crate::EraseFollowUpDues>>,
}

impl Collector {
    /// The disposal and erase passes over `storage`'s domain, judging deadlines on `time`.
    pub fn over(storage: &crate::ErasureStorage, time: KeeperTime) -> Self {
        Self { storage: storage.clone(), time, follow_ups: None }
    }

    pub fn with_follow_ups(mut self, due: std::sync::Arc<dyn crate::EraseFollowUpDues>) -> Self {
        self.follow_ups = Some(due);
        self
    }

    /// The terminal retention hold still in force on the database whose log `ended`; `None` once released or for an
    /// ending that carries none. The one hold judge is the kernel's [`retention_hold_active`] (over
    /// `kernel_step::retention_hold_step`), the same call `disposal_verdict` makes on the evidence `drive_disposal`
    /// passes it: this executor only gathers the tombstone, destroy and keeper-witness evidence and never compares
    /// times itself.
    pub(super) async fn retained_disposal_until(&self, ended: LogEnded) -> Option<Timestamp> {
        let until = ended.retain_until()?;
        let ending = CheckedEnding::dropped(ended.db(), ended.end().0, Some(until));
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
        self.drive_disposal(log, ended, None).await.map(drop)
    }

    pub(super) async fn drive_disposal(
        &self,
        log: &DatabaseLog,
        ended: LogEnded,
        retirement: Option<&KeyRetirement>,
    ) -> Result<DisposalProgress> {
        let database = ended.db();
        if log.database() != database {
            return Err(Anomaly::from_code(rtdb_log::errors::NOT_ENDED, "The disposal witness names another database"));
        }
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let reclamation = Reclamation::over(&self.storage, self.time.clone()).with_retirement_opt(retirement);
        // A Dispose timer can be the only remaining visitor of the parent.
        reclamation.prune_settled_disposing_children(database).await?;
        if records.finish_disposal(database).await?.is_some() {
            return reclamation.disposal_progress(database).await;
        }
        match disposal_evidence::verdict(&reclamation, database, Ending::Terminal(ended)).await? {
            DisposalVerdict::Gone(_) => reclamation.collect_disposed(log).await,
            DisposalVerdict::Await(AwaitReason::RetentionHeld { .. }) => {
                Err(Anomaly::from_code(
                    crate::errors::DISPOSAL_RETAINED,
                    "The database's terminal retention hold has not expired",
                ))
            }
            DisposalVerdict::Await(AwaitReason::UncertifiedCoverage) | DisposalVerdict::RecordUnread(_) => {
                tracing::warn!(%database, "A dropped database's generations are not all certified; it is kept");
                Err(Anomaly::from_code(crate::errors::UNCERTIFIED_COVERAGE,
                    "The database's generation range is not certified for disposal"))
            }
            DisposalVerdict::Await(
                AwaitReason::ForkStagingActive | AwaitReason::LineageHoldsRemain | AwaitReason::HoldInstanceStands
                | AwaitReason::SuccessorUnrooted { .. },
            ) => reclamation.disposal_progress(database).await,
            DisposalVerdict::Retire(plan) => {
                let log_end = match ended.kind() {
                    EndKind::Unborn => DisposalEnd::Unborn,
                    EndKind::Dropped => DisposalEnd::Dropped { end: ended.end().0 },
                    EndKind::UnsealedFork => DisposalEnd::UnsealedFork { end: ended.end().0 },
                };
                reclamation.record_disposal(plan.database, log_end, plan.include_root_objects).await?;
                if let Some(parent) = plan.parent_for_tombstone {
                    records.write_tombstone(plan.database, parent, log_end).await?;
                    reclamation.collect_disposed(log).await
                } else {
                    reclamation.disposal_progress(database).await
                }
            }
            DisposalVerdict::Sweep => reclamation.collect_disposed(log).await,
        }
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
