#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod collector_w50_step;

use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_erase_ledger::{erase_ledger::MaskingMarks, masking_mark::{ClosedMark, MarkStanding}};
use rtdb_keys::KeyRetirement;
use rtdb_fold_persisted::domain_reclaim::EndedDatabase;
use rtdb_reclaim_ledger::deadline::Observation;
use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd, DisposalSettled, LateWrites};
use rtdb_reclaim::{AwaitReason, CheckedEnding, DisposalVerdict, MarkCloseAdmission, Witness, retention_hold_active};
use rtdb_unit_store::{lineage::{self, unconfirmed_holds::{HoldRelease, UnconfirmedHolds}, owed_erase, unread}, birth_records};
use rtdb_log::RtdbLog;
use rtdb_value::{error::{Anomaly, Result}, outcome::Turn, timestamp::Timestamp};
use uuid::Uuid;

use super::collection::{DisposalProgress, Reclamation, disposal_evidence::{self, Finding, UnreadInquiry, UnreadWait}};
use super::owed_erase::{NoPublisher, OwedErases};

use rtdb_gc::collector_step::{self, Found, WaitTold};

/// What the order of a drop lets its disposal conclude when part of the log is not certified.
pub struct DropOrder<'a> {
    pub expected_version: Option<u64>,
    /// Whether the End took a committed restore with it. That restore may have stored its one record after the end.
    pub over_restore: bool,
    /// Publishes the erase that the ended log may still owe its relatives.
    pub owed: &'a dyn OwedErases,
}

impl DropOrder<'_> {
    /// No selected order is available to account for unreadable history.
    pub fn unknown() -> Self {
        Self { expected_version: None, over_restore: false, owed: &NoPublisher }
    }
}

/// Passive: coordinates the domain's erase and disposal passes over its storage.
/// Each pass recomputes from what the store holds, so it keeps nothing between calls but the domain it runs over.
#[derive(Clone)]
pub struct Collector {
    pub(super) storage: crate::ErasureStorage,
    pub(super) time: std::sync::Arc<dyn RtdbLog>,
    pub(super) follow_ups: Option<std::sync::Arc<dyn crate::EraseFollowUpDues>>,
}

impl Collector {
    /// The disposal and erase passes over `storage`'s domain, judging deadlines on `time`.
    pub fn over(storage: &crate::ErasureStorage, time: std::sync::Arc<dyn RtdbLog>) -> Self {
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
    pub(super) async fn retained_disposal_until(&self, ended: EndedDatabase) -> Option<Timestamp> {
        let until = ended.retain_until()?;
        let DisposalEnd::Dropped { end } = ended.ending() else { return None };
        let ending = CheckedEnding::dropped(ended.database(), end, Some(until));
        let tombstone_present = matches!(self.storage.disposed(ended.database()).await, Ok(true));
        let (lineage_destroyed, witness) = self.hold_evidence(ended, tombstone_present).await;
        retention_hold_active(&ending, tombstone_present, lineage_destroyed, witness)
    }

    /// What a drop's retention hold is judged on besides its tombstone: whether the whole database's keys are destroyed
    /// and, while neither released it, a keeper-witnessed bound on now (never a local clock). Read only for an ending
    /// that carries a hold.
    async fn hold_evidence(&self, ended: EndedDatabase, tombstone_present: bool) -> (bool, Option<Witness>) {
        if ended.retain_until().is_none() {
            return (false, None);
        }
        let lineage_destroyed = matches!(birth_records::database_destroyed(self.storage.store(), self.storage.families(), ended.database()).await, Ok(true));
        let witness = if collector_step::hold_released(tombstone_present, lineage_destroyed) {
            None
        } else {
            self.hold_witness().await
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
    /// It knows no order, so a drop whose generations are not all certified is kept.
    pub async fn dispose(&self, retirement: &KeyRetirement, ended: EndedDatabase) -> Result<()> {
        self.dispose_ordered(retirement, ended, DropOrder::unknown()).await
    }

    /// [`Self::dispose`] on what `order` decided about legal holds.
    pub async fn dispose_ordered(
        &self, retirement: &KeyRetirement, ended: EndedDatabase, order: DropOrder<'_>,
    ) -> Result<()> {
        if self.retained_disposal_until(ended).await.is_some() {
            return Err(Anomaly::from_code(crate::errors::DISPOSAL_RETAINED,
                "The database's terminal retention hold has not expired"));
        }
        self.drive_disposal(ended, order, retirement).await.map(drop)
    }

    pub(super) async fn drive_disposal(
        &self,
        ended: EndedDatabase,
        order: DropOrder<'_>,
        retirement: &KeyRetirement,
    ) -> Result<DisposalProgress> {
        let database = ended.database();
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let reclamation = Reclamation::over(&self.storage, self.time.clone()).with_retirement(retirement);
        Self::prune_children(&reclamation, database).await;
        if records.finish_disposal(database, self.storage.object_retirement()).await?.is_some() {
            return reclamation.disposal_progress(database).await;
        }
        // Nobody new may come to read through the database. Only after this can anything name who does.
        lineage::close_to_readers(self.storage.store().as_ref(), database).await?;
        // The mark closes before anything is judged. Read open, it could still rise for an erase under way at the End.
        let mark = self.settle_issuer(ended, &order).await?;
        let inquiry = UnreadInquiry { ended, expected_version: order.expected_version, over_restore: order.over_restore, mark };
        let (verdict, finding) = self.admitted_verdict(&reclamation, &inquiry).await?;
        let destroys = Self::destroys(&verdict);
        // A certified log comes here without any decision about legal holds, so the holds that the database left are asked for.
        // Each pass asks, because the record of one can be written after the retirement, and the decision can come later still.
        if collector_step::check_unconfirmed_holds(destroys, inquiry.mark.is_some()) && !self.release_holds(&inquiry).await? {
            return reclamation.disposal_progress(database).await;
        }
        self.apply_disposal(&reclamation, &inquiry, verdict, finding).await
    }

    async fn prune_children(reclamation: &Reclamation<'_>, database: Uuid) {
        // A Dispose timer can be the only remaining visitor of the parent.
        // A child that fails keeps its place in the family, so this disposal is not gone before it, but it goes on.
        if let Err(error) = reclamation.prune_settled_disposing_children(database).await {
            tracing::warn!(%database, code = error.code.name, "The disposal of a child has no receipt yet");
        }
    }

    fn destroys(verdict: &DisposalVerdict) -> bool {
        collector_w50_step::destroys(
            matches!(verdict, DisposalVerdict::Gone(_)), matches!(verdict, DisposalVerdict::Retire(_)), matches!(verdict, DisposalVerdict::Sweep),
        )
    }

    async fn admitted_verdict(
        &self, reclamation: &Reclamation<'_>, inquiry: &UnreadInquiry,
    ) -> Result<(DisposalVerdict, Option<Finding>)> {
        let database = inquiry.ended.database();
        let (mut verdict, mut finding) = disposal_evidence::ordered_verdict(reclamation, inquiry).await?;
        if let DisposalVerdict::RecordUnread(admission) = verdict {
            let Some(Finding::Incident(incident)) = finding.filter(|finding| {
                collector_step::is_admitted_incident(found(Some(finding)), admission.database().as_u128(), database.as_u128())
            }) else {
                return Err(Anomaly::from_code(rtdb_gc::errors::UNCERTIFIED_COVERAGE, "The admitted unread range has no incident"));
            };
            // The alert goes first. A stored record admits the disposal, so a pass that stops between the two repeats the alert.
            super::erasure::ErasureIncident::DisposedUnread { incident: incident.clone() }.raise(self.storage.incidents());
            unread::record(self.storage.store().as_ref(), &incident).await?;
            // Destroying anything takes a second look at everything, with the incident read back from the store.
            (verdict, finding) = disposal_evidence::ordered_verdict(reclamation, inquiry).await?;
        }
        Ok((verdict, finding))
    }

    async fn hold_witness(&self) -> Option<Witness> {
        self.time.observe().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })
    }

    async fn apply_disposal(
        &self, reclamation: &Reclamation<'_>, inquiry: &UnreadInquiry, verdict: DisposalVerdict, finding: Option<Finding>,
    ) -> Result<DisposalProgress> {
        let database = inquiry.ended.database();
        match verdict {
            DisposalVerdict::RecordUnread(_) => Err(self.keeps_uncertified(database, wait_of(finding, false))),
            DisposalVerdict::Await(reason) => self.await_disposal(reclamation, inquiry, finding, reason).await,
            DisposalVerdict::Retire(plan) => self.retire_plan(reclamation, inquiry.ended, plan).await,
            DisposalVerdict::Gone(_) | DisposalVerdict::Sweep => reclamation.collect_disposed(database).await,
        }
    }

    async fn retire_plan(
        &self, reclamation: &Reclamation<'_>, ended: EndedDatabase, plan: rtdb_reclaim::FinalRetirementPlan,
    ) -> Result<DisposalProgress> {
        let database = ended.database();
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let log_end = ended.ending();
        reclamation.record_disposal(plan.database, log_end, plan.include_root_objects).await?;
        if let Some(parent) = plan.parent_for_tombstone {
            records.write_tombstone(plan.database, parent, log_end).await?;
            reclamation.collect_disposed(database).await
        } else {
            reclamation.disposal_progress(database).await
        }
    }

    async fn await_disposal(
        &self, reclamation: &Reclamation<'_>, inquiry: &UnreadInquiry, finding: Option<Finding>, reason: AwaitReason,
    ) -> Result<DisposalProgress> {
        let database = inquiry.ended.database();
        match reason {
            AwaitReason::RetentionHeld { .. } => {
                Err(Anomaly::from_code(
                    crate::errors::DISPOSAL_RETAINED,
                    "The database's terminal retention hold has not expired",
                ))
            }
            AwaitReason::UncertifiedCoverage => Err(self.keeps_uncertified(database, wait_of(finding, true))),
            AwaitReason::HoldInstanceStands => {
                self.settle_hold_instances(inquiry).await?;
                reclamation.disposal_progress(database).await
            }
            AwaitReason::LineageHoldsRemain | AwaitReason::SuccessorUnrooted { .. } => reclamation.disposal_progress(database).await,
        }
    }

    async fn settle_hold_instances(&self, inquiry: &UnreadInquiry) -> Result<()> {
        let database = inquiry.ended.database();
        // Without a closed mark nothing ever settles the instance. With one, the record of the
        // database's legal holds failed, and then only the custodian's decision writes that anew. This verdict says nothing about that decision, so it is asked here, also for a
        // hold that was handed over just now.
        let store = self.storage.store().as_ref();
        match &inquiry.mark {
            Some(mark) => {
                let family = birth_records::lineage_of(store, database).await?;
                let settled = mark.settle_instances(store, family).await.map_err(|error| {
                    let terminal = error.fate().turn() == Turn::Stop;
                    (error, terminal)
                });
                collector_w50_step::review_holds(settled)?;
                self.release_holds(inquiry).await?;
            }
            None => super::erasure::ErasureIncident::DisposalWaits { database, wait: UnreadWait::HoldInstance }.raise(self.storage.incidents()),
        }
        Ok(())
    }

    /// Tells an operator why a drop with an uncertified range stays, and refuses the pass.
    fn keeps_uncertified(&self, database: Uuid, wait: Option<UnreadWait>) -> Anomaly {
        let reason = wait.as_ref().map_or_else(String::new, |wait| format!(". {wait}"));
        tracing::warn!(%database, %reason, "A dropped database's generations are not all certified; it is kept");
        if let Some(wait) = wait {
            super::erasure::ErasureIncident::DisposalWaits { database, wait }.raise(self.storage.incidents());
        }
        Anomaly::from_code(rtdb_gc::errors::UNCERTIFIED_COVERAGE,
            format!("The database's generation range is not certified for disposal{reason}"))
    }

    /// Releases the legal holds that the ended database left, if the custodian's decision covers them. False where one waits without
    /// such a decision, which an operator is told of, or where the record changed meanwhile. The next pass asks again.
    async fn release_holds(&self, inquiry: &UnreadInquiry) -> Result<bool> {
        let (store, database) = (self.storage.store().as_ref(), inquiry.ended.database());
        let seen = UnconfirmedHolds::seen(store, database).await?;
        if seen.is_final() { return Ok(true); }
        let ruling = disposal_evidence::hold_ruling(store, inquiry).await?;
        let waits = seen.waits();
        let release = HoldRelease::decide(seen, ruling);
        if collector_step::needs_custodian(release.is_some(), waits) {
            super::erasure::ErasureIncident::DisposalWaits { database, wait: UnreadWait::HoldRelease }.raise(self.storage.incidents());
            return Ok(false);
        }
        match release {
            Some(release) => UnconfirmedHolds::decide(store, release).await,
            None => Ok(true),
        }
    }

    /// Destroys what the cut-off writer of the disposed `database` stored after the last sweep. `None` until its last write
    /// can no longer land, and while an object is left whose key nobody can name, which an operator is told of.
    pub(super) async fn clear_late_writes(
        &self, database: Uuid, settled: &DisposalSettled, now: Observation,
    ) -> Result<Option<()>> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        match records.destroy_late_writes(database, settled, now).await? {
            LateWrites::Destroyed => Ok(Some(())),
            LateWrites::Awaited => Ok(None),
            LateWrites::Damaged(objects) => {
                for object in objects {
                    super::erasure::ErasureIncident::ObjectUnsettled { database, object }.raise(self.storage.incidents());
                }
                Ok(None)
            }
        }
    }



    /// Closes the masking mark of the ended database and removes the fence instances it issued, which nobody else will. The
    /// erase that the log may still owe is published before that, or its relatives are flagged ([`Self::admit_close`]).
    /// Refused in a process that opened the storage without masking marks, because it could judge nothing. A dropped database
    /// was born, and so was a fork whose register names its parent, because the birth record is written before either. Without
    /// that record the database stays: nobody could name the family whose instances, leases and key end with it.
    /// Its own erase is settled before that. A disposal that was admitted goes on, because its sweep may have taken the record.
    /// `None` where the
    /// ledger shows that the mark was lost, or for an ending that never wrote: then an instance, if any, keeps the database, and so does an uncertified range.
    pub(super) async fn settle_issuer(
        &self, ended: EndedDatabase, order: &DropOrder<'_>,
    ) -> Result<Option<ClosedMark>> {
        if ended.ending() == DisposalEnd::Unborn { return Ok(None); }
        let Some(marks) = self.storage.masking_marks() else { return Err(self.keeps_open(ended.database(), UnreadWait::MaskingMark)) };
        let mark = self.closed_mark(marks, ended, order).await?;
        self.settle_birth(ended, mark.as_ref()).await?;
        Ok(mark)
    }

    async fn settle_birth(&self, ended: EndedDatabase, mark: Option<&ClosedMark>) -> Result<()> {
        let store = self.storage.store().as_ref();
        if !birth_records::has_birth(store, ended.database()).await? {
            self.require_birth_admission(ended).await?;
        } else if let Some(mark) = mark {
            super::owed_erase::settle_slot(&self.storage, ended.database(), mark, birth_records::lineage_of(store, ended.database()).await?).await?;
        }
        Ok(())
    }

    async fn fork_admission(&self, ended: EndedDatabase) -> Result<Option<bool>> {
        let store = self.storage.store().as_ref();
        let fork = if matches!(ended.ending(), DisposalEnd::Dropped { .. }) {
            None
        } else {
            Some(lineage::lineage(store, ended.database()).await?.birth_admitted())
        };
        Ok(fork)
    }

    async fn require_birth_admission(&self, ended: EndedDatabase) -> Result<()> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let fork = self.fork_admission(ended).await?;
        let disposal = if collector_step::needs_admission(fork) {
            Some(records.disposal_admitted(ended.database()).await?)
        } else {
            None
        };
        if !collector_step::may_lack_birth(fork, disposal) {
            return Err(self.keeps_open(ended.database(), UnreadWait::Birth));
        }
        Ok(())
    }

    /// The closed mark of the ended database, which an open one becomes here. `None` where it was lost.
    async fn closed_mark(
        &self, marks: &MaskingMarks, ended: EndedDatabase, order: &DropOrder<'_>,
    ) -> Result<Option<ClosedMark>> {
        let store = self.storage.store().as_ref();
        Ok(match self.storage.told_of_ledger(ended.database(), marks.standing(store, ended).await)? {
            MarkStanding::Closed(mark) => Some(mark),
            MarkStanding::Open(mark) => {
                let admission = self.admit_close(marks, ended, order, mark.erase, false).await?;
                Some(self.close_mark(marks, ended, admission).await?)
            }
            MarkStanding::Lost => {
                // An admitted disposal was judged before its admission, and its sweep may have taken the evidence.
                if !CollectionRecords::new(store).disposal_admitted(ended.database()).await? {
                    self.admit_close(marks, ended, order, None, true).await?;
                }
                None
            }
        })
    }

    async fn close_mark(&self, marks: &MaskingMarks, ended: EndedDatabase, admission: MarkCloseAdmission) -> Result<ClosedMark> {
        if !collector_step::same_database(admission.database().as_u128(), ended.database().as_u128()) {
            return Err(Anomaly::from_code(rtdb_log::errors::NOT_ENDED, "The admitted close names another database"));
        }
        // The End of a drop is a commit of its own log, so every hold that somebody was told of stands in it, and the drop's order
        // decides about them. Only where a part of the log is lost for good nobody can say so.
        let store = self.storage.store().as_ref();
        let told = owed_erase::of(store, ended.database()).await?.is_some_and(|record| !record.unreadable.is_empty());
        UnconfirmedHolds::open(store, ended.database(), told).await?;
        self.storage.told_of_ledger(ended.database(), marks.close(store, ended).await)
    }

    /// Raises [`ErasureIncident::LostRegionHeld`](super::erasure::ErasureIncident::LostRegionHeld) for the dropped
    /// `database` while a region its family was imported from has no recorded destruction. Its disposal here does not wait
    /// for that, and destroys nothing there. A pass that cannot read the regions fails and is repeated.
    pub(super) async fn name_lost_regions(&self, database: Uuid) -> Result<()> {
        let store = self.storage.store().as_ref();
        if !birth_records::has_birth(store, database).await? { return Ok(()); }
        let regions = crate::settlement::lost_regions::LostRegions::read(store, database).await?.outstanding;
        if collector_step::is_outstanding(regions.len()) {
            super::erasure::ErasureIncident::LostRegionHeld { database, erase: None, regions }.raise(self.storage.incidents());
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

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn retained_disposal_until_for_test(&self, ended: EndedDatabase) -> Option<Timestamp> {
        self.retained_disposal_until(ended).await
    }
}

fn found(finding: Option<&Finding>) -> Found {
    match finding {
        Some(Finding::Waits(_)) => Found::Wait,
        Some(Finding::Incident(_)) => Found::Incident,
        None => Found::Nothing,
    }
}

/// The wait that a finding over an uncertified range stands for. `awaits` says that the verdict was to wait.
fn wait_of(finding: Option<Finding>, awaits: bool) -> Option<UnreadWait> {
    match (collector_step::wait_told(found(finding.as_ref()), awaits), finding) {
        (WaitTold::Found, Some(Finding::Waits(wait))) => Some(wait),
        (WaitTold::PendingBirth, _) => Some(UnreadWait::PendingBirth),
        (WaitTold::Found | WaitTold::Unknown, _) => None,
    }
}
