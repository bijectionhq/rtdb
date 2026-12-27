//! Does what the writer of the database in memory leaves to do beside its commits: erasure, collection, compaction and expiry.

use std::{collections::BTreeSet, panic::AssertUnwindSafe, sync::Arc, time::Duration};

use futures::FutureExt as _;
use logkeeper_contract::SegmentId;
use rtdb_erase_ledger::erase_ledger;
use rtdb_erasure::{
    ArchiveVisit, Collector, Drive, FramesHeld, HistoryWriter, ImagesHeld, Standing, progress::{EraseProgress, EraseProgressRecords},
};
use rtdb_recovery_proof::replaced::ReplacedRegion;
use rtdb_log::{DatabaseLog, KeeperTime, SegmentKeyState, log_error};
use rtdb_maintenance::jobs::{PlanningTurns, ReceiptWork};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_domain::typed_tables::IndexStageExpiry;
use rtdb_typed_model::submit::{Evidence, Refusal, WindowSide};
use rtdb_keys::keyrings::PublicationKeys;
use rtdb_unit_store::publication::UploadTag;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::Iid, timestamp::Timestamp};
use rtdb_fold_persisted::obligations::DueReporter as _;
use rtdb_writer::writer::ReceiptWitness;
use rtdb_history::attachment::due::{AfterErase, AfterErasePurpose};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{dues::{Dues, Duty, Invitation, NOW}, seat::{Held, Seated}, storage::Storage};

/// How soon a duty comes again that found its work unfinished, and that failed once.
const SOON: Duration = Duration::from_secs(1);
/// The longest wait of a duty that keeps failing, and the wait of one whose time has not come.
const LATER: Duration = Duration::from_secs(10 * 60);
const ARCHIVE_AGAIN: Duration = Duration::from_secs(60 * 60);
/// How often a lost region that still holds erased rows is told again.
const REMINDER: i64 = 24 * 60 * 60 * 1_000_000;

/// What a run leaves of its duty.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Left {
    Nothing,
    /// The duty is due again at this time of the wall clock.
    At(i64),
}

type Surfaces = (Standing<FramesHeld>, Standing<ImagesHeld>, Standing<Vec<ReplacedRegion>>);

/// Active: runs the duties that are due, one after the other.
pub(super) struct DutyRunner {
    storage: Arc<Storage>,
    dues: Arc<Dues>,
    held: Arc<Held>,
    turns: PlanningTurns,
}

/// The wait after `failures` runs in a row that failed: it doubles from [`SOON`] up to [`LATER`].
fn backoff(failures: u32) -> Duration { SOON.saturating_mul(1 << failures.min(16)).min(LATER) }

impl DutyRunner {
    pub(super) fn new(storage: Arc<Storage>, dues: Arc<Dues>, held: Arc<Held>) -> Self {
        Self { storage, dues, held, turns: PlanningTurns::default() }
    }

    pub(super) async fn run(&self, stop: &CancellationToken) {
        loop {
            let Some(invitation) = self.dues.take() else {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => return,
                    () = self.dues.changed() => {}
                    () = self.storage.monotonic.sleep(self.dues.wait()) => {}
                }
                continue;
            };
            let Invitation { duty, failures, .. } = invitation;
            let ran = tokio::select! {
                biased;
                () = stop.cancelled() => return,
                // A duty that panics must not end the others, and its next run reads everything again.
                ran = AssertUnwindSafe(self.perform(&duty)).catch_unwind() => ran,
            };
            self.dues.ran(&duty);
            let failure = match ran {
                Ok(Ok(Left::Nothing)) => continue,
                Ok(Ok(Left::At(at))) => { self.dues.arm(duty, at); continue; }
                Ok(Err(error)) => error.code.name,
                Err(_) => "panic",
            };
            tracing::warn!(?duty, code = failure, failures, "A duty of the database in memory failed; it is retried");
            let at = self.dues.after(backoff(failures));
            self.dues.invite(Invitation { at, failures: failures.saturating_add(1), duty });
        }
    }

    fn database(&self) -> Uuid { self.storage.database }

    fn log(&self) -> DatabaseLog { self.storage.pool.database(self.database()) }

    fn soon(&self) -> Left { Left::At(self.dues.after(SOON)) }

    fn later(&self) -> Left { Left::At(self.dues.after(LATER)) }

    async fn perform(&self, duty: &Duty) -> Result<Left> {
        match duty {
            Duty::Erase => self.erase().await,
            Duty::Collect => self.collect().await,
            Duty::Pass => self.pass().await,
            Duty::FinishErase => Ok(if self.held.seated()?.writer.finish_erases().await? { Left::Nothing } else { self.soon() }),
            Duty::RowExpiry => {
                let status = self.held.seated()?.writer.status();
                Ok(status.expiry_invitation.fired(status.row_expiry_due, self.dues.now()).map_or(Left::Nothing, Left::At))
            }
            Duty::HoldClose => self.held.seated()?.writer.settle_left_family_hold().await.map(|()| Left::Nothing),
            Duty::IndexStage(expiry) => self.expire_index_stage(expiry).await,
            Duty::AfterErase(AfterErase { position, database, purpose }) => match purpose {
                AfterErasePurpose::ReviewArchive { turn } => self.review_archive(*position, *turn).await,
                AfterErasePurpose::RouterRetirement => self.retire_routers(*position).await,
                AfterErasePurpose::DestroyFrames { member, .. } => self.destroy_frames(*position, *member).await,
                AfterErasePurpose::RewriteCondemned { .. } => Err(Anomaly::from_code(
                    rtdb_fold_persisted::obligations::errors::DUE_EXECUTOR, format!("{database} has no fork that reads inherited files"),
                )),
            },
        }
    }

    /// Passes `done` on. Where a root does not open, it first asks the collection to replace it.
    async fn arming_damaged<T>(&self, done: Result<T>) -> Result<T> {
        if let Err(error) = &done && error.code == rtdb_erasure::errors::ROOT_DAMAGED {
            match self.storage.collection.damaged_members(&self.storage.opener.domain_floor(), self.database()).await {
                Ok(damaged) if damaged.is_empty() => {}
                Ok(_) => self.dues.arm(Duty::Collect, NOW),
                Err(error) => tracing::warn!(code = %error.code.name, "A damaged root was not looked for; the next run does it"),
            }
        }
        done
    }

    async fn erase(&self) -> Result<Left> {
        let time = KeeperTime::new(&self.log());
        let collector = self.storage.collection.erase_collector(&self.storage.opener.domain_floor(), &time);
        let erased = collector.run_erasures(self.database()).await.map(|outcomes| outcomes.values().all(|outcome| !outcome.unsearched));
        Ok(if self.arming_damaged(erased).await? { Left::Nothing } else { self.later() })
    }

    async fn collect(&self) -> Result<Left> {
        let Storage { pool, opener, collection, .. } = self.storage.as_ref();
        // Refused keepers do not hold the collection back.
        let woken = pool.wake_retirements(self.database());
        let collected = collection.collect_parked(&opener.domain_floor(), pool, self.database()).await;
        let collected = self.arming_damaged(collected).await?;
        woken?;
        if collected.pending > 0 {
            self.follow_collection().await?;
            return Ok(self.later());
        }
        Ok(match collected.revisit {
            None => Left::Nothing,
            Some(at) if at.0 <= self.dues.now() => self.later(),
            Some(at) => Left::At(at.0),
        })
    }

    /// Has the writer do what the collection waits for.
    async fn follow_collection(&self) -> Result<()> {
        let Storage { opener, collection, dispatcher, .. } = self.storage.as_ref();
        let log = self.log();
        let head = log.head().await.map_err(log_error)?;
        for id in CollectionRecords::new(opener.store().as_ref()).retired_key_leases(self.database()).await?.pending_segments {
            if matches!(log.segment_key_state(&log.db, SegmentId(id.as_u128())).await, SegmentKeyState::Live) {
                self.dues.arm(Duty::Pass, NOW);
                break;
            }
        }
        let needed = collection.history_writer_needed(&opener.domain_floor(), &log, &head, opener.destroyed_stores()).await?;
        if matches!(needed, HistoryWriter::NotNeeded) { return Ok(()); }
        let seated = self.held.seated()?;
        seated.writer.flush().await?;
        match needed {
            HistoryWriter::NotNeeded => Ok(()),
            HistoryWriter::ReplaceRoot(root) => seated.writer.replace_damaged_root(root).await,
            HistoryWriter::Prune => {
                dispatcher.prune_history(self.database(), seated.writer.as_ref(), &seated.jobs).await?;
                seated.writer.reclaim_keys().await
            }
        }
    }

    async fn pass(&self) -> Result<Left> {
        let Storage { pool, opener, dispatcher, .. } = self.storage.as_ref();
        let seated = self.held.seated()?;
        if !CollectionRecords::new(opener.store().as_ref()).retired_key_leases(self.database()).await?.pending_segments.is_empty() {
            self.dues.arm(Duty::Collect, NOW);
        }
        pool.wake_retirements(self.database())?;
        seated.writer.apply_lineage_masks().await?;
        seated.writer.flush().await?;
        // A pass that failed does not hold the receipts back. Its error ends the run after them.
        let passed = dispatcher.pass(self.database(), seated.writer.as_ref(), &self.turns, &seated.jobs).await;
        let work = match seated.writer.job_root().await? {
            Some(root) => dispatcher.domain_jobs().receipt_work(self.database(), root).await?,
            None => Some(ReceiptWork::default()),
        };
        let left = match work {
            None => self.soon(),
            Some(work) => {
                let next = self.advance_receipts(&seated, work.next_witness).await?;
                if work.rewrite_pending || !matches!(passed, Ok(false)) { self.later() } else { next }
            }
        };
        passed.map(|_| left)
    }

    /// Has the writer pass the end of the oldest retry horizon, once it is reached.
    async fn advance_receipts(&self, seated: &Seated, next: Option<Timestamp>) -> Result<Left> {
        let Some(next) = next else { return Ok(Left::Nothing) };
        Ok(match seated.writer.advance_receipt_witness(next).await? {
            ReceiptWitness::NotDue => Left::At(next.0.max(self.dues.after(SOON))),
            ReceiptWitness::Advanced(_) | ReceiptWitness::RetrySoon => self.later(),
        })
    }

    async fn expire_index_stage(&self, expiry: &IndexStageExpiry) -> Result<Left> {
        let seated = self.held.seated()?;
        let receipt = seated.writer.expire_index_stage(expiry.clone()).await?;
        match receipt.adapter {
            Some(Evidence::Applied { .. } | Evidence::Validated { .. }) => {
                seated.writer.flush().await?;
                let table = expiry.table.table_ref();
                let owed = self.storage.dispatcher.retire_index_stage(self.database(), seated.writer.as_ref(), &table, &seated.jobs).await?;
                Ok(if owed || seated.jobs.is_cancelled() { self.soon() } else { Left::Nothing })
            }
            Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))) => Ok(self.soon()),
            other => Err(Anomaly::from_code(
                rtdb_index::errors::STAGED_INDEX_UNCOVERED, format!("The expiry of an index stage answered {other:?}"),
            )),
        }
    }

    async fn review_archive(&self, position: u64, turn: u64) -> Result<Left> {
        let Storage { opener, collection, .. } = self.storage.as_ref();
        let collector = collection.erase_collector(&opener.domain_floor(), &KeeperTime::new(&self.log()));
        match collector.resume_archive(self.database(), position, turn).await? {
            ArchiveVisit::Done => Ok(Left::Nothing),
            ArchiveVisit::Pending => {
                self.dues.arm_erase_collection(self.database()).await?;
                Ok(self.later())
            }
            ArchiveVisit::Reviewed => {
                let settled = rtdb_erase_ledger::settled::frontier(opener.store().as_ref(), opener.domain_name(), self.database()).await?;
                if settled.is_none_or(|settled| settled.through < position) {
                    self.dues.arm_erase_collection(self.database()).await?;
                }
                Ok(Left::At(self.dues.after(ARCHIVE_AGAIN)))
            }
        }
    }

    /// Records that the router models which the erase at `position` names are retired. An erased model must not route again.
    async fn retire_routers(&self, position: u64) -> Result<Left> {
        let Some(models) = self.unretired_routers(position).await? else { return Ok(Left::Nothing) };
        let opener = &self.storage.opener;
        let seated = self.held.seated()?;
        let head = seated.writer.confirmed_head().await?;
        let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), head.meta.lineage_id()));
        let tag = UploadTag::erase_job(Arc::clone(opener.store()), self.database(), position);
        let marking = opener.units().sealing(Arc::clone(&keys), tag);
        let progress = EraseProgressRecords::new(&marking, opener.domain_name());
        let retired = seated.writer.retire_erased_routers(Version(position), models).await?;
        if !retired.is_empty() {
            // Read after the commit, so that the retirement is dated no earlier than it happened.
            let at_micros = KeeperTime::new(&self.log()).witness().await?.upper().0;
            for retirement in retired {
                progress.write(self.database(), position, &EraseProgress::RouterRetired { retirement, at_micros }).await?;
            }
        }
        keys.publish().await?;
        match self.unretired_routers(position).await? { None => Ok(Left::Nothing), Some(_) => Err(routers_pending()) }
    }

    /// The router models of the erase at `position`, unless their retirement is recorded or the erase was settled in whole.
    /// It refuses until the erase covers this database.
    async fn unretired_routers(&self, position: u64) -> Result<Option<BTreeSet<Iid>>> {
        let (store, domain) = (self.storage.opener.store().as_ref(), self.storage.opener.domain_name());
        let entry = match erase_ledger::written_entry(store, domain, self.database(), position).await {
            Ok(entry) => entry.ok_or_else(routers_pending)?,
            Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => return Ok(None),
            Err(error) => return Err(error),
        };
        let evidence = EraseProgressRecords::new(store, domain).evidence(self.database(), position).await?;
        let table = rtdb_index::generation::router_models_table();
        let models: BTreeSet<Iid> = if entry.tables.iter().any(|(named, _)| *named == table) {
            let (_, subjects) = erase_ledger::subjects(store, domain, self.database(), position).await?;
            subjects.reach(&table).unwrap_or_default().into_keys().collect()
        } else {
            BTreeSet::new()
        };
        if evidence.retired_routers(*self.database().as_bytes(), Version(position), models.iter().copied()).is_some() { return Ok(None); }
        let covered = evidence.covered.contains_key(&self.database()) && evidence.landings_judged() && evidence.recovery_settled();
        if covered { Ok(Some(models)) } else { Err(routers_pending()) }
    }

    /// Follows the erase at `position` until no log frame and no image of `member` holds its rows, and raises an incident where
    /// one still does near the legal bound.
    async fn destroy_frames(&self, position: u64, member: Uuid) -> Result<Left> {
        if member != self.database() {
            return Err(Anomaly::from_code(rtdb_fold_persisted::obligations::errors::DUE_EXECUTOR, format!("{member} is no database of this process")));
        }
        let log = self.log();
        let storage = self.storage.collection.erasure_for(&self.storage.opener.domain_floor());
        let collector = Collector::over(&storage, KeeperTime::new(&log));
        let reviewed = self.review_surfaces(&collector, &log, position).await;
        let (frames, images, regions) = self.arming_damaged(reviewed).await?;
        let reviews = [review_of(&frames), review_of(&images), review_of(&regions)];
        let Some((review, late)) = reviews.into_iter().flatten().reduce(|left, right| (left.0.min(right.0), left.1 || right.1)) else {
            return Ok(Left::Nothing);
        };
        if late { return self.destroy_late(&collector, &log, position, &frames, &images).await; }
        // A quiet writer publishes past a lapsed turn only when it is asked, and its root names the keys of the turn until then.
        let lapsed = matches!(images, Standing::Owed { held: ImagesHeld::Turns { current: true }, .. });
        let drive = drive_of(&frames).max(drive_of(&images));
        if lapsed || drive != Drive::Waits {
            let erase = (drive != Drive::Pressing).then_some(position);
            if let Err(error) = self.drive_frames(&collector, erase).await {
                tracing::warn!(position, code = %error.code.name, "What the database owes an erase did not finish; the next review retries it");
            }
        }
        Ok(Left::At(review.0.max(self.dues.after(SOON))))
    }

    /// The bound is near: everything is tried, and what still holds the erase is raised.
    async fn destroy_late(
        &self, collector: &Collector, log: &DatabaseLog, position: u64, frames: &Standing<FramesHeld>, images: &Standing<ImagesHeld>,
    ) -> Result<Left> {
        let settled = matches!((frames, images), (Standing::Settled, Standing::Settled));
        let driven = if settled { Ok(()) } else { self.drive_frames(collector, None).await };
        let code = driven.err().map(|error| error.code.name.to_owned());
        let (frames, images, regions) = self.review_surfaces(collector, log, position).await?;
        let database = self.database();
        let mut held_late = None;
        if let Standing::Owed { held, erase_by, .. } = frames {
            held_late = Some(collector.raise_frames_held(database, position, database, erase_by, held, code.clone()).await);
        }
        if let Standing::Owed { held, erase_by, .. } = images {
            let error = collector.raise_images_held(database, position, database, erase_by, held, code).await;
            held_late = held_late.or(Some(error));
        }
        let lost = match regions {
            Standing::Owed { held, erase_by, .. } => { collector.raise_lost_regions(database, position, erase_by, held); true }
            Standing::Settled => false,
        };
        match held_late {
            Some(error) => Err(error),
            None if lost => Ok(Left::At(KeeperTime::new(log).witness().await?.lower().0.saturating_add(REMINDER))),
            None => Ok(Left::Nothing),
        }
    }

    async fn review_surfaces(&self, collector: &Collector, log: &DatabaseLog, position: u64) -> Result<Surfaces> {
        let database = self.database();
        let (frames, images, regions) = futures::join!(
            collector.review_frames(log, database, position),
            collector.review_images(log, database, position),
            collector.review_lost_regions(database, position),
        );
        collector.paging(database, position, frames.and_then(|frames| Ok((frames, images?, regions?)))).await
    }

    /// Collects, and then has the writer publish what the one erase at `erase` still misses, or anything without one.
    async fn drive_frames(&self, collector: &Collector, erase: Option<u64>) -> Result<()> {
        // The writer's own work does not wait for a recovery point that misses an object.
        let held_back = match self.collect().await {
            Ok(_) => Ok(()),
            Err(error) if error.code == rtdb_erasure::errors::RECOVERY_POINT_INCOMPLETE => Err(error),
            Err(error) => return Err(error),
        };
        let database = self.database();
        let writer_helps = match erase {
            None => true,
            Some(position) => collector.awaits_writer(database, position, database).await?
                || collector.owes_puncture_record(database, position, database).await?,
        };
        if writer_helps { self.dues.arm(Duty::Pass, NOW); }
        held_back
    }
}

fn routers_pending() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The erase still needs its router retirements committed")
}

fn review_of<H>(standing: &Standing<H>) -> Option<(Timestamp, bool)> {
    match standing { Standing::Settled => None, Standing::Owed { review, late, .. } => Some((*review, *late)) }
}

fn drive_of<H>(standing: &Standing<H>) -> Drive {
    match standing { Standing::Settled => Drive::Waits, Standing::Owed { drive, .. } => *drive }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failing_duty_backs_off_to_the_longest_wait() {
        assert_eq!(backoff(0), SOON);
        assert_eq!(backoff(3), Duration::from_secs(8));
        assert_eq!(backoff(10), LATER);
        assert_eq!(backoff(u32::MAX), LATER);
    }
}
