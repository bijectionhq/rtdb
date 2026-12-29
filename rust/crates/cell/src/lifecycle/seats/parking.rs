//! Parks a writer: its log takes a root at its end, and the record takes that end.

use std::convert::Infallible;

use super::*;
use super::park_run::{self, Act, Told, Unfinished};
use super::evidence::EndRecord;

use rtdb_cell_registers::records::{ParkedEnd, Recorded, StandingRecord};
use rtdb_cell_registers::standing::EvidenceDigest;
use rtdb_effects::plan::drive;
use rtdb_reclaim::kernel_step::{SuspendWriter, suspend_writer_step};
use rtdb_store::register::Tagged;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parking_step;

pub(super) use parking_step::is_of_end;
use parking_step::{Transient, arms_pass, transient_end};

/// How often the record of a parked log is written again while only other facts of the database change.
const RECORD_ATTEMPTS: u32 = 4;

/// Where a park left the database: its version, the end of its log, and the epoch of the writer that parked it.
#[derive(Clone, Copy, Debug)]
pub(in crate::lifecycle) struct ParkedAt {
    pub(in crate::lifecycle) version: u64,
    pub(in crate::lifecycle) lsn: u64,
    pub(in crate::lifecycle) writer_epoch: u64,
}

impl ParkedAt {
    pub(in crate::lifecycle) fn sealed(self) -> SealOutcome {
        SealOutcome::Sealed { version: self.version, lsn: self.lsn, writer_epoch: self.writer_epoch }
    }
}

/// A writer that may park, and the record that this was judged on.
struct Ready {
    seat: Arc<Seat>,
    epoch: u64,
    purpose: ParkPurpose,
    judged: Tagged<StandingRecord>,
}

/// A parked root, and the packet at the end of the log that it is parked at.
pub struct ParkImage<'a> {
    pub database: uuid::Uuid,
    pub root: &'a RootRef,
    /// The digest of the bytes that the log is parked on.
    pub digest: [u8; 32],
    pub packet: &'a CommittedPacket,
}

/// Certifies the recovery image of a parked database, so that the loss of its region brings all of it back.
#[async_trait::async_trait]
pub trait CertifyPark: Send + Sync {
    async fn certify(&self, image: ParkImage<'_>) -> Result<()>;
}

/// The log that the writer of `ready` parked.
struct CutLog {
    ready: Ready,
    parked: rtdb_writer::ColdParked,
}

/// A parked log whose end is on record.
struct OnRecord {
    at: ParkedAt,
    due: DueSet,
    arms_pass: bool,
    owes_maintenance: bool,
}

type ParkAct = Act<Ready, CutLog, OnRecord>;
type ParkTold = Told<Ready, CutLog, OnRecord, Anomaly>;

/// The record that a park asks for: the end of its log, and the standing that goes with it where that changes.
struct Ending {
    epoch: WriterEpoch,
    end: ParkedEnd,
    next: Option<Standing>,
}

/// What changes beside the seat when the end is recorded.
/// A suspension or erase carries the frame evidence across retries, but each attempt uses its own successor revision.
enum ParkChange<'a> {
    Idle,
    Restore(&'a Standing),
    Suspend { standing: &'a Standing, identity: &'a SuspensionId, record: EndRecord, sealed: Option<EvidenceDigest> },
    Erase { standing: &'a Standing, writer_epoch: u64, record: EndRecord, non_erase_at: Option<u64> },
}

impl Ending {
    /// Whether `now` says it, whoever wrote it.
    fn stands(&self, now: &StandingRecord) -> Result<bool> {
        Ok(parking_step::end_recorded(now.seat().is_some(), now.parked_at(Lsn(self.end.through)) == Some(&self.end))
            && match &self.next {
                Some(next) => now.standing()? == *next,
                None => true,
            })
    }
}

impl Seats {
    /// Parks the database that this node writes. Its writer cuts a root at the end of its log and parks the log there, the record
    /// takes the end with its receipt, and the seat is given up. A writer that refused before it sent anything goes on, and the park
    /// can be asked for again. After any later failure the log may be parked, and whoever acts next reads that from the log.
    pub(in crate::lifecycle) async fn park(&self, db: Db) -> Result<ParkedAt> {
        self.park_for(db, ParkPurpose::Idle).await
    }

    /// [`Self::park`] of the writer and standing that were selected at `expected_version`.
    pub(in crate::lifecycle) async fn park_selected(&self, db: Db, expected_version: u64, standing: &Standing) -> Result<ParkedAt> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        observed.record.value.require_not_moving()?;
        let here = matches!(decide::place(&observed, &self.me), Some(Place::Here));
        if !parking_step::selected_here(here, observed.version(), expected_version, observed.standing == *standing) {
            return Err(head_moved(db, "the writer or standing selected for the park changed"));
        }
        self.park(db).await
    }

    /// Suspends the database as it is now under `identity`, whichever writer parked it last. The identity names the epoch that the
    /// caller knew ([`suspend_writer_step`]). A writer that is held parks under the suspension. A parked log keeps its end and
    /// takes the suspension by one write, so a wake either loses to it or changes the record, and then this is refused.
    pub(in crate::lifecycle) async fn park_suspended(&self, db: Db, expected_version: u64, identity: SuspensionId) -> Result<ParkedAt> {
        let before = self.observe(db).await?.ok_or_else(no_head)?;
        before.record.value.require_not_moving()?;
        if !parking_step::suspension_selected(before.version(), expected_version, identity.database_id == db.0) {
            return Err(head_moved(db, "the database to suspend has changed"));
        }
        self.require_suspendable_writer(&before, &identity)?;
        match before.log {
            LogPlace::Parked { through, .. } => self.suspend_parked(&before, through, identity).await,
            LogPlace::Writing(_) => {
                let purpose = ParkPurpose::Suspend { identity, writer_epoch: before.writer_epoch(), standing: before.standing };
                self.park_for(db, purpose).await
            }
            LogPlace::Over { .. } | LogPlace::Returning | LogPlace::Absent => Err(head_moved(db, "this pool has no log of it to park")),
        }
    }

    /// Refuses a suspension of `identity` that does not freeze the database, or one that does not serve.
    fn require_suspendable_writer(&self, before: &Observed, identity: &SuspensionId) -> Result<()> {
        let db = before.db;
        before.standing.require_unquarantined(db)?;
        let Standing::Live { service: Service::Serving { retired_through, .. }, .. } = &before.standing else {
            return Err(Anomaly::from_code(STANDING_STATE, "The selected writer is not serving"));
        };
        match suspend_writer_step(identity.writer_epoch, before.writer_epoch(), *retired_through) {
            SuspendWriter::Frozen => Ok(()),
            SuspendWriter::Newer => Err(Anomaly::from_code(rtdb_writer::errors::FENCED,
                format!("The suspension of {db} names writer epoch {}, and its last writer is of {}", identity.writer_epoch, before.writer_epoch()))),
            SuspendWriter::Retired => Err(rtdb_writer::retired_suspension(
                db, identity.writer_epoch, before.writer_epoch(), self.pool.as_str(), self.cell.as_str(),
            )),
        }
    }

    async fn suspend_parked(&self, before: &Observed, through: Lsn, identity: SuspensionId) -> Result<ParkedAt> {
        let db = before.db;
        let writer_epoch = before.writer_epoch();
        let sealed = match self.parked_receipt(db, through).await? {
            Some(sealed) => {
                Some(crate::kept_seal::keep(&self.records, &self.cell, db, &ParkedSeal { writer_epoch, sealed }).await?)
            }
            None => None,
        };
        let end = self.parked_record(before, through).await?;
        let mut prior = before.record.clone();
        for _ in 0..RECORD_ATTEMPTS {
            let successor = successor_of(&prior.value)?;
            let cut = self.suspension_cut(through, successor, end, sealed)?;
            let next = before.standing.suspend_at(identity.clone(), cut, sealed)?;
            let Some(version) = self.write_suspension(before, &mut prior, &next, successor).await? else { continue };
            self.arm_suspended_pass(db).await;
            return Ok(ParkedAt { version, lsn: through.0, writer_epoch });
        }
        Err(crate::lifecycle::pool_heads::seal_unsettled(db))
    }

    async fn write_suspension(
        &self, before: &Observed, prior: &mut Tagged<StandingRecord>, next: &Standing, successor: u64,
    ) -> Result<Option<u64>> {
        let sent = own_write(self.records.replace_standing(&self.cell, prior, next),
            |answer| matches!(answer, Ok(CasOutcome::Conflict))).await;
        if matches!(sent, Ok(CasOutcome::Applied(_))) { return Ok(Some(successor)); }
        let now = self.records.read_standing(&self.cell, before.db).await?.ok_or_else(no_head)?;
        let confirmed = parking_step::suspension_readback_step(
            now.value.standing()? == *next, now.value.seats_as(&before.record.value), now.value.revision(),
        ).map_err(|_| head_moved(before.db, "a wake or another order came first"))?;
        if confirmed.is_none() { *prior = now; }
        Ok(confirmed)
    }

    /// The record at the end of the parked log. The writer that parked it stated it, unless it died before.
    pub(super) async fn parked_record(&self, observed: &Observed, through: Lsn) -> Result<EndRecord> {
        let db = observed.db;
        let frame = self.frame_at(db, through).await?;
        let frame_digest = frame.as_ref().map(|frame| -> Result<[u8; 32]> { Ok(rtdb_frame_evidence::stored_frame::StoredFrame::decode(&frame.body)?.opening.header.digest()) }).transpose()?;
        if let Some(end) = observed.parked_end() {
            return Ok(EndRecord { version: end.version, time_micros: end.time_micros, frame_digest });
        }
        let version = match &frame {
            Some(frame) => frame.cut.version(),
            None => self.line_at(observed).await?.ok_or_else(super::evidence::no_receipt)?.version(through)?,
        };
        Ok(EndRecord { version, time_micros: self.cut_time(db, version).await?, frame_digest })
    }

    /// Arms the pass of the suspended `db`, which comes back every hour: it finds the erases that need the writer, and tells an
    /// operator of a suspension that outlasts the history window. It is armed after the record, since a pass that ran before it
    /// would end there, and would wake a parked database under the suspension. A failure does not undo the suspension. The
    /// next park under it arms again.
    pub(super) async fn arm_suspended_pass(&self, db: Db) {
        if let Err(error) = self.arm_maintenance(db).await {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code.name,
                "The pass of a suspended database is not armed, so nobody is told if the suspension outlasts the history window");
        }
    }

    async fn arm_maintenance(&self, db: Db) -> Result<()> {
        let marker = DueMarker::of_db(self.pool.clone(), 0, DueKind::Maintenance, db);
        let due = [crate::maintenance::database_dues::DatabaseDue::new(marker, self.node.as_str())];
        self.registers.arm_database_dues(&self.cell, db, Some(&self.pool), &due).await.map(drop)
    }

    /// Whether the end of the parked `db` can only be stated once a writer opened it. That is so for one born over the history of
    /// another database, whose first writer signs its birth record, and for one whose last writer died before it kept the receipt
    /// of its park. An import starts its log at position zero, so only its version tells it from an empty database.
    pub(in crate::lifecycle) async fn is_unopened(&self, db: Db) -> Result<bool> {
        let Some(observed) = self.observe(db).await? else { return Ok(false) };
        let LogPlace::Parked { through, .. } = observed.log else { return Ok(false) };
        use parking_step::OpeningEvidence;
        match parking_step::opening_evidence(observed.standing.is_ended(), through.0) {
            OpeningEvidence::Closed => Ok(false),
            OpeningEvidence::Receipt => Ok(self.parked_receipt(db, through).await?.is_none()),
            OpeningEvidence::Line => {
                let Some(line) = self.line_at(&observed).await? else { return Ok(false) };
                Ok(line.version(through)? != Version(0))
            }
        }
    }

    /// The [`park_run`] says what comes next, and [`Self::park_act`] carries it out.
    pub(super) async fn park_for(&self, db: Db, purpose: ParkPurpose) -> Result<ParkedAt> {
        let purpose = &purpose;
        let Ok(end) = drive(park_run::begin(), |act| async move {
            Ok::<_, Infallible>(self.park_act(db, purpose, act).await.unwrap_or_else(Told::Failed))
        }).await;
        match end {
            Ok(parked) => Ok(parked.at),
            Err(Unfinished::Failed(error)) => Err(error),
            Err(Unfinished::Unsettled) =>
                Err(Anomaly::from_code(rtdb_cell_registers::errors::SEAT, format!("A step of {db}'s park answered another one"))),
        }
    }

    /// Carries out one act of a park for `purpose`.
    async fn park_act(&self, db: Db, purpose: &ParkPurpose, act: ParkAct) -> Result<ParkTold> {
        Ok(match act {
            Act::Prepare => self.ready_to_park(db, purpose).await?,
            Act::Cut(ready) => match ready.seat.park_cold().await {
                Ok(parked) => Told::Cut(CutLog { ready, parked }),
                Err(why) => Told::Uncut { why, serves: !occupancy(&ready.seat).releases(ready.epoch) },
            },
            Act::Record(cut) => match self.record_end(db, cut).await {
                Ok(recorded) => Told::Recorded(recorded),
                Err(why) => {
                    tracing::warn!(target: "rtdb_multi::cell", %db, code = %why.code.name, "A log is parked and its record does not say so yet");
                    Told::Unrecorded(why)
                }
            },
            Act::Release => {
                self.release(db).await;
                Told::Released
            }
            Act::Report(recorded) => {
                self.report_parked(db, &recorded).await?;
                Told::Reported(recorded)
            }
        })
    }

    /// Reads the database, and whether the writer that is held may park for `asked`.
    async fn ready_to_park(&self, db: Db, asked: &ParkPurpose) -> Result<ParkTold> {
        let seated = self.residency.get(db).and_then(|tenancy| tenancy.held()).ok_or_else(|| not_held(db))?;
        let (idle, transient, epoch) = (matches!(asked, ParkPurpose::Idle), seated.transient_erase(), seated.writer_epoch());
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let held = self.names_tenure(&observed, &seated.seat).map(|serving| serving.holds(epoch));
        if !parking_step::park_tenure_step(held) {
            return Ok(Told::Left(head_moved(db, "the writer that is held lost its tenure before the park")));
        }
        observed.record.value.require_not_moving()?;
        let standing = observed.standing.clone();
        let purpose = match transient_end(idle, transient, observed.is_restored_over_suspension()) {
            Transient::No => asked.clone(),
            Transient::Erase => ParkPurpose::Erase { writer_epoch: epoch, standing },
            Transient::Restored => ParkPurpose::Restored { writer_epoch: epoch, standing },
        };
        if let ParkPurpose::Suspend { writer_epoch, standing, .. } | ParkPurpose::Erase { writer_epoch, standing }
            | ParkPurpose::Restored { writer_epoch, standing } = &purpose
            && !tenure::authorizes(standing_decision(*writer_epoch, standing)?, decision_now(&observed)?)
        {
            return Err(head_moved(db, "the writer or standing changed before the controlled park"));
        }
        Ok(Told::Ready(Ready { seat: seated.seat, epoch, purpose, judged: observed.record }))
    }

    /// Keeps the receipt of the parked end, and records the end with the standing that the park was asked for.
    async fn record_end(&self, db: Db, cut: CutLog) -> Result<OnRecord> {
        let CutLog { ready: Ready { epoch, purpose, judged, .. }, parked } = cut;
        let through = parked.end.through;
        let end = ParkedEnd {
            through: through.0, version: parked.end.version, time_micros: parked.end.time_micros, last_masking: parked.end.last_masking.0,
        };
        let sealed = self.keep_receipt(db, epoch, through, parked.last.as_ref()).await?;
        let change = match &purpose {
            ParkPurpose::Idle => ParkChange::Idle,
            ParkPurpose::Restored { standing, .. } => ParkChange::Restore(standing),
            ParkPurpose::Suspend { identity, standing, .. } => ParkChange::Suspend {
                standing, identity, sealed, record: self.end_frame(db, end).await?,
            },
            ParkPurpose::Erase { writer_epoch, standing } => ParkChange::Erase {
                standing, writer_epoch: *writer_epoch, non_erase_at: parked.non_erase_at, record: self.end_frame(db, end).await?,
            },
        };
        let version = self.commit_park(db, &judged, epoch, end, &change).await?;
        Ok(OnRecord {
            at: ParkedAt { version, lsn: through.0, writer_epoch: epoch },
            due: parked.due,
            arms_pass: arms_pass(matches!(change, ParkChange::Suspend { .. }), matches!(change, ParkChange::Erase { .. })),
            owes_maintenance: parked.owes_maintenance,
        })
    }

    async fn end_frame(&self, db: Db, end: ParkedEnd) -> Result<EndRecord> {
        let frame = self.frame_at(db, Lsn(end.through)).await?;
        let frame_digest = frame.as_ref().map(|frame| -> Result<[u8; 32]> { Ok(rtdb_frame_evidence::stored_frame::StoredFrame::decode(&frame.body)?.opening.header.digest()) }).transpose()?;
        Ok(EndRecord { version: end.version, time_micros: end.time_micros, frame_digest })
    }

    fn park_standing(&self, change: &ParkChange<'_>, through: Lsn, epoch: u64, successor: u64) -> Result<Option<Standing>> {
        match change {
            ParkChange::Idle => Ok(None),
            ParkChange::Restore(standing) => after_restore(standing, epoch),
            ParkChange::Suspend { standing, identity, record, sealed } => {
                let cut = self.suspension_cut(through, successor, *record, *sealed)?;
                standing.suspend_at((*identity).clone(), cut, *sealed).map(Some)
            }
            ParkChange::Erase { standing, writer_epoch, record, non_erase_at } =>
                erased(standing, record.cut(through, successor), *writer_epoch, *non_erase_at).map(Some),
        }
    }

    async fn commit_park(
        &self, db: Db, judged: &Tagged<StandingRecord>, epoch: u64, end: ParkedEnd, change: &ParkChange<'_>,
    ) -> Result<u64> {
        let mut prior = judged.clone();
        for _ in 0..RECORD_ATTEMPTS {
            let successor = successor_of(&prior.value)?;
            let next = self.park_standing(change, Lsn(end.through), epoch, successor)?;
            let ending = Ending { epoch: WriterEpoch(epoch), end, next };
            if self.applied_end(&prior, &ending, change).await { return Ok(successor); }
            let now = self.records.read_standing(&self.cell, db).await?.ok_or_else(no_head)?;
            if ending.stands(&now.value)? { return Ok(now.value.revision()); }
            self.require_park_retry(db, &now.value, &judged.value, epoch, change)?;
            prior = now;
        }
        Err(crate::lifecycle::pool_heads::seal_unsettled(db))
    }

    fn require_park_retry(
        &self, db: Db, now: &StandingRecord, judged: &StandingRecord, epoch: u64, change: &ParkChange<'_>,
    ) -> Result<()> {
        let same_writer = now.seat().is_some_and(|seat| seat.epoch() == epoch);
        if !parking_step::retry_end(same_writer, matches!(change, ParkChange::Idle), now.seats_as(judged)) {
            return Err(head_moved(db, "another writer or standing came before the end of the park"));
        }
        Ok(())
    }

    /// Every other answer, including a lost reply, must be settled by a read.
    async fn applied_end(&self, prior: &Tagged<StandingRecord>, ending: &Ending, change: &ParkChange<'_>) -> bool {
        let sent = if matches!(change, ParkChange::Suspend { .. }) {
            own_write(self.send_end(prior, ending), |answer| matches!(answer, Ok(CasOutcome::Conflict))).await
        } else {
            self.send_end(prior, ending).await
        };
        matches!(sent, Ok(CasOutcome::Applied(_)))
    }

    async fn send_end(&self, prior: &Tagged<StandingRecord>, ending: &Ending) -> Result<CasOutcome> {
        match &ending.next {
            Some(next) => self.records.vacate_standing(&self.cell, prior, ending.epoch, ending.end, next).await,
            None => {
                let written = match self.records.vacate_writer(&self.cell, prior, ending.epoch, ending.end).await? {
                    Recorded::Written(outcome) => Some(outcome),
                    Recorded::Stands => None,
                };
                Ok(parking_step::vacate_result(written, CasOutcome::Conflict))
            }
        }
    }

    /// Reports what a parked database owes. A suspended one also gets the pass that comes back.
    async fn report_parked(&self, db: Db, recorded: &OnRecord) -> Result<()> {
        use parking_step::ParkWork;
        match parking_step::park_work(recorded.arms_pass, recorded.owes_maintenance) {
            ParkWork::Pass => self.arm_suspended_pass(db).await,
            ParkWork::Maintenance => self.arm_maintenance(db).await?,
            ParkWork::Idle => {}
        }
        self.report_due(db, ReportPosition::sealed(recorded.at.writer_epoch, recorded.at.version, Lsn(recorded.at.lsn)), &recorded.due).await?;
        self.certify_parked(db).await;
        Ok(())
    }

    /// Certifies the recovery image of the parked `db`. A failure does not undo the park: the recovery pass finds a parked
    /// database without a certified image, and has it opened and parked again.
    async fn certify_parked(&self, db: Db) {
        let Some(certify) = self.park_recovery.get() else { return };
        if let Err(error) = self.certify_end(db, certify.as_ref()).await {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code.name,
                "A parked database has no certified recovery image until the next recovery pass");
        }
    }

    /// One without a route is not shipped. One whose log has no packet yet has nothing to certify.
    async fn certify_end(&self, db: Db, certify: &dyn CertifyPark) -> Result<()> {
        if self.records.read_route(&self.cell, db).await?.is_none() { return Ok(()); }
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let LogPlace::Parked { through, digest } = observed.log else { return Ok(()) };
        let Some(ColdRoot::Root(root)) = self.checked_restore_root(&observed).await? else { return Ok(()) };
        let Some(packet) = self.packet_of_end(db, through).await? else { return Ok(()) };
        certify.certify(ParkImage { database: db.0, root: &root, digest, packet: &packet }).await
    }
}

fn successor_of(record: &StandingRecord) -> Result<u64> {
    rtdb_storage_encoding::counter::next_u64(record.revision(), rtdb_log::errors::exhausted)
}

/// The standing after a restore that the writer of `epoch` committed, or `None` where it changes nothing. Every epoch before
/// that writer is retired with the suspension that the restore ends.
pub(super) fn after_restore(standing: &Standing, epoch: u64) -> Result<Option<Standing>> {
    standing.after_restore(parking_step::retired_before(epoch))
}

/// The standing after a park that ends an erase under a suspension, which stays with its cut moved past the erase.
fn erased(standing: &Standing, next_cut: SuspensionCut, writer_epoch: u64, non_erase_at: Option<u64>) -> Result<Standing> {
    let Standing::Live { service: Service::Suspended { cut: held, .. }, .. } = standing else {
        return Err(StandingRefusal::InvalidState { expected: "an erase-only suspension" }.into_anomaly());
    };
    standing.step(StandingEvent::EraseWhileSuspended {
        expected_head: ExpectedHead { position: held.head_position, version: held.head_version }, next_cut, writer_epoch, non_erase_at,
    }).map_err(StandingRefusal::into_anomaly)
}
