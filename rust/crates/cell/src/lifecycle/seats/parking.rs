//! Seals a writer cold and retains its exact evidence.

use std::convert::Infallible;

use super::*;
use super::park_run::{self, Act, Told, Unfinished};

use rtdb_effects::plan::drive;
use rtdb_reclaim::kernel_step::{SuspendWriter, suspend_writer_step};
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_value::counter::next_u64;
use rtdb_value::error::{BusyKind, Kind, Retry, UnavailableKind};

use crate::lifecycle::{OwnWrite, pool_heads::only_ends};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parking_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parking_w35_step;

use parking_step::{Certifier, Uncut, certifier, ends_erase, has_batch, is_selected, is_still_cut};
use parking_w35_step::{arms_pass, is_spent, pause_millis};

/// How often a Park seals the root it cut when the head has no version left for another writer.
const LAST_SEAL_ATTEMPTS: u32 = 5;

/// The head a park sealed, and the epoch of the writer that parked it.
pub(in crate::lifecycle) struct ParkedHead {
    pub(in crate::lifecycle) head: Versioned<Head>,
    pub(in crate::lifecycle) writer_epoch: u64,
}

/// A writer that may park, with what was read of its head before it stopped.
struct Ready {
    serving: Arc<Seat>,
    seated_epoch: u64,
    purpose: ParkPurpose,
    certify: Option<Arc<dyn rtdb_writer::CertifyPark>>,
    segment: Option<SegmentRef>,
    /// The head had only its terminal reserve left.
    last: bool,
}

/// The root that a writer cut under its fence.
struct CutRoot {
    ready: Ready,
    parked: rtdb_writer::ColdParked,
}

/// The head that the park of `cut` sealed, with the frame at the end that its writer settled.
struct Parked {
    head: Versioned<Head>,
    settled: Option<SealedFrame>,
    cut: CutRoot,
}

impl ParkedHead {
    pub(in crate::lifecycle) fn sealed(&self) -> SealOutcome {
        SealOutcome::Sealed { version: self.head.version.0, lsn: self.head.value.recorded().0, writer_epoch: self.writer_epoch }
    }
}

impl Seats {
    /// Park of the `Open{me}` head this node holds (`Open{me} → Sealed{R′}`): the writer rolls first when it must
    /// (Logkeeper refuses an expired segment's appends before the tick rolls it), then storage stops, flushes,
    /// fences and cuts a root exact at the recovered end and seals it. Once the `Sealed` head is confirmed the
    /// parker keeps the exact seal of its cut and drops the segment the `Open` head named. The writer is released
    /// after the fence. A recovery refusal before the fence leaves the writer available for a retry, for every
    /// [`ParkPurpose`], and so does a roll of an expired segment that left its writer where it was: as in
    /// [`FencedForMove`](rtdb_writer::FencedForMove), a writer goes on only when no fence was sent.
    /// A failed fence or seal leaves the head `Open{me}` for the next wake to seal onward. At the terminal reserve no wake
    /// fits, so there a seal that failed for a moment is retried with the root already cut before the writer is released.
    pub(in crate::lifecycle) async fn park(&self, db: Db) -> Result<ParkedHead> {
        self.park_for(db, ParkPurpose::Idle).await
    }

    /// A park may advance past annex edits that preserve the selected writer and Standing.
    pub(in crate::lifecycle) async fn park_selected(&self, db: Db, expected: HeadVersion, standing: &Standing) -> Result<ParkedHead> {
        let log = self.log(db);
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        let here = matches!(decide::place(&observed.head, self.me, &self.pool)?, Place::Here);
        if !is_selected(log.holds_pool(&observed.head), here, observed.last_seal.0, expected.0, observed.head.version.0)
            || Standing::read_live(&log, &observed.head).await? != *standing
        {
            return Err(head_moved(db, "the writer or Standing selected for Park changed"));
        }
        self.park(db).await
    }

    /// Suspends the head as it is now under `identity`, whichever writer sealed it last. The identity names the epoch the
    /// caller knew ([`suspend_writer_step`]). A serving head parks under the suspension. A parked one keeps its cut and takes
    /// the suspension by one compare, so a wake either loses to it or moves the head, and then this is refused.
    pub(in crate::lifecycle) async fn park_suspended(&self, db: Db, expected_version: u64, identity: SuspensionId) -> Result<ParkedHead> {
        let log = self.log(db);
        let before = self.observe(db).await?.ok_or_else(no_head)?;
        let standing = self.suspendable(db, &log, &before, expected_version, &identity).await?;
        if matches!(&before.head.value, Head::Sealed { .. }) {
            let writer_epoch = before.writer_epoch.0;
            return Ok(ParkedHead { head: self.suspend_parked(db, &log, &before, identity, standing).await?, writer_epoch });
        }
        self.park_for(db, ParkPurpose::Suspend { identity, writer_epoch: before.writer_epoch.0, standing }).await
    }

    /// The Standing of `before`, if that is still the head to suspend under `identity`.
    async fn suspendable(
        &self, db: Db, log: &DatabaseLog, before: &HeadObservation, expected_version: u64, identity: &SuspensionId,
    ) -> Result<Standing> {
        if before.head.version.0 != expected_version || !log.holds_pool(&before.head) || identity.database_id != db.0 {
            return Err(head_moved(db, "the head to suspend has changed"));
        }
        if log.scoped_heads().is_none() { return Err(log_error(Refusal::InvalidBasis)); }
        log.require_not_moving(&before.head).await.map_err(log_error)?;
        let standing = Standing::read_live(log, &before.head).await?;
        self.require_suspendable_writer(db, before, identity, standing)
    }

    /// `standing`, if it serves under a writer that the suspension of `identity` freezes.
    fn require_suspendable_writer(
        &self, db: Db, before: &HeadObservation, identity: &SuspensionId, standing: Standing,
    ) -> Result<Standing> {
        standing.require_unquarantined(db)?;
        let Standing::Live { service: Service::Serving { retired_through, .. }, .. } = &standing else {
            return Err(Anomaly::from_code(STANDING_STATE, "The selected writer is not serving"));
        };
        match suspend_writer_step(identity.writer_epoch, before.writer_epoch.0, *retired_through) {
            SuspendWriter::Frozen => {}
            SuspendWriter::Newer => return Err(Anomaly::from_code(rtdb_writer::errors::FENCED,
                format!("The suspension of {db} names writer epoch {}, and its head is at {}", identity.writer_epoch, before.writer_epoch.0))),
            SuspendWriter::Retired => return Err(rtdb_writer::retired_suspension(
                db, identity.writer_epoch, before.writer_epoch.0, self.pool.as_str(), self.cell.as_str(),
            )),
        }
        Ok(standing)
    }

    async fn suspend_parked(
        &self, db: Db, log: &DatabaseLog, before: &HeadObservation, identity: SuspensionId, standing: Standing,
    ) -> Result<Versioned<Head>> {
        let at = before.head.value.recorded().0;
        let successor = next_u64(before.head.version.0, || log_error(Refusal::Exhausted))?;
        let recorded = if has_batch(at) { before.cut } else { Default::default() };
        let parked = ParkedCut {
            head_position: at, head_version: successor,
            time_micros: recorded.time_micros, frame_digest: recorded.frame_digest,
        };
        let (cut, fence_sealed) = self.suspension_cut(db, before, parked, None).await?;
        let standing = standing.suspend_at(identity, cut, fence_sealed)?;
        let head = log.suspend_parked(before, standing.encode()?).ours().await.map_err(write_error)?;
        self.arm_suspended_pass(db).await;
        Ok(head)
    }

    /// Arms the pass of the suspended `db`, which comes back every hour: it finds the erases that need the writer, and tells an
    /// operator of a suspension that outlasts the history window. It is armed after the seal, since a pass that ran before it
    /// would end there, and would wake a parked database under the suspension. A failure does not undo the suspension. The
    /// next park under it arms again.
    async fn arm_suspended_pass(&self, db: Db) {
        if let Err(error) = self.arm_maintenance(db).await {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code.name,
                "The pass of a suspended database is not armed, so nobody is told if the suspension outlasts the history window");
        }
    }

    async fn arm_maintenance(&self, db: Db) -> Result<()> {
        let marker = DueMarker::of_db(self.pool.clone(), 0, DueKind::Maintenance, db);
        let due = [rtdb_cell_due::database_dues::DatabaseDue::new(marker, self.node.as_str())];
        self.registers.arm_database_dues(&self.cell, db, Some(&self.pool), &due).await.map(drop)
    }

    /// Whether `db` was born over the history of another database and no writer has opened it yet. No batch of its own holds
    /// its version then. Its first writer signs one, the birth record. An import starts its log at position zero, so only its
    /// version tells it from an empty database.
    pub(in crate::lifecycle) async fn is_unopened(&self, db: Db) -> Result<bool> {
        let Some(observed) = self.observe(db).await? else { return Ok(false) };
        let head = &observed.head.value;
        if !matches!(head, Head::Sealed { .. }) || head.checkpoint().is_some() { return Ok(false); }
        let Some(line) = self.line_at(&self.log(db), &observed).await? else { return Ok(false) };
        Ok(line.version(head.recorded())? != Version(0))
    }

    /// The [`park_run`] says what comes next, and [`Self::park_act`] carries it out.
    pub(super) async fn park_for(&self, db: Db, purpose: ParkPurpose) -> Result<ParkedHead> {
        if self.held(db).is_none() { return Err(not_held(db)) }
        let purpose = &purpose;
        let Ok(end) = drive(park_run::begin(LAST_SEAL_ATTEMPTS), |act| async move {
            Ok::<_, Infallible>(self.park_act(db, purpose, act).await.unwrap_or_else(Told::Failed))
        }).await;
        match end {
            Ok(Parked { head, cut, .. }) => Ok(ParkedHead { head, writer_epoch: cut.ready.seated_epoch }),
            Err(Unfinished::NotHeld) => Err(not_held(db)),
            Err(Unfinished::Failed(error)) => Err(error),
            Err(Unfinished::Unsettled) => Err(unsettled(db)),
        }
    }

    /// Carries out one act of a park for `purpose`.
    async fn park_act(
        &self, db: Db, purpose: &ParkPurpose, act: Act<Ready, CutRoot, Parked>,
    ) -> Result<Told<Ready, CutRoot, Parked, Anomaly>> {
        Ok(match act {
            Act::Roll => self.roll_to_park(db).await?,
            Act::Prepare(before) => self.ready_to_park(db, purpose, before).await?,
            Act::Cut(ready) => stop_writer(ready).await,
            Act::Seal(cut) => match self.seal_cut_root(db, &cut).await {
                Ok((head, settled)) => Told::Sealed(Parked { head, settled, cut }),
                Err(why) => {
                    tracing::debug!(target: "rtdb_multi::cell", %db, code = %why.code.name, "A Park's seal of its cut root failed");
                    Told::Unsealed { passing: why.retry() != Retry::Never, cut, why }
                }
            },
            Act::Pause(attempt) => self.pause_seals(db, attempt).await,
            later => self.settle_act(db, later).await?,
        })
    }

    /// Carries out an act of a park whose root is cut, up to the report of what its database owes.
    async fn settle_act(&self, db: Db, act: Act<Ready, CutRoot, Parked>) -> Result<Told<Ready, CutRoot, Parked, Anomaly>> {
        Ok(match act {
            Act::Last(cut) => Told::Last { last: self.holds_last_root(db, &cut.ready).await, cut },
            Act::Release => {
                self.release(db).await;
                Told::Released
            }
            Act::Report(sealed) => {
                self.report_parked(db, &sealed).await?;
                Told::Reported(sealed)
            }
            later => self.park_leave_act(db, later).await?,
        })
    }

    /// Puts the end of the segment that a parked writer left on record, and drops the segment behind it.
    async fn park_leave_act(&self, db: Db, act: Act<Ready, CutRoot, Parked>) -> Result<Told<Ready, CutRoot, Parked, Anomaly>> {
        Ok(match act {
            Act::Keep(sealed) => {
                let Parked { head, settled, cut } = &sealed;
                if let Some(segment) = &cut.ready.segment {
                    let kept = own_end(segment, settled.as_ref(), head.value.recorded().0);
                    match kept.or_else(|| sealed_at_park(segment, &head.value)) {
                        Some(exact) => self.keep_parked_exact(db, head.version.0, &exact).await?,
                        None => keep_parked_fence(&self.registers, &self.cell, &self.log(db), head, head.version.0).await?,
                    }
                }
                Told::Kept(sealed)
            }
            Act::Drop(sealed) => {
                if let Some(segment) = &sealed.cut.ready.segment { self.drop_parked_segment(segment, &sealed.head).await?; }
                Told::Dropped(sealed)
            }
            Act::Roll | Act::Prepare(_) | Act::Cut(_) | Act::Seal(_) | Act::Last(_) | Act::Pause(_) | Act::Release
            | Act::Report(_) => return Err(unsettled(db)),
        })
    }

    /// Rolls a segment that is due before its park.
    async fn roll_to_park(&self, db: Db) -> Result<Told<Ready, CutRoot, Parked, Anomaly>> {
        Ok(Told::Rolled(match self.roll(db, no_reopening()).await {
            Ok(Rolled::Released) => park_run::Rolled::Gone,
            Ok(Rolled::Reseated(_)) => park_run::Rolled::Reseated,
            Ok(Rolled::InPlace) => park_run::Rolled::InPlace,
            Ok(Rolled::Kept) => park_run::Rolled::Kept,
            Err(error) => {
                let exhausted = error.code == rtdb_log::errors::LOG_EXHAUSTED;
                return if is_spent(exhausted, self.held(db).is_some()) { Ok(Told::Spent(error)) } else { Err(error) };
            }
        }))
    }

    async fn pause_seals(&self, db: Db, attempt: u32) -> Told<Ready, CutRoot, Parked, Anomaly> {
        tracing::info!(target: "rtdb_multi::cell", %db, attempt, "The last Park seals its cut root again");
        self.own.monotonic().sleep(Duration::from_millis(pause_millis(attempt))).await;
        Told::Paused
    }

    /// Reports what a parked database owes. A suspended one also gets the pass that comes back.
    async fn report_parked(&self, db: Db, sealed: &Parked) -> Result<()> {
        let Parked { head, cut: CutRoot { ready, parked }, .. } = sealed;
        let suspends = matches!(&ready.purpose, ParkPurpose::Suspend { .. });
        if arms_pass(suspends, matches!(&ready.purpose, ParkPurpose::Erase { .. })) { self.arm_suspended_pass(db).await; }
        let through = rtdb_value::coord::Lsn(head.value.recorded().0);
        self.report_due(db, ReportPosition::sealed(head.version.0, through), &parked.due).await
    }

    /// Reads the head, and whether the writer that is held here may park for `asked`. After a segment expired under the park,
    /// `before` is what the first attempt read, whose recovery certifier stays.
    async fn ready_to_park(
        &self, db: Db, asked: &ParkPurpose, before: Option<Ready>,
    ) -> Result<Told<Ready, CutRoot, Parked, Anomaly>> {
        let seated = self.residency.get(db).and_then(|tenancy| tenancy.held()).ok_or_else(|| not_held(db))?;
        let transient_erase = seated.transient_erase();
        let seated_epoch = seated.writer_epoch();
        let serving = seated.seat;
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        if self.names_tenure(&observed, &serving, seated_epoch).is_none() {
            return Ok(Told::Left(head_moved(db, "the held writer's tenure ended before Park")));
        }
        let purpose = if ends_erase(matches!(asked, ParkPurpose::Idle), transient_erase) {
            let standing = Standing::read_live(&self.log(db), &observed.head).await?;
            ParkPurpose::Erase { writer_epoch: observed.writer_epoch.0, standing }
        } else {
            asked.clone()
        };
        self.require_authority(db, &observed, &purpose).await?;
        let certify = self.park_certifier(db, before).await?;
        let segment = decide::parked_segment(&observed.head.value, self.me);
        let last = only_ends(&observed.head);
        let idle = matches!(&purpose, ParkPurpose::Idle);
        Ok(Told::Ready { ready: Ready { serving, seated_epoch, purpose, certify, segment, last }, idle })
    }

    /// Refuses a controlled park whose writer is not the one that its order names, and a Move whose head has no room for it.
    async fn require_authority(&self, db: Db, observed: &HeadObservation, purpose: &ParkPurpose) -> Result<()> {
        match purpose {
            ParkPurpose::Idle => return Ok(()),
            ParkPurpose::Suspend { writer_epoch, standing, .. } | ParkPurpose::Erase { writer_epoch, standing }
            | ParkPurpose::Move { writer_epoch, standing, .. } =>
                self.require_standing(db, observed, (*writer_epoch, standing), "the writer changed before the controlled Park").await?,
        }
        // The roll above may have spent a version of the Move's budget. The writer has not stopped yet.
        if matches!(purpose, ParkPurpose::Move { .. }) {
            rtdb_log::DatabaseLog::require_move_room(&observed.head).map_err(log_error)?;
        }
        Ok(())
    }

    /// Refuses a head whose epoch or Standing is not the one `allowed`.
    async fn require_standing(&self, db: Db, observed: &HeadObservation, allowed: (u64, &Standing), moved: &str) -> Result<()> {
        if tenure::authorizes(standing_decision(allowed.0, allowed.1)?, self.standing_now(db, observed).await?) { return Ok(()); }
        Err(head_moved(db, moved))
    }

    async fn park_certifier(&self, db: Db, before: Option<Ready>) -> Result<Option<Arc<dyn rtdb_writer::CertifyPark>>> {
        let own = self.park_recovery.get();
        match certifier(before.is_some(), own.is_some()) {
            Certifier::AsBefore => Ok(before.and_then(|before| before.certify)),
            Certifier::IfRouted => Ok(self.records.read_route(&self.cell, db).await?.and(own.cloned())),
            Certifier::Nobody => Ok(None),
        }
    }

    /// Whether the writer still holds the `Open` head it fenced and no later writer could cut this root again. A head that
    /// cannot be read keeps the answer from before the fence: the reserve never grows back.
    async fn holds_last_root(&self, db: Db, ready: &Ready) -> bool {
        match self.observe(db).await {
            Ok(Some(current)) =>
                self.names_active(&current, &ready.serving, ready.seated_epoch).is_some() && only_ends(&current.head),
            Ok(None) => false,
            Err(_) => ready.last,
        }
    }

    /// Reports the due work of a cut root and seals it `Sealed`, answering the frame at the writer's settled head beside it. A failure
    /// leaves the writer seated, so the same root can be sealed again.
    async fn seal_cut_root(&self, db: Db, cut: &CutRoot) -> Result<(Versioned<Head>, Option<SealedFrame>)> {
        let CutRoot { ready: Ready { serving, purpose, .. }, parked } = cut;
        // What the park reads of its settled head is not the park's to fail on. Only a suspension needs the frame, and it
        // looks for one in the other places before it refuses.
        let settled = serving.writer().settled_head().await.unwrap_or_else(|error| {
            tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code.name, "A park settled with no frame or seal read");
            None
        });
        let standing = self.park_control(db, cut, &settled).await?;
        // Every other park only prepares what its act does next.
        if matches!(purpose, ParkPurpose::Suspend { .. } | ParkPurpose::Move { .. }) { crate::lifecycle::may_stand(); }
        let sealed = serving.writer().seal_parked_under(parked.clone(), standing).await;
        Ok((sealed?, settled))
    }

    /// The head that the writer of `cut` still holds, on the segment that its park read.
    async fn still_cut(&self, db: Db, ready: &Ready) -> Result<HeadObservation> {
        let current = self.observe(db).await?.ok_or_else(no_head)?;
        let active = self.names_active(&current, &ready.serving, ready.seated_epoch).is_some();
        let same_segment = ready.segment.as_ref()
            .map(|expected| current.head.value.segment().is_some_and(|live| live.id == expected.id));
        if !is_still_cut(active, same_segment) { return Err(head_moved(db, "the held writer's tenure changed before Park")); }
        Ok(current)
    }

    /// Reports the due work of a cut root, and says under what order its seal lands.
    async fn park_control(
        &self, db: Db, root: &CutRoot, settled: &Option<SealedFrame>,
    ) -> Result<Option<rtdb_writer::ParkControl>> {
        let CutRoot { ready, parked } = root;
        // The cover can predate an admitted write. Verify the head is still this seat's tenure and segment before
        // arming maintenance or reporting a cover ranked above the head, so a superseded writer cannot pollute its successor.
        let current = self.still_cut(db, ready).await?;
        if parked.owes_maintenance { self.arm_maintenance(db).await?; }
        let successor = next_u64(current.head.version.0, || log_error(Refusal::Exhausted))?;
        self.report_due(db, ReportPosition::cover(successor), &parked.due).await?;
        let cut = parked_cut(parked, successor);
        let control =
            match ready.purpose.clone() {
                ParkPurpose::Idle => Ok(None),
                ParkPurpose::Erase { writer_epoch, standing } => {
                    self.require_standing(db, &current, (writer_epoch, &standing), "the transient erase-only writer changed before Park").await?;
                    erase_control(&current, parked, cut, writer_epoch, &standing).map(Some)
                }
                ParkPurpose::Suspend { identity, writer_epoch, standing } => {
                    if !tenure::authorizes(standing_decision(writer_epoch, &standing)?, self.standing_now(db, &current).await?) {
                        return Err(head_moved(db, "the writer changed while preparing suspension"));
                    }
                    let (cut, fence_sealed) = self.suspension_cut(db, &current, cut, settled.as_ref()).await?;
                    let standing = standing.suspend_at(identity, cut, fence_sealed)?;
                    Ok(Some(rtdb_writer::ParkControl::Suspension { expected: current.head.version, standing: standing.encode()? }))
                }
                ParkPurpose::Move { destination, authority, writer_epoch, standing } => {
                    self.require_standing(db, &current, (writer_epoch, &standing), "the writer changed while preparing Move").await?;
                    self.move_control(db, &current, cut, destination, authority, standing).await.map(Some)
                }
            }?;
        Ok(control)
    }

    async fn move_control(
        &self, db: Db, current: &HeadObservation, cut: ParkedCut, destination: Pool, authority: MoveAuthority, standing: Standing,
    ) -> Result<rtdb_writer::ParkControl> {
        MoveGuard::new(
            &self.records, &self.cell, db, &self.pool, &destination, &authority, MovePhase::Adopt,
        ).check().await?;
        let fence = MoveFence {
            database: db, source: self.pool.clone(), destination, authority,
            predecessor_head_version: current.head.version.0, cut, standing, original_digest: None,
        };
        Ok(rtdb_writer::ParkControl::Move { expected: current.head.version, id: fence.id()?, envelope: fence.encode()? })
    }

    /// `parked` as the cut of a suspension of `db`, with the name of the exact seal of the batch that holds its end and the frame
    /// there, which it stores before any head can name it. The seal is the
    /// writer's own at its settled head, else the one that the keepers or the archive hold. The frame states the version of the
    /// cut. A suspension without them could never be answered, so it is refused here, before the head parks under it. No batch
    /// holds position zero.
    pub(super) async fn suspension_cut(
        &self, db: Db, current: &rtdb_log::scoped_head::HeadObservation, parked: ParkedCut, settled: Option<&SealedFrame>,
    ) -> Result<(SuspensionCut, Option<EvidenceDigest>)> {
        let unsealed = || Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, "The suspension fence has no exact frame");
        let log = self.log(db);
        let at = Lsn(parked.head_position);
        if at == Lsn(0) {
            let line = self.line_at(&log, current).await?.ok_or_else(unsealed)?;
            // No frame states a version here, and a receipt without a frame is good for version zero only.
            if line.version(at)? != Version(0) { return Err(unsealed()); }
            return Ok((parked.suspended_at(Version(0)), None));
        }
        let own = settled.filter(|frame| frame.position().is_ok_and(|position| position == at)).cloned();
        let frame = match own {
            Some(own) => own,
            None => self.cut_frame_at_observation(db, &log, current, at).await?.ok_or_else(unsealed)?,
        };
        let version = frame.checked_home_version(DatabaseId::from(db.0), at, log.facts())?;
        Ok((parked.suspended_at(version), Some(crate::kept_seal::keep(&log, &KeptSeal::of(&frame)?).await?)))
    }

    pub(super) async fn keep_parked_exact(&self, db: Db, writer_epoch: u64, seal: &WriterSeal) -> Result<()> {
        let sealed = seal.bytes().ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::PARKED_SEAL, "A parked seal carries no seal"))?;
        keep_parked_seal(&self.registers, &self.cell, db, &ParkedSeal::Exact { writer_epoch, sealed }).await
    }

    /// The parker is the dropper of the segment a park leaves behind (IDEAL §0.1): once the `Sealed` head is
    /// confirmed, Logkeeper's `drop_segment` deletes the segment under the park's own checkpoint as coverage. The
    /// drop fails closed and its refusal is the park's: the head stays `Sealed`, and the next writer drops it.
    async fn drop_parked_segment(&self, segment: &SegmentRef, parked: &Versioned<Head>) -> Result<()> {
        let Head::Sealed { .. } = &parked.value else { return Ok(()) };
        let coverage = parked.value.checkpoint()
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::PARK_UNCHECKED, "A park from a Hot head carries no checkpoint"))?;
        let log = self.own.database(log_address::database_id(segment.log_ref().log));
        let reader = self.databases.reader_database(DatabaseId::from(log.database())).await?;
        reader.drop_parked_history(&log, segment, coverage).await
    }
}

fn unsettled(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::SEAT, format!("A step of {db}'s park answered another one"))
}

/// Stops the writer of `ready` and cuts its root under a fence.
async fn stop_writer(ready: Ready) -> Told<Ready, CutRoot, Parked, Anomaly> {
    match ready.serving.park_cold(ready.certify.clone()).await {
        Ok(parked) => Told::Cut(CutRoot { ready, parked }),
        Err(error) => refused_cut(ready, error),
    }
}

/// The seal that a writer `settled` of `segment`, if its batch ends `through` there.
fn own_end(segment: &SegmentRef, settled: Option<&SealedFrame>, through: u64) -> Option<WriterSeal> {
    settled.map(|frame| frame.witness.clone()).filter(|seal| {
        parking_step::is_own_end(seal.genesis.id() == segment.id, seal.seal.as_ref().map(|batch| batch.last.0), through)
    })
}

/// What a park is told of a writer that `ready` stopped and that cut no root.
fn refused_cut(ready: Ready, error: Anomaly) -> Told<Ready, CutRoot, Parked, Anomaly> {
    let uncertified = error.is(&Kind::Busy(BusyKind::UncertifiedCoverage));
    let expired = error.is(&Kind::Unavailable(UnavailableKind::SegmentExpired));
    match parking_step::uncut(uncertified, expired) {
        Uncut::Uncertified => Told::Uncertified(error),
        Uncut::Expired => Told::Expired(ready, error),
        Uncut::Refused => Told::Refused(error),
    }
}

/// The end of a root that a park cut, as the head at `successor` holds it.
fn parked_cut(parked: &rtdb_writer::ColdParked, successor: u64) -> ParkedCut {
    let at = parked.root.through.0;
    let recorded = if has_batch(at) { parked.recorded_cut() } else { Default::default() };
    ParkedCut { head_position: at, head_version: successor, time_micros: recorded.time_micros, frame_digest: recorded.frame_digest }
}

/// The order of a park that ends an erase under a suspension, which stays with its cut moved past the erase.
fn erase_control(
    current: &HeadObservation, parked: &rtdb_writer::ColdParked, cut: ParkedCut, writer_epoch: u64, standing: &Standing,
) -> Result<rtdb_writer::ParkControl> {
    let Standing::Live { service: Service::Suspended { cut: previous, .. }, .. } = standing else {
        return Err(StandingRefusal::InvalidState { expected: "an erase-only suspension" }.into_anomaly());
    };
    let standing = standing.step(StandingEvent::EraseWhileSuspended {
        expected_head: ExpectedHead { position: previous.head_position, version: previous.head_version },
        next_cut: cut.suspended_at(previous.line()?.version(parked.root.through)?),
        writer_epoch,
        non_erase_at: parked.non_erase_at,
    }).map_err(StandingRefusal::into_anomaly)?;
    Ok(rtdb_writer::ParkControl::Suspension { expected: current.head.version, standing: standing.encode()? })
}
