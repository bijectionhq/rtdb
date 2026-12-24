//! Seals a writer cold and retains its exact evidence.

use super::*;

use rtdb_erasure::{SuspendWriter, suspend_writer_step};
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_value::counter::next_u64;
use rtdb_value::error::{BusyKind, Kind, Retry};

use crate::lifecycle::pool_heads::only_ends;

/// How often a Park seals the root it cut when the head has no version left for another writer.
const LAST_SEAL_ATTEMPTS: u32 = 5;

/// The pause after the first of those attempts. Each later pause grows by as much again.
const LAST_SEAL_PAUSE: Duration = Duration::from_millis(200);

/// The head a park sealed, and the epoch of the writer that parked it.
pub(in crate::lifecycle) struct ParkedHead {
    pub(in crate::lifecycle) head: Versioned<Head>,
    pub(in crate::lifecycle) writer_epoch: u64,
}

impl ParkedHead {
    pub(in crate::lifecycle) fn sealed(&self) -> SealOutcome {
        SealOutcome::Sealed { version: self.head.version.0, lsn: self.head.value.recorded().0, writer_epoch: self.writer_epoch }
    }
}

impl Seats {
    /// Park of the `Hot{me}` head this node holds (`Hot{me} → Cold{R′}`): the writer rolls first when it must
    /// (Logkeeper refuses an expired segment's appends before the tick rolls it), then storage stops, flushes,
    /// fences and cuts a root exact at the recovered end and seals it. Once the `Cold` head is confirmed the
    /// parker keeps the exact seal of its cut and drops the segment the `Hot` head named. The writer is released
    /// after the fence. A recovery refusal before the fence leaves the writer available for a retry. It is the only failure
    /// that keeps the writer, for every [`ParkPurpose`]: as in [`FencedForMove`](rtdb_writer::FencedForMove), a writer goes
    /// on only when no fence was sent.
    /// A failed fence or seal leaves the head `Hot{me}` for the next wake to seal onward. At the terminal reserve no wake
    /// fits, so there a seal that failed for a moment is retried with the root already cut before the writer is released.
    pub(in crate::lifecycle) async fn park(&self, db: Db) -> Result<ParkedHead> {
        self.park_for(db, ParkPurpose::Idle).await
    }

    /// A park may advance past annex edits that preserve the selected writer and Standing.
    pub(in crate::lifecycle) async fn park_selected(&self, db: Db, expected: HeadVersion, standing: &Standing) -> Result<ParkedHead> {
        let log = self.log(db);
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        if observed.head.pool != log.db.pool || !matches!(decide::place(&observed.head, self.me, &self.pool), Place::Here)
            || observed.last_seal.0 > expected.0 || observed.head.version.0 < expected.0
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
        if before.head.version.0 != expected_version || before.head.pool != log.db.pool || identity.database_id != db.0 {
            return Err(head_moved(db, "the head to suspend has changed"));
        }
        if log.scoped_heads.is_none() { return Err(log_error(Refusal::InvalidBasis)); }
        log.require_not_moving(&before.head).await.map_err(log_error)?;
        let standing = Standing::read_live(&log, &before.head).await?;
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
        if matches!(&before.head.value, Head::Cold(_)) {
            let writer_epoch = before.writer_epoch.0;
            return Ok(ParkedHead { head: self.suspend_parked(db, &log, &before, identity, standing).await?, writer_epoch });
        }
        self.park_for(db, ParkPurpose::Suspend { identity, writer_epoch: before.writer_epoch.0, standing }).await
    }

    async fn suspend_parked(
        &self, db: Db, log: &DatabaseLog, before: &HeadObservation, identity: SuspensionId, standing: Standing,
    ) -> Result<Versioned<Head>> {
        let at = before.head.value.recorded().0;
        let successor = next_u64(before.head.version.0, || log_error(Refusal::Exhausted))?;
        let recorded = if at == 0 { Default::default() } else { before.cut };
        let parked = ParkedCut {
            head_position: at, head_version: successor,
            time_micros: recorded.time_micros, frame_digest: recorded.frame_digest,
        };
        let (cut, fence_sealed) = self.suspension_cut(db, before, parked, None).await?;
        let standing = standing.suspend_at(identity, cut, fence_sealed)?;
        let head = log.suspend_parked(before, standing.encode()?).await.map_err(write_error)?;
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
        if !matches!(head, Head::Cold(_)) || head.checkpoint().is_some() { return Ok(false); }
        let Some(line) = crate::head_access::observed_line(&self.log(db), &observed).await? else { return Ok(false) };
        Ok(line.version(head.recorded())? != Version(0))
    }

    pub(super) async fn park_for(&self, db: Db, purpose: ParkPurpose) -> Result<ParkedHead> {
        if self.held(db).is_none() { return Err(not_held(db)) }
        let reseated = match self.roll(db, no_reopening()).await {
            Ok(Rolled::Released) => return Err(not_held(db)),
            Ok(Rolled::Reseated(_)) => true,
            Ok(Rolled::Kept | Rolled::InPlace) => false,
            // The log has no next position, or only the head versions reserved for this Park and the End are left. A
            // roll that kept its writer took no fence, so that writer parks on the segment it has.
            Err(error) if error.code == rtdb_log::errors::LOG_EXHAUSTED && self.held(db).is_some() => false,
            Err(error) => return Err(error),
        };
        let prepared: Result<_> = async {
            let seated = self.residency.get(db).and_then(|tenancy| tenancy.held()).ok_or_else(|| not_held(db))?;
            let transient_erase = seated.transient_erase();
            let seated_epoch = seated.writer_epoch();
            let serving = seated.seat;
            let before = self.observe(db).await?.ok_or_else(no_head)?;
            if self.names_tenure(&before, &serving, seated_epoch).is_none() {
                self.release(db).await;
                return Err(head_moved(db, "the held writer's tenure ended before Park"));
            }
            let purpose = if matches!(&purpose, ParkPurpose::Idle) && transient_erase {
                let standing = Standing::read_live(&self.log(db), &before.head).await?;
                ParkPurpose::Erase { writer_epoch: before.writer_epoch.0, standing }
            } else {
                purpose
            };
            let authority = match &purpose {
                ParkPurpose::Idle => None,
                ParkPurpose::Suspend { writer_epoch, standing, .. } | ParkPurpose::Erase { writer_epoch, standing }
                | ParkPurpose::Move { writer_epoch, standing, .. } => {
                    Some((*writer_epoch, standing))
                }
            };
            if let Some((epoch, allowed)) = authority
                && !tenure::authorizes(standing_decision(epoch, allowed)?, self.standing_now(db, &before).await?)
            {
                return Err(head_moved(db, "the writer changed before the controlled Park"));
            }
            // The roll above may have spent a version of the Move's budget. The writer has not stopped yet.
            if matches!(&purpose, ParkPurpose::Move { .. }) {
                rtdb_log::DatabaseLog::require_move_room(&before.head).map_err(log_error)?;
            }
            let certify = match self.park_recovery.get() {
                Some(certify) if self.records.read_route(&self.cell, db).await?.is_some() => Some(certify.clone()),
                _ => None,
            };
            let segment = decide::parked_segment(&before.head.value, self.me);
            Ok((serving, seated_epoch, purpose, certify, segment, only_ends(&before.head)))
        }.await;
        let (serving, seated_epoch, purpose, certify, segment, last) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                if reseated {
                    self.release(db).await;
                }
                return Err(error);
            }
        };
        let parked = match serving.park_cold(certify.clone()).await {
            Ok(parked) => parked,
            Err(error) if error.is(&Kind::Busy(BusyKind::UncertifiedCoverage)) => return Err(error),
            Err(error) => match decide::park_refused(&error.kind) {
                decide::ParkRefused::Again if matches!(&purpose, ParkPurpose::Idle) => {
                    // The segment expired under the park: roll onto a fresh segment of this node and park once more.
                    if !matches!(self.roll(db, no_reopening()).await?, Rolled::Reseated(_) | Rolled::InPlace) {
                        return Err(error);
                    }
                    let seated = self.residency.get(db).and_then(|tenancy| tenancy.held()).ok_or_else(|| not_held(db))?;
                    let seated_epoch = seated.writer_epoch();
                    let serving = seated.seat;
                    // The roll left the writer on a fresh segment, which is the one this park fences.
                    let rolled = match self.observe(db).await {
                        Ok(Some(observed)) => observed,
                        Ok(None) => {
                            self.release(db).await;
                            return Err(no_head());
                        }
                        Err(err) => {
                            self.release(db).await;
                            return Err(err);
                        }
                    };
                    if self.names_tenure(&rolled, &serving, seated_epoch).is_none() {
                        self.release(db).await;
                        return Err(head_moved(db, "the held writer's tenure ended before Park"));
                    }
                    let segment = decide::parked_segment(&rolled.head.value, self.me);
                    let parked = match serving.park_cold(certify).await {
                        Ok(parked) => parked,
                        Err(err) if err.is(&Kind::Busy(BusyKind::UncertifiedCoverage)) => return Err(err),
                        Err(err) => {
                            self.release(db).await;
                            return Err(err);
                        }
                    };
                    return self.seal_park(db, &serving, seated_epoch, parked, segment, ParkPurpose::Idle, only_ends(&rolled.head)).await;
                }
                decide::ParkRefused::Again | decide::ParkRefused::SealOnward | decide::ParkRefused::Fail => {
                    self.release(db).await;
                    return Err(error);
                }
            },
        };
        self.seal_park(db, &serving, seated_epoch, parked, segment, purpose, last).await
    }

    /// Seals the cut root, releases the writer and keeps the parked segment's evidence. `last` says that the head had only
    /// its terminal reserve left before the fence.
    async fn seal_park(
        &self, db: Db, serving: &Seat, seated_epoch: u64, parked: rtdb_writer::ColdParked, segment: Option<SegmentRef>,
        purpose: ParkPurpose, last: bool,
    ) -> Result<ParkedHead> {
        let mut attempt = 1;
        let sealed = loop {
            match self.seal_cut_root(db, serving, seated_epoch, parked.clone(), segment.as_ref(), purpose.clone()).await {
                Err(error) if attempt < LAST_SEAL_ATTEMPTS && error.retry() != Retry::Never
                    && self.holds_last_root(db, serving, seated_epoch, last).await =>
                {
                    tracing::info!(target: "rtdb_multi::cell", %db, attempt, code = %error.code.name, "The last Park seals its cut root again");
                    self.own.monotonic().sleep(LAST_SEAL_PAUSE * attempt).await;
                    attempt += 1;
                }
                sealed => break sealed,
            }
        };
        self.release(db).await;
        let (head, settled) = sealed?;
        if matches!(&purpose, ParkPurpose::Suspend { .. } | ParkPurpose::Erase { .. }) { self.arm_suspended_pass(db).await; }
        let through = head.value.recorded().0;
        self.report_due(db, ReportPosition::sealed(head.version.0, rtdb_value::coord::Lsn(through)), &parked.due).await?;
        if let Some(segment) = &segment {
            let kept = settled.map(|frame| frame.witness).filter(|seal| {
                seal.genesis.id() == segment.id && seal.seal.is_some_and(|batch| batch.last.0 == through)
            });
            match kept.or_else(|| sealed_at_park(segment, &head.value)) {
                Some(exact) => self.keep_parked_exact(db, head.version.0, &exact).await?,
                None => keep_parked_fence(&self.registers, &self.cell, &self.log(db), &head, head.version.0).await?,
            }
            self.drop_parked_segment(segment, &head).await?;
        }
        Ok(ParkedHead { head, writer_epoch: seated_epoch })
    }

    /// Whether `serving` still holds the `Hot` head it fenced and no later writer could cut this root again. A head that
    /// cannot be read keeps the answer from before the fence, `last`: the reserve never grows back.
    async fn holds_last_root(&self, db: Db, serving: &Seat, seated_epoch: u64, last: bool) -> bool {
        match self.observe(db).await {
            Ok(Some(current)) => self.names_active(&current, serving, seated_epoch).is_some() && only_ends(&current.head),
            Ok(None) => false,
            Err(_) => last,
        }
    }

    /// Reports the due work of a cut root and seals it `Cold`, answering the frame at the writer's settled head beside it. A failure
    /// leaves the writer seated, so the same root can be sealed again.
    async fn seal_cut_root(
        &self, db: Db, serving: &Seat, seated_epoch: u64, parked: rtdb_writer::ColdParked, segment: Option<&SegmentRef>,
        purpose: ParkPurpose,
    ) -> Result<(Versioned<Head>, Option<SealedFrame>)> {
        // What the park reads of its settled head is not the park's to fail on. Only a suspension needs the frame, and it
        // looks for one in the other places before it refuses.
        let settled = serving.writer().settled_head().await.unwrap_or_else(|error| {
            tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code.name, "A park settled with no frame or seal read");
            None
        });
        // The cover can predate an admitted write. Verify the head is still this seat's tenure and segment before
        // arming maintenance or reporting a cover ranked above the head, so a superseded writer cannot pollute its successor.
        let standing = async {
            let current = self.observe(db).await?.ok_or_else(no_head)?;
            if self.names_active(&current, serving, seated_epoch).is_none()
                || segment.is_some_and(|expected| current.head.value.segment().is_none_or(|live| live.id != expected.id))
            {
                return Err(head_moved(db, "the held writer's tenure changed before Park"));
            }
            if parked.owes_maintenance { self.arm_maintenance(db).await?; }
            let successor = next_u64(current.head.version.0, || log_error(Refusal::Exhausted))?;
            self.report_due(db, ReportPosition::cover(successor), &parked.due).await?;
            let recorded = if parked.root.through.0 == 0 { Default::default() } else { parked.recorded_cut() };
            let cut = ParkedCut {
                head_position: parked.root.through.0, head_version: successor,
                time_micros: recorded.time_micros, frame_digest: recorded.frame_digest,
            };
            match purpose {
                ParkPurpose::Idle => Ok(None),
                ParkPurpose::Erase { writer_epoch, standing } => {
                    if !tenure::authorizes(standing_decision(writer_epoch, &standing)?, self.standing_now(db, &current).await?) {
                        return Err(head_moved(db, "the transient erase-only writer changed before Park"));
                    }
                    let Standing::Live { service: Service::Suspended { cut: previous, .. }, .. } = &standing else {
                        return Err(StandingRefusal::InvalidState { expected: "an erase-only suspension" }.into_anomaly());
                    };
                    let standing = standing.step(StandingEvent::EraseWhileSuspended {
                        expected_head: ExpectedHead { position: previous.head_position, version: previous.head_version },
                        next_cut: cut.suspended_at(previous.line()?.version(parked.root.through)?),
                        writer_epoch,
                        non_erase_at: parked.non_erase_at,
                    }).map_err(StandingRefusal::into_anomaly)?;
                    Ok(Some(rtdb_writer::ParkControl::Suspension { expected: current.head.version, standing: standing.encode()? }))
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
                    if !tenure::authorizes(standing_decision(writer_epoch, &standing)?, self.standing_now(db, &current).await?) {
                        return Err(head_moved(db, "the writer changed while preparing Move"));
                    }
                    MoveGuard::new(
                        &self.records, &self.cell, db, &self.pool, &destination, &authority, MovePhase::Adopt,
                    ).check().await?;
                    let fence = MoveFence {
                        database: db, source: self.pool.clone(), destination, authority,
                        predecessor_head_version: current.head.version.0, cut, standing, original_digest: None,
                    };
                    Ok(Some(rtdb_writer::ParkControl::Move {
                        expected: current.head.version, id: fence.id()?, envelope: fence.encode()?,
                    }))
                }
            }
        }.await?;
        let sealed = serving.writer().seal_parked_under(parked, standing).await;
        Ok((sealed?, settled))
    }

    /// `parked` as the cut of a suspension of `db`, with the exact seal of the batch that holds its end and the frame there: the
    /// writer's own at its settled head, else the one that the keepers or the archive hold. The frame states the version of the
    /// cut. A suspension without them could never be answered, so it is refused here, before the head parks under it. No batch
    /// holds position zero.
    pub(super) async fn suspension_cut(
        &self, db: Db, current: &rtdb_log::scoped_head::HeadObservation, parked: ParkedCut, settled: Option<&SealedFrame>,
    ) -> Result<(SuspensionCut, Option<KeptSeal>)> {
        let unsealed = || Anomaly::from_code(rtdb_cell_records::errors::TERMINAL_EVIDENCE_UNSETTLED, "The suspension fence has no exact frame");
        let log = self.log(db);
        let at = Lsn(parked.head_position);
        if at == Lsn(0) {
            let line = crate::head_access::observed_line(&log, current).await?.ok_or_else(unsealed)?;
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
        Ok((parked.suspended_at(version), Some(KeptSeal::of(&frame)?)))
    }

    pub(super) async fn keep_parked_exact(&self, db: Db, writer_epoch: u64, seal: &WriterSeal) -> Result<()> {
        let sealed = seal.bytes().ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::PARKED_SEAL, "A parked seal carries no seal"))?;
        keep_parked_seal(&self.registers, &self.cell, db, &ParkedSeal::Exact { writer_epoch, sealed }).await
    }

    /// The parker is the dropper of the segment a park leaves behind (IDEAL §0.1): once the `Cold` head is
    /// confirmed, Logkeeper's `drop_segment` deletes the segment under the park's own checkpoint as coverage. The
    /// drop fails closed and its refusal is the park's: the head stays `Cold`, and the next writer drops it.
    async fn drop_parked_segment(&self, segment: &SegmentRef, parked: &Versioned<Head>) -> Result<()> {
        let Head::Cold(..) = &parked.value else { return Ok(()) };
        let coverage = parked.value.checkpoint()
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::PARK_UNCHECKED, "A park from a Hot head carries no checkpoint"))?;
        let log = self.own.database(log_address::database(segment.db()));
        let reader = self.databases.reader_database(DatabaseId::from(log.database())).await?;
        reader.drop_parked_history(&log, segment, coverage).await
    }
}
