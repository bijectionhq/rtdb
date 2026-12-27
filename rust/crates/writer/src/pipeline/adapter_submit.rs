//! The adapter's submit and handoff: the entry points a route calls, over this database's ordered transaction pipeline.
//!
//! A submission is one adapter operation under its principal-scoped key, so an identical retry returns the original
//! receipt. It applies only while the writer binding's epoch is this database's writer epoch at the ordered append:
//! the check runs under the database's lock, and the append itself is fenced by the keepers under that writer epoch.

use rtdb_value::error::AfterApply;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_log::{fenced_end, no_writer};
use rtdb_log::write_anomaly;
use logkeeper_contract::{Lsn, Refusal, SegmentRef};
use rtdb_log::{sealed_frame::{CommittedTip, SealedFrame}, writer_seal::WriterSeal};
use rtdb_history::commit_proof::CommitRequirement;
use rtdb_tx::transact::{Receipt, GuardedWrite};
use rtdb_typed::submit::AdapterHandoff;
use rtdb_typed::submit::{self as adapter, AdapterWriter};
use rtdb_value::{
    error::{ADAPTER_FENCED, Anomaly, ConflictKind, Kind, Result, RouteRefusal},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_step;

pub fn not_seat() -> Anomaly {
    Anomaly::from_code(Kind::Route(RouteRefusal::NotSeat).code(), "The seat publishes no speculative head")
}

impl super::WriterCore {
    /// Requires the fresh premises before deciding fresh work, after settling the authenticated key: a live basis
    /// generation, and the expected structural epochs at the head the next decision is made over: an undeclared domain is
    /// refused Unsupported and a mismatch `EpochMismatch`, and neither takes a position or records a receipt.
    pub(super) fn require_fresh_premises(&self, premises: rtdb_tx::adapter::FreshPremises<'_>) -> Result<()> {
        if let Some(basis) = premises.generation
            && submit_step::generation_ended(told(basis), self.seat.phase.serving().map(|writer| told(writer.pipeline.generation())))
        {
            return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::GenerationEnded).code(),
                "The speculative basis generation ended").with_prior_use_unknown());
        }
        if let Some(expected) = premises.epochs {
            // Only the serving pipeline has a deciding predecessor, including the staged suffix.
            let writer = self.seat.phase.serving().ok_or_else(|| no_writer().with_prior_use_unknown())?;
            writer.pipeline.meta().index().check_structural_epochs(expected)
                .map_err(rtdb_fold_persisted::history::EpochRefusal::into_anomaly)?;
        }
        Ok(())
    }
}
/// A generation by the number of its incarnation and its count.
fn told(generation: rtdb_value::coord::SpeculativeGeneration) -> (u128, u64) {
    (u128::from_be_bytes(generation.incarnation), generation.generation)
}

/// The epoch that this database's writer serves under.
fn serving_epoch(role: Role) -> Option<u64> {
    match role {
        Role::Writer(epoch) => Some(epoch.0),
        Role::Follower => None,
    }
}

use super::{cut_evidence::HomeFrameLookup, writer::{TransactionOrder, Writes, WriteView}, Role, seat::SeatLifecycle};

pub fn fenced(current: Option<u64>) -> Anomaly {
    let error = Anomaly::from_code(crate::errors::FENCED, "The adapter writer binding was superseded");
    match current {
        Some(epoch) => error.with_epoch_in_force(epoch),
        None => error,
    }
}

fn frame_unavailable() -> Anomaly {
    Anomaly::from_code(crate::errors::FRAME_UNAVAILABLE, "The log no longer retains the frame at the cut")
}

impl SeatLifecycle<'_> {
    /// Hands the writer epoch off from `from_epoch`, or the current epoch when none is named: flushes and publishes
    /// the head, fences this writer's own segment as [`SeatLifecycle::fence_for_move`] does, then withdraws this
    /// database's writer so no submission bound to the departing epoch applies here again. The successor seals its
    /// epoch through the cell lifecycle, as [`AdapterHandoff`] describes; the fence lets its seal land at once rather
    /// than after the keepers find this writer silent. The database is then [`crate::SeatOccupancy::HandedOff`].
    ///
    /// A repeat can find what an earlier handoff left: a seat that is handed off, or a segment whose fence was sent. Its
    /// refusal says then that the epoch may have been handed off.
    pub async fn adapter_handoff(&mut self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        let earlier = self.database.seat_status().occupancy() == crate::SeatOccupancy::HandedOff
            || self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen());
        self.hand_off_epoch(from_epoch).await.map_err(|error| if earlier { error.with_prior_use_unknown() } else { error })
    }

    async fn hand_off_epoch(&mut self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        let epoch = serving_epoch(self.database.role()).ok_or_else(no_writer)?;
        if let Some(from) = submit_step::other_epoch(from_epoch, epoch) {
            let refused = fenced(Some(epoch));
            // An epoch below the one in force has ended, and an earlier attempt of this handoff can be what ended it.
            return Err(if from < epoch { refused.with_prior_use_unknown() } else { refused });
        }
        self.database.flush_writer().park().await?;
        let seat = self.database.db_log.seat().cloned().ok_or_else(no_writer)?;
        seat.writer.keep_votes().await;
        seat.stand().mark_fenced();
        // This writer appends nothing more, and its segment can be fenced, whatever stops the answer.
        let (cut, version, schemas) = self.fence_for_successor(&seat).await.map_err(Anomaly::with_prior_use_unknown)?;
        let last_writer = seat.segment().genesis.writer;
        self.database.writes().withdraw_writer();
        self.database.seat.phase.hand_off();
        Ok(AdapterHandoff { epoch, cut, version, last_writer, schemas })
    }

    /// Fences the segment of `seat`. Returns the cut, the head version and the schemas that a successor starts from.
    async fn fence_for_successor(
        &self, seat: &rtdb_log::segment_log::SeatedLog,
    ) -> Result<(rtdb_value::coord::TimedCut, u64, rtdb_history::admission::AdmittedSchemas)> {
        fenced_end(seat.log.verifier.as_ref(), &seat.segment(),
            seat.log.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
        let head = self.database.applied_head()?;
        let (cut, schemas) = (head.cut(), head.meta.admitted_schemas().clone());
        Ok((cut, super::seat::seat_version(seat).await?.0, schemas))
    }
}

impl Writes<'_> {
    /// The writer this database appends as, for an exchange to bind; refuses `rtdb/no-writer` on a follower.
    /// The binding precedes every submit it carries and reads none of them, so it admits the erasure kind, the least a
    /// submit may be: a suspended database binds, and each submit is then admitted by the kind its own decoded
    /// operations make it (`transact_kind` at `WriteView::admit`), so a write is refused `rtdb/suspended` and an
    /// erase-only submit is recorded.
    pub async fn adapter_writer(&mut self) -> Result<AdapterWriter> {
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;
        match self.database.role() {
            Role::Writer(epoch) => Ok(AdapterWriter { db_log: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(self.database.database_id())), epoch: epoch.0 }),
            Role::Follower => Err(no_writer()),
        }
    }

    /// Resolves one submission by `principal`, alone in the serial order.
    /// A retained receipt answers a retry under a departed epoch.
    /// Fresh work requires the epoch bound by its exchange.
    /// The embedding supplies visibility admitted for this call, including any authorized reader-scope assertion.
    pub async fn adapter_submit(
        &mut self, epoch: u64, principal: [u8; 32], submit: adapter::Submit,
        visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Result<Receipt> {
        self.adapter_submit_as(epoch, principal, None, submit, visibility).await
    }

    /// [`Self::adapter_submit`] with the authenticated stable actor that owns the submission's named fence lineage.
    pub async fn adapter_submit_as(
        &mut self, epoch: u64, principal: [u8; 32], fence_actor: Option<rtdb_typed::fence::FenceActor>, submit: adapter::Submit,
        visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Result<Receipt> {
        let request = GuardedWrite::adapter_admitted(principal, submit, visibility).with_fence_actor(fence_actor);
        self.database.apply_serial_transaction(&request, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE)
            .await.map(|resolved| resolved.into_receipt())
    }
}

impl WriteView<'_> {
    /// The authenticated hiding digest of the frame at this cut.
    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        let state = self.database.require_prefix()?;
        let at = state.stream.lsn(rtdb_value::coord::Version(position)).ok_or_else(frame_unavailable)?;
        if submit_step::past_head(at.0, state.head.0) { return Err(frame_unavailable()); }
        let cut = rtdb_value::coord::Cut::new(self.database.options.database.into_bytes(), position);
        self.original_home_frame(cut, at, HomeFrameLookup::Retained, None).await?.map(|frame| frame.digest()).ok_or_else(frame_unavailable)
    }

    /// The writer's seal of the committed tip, signed now under its segment's key: no keeper is asked. `None` on a
    /// database whose writer this node does not hold.
    pub async fn tip_seal(&self) -> Result<Option<WriterSeal>> {
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let genesis = seat.segment().genesis;
        let head = self.database.require_prefix()?.head;
        if submit_step::is_unwritten(head.0, genesis.base.0) {
            return Ok(Some(WriterSeal { genesis, seal: None }));
        }
        let seal = seat.writer.committed_seal(head).await
            .map_err(|error| rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)))?;
        Ok(Some(WriterSeal { genesis, seal: Some(seal) }))
    }

    /// The committed tip as an answer carries it: [`Self::tip_seal`], and on a database whose versions are not its log
    /// positions the tip's own frame with it. That frame comes from this writer's memory when it wrote the tip, and from
    /// the keepers or the archive when it opened at it. Before a segment holds a batch, it is the last frame of an earlier one.
    pub async fn committed_tip(&self) -> Result<Option<CommittedTip>> {
        let state = self.database.require_prefix()?;
        if submit_step::needs_frame(state.stream.offset, self.database.db_log.seat().is_some()) {
            let through = state.stream.version(state.head)?;
            let cut = rtdb_value::coord::Cut::new(self.database.options.database.into_bytes(), through.0);
            if let Some(frame) = self.original_home_frame(cut, state.head, HomeFrameLookup::Acknowledged, None).await? {
                let shown = self.commit_shown(frame, CommitRequirement::Standard).await?;
                if shown.witness.seal.is_some_and(|seal| seal.commit >= state.head) {
                    return Ok(Some(CommittedTip { seal: shown.witness, frame: Some(shown.frame), through }));
                }
            }
        }
        Ok(self.tip_seal().await?.map(|seal| {
            // A version is never below its log position, so the seal alone reaches at least these versions.
            let batch = seal.seal.as_ref().map(|batch| (batch.last.0, batch.commit.0));
            let reached = submit_step::reached(batch, seal.genesis.predecessor_end().0);
            CommittedTip { seal, frame: None, through: rtdb_value::coord::Version(reached) }
        }))
    }

    /// The seal of the batch holding the cut at version `position`, with the genesis needed to verify it after a drop.
    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let at = self.cut_lsn(rtdb_value::coord::Version(position))?;
        let Some(seat) = self.database.db_log.seat() else { return Ok(self.kept_cut(at).await?.map(|cut| cut.witness)); };
        if submit_step::past_head(at.0, self.database.require_prefix()?.head.0) {
            return Ok(None);
        }
        let stand = seat.stand();
        let Some((holding, holding_end)) = stand.segment_holding(at) else { return Ok(self.kept_cut(at).await?.map(|cut| cut.witness)); };
        self.seal_in(seat, holding, holding_end, at).await
    }

    /// The seal of the batch that holds `at` in the segment `holding`, which ends at `holding_end` where a later one follows.
    async fn seal_in(
        &self, seat: &rtdb_log::segment_log::SeatedLog, holding: &SegmentRef, holding_end: Option<Lsn>, at: Lsn,
    ) -> Result<Option<WriterSeal>> {
        let sealed = |seal| Ok(Some(WriterSeal { genesis: holding.genesis.clone(), seal: Some(seal) }));
        let failed = |error| Err(rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)));
        match seat.writer.committed_seal_holding(at).await {
            Ok(seal) => return sealed(seal),
            Err(Refusal::NotFound | Refusal::Needed { .. } | Refusal::Uncommitted { .. } | Refusal::Fenced | Refusal::NotWriter) => {}
            Err(error) => return failed(error),
        }
        match seat.log.seal_holding_on(holding, at, holding_end).await {
            Ok(rtdb_log::HistoryRead::Held(seal)) => sealed(seal),
            Ok(rtdb_log::HistoryRead::Released(_) | rtdb_log::HistoryRead::Uncommitted) => {
                Ok(self.kept_cut(at).await?.map(|cut| cut.witness))
            }
            Ok(rtdb_log::HistoryRead::Lost(loss)) => Err(loss.into_anomaly()),
            Err(error) => failed(error),
        }
    }

    /// `receipt` with its own frame and that frame's inclusion proof under the original seal of the batch holding it
    /// ([`Self::adapter_exact_seal`]). A key whose answer was erased or undone has the frame at its position when the log or
    /// its archive still holds one ([`Self::erased_decision`]). No frame for any other answer that recorded none.
    pub(super) async fn submit_seal(&self, receipt: Receipt, requirement: CommitRequirement) -> AfterApply<(Receipt, Option<SealedFrame>)> {
        let seal = match &receipt.adapter {
            Some(adapter::Evidence::Unrecorded(adapter::Refusal::RetryUnverifiable { position })) =>
                Box::pin(self.erased_decision(*position, requirement)).await,
            _ => Box::pin(self.adapter_exact_seal(&receipt, requirement)).await?,
        };
        Ok((receipt, seal))
    }

    /// The frame of the typed decision at `position`, whose receipt no longer says what it was. Its header still signs that a
    /// decision was recorded there, under a commitment nobody can open once the salt went with the receipt.
    /// The position alone is already the definite answer, so a frame that cannot be read is left out and never fails it. A
    /// decision of an in-process caller signs no commitment and has nothing to show.
    async fn erased_decision(&self, position: rtdb_value::coord::Version, requirement: CommitRequirement) -> Option<SealedFrame> {
        let at = self.cut_lsn(position).ok()?;
        let cut = rtdb_value::coord::Cut::new(self.database.options.database.into_bytes(), position.0);
        let found = async {
            match self.original_home_frame(cut, at, HomeFrameLookup::Retained, None).await? {
                Some(frame) if frame.signs_decision() => self.commit_shown(frame, requirement).await.map(Some),
                _ => Ok(None),
            }
        }.await;
        found.unwrap_or_else(|error: Anomaly| {
            tracing::debug!(target: "rtdb::writer::commit", position = position.0, code = %error.code.name, "An erased answer goes out without its frame");
            None
        })
    }

    /// A caller-supplied receipt is a nomination. Only the durable Home row
    /// can select a frame, including after a checkpoint replaced the writer.
    pub(super) async fn reopen_adapter_frame(&self, receipt: &Receipt, requirement: CommitRequirement) -> AfterApply<Option<SealedFrame>> {
        if !opens_frame(receipt) { return Ok(None); }
        let stored = self.current_tx_status(&receipt.key, None).await?
            .answer(&self.database.current_receipts().await?)??;
        if !stored.same_recorded_decision(receipt) {
            return Err(super::missing_receipt().into());
        }
        if submit_step::claims_other_admission(receipt.admission.is_some(), stored.admission != receipt.admission) {
            return Err(super::missing_receipt().into());
        }
        self.adapter_exact_seal(&stored, requirement).await
    }

    /// The receipt supplies the original frame position for both the live lookup and the packed archive.
    /// A submit is one frame of a group's batch: the batch's seal holds its position, `previous_last < position <= last`,
    /// and the frame's inclusion proof opens it under that seal. It is the Exact evidence a read at the submit's cut
    /// returns ([`Self::original_home_frame`]), so a reply and a later read carry the same seal and frame.
    /// A receipt can outlive its cut when a history floor is raised explicitly. The raise ends reads at the cut and not
    /// this retry: the archive keeps the frame until every receipt decided in its pack has passed its horizon
    /// (`Archive::evidence_bound`). `rtdb.adapter/cut-retired` therefore answers only a call that outlived the horizon of
    /// a receipt it had already read.
    /// The receipt stands, so every failure here says that the write may have applied.
    pub async fn adapter_exact_seal(&self, receipt: &Receipt, requirement: CommitRequirement) -> AfterApply<Option<SealedFrame>> {
        if !opens_frame(receipt) { return Ok(None); }
        let lookup = if receipt.replayed { HomeFrameLookup::Retained } else { HomeFrameLookup::Acknowledged };
        let at = self.cut_lsn(receipt.basis.version())?;
        let head = adapter::Head {
            cut: rtdb_value::coord::LogCut {
                log: rtdb_value::coord::LogId::of(receipt.basis.database), through: receipt.basis.version(),
            },
            time: Some(receipt.system_time),
        };
        if !receipt.adapter.as_ref().is_none_or(|answer| answer.matches_recorded_head(head)) {
            return Err(super::missing_receipt().into());
        }
        let found = self.original_home_frame(receipt.basis, at, lookup, head.time).await;
        let seal = match found {
            Ok(Some(frame)) => Some(self.commit_shown(frame, requirement).await?),
            missing => {
                // Below the floor a missing frame is a collected one, whichever way the lookup noticed.
                rtdb_fold_persisted::read::require_retained_cut(
                    self.database.require_prefix()?.transactions.head(),
                    rtdb_value::coord::TimedCut { basis: receipt.basis, system_time: receipt.system_time },
                )?;
                missing?
            }
        };
        if requirement == CommitRequirement::KeeperQuorum && seal.is_none() {
            return Err(Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The frame needed for a keeper quorum proof is unavailable").into());
        }
        if !receipt.replayed && !seal.as_ref().is_some_and(SealedFrame::shows_commit) {
            return Err(Anomaly::from_code(crate::errors::SUBMIT_UNSEALED, "No signature here shows this adapter submit's batch committed").into());
        }
        Ok(seal)
    }

    pub(super) fn require_adapter_epoch(&self, epoch: u64) -> Result<()> {
        match submit_step::bound_epoch(serving_epoch(self.database.role()), epoch) {
            submit_step::Binding::InForce => Ok(()),
            submit_step::Binding::Superseded(current) => Err(fenced(current)),
        }
    }
}

/// Whether the frame at the receipt's cut is evidence of its outcome: an applied batch, or a recorded refusal whose header
/// signs a commitment to it. A validation and an unrecorded refusal have no frame.
fn opens_frame(receipt: &Receipt) -> bool {
    receipt.decision.is_some() || matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. }))
}

/// Passive: what an erase act reads of the database it runs in.
#[derive(Clone)]
pub struct EraseSite {
    pub store: std::sync::Arc<UnitStore>,
    pub buffers: std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    pub domain: String,
    pub database: uuid::Uuid,
    pub erase_inflight: rtdb_fold_core::erasure::EraseInflight,
    masking_marks: Option<rtdb_erase_ledger::erase_ledger::MaskingMarks>,
    retirement_due: Option<std::sync::Arc<dyn crate::due::DueReporter>>,
    deadlines: Option<DeadlineSite>,
}

/// Passive: where the pending deadlines of a seated database are read beside its writer.
#[derive(Clone)]
struct DeadlineSite {
    log: rtdb_log::DatabaseLog,
    objects: rtdb_row_deadlines::DeadlineStore,
    memory: std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
}

impl EraseSite {
    /// The database's masking marks, where its writer publishes them.
    pub fn masking_marks(&self) -> Option<&rtdb_erase_ledger::erase_ledger::MaskingMarks> {
        self.masking_marks.as_ref()
    }

    pub fn erase_dues(&self) -> Option<&dyn crate::due::DueReporter> {
        self.retirement_due.as_deref()
    }

    /// The enrollments of the wakes that stand in the head now on one of `places`
    /// ([`RowDeadlineIndex::standing_wakes`](rtdb_row_deadlines::RowDeadlineIndex::standing_wakes)). `None` where this node
    /// holds no seat of the database or no store of its deadlines.
    pub async fn standing_wakes(
        &self, erased: rtdb_value::coord::Version, places: &rtdb_keys::lineage::ErasedPlaces,
        tables: &std::collections::BTreeSet<rtdb_value::id::TableRef>, rows: usize, most: usize,
    ) -> Result<Option<rtdb_row_deadlines::StandingWakes>> {
        let Some(DeadlineSite { log, objects, memory }) = &self.deadlines else { return Ok(None) };
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let slots = log.retained_deadline_slots(&observed).await.map_err(rtdb_log::log_error)?;
        rtdb_row_deadlines::RowDeadlineIndex::new(objects, memory, log.db.cell.as_str(), rtdb_store::register::Db(log.database()))
            .standing_wakes(rtdb_log::deadline::RowDeadlineRoots { slots, fired: None }, erased, places, tables, rows, most).await
            .map(Some)
    }
}

impl super::erasure::ErasureView<'_> {
    pub fn erase_site(&self) -> EraseSite {
        EraseSite {
            store: std::sync::Arc::clone(&self.database.store),
            buffers: std::sync::Arc::clone(&self.database.buffers),
            domain: self.database.options.domain.clone(),
            database: self.database.options.database,
            erase_inflight: self.database.options.erase_inflight,
            masking_marks: self.database.options.masking_marks.clone(),
            retirement_due: self.database.options.due_reporter.clone(),
            deadlines: self.database.db_log.seat().zip(self.database.options.row_deadline_store.as_ref()).map(|(seat, objects)| DeadlineSite {
                log: seat.log.clone(), objects: objects.clone(), memory: std::sync::Arc::clone(&self.database.options.memory),
            }),
        }
    }
}
