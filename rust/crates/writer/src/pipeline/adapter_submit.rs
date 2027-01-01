//! The adapter's submit and handoff: the entry points a route calls, over this database's ordered transaction pipeline.
//!
//! A submission is one adapter operation under its principal-scoped key, so an identical retry returns the original
//! receipt. It applies only while the writer binding's epoch is this database's writer epoch at the ordered append:
//! the check runs under the database's lock, and the log itself refuses an append of a writer that another one replaced.

use rtdb_value::error::public;
use rtdb_value::error::AfterApply;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_log::{CommittedPacket, errors::no_writer};
use rtdb_frame_evidence::stored_frame::StoredFrame;
use rtdb_frame_evidence::commit_proof::CommitRequirement;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_tx::transact::GuardedWrite;
use rtdb_submit::submit::{self as adapter, AdapterWriter};
use rtdb_value::{
    error::{ADAPTER_FENCED, Anomaly, Result},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod submit_step;

pub use super::errors::not_seat;

impl super::WriterCore {
    /// Requires the fresh premises before deciding fresh work, after settling the authenticated key: a live basis
    /// generation, and the expected versions at the head the next decision is made over. A mismatch is refused
    /// `VersionMismatch`. It takes no position and records no receipt.
    pub(super) fn require_fresh_premises(&self, premises: rtdb_tx_contract::premises::FreshPremises<'_>) -> Result<()> {
        if let Some(basis) = premises.generation
            && submit_step::generation_ended(told(basis), self.seat.phase.serving().map(|writer| told(writer.pipeline.generation())))
        {
            return Err(Anomaly::from_code(public::GENERATION_ENDED.code(),
                "The speculative basis generation ended").with_prior_use_unknown());
        }
        if let Some(expected) = premises.versions {
            // Only the serving pipeline has a deciding predecessor, including the staged suffix.
            let writer = self.seat.phase.serving().ok_or_else(|| no_writer().with_prior_use_unknown())?;
            writer.pipeline.meta().index().check_table_versions(expected)
                .map_err(rtdb_fold_persisted::history::VersionRefusal::into_anomaly)?;
        }
        Ok(())
    }
}
/// A generation by the number of its incarnation and its count.
fn told(generation: rtdb_storage_encoding::coord::SpeculativeGeneration) -> (u128, u64) {
    (u128::from_be_bytes(generation.incarnation), generation.generation)
}

/// The epoch that this database's writer serves under.
fn serving_epoch(role: Role) -> Option<u64> {
    match role {
        Role::Writer(epoch) => Some(epoch.0),
        Role::Follower => None,
    }
}

use super::{writer::{TransactionOrder, Writes, WriteView}, Role, seat::SeatLifecycle};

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

/// What a successor of a writer that left has to know.
///
/// The writer sent nothing after `cut`, and the takeover of the successor excludes whatever a departed writer could still send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterHandoff {
    /// The epoch that was handed off.
    pub epoch: u64,
    pub cut: rtdb_storage_encoding::coord::TimedCut,
    /// The schemas that the database has admitted, which the successor must read.
    pub schemas: rtdb_history::admission::AdmittedSchemas,
}

impl SeatLifecycle<'_> {
    /// Hands the writer epoch off from `from_epoch`, or the current epoch when none is named: flushes and publishes
    /// the head, closes this writer's seat, then withdraws this database's writer so no submission bound to the departing
    /// epoch applies here again. The successor takes the log over by opening its own writer. The database is then
    /// [`crate::SeatOccupancy::HandedOff`].
    ///
    /// A repeat can find what an earlier handoff left: a seat that is handed off, or one that is closed. Its refusal says
    /// then that the epoch may have been handed off.
    pub async fn adapter_handoff(&mut self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        let earlier = self.database.seat_status().occupancy() == crate::SeatOccupancy::HandedOff
            || self.database.db_log.seat().is_some_and(|seat| seat.closed());
        self.hand_off_epoch(from_epoch).await.map_err(|error| if earlier { error.with_prior_use_unknown() } else { error })
    }

    async fn hand_off_epoch(&mut self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        let epoch = serving_epoch(self.database.role()).ok_or_else(no_writer)?;
        if let Some(from) = submit_step::other_epoch(from_epoch, epoch) {
            let refused = fenced(Some(epoch));
            // An epoch below the one in force has ended, and an earlier attempt of this handoff can be what ended it.
            return Err(if submit_step::departed_epoch(from, epoch) { refused.with_prior_use_unknown() } else { refused });
        }
        self.database.flush_writer().park().await?;
        self.database.db_log.seat().ok_or_else(no_writer)?.close();
        // This writer appends nothing more, whatever stops the answer.
        let head = self.database.applied_head().map_err(Anomaly::with_prior_use_unknown)?;
        let (cut, schemas) = (head.cut(), head.meta.admitted_schemas().clone());
        self.database.writes().withdraw_writer();
        self.database.seat.phase.hand_off();
        Ok(AdapterHandoff { epoch, cut, schemas })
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
            Role::Writer(epoch) => Ok(AdapterWriter { db_log: rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId(self.database.database_id())), epoch: epoch.0 }),
            Role::Follower => Err(no_writer()),
        }
    }

    /// Resolves one submission by `principal`, alone in the serial order.
    /// A retained receipt answers a retry under a departed epoch.
    /// Fresh work requires the epoch bound by its exchange.
    /// The embedding supplies visibility admitted for this call, including any authorized reader-scope assertion.
    pub async fn adapter_submit(
        &mut self, epoch: u64, principal: [u8; 32], submit: adapter::Submit,
        visibility: rtdb_domain::scope::DecisionScope,
    ) -> Result<Receipt> {
        self.adapter_submit_as(epoch, principal, None, submit, visibility).await
    }

    /// [`Self::adapter_submit`] with the authenticated stable actor that owns the submission's counters.
    pub async fn adapter_submit_as(
        &mut self, epoch: u64, principal: [u8; 32], counter_actor: Option<rtdb_bounds::owner_counter::CounterActor>, submit: adapter::Submit,
        visibility: rtdb_domain::scope::DecisionScope,
    ) -> Result<Receipt> {
        let request = GuardedWrite::adapter_admitted(principal, submit, visibility).with_counter_actor(counter_actor);
        self.database.apply_serial_transaction(&request, TransactionOrder::Bound { epoch }, rtdb_tx_contract::premises::FreshPremises::NONE)
            .await.map(|resolved| resolved.into_receipt())
    }
}

impl WriteView<'_> {
    /// The authenticated hiding digest of the frame at this cut.
    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        let state = self.database.require_prefix()?;
        let at = state.stream.lsn(rtdb_storage_encoding::coord::Version(position)).ok_or_else(frame_unavailable)?;
        if submit_step::past_head(at.0, state.head.0) { return Err(frame_unavailable()); }
        let packet = self.applied_packet(at).await?.ok_or_else(frame_unavailable)?;
        rtdb_tx::record_codec::frame_digest(packet.frame(at).ok_or_else(frame_unavailable)?)
    }

    /// The packet that committed the applied head. `None` where another writer committed it and the archive does not have it
    /// yet.
    pub async fn committed_tip(&self) -> Result<Option<CommittedPacket>> {
        self.applied_packet(self.database.require_prefix()?.head).await
    }

    /// `receipt` with the packet that committed its frame ([`Self::adapter_packet`]). A key whose answer was erased or undone
    /// has the packet of its position while memory or the archive still holds it ([`Self::erased_decision`]). No packet for
    /// any other answer that recorded none.
    pub(super) async fn submit_packet(&self, receipt: Receipt, requirement: CommitRequirement) -> AfterApply<(Receipt, Option<CommittedPacket>)> {
        let packet = match &receipt.adapter {
            Some(adapter::Evidence::Unrecorded(adapter::Refusal::RetryUnverifiable { position })) =>
                Box::pin(self.erased_decision(*position)).await,
            _ => Box::pin(self.adapter_packet(&receipt, requirement)).await?,
        };
        Ok((receipt, packet))
    }

    /// The packet of the typed decision at `position`, whose receipt no longer says what it was. The header of its frame still
    /// states that a decision was recorded there, under a commitment nobody can open once the salt went with the receipt.
    /// The position alone is already the definite answer, so a packet that cannot be read is left out and never fails it. A
    /// decision of an in-process caller states no commitment and has nothing to show.
    async fn erased_decision(&self, position: rtdb_storage_encoding::coord::Version) -> Option<CommittedPacket> {
        self.decided_packet(position).await.unwrap_or_else(|error| {
            tracing::debug!(target: "rtdb::writer::commit", position = position.0, code = error.code.name, "An erased answer goes out without its frame");
            None
        })
    }

    /// A caller-supplied receipt is a nomination. Only the durable Home row
    /// can select a frame, including after a checkpoint replaced the writer.
    pub(super) async fn reopen_adapter_frame(&self, receipt: &Receipt, requirement: CommitRequirement) -> AfterApply<Option<CommittedPacket>> {
        if !opens_frame(receipt) { return Ok(None); }
        let stored = self.current_tx_status(&receipt.key, None).await?
            .answer(&self.database.current_receipts().await?)??;
        if !stored.same_recorded_decision(receipt) {
            return Err(super::missing_receipt().into());
        }
        self.adapter_packet(&stored, requirement).await
    }

    /// The packet that holds the frame of `receipt`. The receipt supplies the position for memory and for the archive alike.
    /// A submit is one frame of an append, and the proof of the packet covers the whole append. It is the evidence that a read
    /// at the submit's cut returns ([`Self::adapter_cut_evidence`]), so a reply and a later read carry the same packet.
    /// A receipt can outlive its cut when a history floor is raised explicitly. The raise ends reads at the cut and not
    /// this retry: the archive keeps the packet until every receipt decided in its pack has passed its horizon
    /// (`Archive::evidence_bound`). `rtdb.adapter/cut-retired` therefore answers only a call that outlived the horizon of
    /// a receipt it had already read.
    /// The receipt stands, so every failure here says that the write may have applied.
    async fn adapter_packet(&self, receipt: &Receipt, requirement: CommitRequirement) -> AfterApply<Option<CommittedPacket>> {
        if !opens_frame(receipt) { return Ok(None); }
        let head = adapter::Head {
            cut: rtdb_storage_encoding::coord::LogCut {
                log: rtdb_storage_encoding::coord::LogId::of(receipt.basis.database), through: receipt.basis.version(),
            },
            time: Some(receipt.system_time),
        };
        if !receipt.adapter.as_ref().is_none_or(|answer| answer.matches_recorded_head(head)) {
            return Err(super::missing_receipt().into());
        }
        checked_packet(self.retained_packet(receipt).await?, requirement, receipt.replayed)
    }

    /// The packet at the cut of `receipt`. Below the floor a missing packet is a collected one, whichever way the lookup noticed.
    async fn retained_packet(&self, receipt: &Receipt) -> Result<Option<CommittedPacket>> {
        let found = self.timed_packet(receipt).await;
        if let Ok(Some(_)) = &found { return found; }
        rtdb_fold_persisted::read::require_retained_cut(
            self.database.require_prefix()?.transactions.head(),
            rtdb_storage_encoding::coord::TimedCut { basis: receipt.basis, system_time: receipt.system_time },
        )?;
        found
    }

    /// The packet at `position`, where its frame records a decision.
    async fn decided_packet(&self, position: rtdb_storage_encoding::coord::Version) -> Result<Option<CommittedPacket>> {
        let at = self.cut_lsn(position)?;
        let Some(packet) = self.applied_packet(at).await? else { return Ok(None) };
        let frame = packet.frame(at).ok_or_else(frame_unavailable)?;
        let decided = StoredFrame::decode(&frame.body)?.opening.header.decision_digest().is_some();
        Ok(decided.then_some(packet))
    }

    /// The packet at the cut of `receipt`, whose frame has to state the time that the receipt states.
    async fn timed_packet(&self, receipt: &Receipt) -> Result<Option<CommittedPacket>> {
        let Some(packet) = self.adapter_cut_evidence(receipt.basis.position()).await? else { return Ok(None) };
        let frame = packet.frame(self.cut_lsn(receipt.basis.version())?).ok_or_else(frame_unavailable)?;
        let recorded = StoredFrame::decode(&frame.body)?.opening.header.system_time()?;
        if !submit_step::frame_time_matches(recorded.map(|time| time.0), receipt.system_time.0) {
            return Err(super::missing_receipt());
        }
        Ok(Some(packet))
    }

    pub(super) fn require_adapter_epoch(&self, epoch: u64) -> Result<()> {
        match submit_step::bound_epoch(serving_epoch(self.database.role()), epoch) {
            submit_step::Binding::InForce => Ok(()),
            submit_step::Binding::Superseded(current) => Err(fenced(current)),
        }
    }
}

/// A packet carries the proof that its append committed, so holding one meets every requirement.
fn checked_packet(packet: Option<CommittedPacket>, requirement: CommitRequirement, replayed: bool) -> AfterApply<Option<CommittedPacket>> {
    use submit_step::PacketCheck;
    match submit_step::check_packet(requirement == CommitRequirement::KeeperQuorum, replayed, packet.is_some()) {
        PacketCheck::Accept => Ok(packet),
        PacketCheck::MissingQuorum => Err(Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE,
            "The packet needed for a keeper quorum proof is unavailable").into()),
        PacketCheck::Unproven => Err(Anomaly::from_code(crate::errors::SUBMIT_UNSEALED,
            "Nothing here shows this adapter submit's append committed").into()),
    }
}

/// Whether the frame at the receipt's cut is evidence of its outcome: an applied batch, or a recorded refusal whose header
/// signs a commitment to it. A validation and an unrecorded refusal have no frame.
fn opens_frame(receipt: &Receipt) -> bool {
    submit_step::frame_expected(receipt.decision.is_some(), matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })))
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
    retirement_due: Option<std::sync::Arc<dyn rtdb_fold_contract::obligations::DueReporter>>,
}

impl EraseSite {
    /// The database's masking marks, where its writer publishes them.
    pub fn masking_marks(&self) -> Option<&rtdb_erase_ledger::erase_ledger::MaskingMarks> {
        self.masking_marks.as_ref()
    }

    pub fn erase_dues(&self) -> Option<&dyn rtdb_fold_contract::obligations::DueReporter> {
        self.retirement_due.as_deref()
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
        }
    }
}
