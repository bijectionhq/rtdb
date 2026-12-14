//! The adapter's submit and handoff: the entry points a route calls, over this database's ordered transaction pipeline.
//!
//! A submission is one adapter operation under its principal-scoped key, so an identical retry returns the original
//! receipt. It applies only while the writer binding's epoch is this database's writer epoch at the ordered append:
//! the check runs under the database's lock, and the append itself is fenced by the keepers under that writer epoch.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_log::{fenced_end, no_writer};
use rtdb_log::write_anomaly;
use logkeeper_contract::Refusal;
use rtdb_log::{sealed_frame::SealedFrame, writer_seal::WriterSeal};
use rtdb_tx::transact::{Receipt, GuardedWrite};
use rtdb_typed::submit::AdapterHandoff;
use rtdb_typed::submit::{self as adapter, AdapterWriter};
use rtdb_value::{
    coord::SpeculativeGeneration,
    error::{ADAPTER_FENCED, Anomaly, ConflictKind, Kind, Result, RouteRefusal},
};

/// A serving scope that fresh work must still hold.
#[derive(Clone)]
pub struct SubmitScope {
    pub epoch: u64,
    pub pool: Option<String>,
}

/// Fresh admission, basis and progress of one typed submit.
#[derive(Default)]
pub struct SubmitOptions {
    pub serving_scope: Option<SubmitScope>,
    pub require_dedicated_turn: bool,
    pub span: bool,
    pub basis_generation: Option<SpeculativeGeneration>,
    pub generation_lease: Option<rtdb_typed::generation_floor::GenerationLease>,
    pub decided: Option<tokio::sync::oneshot::Sender<adapter::Decided>>,
}

pub fn not_seat() -> Anomaly {
    Anomaly::from_code(Kind::Route(RouteRefusal::NotSeat).code(), "The seat publishes no speculative head")
}

impl super::WriterCore {
    /// Requires a live basis before deciding fresh work, after settling the authenticated key.
    pub(super) fn require_speculative_basis(&self, basis: Option<SpeculativeGeneration>) -> Result<()> {
        if let Some(basis) = basis
            && !self.write_state.writer.as_ref().is_some_and(|writer| {
                !writer.recovering && writer.pipeline.generation() == basis
            })
        {
            return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::GenerationEnded).code(),
                "The speculative basis generation ended").with_prior_use_unknown());
        }
        Ok(())
    }
}



use super::{writer::{TransactionOrder, Writes, WriteView}, Role, seat::SeatLifecycle};

pub fn fenced(current: Option<u64>) -> Anomaly {
    let error = Anomaly::from_code(crate::errors::FENCED, "The adapter writer binding was superseded");
    match current {
        Some(epoch) => error.with_context("epoch", epoch.into()),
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
    /// than after the keepers find this writer silent. The database is then [`crate::SeatStatus::handed_off`].
    pub async fn adapter_handoff(&mut self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        let epoch = match self.database.role() {
            Role::Writer(current) => current.0,
            Role::Follower => return Err(no_writer()),
        };
        if from_epoch.is_some_and(|from| from != epoch) {
            return Err(fenced(Some(epoch)));
        }
        self.database.flush_writer().park().await?;
        let seat = self.database.db_log.seat().cloned().ok_or_else(no_writer)?;
        seat.stand().mark_fenced();
        fenced_end(seat.log.verifier.as_ref(), &seat.segment(),
            seat.log.maintenance.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
        let cut = self.database.head().cut();
        let version = super::seat::seat_version(&seat).await?.0;
        let last_writer = seat.segment().genesis.writer;
        self.database.seat.epoch = None;
        self.database.writes().withdraw_writer();
        self.database.seat.mark_handed_off();
        Ok(AdapterHandoff { epoch, cut, version, last_writer })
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
        self.database.apply_serial_transaction(&GuardedWrite::adapter_admitted(principal, submit, visibility), TransactionOrder::Bound { epoch }, None)
            .await.map(|resolved| resolved.receipt)
    }
}

impl WriteView<'_> {
    /// The authenticated hiding digest of the frame at this cut.
    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        let state = self.database.state();
        let at = state.stream.lsn(rtdb_value::coord::Version(position)).ok_or_else(frame_unavailable)?;
        if at > state.head { return Err(frame_unavailable()); }
        let cut = rtdb_value::coord::Cut::new(self.database.options.database.into_bytes(), position);
        self.original_home_frame(cut, at, None).await?.map(|frame| frame.digest()).ok_or_else(frame_unavailable)
    }

    /// The writer's seal of the committed tip, signed now under its segment's key: no keeper is asked. `None` on a
    /// database whose writer this node does not hold.
    pub async fn tip_seal(&self) -> Result<Option<WriterSeal>> {
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let genesis = seat.segment().genesis;
        let head = self.database.state().head;
        if head < genesis.base {
            return Ok(Some(WriterSeal { genesis, seal: None }));
        }
        let seal = seat.writer.committed_seal(head).await
            .map_err(|error| rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)))?;
        Ok(Some(WriterSeal { genesis, seal: Some(seal) }))
    }

    /// The seal of the batch holding the cut at version `position`, with the genesis needed to verify it after a drop.
    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let at = self.cut_lsn(rtdb_value::coord::Version(position))?;
        let Some(seat) = self.database.db_log.seat() else { return Ok(self.kept_cut(at).await?.map(|cut| cut.witness)); };
        if at > self.database.state().head {
            return Ok(None);
        }
        let stand = seat.stand();
        let Some(holding) = stand.newest_first().find(|segment| at >= segment.genesis.base) else { return Ok(self.kept_cut(at).await?.map(|cut| cut.witness)); };
        let sealed = |seal| Ok(Some(WriterSeal { genesis: holding.genesis.clone(), seal: Some(seal) }));
        let failed = |error| Err(rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)));
        match seat.writer.committed_seal_holding(at).await {
            Ok(seal) => return sealed(seal),
            Err(Refusal::NotFound | Refusal::Needed { .. } | Refusal::Uncommitted { .. } | Refusal::Fenced | Refusal::NotWriter) => {}
            Err(error) => return failed(error),
        }
        match seat.log.segments.seal_holding(holding, at).await {
            Ok(seal) => sealed(seal),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(self.kept_cut(at).await?.map(|cut| cut.witness)),
            Err(error) => failed(error),
        }
    }

    /// `receipt` with the seal a typed submit asked for: none for a receipt-only submit, and for an Exact one its own
    /// frame with that frame's inclusion proof under the original seal of the batch holding it
    /// ([`Self::adapter_exact_seal`]).
    pub(super) async fn submit_seal(&self, receipt: Receipt, seal: adapter::SubmitSeal) -> Result<(Receipt, Option<SealedFrame>)> {
        match seal {
            adapter::SubmitSeal::ReceiptOnly => Ok((receipt, None)),
            adapter::SubmitSeal::Exact => {
                let seal = self.adapter_exact_seal(&receipt).await?;
                Ok((receipt, seal))
            }
        }
    }

    /// The receipt supplies the original frame position for both the live lookup and the packed archive.
    /// A submit is one frame of a group's batch: the batch's seal holds its position, `previous_last < position <= last`,
    /// and the frame's inclusion proof opens it under that seal. It is the Exact evidence a read at the submit's cut
    /// returns ([`Self::original_home_frame`]), so a reply and a later read carry the same seal and frame.
    pub async fn adapter_exact_seal(&self, receipt: &Receipt) -> Result<Option<SealedFrame>> {
        if receipt.extension.is_some() || !matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })) {
            return Ok(None);
        }
        let seal = self.original_home_frame(receipt.basis, self.cut_lsn(receipt.basis.version())?, None).await?;
        if !receipt.replayed && seal.is_none() {
            return Err(Anomaly::from_code(crate::errors::SUBMIT_UNSEALED, "An adapter submit's batch has no stored seal, so its writer cannot seal it"));
        }
        Ok(seal)
    }

    pub(super) fn require_adapter_epoch(&self, epoch: u64) -> Result<()> {
        match self.database.role() {
            Role::Writer(current) if current.0 == epoch => Ok(()),
            Role::Writer(current) => Err(fenced(Some(current.0))),
            Role::Follower => Err(fenced(None)),
        }
    }
}

/// Passive: what an erase act reads of the database it runs in.
#[derive(Clone)]
pub struct EraseSite {
    pub store: std::sync::Arc<UnitStore>,
    pub buffers: std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    pub domain: String,
    pub database: uuid::Uuid,
    /// How many of the database's erases may wait for their erase job before another is refused.
    pub erase_backlog: usize,
    pub erase_inflight: rtdb_fold_core::erasure::EraseInflight,
    masking_marks: Option<rtdb_erase_ledger::erase_ledger::MaskingMarks>,
    retirement_due: Option<std::sync::Arc<dyn crate::due::DueReporter>>,
}

/// An erase whose ledger entry is covered by its issuer's publication boundary.
pub struct CommittedErase(rtdb_erase_ledger::erase_ledger::Entry);

impl CommittedErase {
    pub fn into_entry(self) -> rtdb_erase_ledger::erase_ledger::Entry { self.0 }
}

impl EraseSite {
    pub fn purge_archive(&self) -> Option<rtdb_erase_ledger::purge_archive::PurgeArchive<'_>> {
        self.masking_marks.as_ref().map(|marks| marks.purge_archive())
    }

    pub async fn arm_erase_collection(&self) -> Result<()> {
        if let Some(reporter) = &self.retirement_due {
            reporter.arm_erase_collection(self.database).await?;
        }
        Ok(())
    }

    /// Reads the erase named by the receipt, after checking publication where the domain has masking registers.
    pub async fn committed_entry(&self, issuer: uuid::Uuid, position: u64) -> Result<Option<CommittedErase>> {
        let entry = match &self.masking_marks {
            Some(marks) => marks.committed_entry(self.store.as_ref(), issuer, position).await,
            None => rtdb_erase_ledger::erase_ledger::written_entry(self.store.as_ref(), &self.domain, issuer, position).await,
        }?;
        Ok(entry.map(CommittedErase))
    }
}

impl super::erasure::ErasureView<'_> {
    pub fn erase_site(&self) -> EraseSite {
        EraseSite {
            store: std::sync::Arc::clone(&self.database.store),
            buffers: std::sync::Arc::clone(&self.database.buffers),
            domain: self.database.options.domain.clone(),
            database: self.database.options.database,
            erase_backlog: self.database.options.erase_backlog,
            erase_inflight: self.database.options.erase_inflight,
            masking_marks: self.database.options.masking_marks.clone(),
            retirement_due: if self.database.options.reclaim.retires_erase_ledger() {
                self.database.options.due_reporter.clone()
            } else {
                None
            },
        }
    }
}
