//! Funded and managed-appointment dispatch, decided against the database id's stamp-backed decision clock.
//!
//! A booking publishes at its own position. An original that spends an offer reserves the adjacent terminal and stays
//! pending until it: signed time admits its append while the keepers' upper bound precedes the decision's close, and
//! the terminal settles it only if a fresh stamp after the acknowledgement places it within the log cutoff.
//! Otherwise it refuses with `LATE_DURABILITY`, and a term that finds it still pending refuses it the same way.

use rtdb_log::no_writer;
use std::sync::Arc;

use rtdb_format::log_record::Record;
use rtdb_fold_persisted::persisted::{ReadSet, prefetch};
use rtdb_tx::{DecisionClock, funding_unsupported};
use rtdb_tx::transact::{FundedDecisionInput, FundingCommand, FundingInput, Receipt, ScopedTransact, Transact, TransactState, TransactionRecord, workload, Frame};
use crate::speculation::SpeculativeHead;
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::writer::{
    AttemptError, MANAGED_APPOINTMENT_FEATURES, Planned, SCOPED_FEATURES, order_error, plan, receipt_for, resolve_at_next,
};
use super::{Lsn, writer::{Writes, WriteView}, AppendAuthority};
use rtdb_log::frame_header::FrameCoordinates;

pub(super) enum Ordered {
    Published(Box<Receipt>),
    Pending(PendingOriginal),
}

/// A durable funded original whose terminal is still to append; `guarded` when it spends an offer the decision
/// accepted, rather than one it refused.
pub(super) struct PendingOriginal {
    at: Lsn,
    writer_epoch: AppendAuthority,
    stream: FrameCoordinates,
    guarded: bool,
    /// The `hi` the keepers witnessed at the original's own append, which decides its terminal.
    witnessed: Timestamp,
}

/// Funded records leave this much of the log's record limit for the envelope around the transaction.
const ENVELOPE_BYTES: usize = 1024;

impl Writes<'_> {
    pub async fn managed_appointment_ready(&mut self, appointment: &workload::ManagedAppointment) -> Result<bool> {
        self.database.refresh().await?;
        let writer_epoch = self.database.authority()?;
        self.database.write_view().check_managed_appointment(writer_epoch.epoch, appointment, Timestamp::MIN).await?;
        Ok(self.database.write_view().supports_funded_appointment())
    }

    pub(super) async fn execute_funded(
        &mut self, request: &Transact, scope: Option<ScopedTransact<'_>>, owner: [u8; 32], command: FundingCommand,
        managed: Option<&workload::ManagedAppointment>,
    ) -> Result<Receipt> {
        match self.order_funded(request, scope, owner, command, managed).await? {
            Ordered::Published(receipt) => Ok(*receipt),
            Ordered::Pending(original) => self.settle_funded(original, request, scope).await,
        }
    }

    /// Appends the funded original; one that spends an offer is left pending at its reserved terminal.
    pub(super) async fn order_funded(
        &mut self, request: &Transact, scope: Option<ScopedTransact<'_>>, owner: [u8; 32], command: FundingCommand,
        managed: Option<&workload::ManagedAppointment>,
    ) -> Result<Ordered> {
        self.database.refresh().await?;
        let limits = self.database.db_log.cell_limits()?;
        let clock = Arc::clone(&self.database.write_state.decision_clock);
        if command.is_appointment() && !self.database.write_view().supports_funded_appointment() {
            return Err(rtdb_tx::transact::appointment_unavailable());
        }
        if !self.database.write_view().supports_funded_transact() || !clock.funded_offers_for(self.database.database_id()).await {
            return Err(funding_unsupported());
        }
        self.database.erasure().require_armed_erasure()?;
        let mut held = self.database.write_view().admit(request)?;
        let buffers = Arc::clone(&self.database.buffers);
        let record_limit = limits.max_record_bytes.saturating_sub(ENVELOPE_BYTES);
        let writer_epoch = self.database.authority()?;
        let (mut funding, claims) = match managed {
            Some(appointment) => {
                let FundingCommand::Appointment(command) = command else { return Err(rtdb_tx::transaction_api::workload::denied()) };
                self.database.write_view().check_managed_appointment(writer_epoch.epoch, appointment, Timestamp::MIN).await?;
                appointment.check_request(self.database.durable_transactions(), request, command)?;
                (FundingInput::managed_appointment(command, appointment),
                    self.database.custody.tokens().verify_workload_claims(request.claims(), appointment.claim_binding()?).await)
            }
            None => (FundingInput::new(command, owner),
                self.database.custody.tokens().verify_claims_in(request.claims(), scope.map(|scope| scope.labels)).await),
        };
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let durable = self.database.durable_transactions().clone();
        let evidence = prefetch(durable.head(), &buffers, &TransactState::funding_read_keys(request, &funding, namespace),
            durable.cut(), &mut held).await?;
        funding.verify(request, &durable, &evidence, scope, clock.as_ref()).await;
        let observed = funding.appointment_observed_at().unwrap_or(Timestamp::MIN);
        if let Some(appointment) = managed {
            self.database.write_view().check_managed_appointment(writer_epoch.epoch, appointment, observed).await?;
        }
        let commit_ts = self.database.commit_time().await?;
        let stream = self.database.state().stream;
        let now = (self.database.clock)();
        let features = if managed.is_some() { MANAGED_APPOINTMENT_FEATURES }
            else if scope.is_some() { SCOPED_FEATURES }
            else { self.database.write_view().write_features() };
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let decide = |pipeline: &mut SpeculativeHead, frame: Frame, reads: &ReadSet| {
            pipeline.decide_funded(FundedDecisionInput {
                frame: frame.with_commit_ts(commit_ts), request, now, features, authority: scope, funding, record_limit,
            }, reads, &claims)
        };
        // A managed appointment's receiver time is a floor of the grant's time, as it was of the decision's own.
        let floor = now.max(funding.receiver_time().unwrap_or(Timestamp::MIN));
        let ask = super::sequencer::GrantRequest::observed(floor, command.takes_terminal());
        let grant = writer.grant(stream, ask)?;
        let decision = resolve_at_next(writer, stream, grant, &buffers, request, scope, &mut held, decide)
            .await?;
        let mut write = match plan(decision, writer_epoch, stream)?.holding(held) {
            Planned::Answer(receipt) => return self.database.write_view().project_receipt(receipt, scope).await.map(|receipt| Ordered::Published(Box::new(receipt))),
            Planned::Append(write) => write,
        };
        let original = match &write.entry.record {
            Record::Tx { payload, .. } => match TransactionRecord::decode(payload)? {
                TransactionRecord::Tx(tx) => tx,
                _ => return Err(order_error("The funded command must append one resolved transaction")),
            },
            _ => return Err(order_error("The funded command must append one transaction envelope")),
        };
        let guard = original.funded_guard()?;
        let at = write.at;
        if let Some((_, decision_before, cutoff)) = guard {
            let admit_before = managed.map_or(decision_before, |appointment| decision_before.min(appointment.expires_at()));
            if let Some(appointment) = managed {
                self.database.write_view().check_managed_appointment(writer_epoch.epoch, appointment, observed).await?;
            }
            self.database.write_view().admit_timed(admit_before, cutoff).await?;
            write.admit_before = Some(admit_before);
        }
        let (witnessed, receipts) = self.commit_one(writer_epoch, write).await?;
        if !original.needs_terminal() {
            return self.database.write_view().project_receipt(receipt_for(receipts, stream.version(at)?.0, &request.key)?, scope).await
                .map(|receipt| Ordered::Published(Box::new(receipt)));
        }
        Ok(Ordered::Pending(PendingOriginal { at, writer_epoch, stream, guarded: guard.is_some(), witnessed }))
    }

    /// Appends the pending original's terminal at its reserved slot.
    async fn settle_funded(
        &mut self, original: PendingOriginal, request: &Transact, scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        let PendingOriginal { at, writer_epoch, stream, guarded, witnessed } = original;
        // The terminal folds the original's witness, so replay settles or voids it on the same `hi`.
        let upper = match guarded {
            true => witnessed,
            false => Timestamp::MAX,
        };
        let (terminal, _) = self.decide_terminal(writer_epoch, at, upper)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let terminal_at = terminal.at;
        let (_, receipts) = self.commit_one(writer_epoch, terminal).await?;
        self.database.write_view().project_receipt(receipt_for(receipts, stream.version(terminal_at)?.0, &request.key)?, scope).await
    }
}

impl super::MultiDatabase {
    /// A funded transaction for the shard writer that owns it, at N > 1 (SHARD-v1 §3): the route checks what the
    /// database holds as today's writer does (the funded offers, the armed erasure, the keepers' time), and the writer
    /// verifies the funding and the appointment at the head it decides at. A scoped funded transaction is refused
    /// [`SHARD_UNSUPPORTED`](super::shard::SHARD_UNSUPPORTED) definitely, before any shard decides it: its receipt's
    /// projection counts the `rtdb$batches` rows of every shard's stream, so it is never inside one place until
    /// cross-shard transactions (SHARD-v1 §6).
    pub(super) async fn shard_funded(
        &self, transact: Transact, scoped: bool, owner: [u8; 32], command: FundingCommand,
        managed: Option<Box<workload::ManagedAppointment>>,
    ) -> Result<super::shard::ShardRequest> {
        if scoped {
            return Err(rtdb_value::error::Anomaly::unsupported(super::shard::SHARD_UNSUPPORTED,
                "A database of shards runs no scoped funded transaction in stage 1"));
        }
        let limits = self.db_log.cell_limits()?;
        let clock: Arc<dyn DecisionClock> = self.write_state.decision_clock.clone();
        if command.is_appointment() && !self.write_view().supports_funded_appointment() {
            return Err(rtdb_tx::transact::appointment_unavailable());
        }
        if !self.write_view().supports_funded_transact() || !clock.funded_offers_for(self.database_id()).await {
            return Err(funding_unsupported());
        }
        self.erasure().require_armed_erasure()?;
        let keeper_upper = self.keeper_time().await?.upper;
        let (funding, claims, appointment_reads, features) = match managed.as_deref() {
            Some(appointment) => {
                let FundingCommand::Appointment(appointment_command) = command else { return Err(rtdb_tx::transaction_api::workload::denied()) };
                (FundingInput::managed_appointment(appointment_command, appointment),
                    self.custody.tokens().verify_workload_claims(transact.claims(), appointment.claim_binding()?).await,
                    appointment.read_keys(&self.options.lineage_keys), MANAGED_APPOINTMENT_FEATURES)
            }
            None => (FundingInput::new(command, owner), self.custody.tokens().verify_claims_in(transact.claims(), None).await,
                std::collections::BTreeSet::new(), self.write_view().write_features()),
        };
        let entry = super::shard::FundedEntry {
            command, funding, managed, appointment_reads, claims, features,
            record_limit: limits.max_record_bytes.saturating_sub(ENVELOPE_BYTES), clock, keeper_upper,
            memory: Arc::clone(&self.options.memory), witnesses: Arc::clone(&self.seat.time_witnesses),
        };
        Ok(super::shard::ShardRequest::Funded { transact, entry: Box::new(entry) })
    }
}

impl WriteView<'_> {
    pub fn supports_funded_transact(&self) -> bool {
        self.database.db_log.cell_limits().is_ok_and(|limits| limits.max_record_bytes > ENVELOPE_BYTES)
    }

    pub fn supports_funded_appointment(&self) -> bool {
        self.supports_funded_transact()
    }
}
