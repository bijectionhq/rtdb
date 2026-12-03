//! Funded and managed-appointment dispatch, decided against the incarnation's stamp-backed decision clock.
//!
//! A booking publishes at its own position. An original that spends an offer reserves the adjacent terminal and stays
//! pending until it: signed time admits its append while the keepers' upper bound precedes the decision's close, and
//! the terminal settles it only if a fresh stamp after the acknowledgement places it within the journal cutoff.
//! Otherwise it refuses with `LATE_DURABILITY`, and a term that finds it still pending refuses it the same way.

use std::sync::Arc;

use rtdb_format::journal::Record;
use rtdb_query::read_set::{ReadSet, prefetch};
use rtdb_tx::{
    DecisionClock,
    transact::{
        FundingCommand, FundingInput, Receipt, ScopedTransact, Transact, TransactPipeline,
        TransactState, TransactionRecord, workload, Frame,
    },
};
use rtdb_types::{Result, Timestamp};

use super::pipeline::{
    AttemptError, MANAGED_APPOINTMENT_FEATURES, Planned, SCOPED_FEATURES, order_error, plan, receipt_for, resolve_at_next,
};
use super::{Lsn, MultiDatabase, Tenure, no_writer};
use crate::replay::JournalCoordinates;

pub(super) enum Ordered {
    Published(Receipt),
    Pending(PendingOriginal),
}

/// A durable funded original whose terminal is still to append; `guarded` when it spends an offer the decision
/// accepted, rather than one it refused.
pub(super) struct PendingOriginal {
    at: Lsn,
    tenure: Tenure,
    coordinates: JournalCoordinates,
    guarded: bool,
    /// The `hi` the keepers witnessed at the original's own append, which decides its terminal.
    witnessed: Timestamp,
}

/// Funded records leave this much of the journal's record limit for the envelope around the transaction.
const ENVELOPE_BYTES: usize = 1024;

impl MultiDatabase {
    pub fn supports_funded_transact(&self) -> bool {
        self.stream.max_record_bytes().is_some_and(|limit| limit > ENVELOPE_BYTES)
    }

    pub fn supports_funded_appointment(&self) -> bool {
        self.supports_funded_transact()
    }

    pub fn decision_clock(&self) -> Arc<dyn DecisionClock> {
        Arc::clone(&self.decision_clock) as Arc<dyn DecisionClock>
    }

    pub async fn managed_appointment_ready(&mut self, appointment: &workload::ManagedAppointment) -> Result<bool> {
        self.refresh().await?;
        let tenure = self.authority()?;
        self.check_managed_appointment(tenure.epoch, appointment, Timestamp::MIN).await?;
        Ok(self.supports_funded_appointment())
    }

    pub(super) async fn transact_funded_serial(
        &mut self, request: &Transact, scope: Option<ScopedTransact<'_>>, owner: [u8; 32], command: FundingCommand,
        managed: Option<&workload::ManagedAppointment>,
    ) -> Result<Receipt> {
        match self.order_funded(request, scope, owner, command, managed).await? {
            Ordered::Published(receipt) => Ok(receipt),
            Ordered::Pending(original) => self.settle_funded(original, request, scope).await,
        }
    }

    /// Appends the funded original; one that spends an offer is left pending at its reserved terminal.
    pub(super) async fn order_funded(
        &mut self, request: &Transact, scope: Option<ScopedTransact<'_>>, owner: [u8; 32], command: FundingCommand,
        managed: Option<&workload::ManagedAppointment>,
    ) -> Result<Ordered> {
        self.refresh().await?;
        let clock = Arc::clone(&self.decision_clock);
        if command.is_appointment() && !self.supports_funded_appointment() {
            return Err(rtdb_tx::transact::appointment_unavailable());
        }
        if !self.supports_funded_transact() || !clock.funded_offers_for(self.incarnation()).await {
            return Err(rtdb_tx::transact::funding_unsupported());
        }
        self.require_armed_rotation()?;
        let mut held = self.admit(request)?;
        let buffers = Arc::clone(&self.options.buffers);
        let record_limit = self.stream.max_record_bytes().ok_or_else(rtdb_tx::transact::funding_unsupported)?
            .saturating_sub(ENVELOPE_BYTES);
        let tenure = self.authority()?;
        let (mut funding, claims) = match managed {
            Some(appointment) => {
                let FundingCommand::Appointment(command) = command else { return Err(workload::denied()) };
                self.check_managed_appointment(tenure.epoch, appointment, Timestamp::MIN).await?;
                appointment.check_request(self.durable_transactions(), request, command)?;
                (FundingInput::managed_appointment(command, appointment),
                    self.tokens.verify_workload_claims(request.claims(), appointment.claim_binding()?).await)
            }
            None => (FundingInput::new(command, owner),
                self.tokens.verify_claims_in(request.claims(), scope.map(|scope| scope.labels)).await),
        };
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let durable = self.durable_transactions().clone();
        let evidence = prefetch(durable.head(), &buffers, &TransactState::funding_read_keys(request, &funding, namespace),
            durable.cut(), &mut held).await?;
        funding.verify(request, &durable, &evidence, scope, clock.as_ref()).await;
        let observed = funding.appointment_observed_at().unwrap_or(Timestamp::MIN);
        if let Some(appointment) = managed {
            self.check_managed_appointment(tenure.epoch, appointment, observed).await?;
        }
        let generation = self.state().generation;
        let coordinates = self.state().coordinates;
        let now = (self.clock)();
        let features = if managed.is_some() { MANAGED_APPOINTMENT_FEATURES }
            else if scope.is_some() { SCOPED_FEATURES }
            else { self.write_features() };
        let writer = self.writer.as_mut().ok_or_else(no_writer)?;
        let decide = |pipeline: &mut TransactPipeline, frame: Frame, reads: &ReadSet|
            pipeline.decide_funded(frame, request, reads, now, features, &claims, scope, funding, record_limit);
        let decision = resolve_at_next(writer, coordinates, command.takes_terminal(), &buffers, request, scope, &mut held, decide)
            .await?;
        let mut write = match plan(decision, tenure, generation, coordinates)?.holding(held) {
            Planned::Answer(receipt) => return self.project_receipt(receipt, scope).map(Ordered::Published),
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
                self.check_managed_appointment(tenure.epoch, appointment, observed).await?;
            }
            self.admit_timed(admit_before, cutoff).await?;
            write.admit_before = Some(admit_before);
        }
        let (witnessed, receipts) = self.commit_one(tenure, write).await?;
        if original.before.is_none() {
            return self.project_receipt(receipt_for(receipts, coordinates.position(at)?, &request.key)?, scope)
                .map(Ordered::Published);
        }
        Ok(Ordered::Pending(PendingOriginal { at, tenure, coordinates, guarded: guard.is_some(), witnessed }))
    }

    /// Appends the pending original's terminal at its reserved slot.
    async fn settle_funded(
        &mut self, original: PendingOriginal, request: &Transact, scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        let PendingOriginal { at, tenure, coordinates, guarded, witnessed } = original;
        // The terminal folds the original's witness, so replay settles or voids it on the same `hi`.
        let upper = match guarded {
            true => witnessed,
            false => Timestamp::MAX,
        };
        let (terminal, _) = self.decide_terminal(tenure, at, upper)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let terminal_at = terminal.at;
        let (_, receipts) = self.commit_one(tenure, terminal).await?;
        self.project_receipt(receipt_for(receipts, coordinates.position(terminal_at)?, &request.key)?, scope)
    }
}
