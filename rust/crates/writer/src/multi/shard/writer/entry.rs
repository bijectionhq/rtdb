//! What each kind of write adds to a shard writer's decision (SHARD-v1 §3): a granted serving write's expiry, a funded
//! write's funding, which the writer verifies at the head it decides at, and a workload request, which the writer
//! prepares there, as today's writer does at its own head.
//!
//! The router checks what the database holds (the grant's epoch, the funding route's offers, the keepers' time) and
//! the writer what its shard's head holds. A funded or a workload request runs alone in its batch, so its preparation
//! is never behind a decision of the same batch.

use std::{borrow::Cow, collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{meta::FoldMetaView, persisted::{ReadKey, prefetch}, table_catalog::Admission};
use rtdb_keys::claims::ClaimVerifier;
use rtdb_tx::DecisionClock;
use rtdb_tx::transact::{FundingCommand, FundingInput, Receipt, Transact, TransactState, TransactionRecord, read_until, workload};
use rtdb_tx::transaction_api::workload::{Family as WorkloadFamily, denied as workload_denied};
use rtdb_unit_store::crypt::tokens::VerifiedClaims;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};

use super::ShardWriter;

/// A request routed to a shard writer.
pub enum ShardRequest {
    /// An ordinary transaction.
    Plain(Transact),
    /// A serving write under a workload grant, refused once the grant expires before its decision.
    Granted { transact: Transact, expiry: Timestamp },
    /// A funded transaction: an offer it spends, a booking, or a managed appointment's command.
    Funded { transact: Transact, entry: Box<FundedEntry> },
    /// A workload request, prepared at home's head: an answer, or the transaction it appends.
    Workload(Box<WorkloadEntry>),
}

impl ShardRequest {
    /// The transaction the request runs: `None` for a workload request, whose transaction its preparation makes.
    pub fn transact(&self) -> Option<&Transact> {
        match self {
            Self::Plain(transact) | Self::Granted { transact, .. } | Self::Funded { transact, .. } => Some(transact),
            Self::Workload(_) => None,
        }
    }

    /// Whether the request runs alone in its batch: a funded or a workload request, verified or prepared at the head
    /// its decision is taken at.
    pub(super) fn alone(&self) -> bool {
        matches!(self, Self::Funded { .. } | Self::Workload(_)) || self.adapter()
    }

    /// Whether the request is an adapter submission: it runs alone, and home appends its frame alone, so its Exact
    /// seal is its own append's, as today's.
    pub(super) fn adapter(&self) -> bool { self.transact().is_some_and(|transact| transact.adapter_submit().is_some()) }
}

/// What a funded transaction brings to its shard writer, checked by the router against what the database holds.
pub struct FundedEntry {
    pub command: FundingCommand,
    pub funding: FundingInput,
    /// The managed appointment the command runs under, checked current at the writer's head.
    pub managed: Option<Box<workload::ManagedAppointment>>,
    /// The keys that show the appointment current; empty without one.
    pub appointment_reads: BTreeSet<ReadKey>,
    pub claims: VerifiedClaims,
    pub features: &'static [&'static str],
    /// The largest transaction record the decision may write.
    pub record_limit: usize,
    pub clock: Arc<dyn DecisionClock>,
    /// The keepers' time the router read: a floor of the time the appointment is checked current at.
    pub keeper_upper: Timestamp,
    pub memory: Arc<MemoryBudget>,
    /// The keepers' signed time, which refuses a guarded original whose decision witnessed time already shows late
    /// before it is submitted, as today's writer does (`admit_timed`).
    pub witnesses: Arc<dyn rtdb_log::WitnessSource>,
}

/// What a workload request brings to home's writer.
pub struct WorkloadEntry {
    pub request: workload::Request,
    /// The keys its preparation and its terminal's check read.
    pub read_keys: BTreeSet<ReadKey>,
    pub claims: VerifiedClaims,
    /// The keepers' time the router read: a floor of the time its expiry is checked at.
    pub keeper_upper: Timestamp,
    pub memory: Arc<MemoryBudget>,
    /// The database's custody vault, which seals a timed custody or original-family write's custody, as today's writer
    /// does, under the origins of the custody groups home's head holds.
    pub vault: rtdb_unit_store::crypt::CustodyVault,
}

/// A request ready to decide.
pub(super) struct Ready<'a> {
    pub(super) transact: Cow<'a, Transact>,
    pub(super) kind: Kind<'a>,
}

pub(super) enum Kind<'a> {
    Plain,
    Granted { expiry: Timestamp },
    Funded(&'a FundedEntry),
    /// `custody`: a timed custody or original-family write, whose custody is prepared and which decides under
    /// [`ROW_CUSTODY`](rtdb_tx::transaction_api::ROW_CUSTODY), as today's writer does.
    Workload { entry: &'a WorkloadEntry, admission: Box<workload::Admission>, custody: bool },
}

impl Kind<'_> {
    /// A granted serving write's grant must outlive its decision.
    pub(super) fn check_grant(&self, now: Timestamp) -> Result<()> {
        match self {
            Self::Granted { expiry } if now >= *expiry => Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                "The workload grant expired before the writer decision")),
            _ => Ok(()),
        }
    }

    /// Whether the request asks a framed grant `(v, v + 1)`: its original stays pending until its terminal.
    pub(super) fn framed(&self, transact: &Transact) -> bool {
        match self {
            Self::Plain | Self::Granted { .. } => transact.takes_terminal(None),
            Self::Funded(entry) => entry.command.takes_terminal(),
            Self::Workload { admission, .. } => transact.takes_terminal(Some(admission)),
        }
    }

    /// The claims the request's own route verified: `None` for one whose claims the batch opens.
    pub(super) fn claims(&self) -> Option<&VerifiedClaims> {
        match self {
            Self::Plain | Self::Granted { .. } => None,
            Self::Funded(entry) => Some(&entry.claims),
            Self::Workload { entry, .. } => Some(&entry.claims),
        }
    }

    /// What decides the terminal of the timed write appended as `record`, at `index` in its batch: the keepers'
    /// witness at the append that held it (§5); none for a funded original no guard binds, as today's writer settles
    /// it; the witness, if a workload's terminal check still passes by it.
    pub(super) fn terminal_clock(&self, record: &[u8], index: usize) -> Result<TerminalClock> {
        Ok(match self {
            Self::Plain | Self::Granted { .. } => TerminalClock::Witness,
            Self::Funded(_) => match TransactionRecord::decode(record)? {
                TransactionRecord::Tx(tx) if tx.funded_guard()?.is_none() => TerminalClock::Unguarded,
                TransactionRecord::Tx(_) => TerminalClock::Witness,
                _ => return Err(Anomaly::fault("rtdb/transaction-order", "The funded command must append one resolved transaction")),
            },
            Self::Workload { .. } => TerminalClock::Checked(index),
        })
    }
}

impl ShardWriter {
    /// The `admit_before` of the decision `record` that `kind` appends (SHARD-v1 §5), checked first against the
    /// keepers' signed time where today's writer checks it: a guarded funded original's decision close, bounded by its
    /// managed appointment's expiry, refused late once signed time reaches it or it lies past its log cutoff; a
    /// workload original's timed cutoff, or its request's expiry. Home refuses the batch at its append once the
    /// witnessed lower bound reaches it. `None` for any other decision.
    pub(super) async fn admit_before(kind: &Kind<'_>, record: &[u8]) -> Result<Option<Timestamp>> {
        match kind {
            Kind::Funded(entry) => {
                let TransactionRecord::Tx(tx) = TransactionRecord::decode(record)? else {
                    return Err(Anomaly::fault("rtdb/transaction-order", "The funded command must append one resolved transaction"));
                };
                let Some((_, decision_before, cutoff)) = tx.funded_guard()? else { return Ok(None) };
                let admit_before = entry.managed.as_ref()
                    .map_or(decision_before, |appointment| decision_before.min(appointment.expires_at()));
                if admit_before > cutoff.before() || rtdb_log::signed_time::fresh(entry.witnesses.as_ref()).await?.lower >= admit_before {
                    return Err(decision_late());
                }
                Ok(Some(admit_before))
            }
            Kind::Workload { entry, admission, .. } => Ok(Some(admission.cutoff().unwrap_or(entry.request.expires_at))),
            Kind::Plain | Kind::Granted { .. } => Ok(None),
        }
    }
}

/// Today's refusal of a timed decision that signed time shows late before its append (`admit_timed`).
fn decision_late() -> Anomaly {
    Anomaly::incorrect("rtdb.clock/decision-late", "The timed Store decision window has closed by signed time")
}

/// What decides a timed write's terminal ([`Kind::terminal_clock`]).
#[derive(Clone, Copy, Debug)]
pub(super) enum TerminalClock {
    Witness,
    Unguarded,
    /// The witness if the workload request at this index of the batch still passes its terminal check by it.
    Checked(usize),
}

impl ShardWriter {
    /// `request` ready to decide, or its answer: a workload request is prepared at the head, after this writer settled
    /// what its last batch left unknown.
    pub(super) async fn ready<'a>(&mut self, request: &'a ShardRequest) -> std::result::Result<Ready<'a>, Result<workload::Reply>> {
        match request {
            ShardRequest::Plain(transact) => Ok(Ready { transact: Cow::Borrowed(transact), kind: Kind::Plain }),
            ShardRequest::Granted { transact, expiry } => Ok(Ready { transact: Cow::Borrowed(transact), kind: Kind::Granted { expiry: *expiry } }),
            ShardRequest::Funded { transact, entry } => Ok(Ready { transact: Cow::Borrowed(transact), kind: Kind::Funded(entry) }),
            ShardRequest::Workload(entry) => {
                if let Err(error) = self.settle().await {
                    return Err(Err(error));
                }
                match self.prepare_workload(entry).await {
                    Ok(Ok(ready)) => Ok(ready),
                    Ok(Err(reply)) => Err(Ok(reply)),
                    Err(error) => Err(Err(error)),
                }
            }
        }
    }

    /// Prepares a workload request at this writer's head, as today's writer does at its own: its answer, or the
    /// transaction it appends. A custody or original-family write with a cutoff is refused once its decision time or
    /// the log's witnessed lower bound reaches the cutoff, before and after its custody is sealed, and its effect is
    /// checked by that bound at the head, as today's writer prepares it (SHARD-v1 §5: home is its appender).
    async fn prepare_workload<'a>(&self, entry: &'a WorkloadEntry) -> Result<std::result::Result<Ready<'a>, workload::Reply>> {
        let durable = self.pipeline.durable().clone();
        let decision_time = (self.clock)().max(durable.cut().system_time.next()?);
        entry.request.check_expiry(entry.keeper_upper.max(decision_time))?;
        let mut reads = Admission::read(&entry.memory)?;
        let (prepared, _) = read_until(durable.head(), &self.buffers, &mut reads, entry.read_keys.clone(),
            |set| entry.request.prepare(&durable, set, decision_time)).await?;
        match prepared {
            workload::Prepared::Answer(reply) => Ok(Err(reply)),
            workload::Prepared::Append { mut transaction, admission } => {
                let custody = matches!(admission.family(), WorkloadFamily::CustodyWrite | WorkloadFamily::OriginalFamilyWrite);
                let custody = match admission.cutoff().filter(|_| custody) {
                    Some(cutoff) => {
                        self.prepare_custody(entry, &durable, &mut transaction, decision_time, cutoff).await?;
                        true
                    }
                    None => false,
                };
                Ok(Ok(Ready { transact: Cow::Owned(transaction), kind: Kind::Workload { entry, admission: Box::new(admission), custody } }))
            }
        }
    }

    /// A timed custody or original-family write's custody, prepared as today's writer prepares it: refused once its
    /// decision time or the witnessed lower bound home's append checks reaches its cutoff, its claims held to what its
    /// route verified, its custody sealed under the origins home's head holds, the bound read again, and its effect
    /// checked by that bound at the head.
    async fn prepare_custody(
        &self, entry: &WorkloadEntry, durable: &TransactState, transaction: &mut Transact, decision_time: Timestamp, cutoff: Timestamp,
    ) -> Result<()> {
        if decision_time >= cutoff || self.port.witnessed_lower() >= cutoff {
            return Err(workload_denied());
        }
        for claim in transaction.claims() {
            entry.claims.verify(claim)?;
        }
        let vault = entry.vault.clone().with_origins(durable.head().meta.custody_origins());
        rtdb_tx::transact::prepare_custody(transaction, &vault).await?;
        let clock = self.port.witnessed_lower();
        if clock >= cutoff {
            return Err(workload_denied());
        }
        let mut reads = Admission::read(&entry.memory)?;
        read_until(durable.head(), &self.buffers, &mut reads, entry.read_keys.clone(),
            |set| entry.request.check_effect(durable, set, clock)).await?;
        Ok(())
    }

    /// Verifies a funded request's funding at this writer's head, as today's writer does before its decision, and a
    /// managed appointment current before and after: the funding the decision spends.
    pub(super) async fn verify_funding(&self, request: &Transact, entry: &FundedEntry, admission: &mut Admission) -> Result<FundingInput> {
        let durable = self.pipeline.durable().clone();
        let mut funding = entry.funding;
        if let Some(appointment) = &entry.managed {
            let FundingCommand::Appointment(command) = entry.command else { return Err(workload_denied()) };
            self.appointment_current(appointment, entry, &durable, Timestamp::MIN).await?;
            appointment.check_request(&durable, request, command)?;
        }
        let keys = TransactState::funding_read_keys(request, &funding, None);
        let evidence = prefetch(durable.head(), &self.buffers, &keys, durable.cut(), admission).await?;
        funding.verify(request, &durable, &evidence, None, entry.clock.as_ref()).await;
        if let Some(appointment) = &entry.managed {
            self.appointment_current(appointment, entry, &durable, funding.appointment_observed_at().unwrap_or(Timestamp::MIN)).await?;
        }
        Ok(funding)
    }

    async fn appointment_current(
        &self, appointment: &workload::ManagedAppointment, entry: &FundedEntry, durable: &TransactState, at: Timestamp,
    ) -> Result<()> {
        let now = entry.keeper_upper.max(durable.cut().system_time.next()?).max(at);
        let mut reads = Admission::read(&entry.memory)?;
        read_until(durable.head(), &self.buffers, &mut reads, entry.appointment_reads.clone(),
            |set| appointment.check_current(durable, set, now)).await?;
        Ok(())
    }

    /// The clock a workload's terminal is decided by: the witness `upper` if its terminal check passes by it at this
    /// writer's head, which holds its original, and otherwise none, which voids it.
    pub(super) async fn workload_terminal_clock(&self, entry: &WorkloadEntry, upper: Timestamp) -> Timestamp {
        let durable = self.pipeline.durable().clone();
        let checked = match Admission::read(&entry.memory) {
            Ok(mut reads) => read_until(durable.head(), &self.buffers, &mut reads, entry.read_keys.clone(),
                |set| entry.request.check_terminal(&durable, set, upper, &entry.claims)).await.map(drop),
            Err(error) => Err(error),
        };
        if checked.is_ok() { upper } else { Timestamp::MAX }
    }
}

/// The receipt a plain transaction's answer carries.
pub(super) fn receipt_of(reply: workload::Reply) -> Result<Receipt> {
    match reply {
        workload::Reply::Receipt(receipt) => Ok(receipt),
        _ => Err(Anomaly::fault("rtdb/transaction-order", "A transaction is answered by its receipt")),
    }
}
