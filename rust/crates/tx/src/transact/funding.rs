use super::*;
use super::state::View;
use crate::{DecisionClock, DecisionObservation, clock_slot_reading};
use rtdb_types::TimedJournalCutoff;

pub(super) mod appointment;
use appointment::{Appointment, AppointmentCommand, AppointmentSample};

pub const DECISION_CLOCK_OFFER: &str = "transact.decision-clock-offer";

#[derive(Clone, Copy, Debug)]
pub enum FundingCommand {
    Book { predecessor: Basis, booking: [u8; 16] },
    Consume { booking: [u8; 16] },
    Appointment(AppointmentCommand),
}

impl FundingCommand {
    pub fn is_appointment(self) -> bool { matches!(self, Self::Appointment(_)) }

    /// Whether the decision's original reserves the adjacent terminal ([`Frame::timed`]): every funded decision
    /// that spends an offer, whose durability within the journal cutoff its terminal settles.
    pub fn takes_terminal(self) -> bool {
        !matches!(self, Self::Book { .. } | Self::Appointment(AppointmentCommand::Prepare { .. }))
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum FundingInput {
    Book {
        owner: [u8; 32],
        predecessor: Basis,
        issued: Option<OfferClock>,
        booking: [u8; 16],
    },
    Consume {
        owner: [u8; 32],
        booking: [u8; 16],
        observed: Option<DecisionObservation>,
        certificate: Option<[u8; 32]>,
    },
    Appointment {
        owner: [u8; 32],
        command: AppointmentCommand,
        sample: Option<AppointmentSample>,
        managed_until: Option<Timestamp>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfferClock {
    issued: DecisionObservation,
    reading: Timestamp,
    before: Timestamp,
    journal_before: Timestamp,
    certificate: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundedReceipt {
    booking: [u8; 16],
    owner: [u8; 32],
    predecessor: Basis,
    original: Basis,
    clock: OfferClock,
    phase: Phase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Phase {
    Booked,
    Terminal { observed: DecisionObservation },
    Appointment(Appointment),
}

impl FundingInput {
    pub fn new(command: FundingCommand, owner: [u8; 32]) -> Self {
        match command {
            FundingCommand::Book { predecessor, booking } => Self::Book { owner, predecessor, booking, issued: None },
            FundingCommand::Consume { booking } => Self::Consume { owner, booking, observed: None, certificate: None },
            FundingCommand::Appointment(command) => Self::Appointment { owner, command, sample: None, managed_until: None },
        }
    }

    pub fn managed_appointment(command: AppointmentCommand, context: &workload::ManagedAppointment) -> Self {
        Self::Appointment {
            owner: context.namespace(), command, sample: None, managed_until: Some(context.expires_at()),
        }
    }

    pub(super) fn managed_appointment_namespace(self) -> Option<[u8; 32]> {
        match self {
            Self::Appointment { owner, managed_until: Some(_), .. } => Some(owner),
            _ => None,
        }
    }

    pub fn is_appointment(self) -> bool { matches!(self, Self::Appointment { .. }) }

    pub fn takes_terminal(self) -> bool {
        !matches!(self, Self::Book { .. } | Self::Appointment { command: AppointmentCommand::Prepare { .. }, .. })
    }

    /// Samples the clock evidence a funded decision needs. `set` is prefetched at the durable
    /// head with the request's receipt and the predecessor's batch time
    /// ([`TransactState::funding_read_keys`]); evidence it cannot read is left unset.
    pub async fn verify(
        &mut self, request: &Transact, state: &TransactState, set: &ReadSet, scope: Option<ScopedTransact<'_>>,
        clock: &dyn DecisionClock,
    ) {
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let predecessor = match *self {
            Self::Book { predecessor, .. } => Some(predecessor),
            Self::Appointment { command: AppointmentCommand::Prepare { predecessor, .. }, .. } => Some(predecessor),
            _ => None,
        };
        let receipt_namespace = match *self {
            Self::Appointment { owner, managed_until: Some(_), .. } => Some(owner),
            _ => namespace,
        };
        let (stored, original_basis) = prior(state, set, &request.key, receipt_namespace, predecessor);
        let original = stored.as_ref().and_then(|stored| stored.receipt.decision_clock)
            .filter(|offer| offer.matches(*self) && offer.booked());
        match self {
            Self::Book { issued, .. } => {
                *issued = None;
                if stored.is_none() && let Some(original) = original_basis {
                    *issued = request.offer_clock(original, clock).await.ok();
                }
            }
            Self::Consume { observed, certificate, .. } => {
                *observed = None;
                *certificate = None;
                if let Some(offer) = original && let Ok(sample) = clock.observe().await {
                    *observed = Some(sample);
                    // The certificate names the offer as it was issued; the sample only places the consumption in time.
                    *certificate = clock.funded_certificate(offer.original, offer.clock.issued);
                }
            }
            Self::Appointment { owner, command, sample, managed_until } => {
                *sample = if scope.is_none() {
                    command.verify(*owner, request, stored.as_ref(), original_basis, clock, *managed_until).await
                } else { None };
            }
        }
    }
}

impl Transact {
    pub fn check_funded_shape(&self, scoped: bool) -> Result<()> {
        let validation = self.ops.is_empty() && self.otherwise.is_empty();
        if scoped != validation || !self.require.iter().any(|feature| feature == DECISION_CLOCK_OFFER)
            || self.custody_request_digest.is_some() || self.uses_custody()
            || self.uses_erasure() || self.contains_native_custody_transfer()
            || self.ops.iter().chain(&self.otherwise).any(|op| matches!(op, Op::ScopedHold(_)))
        {
            return Err(funding_invalid());
        }
        Ok(())
    }

    async fn offer_clock(&self, predecessor: Basis, clock: &dyn DecisionClock) -> Result<OfferClock> {
        let issued = clock.observe().await?;
        let reading = clock_slot_reading(issued.instant).ok_or_else(funding_invalid)?;
        let end = Timestamp(reading.0.checked_add(1_000_000).ok_or_else(funding_invalid)?);
        let before = self.window.before.map_or(end, |before| before.min(end));
        let lower = self.window.not_before.map_or(reading, |start| start.max(reading));
        let cutoff = clock.authorize_offer(predecessor, issued, before).await?;
        if clock.funded_certificate(predecessor, issued) != Some(cutoff.journal.certificate_sha256())
            || cutoff.decision_before <= lower || cutoff.decision_before > before
            || cutoff.journal.before() < cutoff.decision_before || cutoff.journal.before() > before
        {
            return Err(funding_invalid());
        }
        Ok(OfferClock {
            issued, reading, before: cutoff.decision_before,
            journal_before: cutoff.journal.before(), certificate: cutoff.journal.certificate_sha256(),
        })
    }
}

impl FundedReceipt {
    pub fn booking(&self) -> [u8; 16] { self.booking }
    pub fn predecessor(&self) -> Basis { self.predecessor }
    pub fn reading(&self) -> Timestamp { self.clock.reading }
    pub fn before(&self) -> Timestamp { self.clock.before }
    pub fn belongs_to(&self, owner: [u8; 32]) -> bool { self.owner == owner }

    /// Whether the record spends the offer, and so stays pending until its terminal.
    pub(in crate::transact) fn takes_terminal(&self) -> bool {
        match self.phase {
            Phase::Booked => false,
            Phase::Terminal { .. } => true,
            Phase::Appointment(state) => state.spends(),
        }
    }

    pub(super) fn booked(&self) -> bool {
        matches!(self.phase, Phase::Booked) || self.is_pending_appointment()
    }

    pub(super) fn original(&self) -> Basis { self.original }

    fn matches(&self, input: FundingInput) -> bool {
        if self.is_appointment() { return false; }
        match input {
            FundingInput::Book { owner, predecessor, .. } => self.owner == owner && self.predecessor == predecessor,
            FundingInput::Consume { owner, booking, .. } => self.owner == owner && self.booking == booking,
            FundingInput::Appointment { .. } => false,
        }
    }

    fn same_booking(self, other: Self) -> bool {
        Self { phase: other.phase, ..self } == other
    }

    pub(super) fn terminal_of(self, original: Self) -> bool {
        matches!(original.phase, Phase::Booked) && !self.booked() && self.same_booking(original)
    }

    pub(super) fn acceptance_is_valid(&self) -> bool {
        matches!(self.phase, Phase::Terminal { observed }
            if observed.covers(self.clock.issued) && self.clock.reading <= observed.instant
                && observed.instant < self.clock.before)
    }

    pub(super) fn check_admission(
        self, request: &Transact, receipt: &Receipt, position: u64, namespace: Option<[u8; 32]>,
    ) -> Result<()> {
        let clock = self.clock;
        let end = clock.reading.0.checked_add(1_000_000).map(Timestamp).ok_or_else(invalid_record)?;
        if self.booking == [0; 16] || self.owner == [0; 32] || self.original.incarnation() != receipt.basis.incarnation()
            || self.original.position() >= position || (namespace.is_none() && self.predecessor != self.original)
            || (namespace.is_some() && self.predecessor.incarnation() == self.original.incarnation())
            || namespace.is_some_and(|namespace| namespace != self.owner)
            || DecisionObservation::decode(&clock.issued.encode()).is_err()
            || clock_slot_reading(clock.issued.instant) != Some(clock.reading)
            || clock.before <= request.window.not_before.unwrap_or(clock.reading).max(clock.reading)
            || clock.before > clock.journal_before || clock.journal_before > request.window.before.unwrap_or(end).min(end)
            || TimedJournalCutoff::new(clock.journal_before, clock.certificate).is_err()
        {
            return Err(invalid_record());
        }
        if let Phase::Terminal { observed } = self.phase
            && (DecisionObservation::decode(&observed.encode()).is_err() || !observed.covers(clock.issued)
                || observed.instant < request.window.not_before.unwrap_or(clock.reading).max(clock.reading))
        {
            return Err(invalid_record());
        }
        Ok(())
    }

    pub(super) fn journal_guard(self) -> Result<Option<(Timestamp, Timestamp, TimedJournalCutoff)>> {
        match self.phase {
            Phase::Terminal { observed } if self.acceptance_is_valid() =>
                Ok(Some((observed.instant, self.clock.before, TimedJournalCutoff::new(self.clock.journal_before, self.clock.certificate)?))),
            _ => Ok(None),
        }
    }
}

pub(super) enum FundingDecision {
    Replay(Receipt),
    Book(FundedReceipt),
    Consume { receipt: FundedReceipt, sample: Timestamp, refusal: Option<Anomaly> },
}

pub(super) fn resolve_funding(
    view: &View<'_>, request: &Transact, input: FundingInput, stored: Option<&StoredReceipt>,
    scope: Option<ScopedTransact<'_>>,
) -> Result<FundingDecision> {
    request.check_funded_shape(scope.is_some())?;
    if let Some(stored) = stored {
        let offer = stored.receipt.decision_clock.filter(|offer| offer.matches(input)).ok_or_else(conflicting_key)?;
        return match input {
            FundingInput::Book { .. } => Ok(FundingDecision::Replay(replay(&stored.receipt))),
            FundingInput::Consume { .. } if !offer.booked() => Ok(FundingDecision::Replay(replay(&stored.receipt))),
            FundingInput::Consume { observed, certificate, .. } => {
                let observed = observed.ok_or_else(funding_unsupported)?;
                if !observed.covers(offer.clock.issued)
                    || DecisionObservation::decode(&observed.encode()).is_err()
                {
                    return Err(funding_invalid());
                }
                let start = request.window.not_before.unwrap_or(offer.clock.reading).max(offer.clock.reading);
                if observed.instant < start {
                    return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/window-pending", "The transaction window has not opened"));
                }
                let refusal = (observed.instant >= offer.clock.before).then(|| {
                    Anomaly::new(AnomalyCategory::Conflict, "rtdb/window-expired", "The transaction window has expired")
                });
                if refusal.is_none() && certificate != Some(offer.clock.certificate) {
                    return Err(funding_unsupported());
                }
                Ok(FundingDecision::Consume {
                    sample: observed.instant, refusal,
                    receipt: FundedReceipt { phase: Phase::Terminal { observed }, ..offer },
                })
            }
            FundingInput::Appointment { .. } => Err(funding_invalid()),
        };
    }
    let FundingInput::Book { owner, predecessor, booking, issued } = input else {
        return Err(funding_invalid());
    };
    if owner == [0; 32] || booking == [0; 16] || scope.is_some_and(|scope| owner != scope.receipt_namespace) {
        return Err(funding_invalid());
    }
    let original = view.exact(predecessor)?.basis;
    let clock = issued.ok_or_else(funding_unsupported)?;
    Ok(FundingDecision::Book(FundedReceipt { booking, owner, predecessor, original, clock, phase: Phase::Booked }))
}

/// The stored receipt under `key` (a booked offer included) and the cut of `predecessor`, as far
/// as `set` holds them.
fn prior(
    state: &TransactState, set: &ReadSet, key: &[u8], namespace: Option<[u8; 32]>, predecessor: Option<Basis>,
) -> (Option<StoredReceipt>, Option<Basis>) {
    let reads = db_writer::Reads::new(set, state.head());
    let stored = reads.receipt(namespace, key).ok().flatten().and_then(|bytes| StoredReceipt::decode(&bytes).ok());
    let original = predecessor.and_then(|basis| state::exact(&reads, state.cut(), basis).ok()).map(|cut| cut.basis);
    (stored, original)
}

impl TransactState {
    /// What [`FundingInput::verify`] reads: the request's receipt and its predecessor's batch time.
    pub fn funding_read_keys(request: &Transact, input: &FundingInput, namespace: Option<[u8; 32]>) -> BTreeSet<ReadKey> {
        let mut keys = BTreeSet::from([db_writer::ReceiptRow::read_key(namespace, &request.key)]);
        let predecessor = match *input {
            FundingInput::Book { predecessor, .. }
            | FundingInput::Appointment { command: AppointmentCommand::Prepare { predecessor, .. }, .. } => Some(predecessor),
            _ => None,
        };
        keys.extend(predecessor.map(|basis| ReadKey::BatchTime { pos: basis.position() }));
        keys
    }
}

pub fn funding_kernel_unavailable() -> Anomaly {
    Anomaly::new(
        rtdb_types::AnomalyCategory::Unavailable,
        "rtdb/funding-kernel-unavailable",
        "A reachable Bijection Kernel is required for live funding",
    )
}

pub fn funding_unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb/decision-clock-offer", "The route has no certified DecisionClock offer authority")
}

pub fn funding_invalid() -> Anomaly {
    Anomaly::incorrect("rtdb/decision-clock-offer", "The DecisionClock offer does not match the original transaction")
}
