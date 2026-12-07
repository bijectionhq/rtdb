use super::*;
use crate::transact::state::{Rows, View};
use crate::transaction_api::workload::{FundedAppointmentScope, Point};


#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum AppointmentCommand {
    Prepare { predecessor: Basis, booking: [u8; 16], intent: [u8; 32] },
    Activate { booking: [u8; 16] },
    Consume { booking: [u8; 16], intent: [u8; 32] },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppointmentSample {
    observation: DecisionObservation,
    decision_before: Timestamp,
    log_before: Timestamp,
    certificate: [u8; 32],
}

impl FundingInput {
    pub fn appointment_observed_at(self) -> Option<Timestamp> {
        match self {
            Self::Appointment { sample: Some(sample), .. } => Some(sample.observation.instant),
            _ => None,
        }
    }

    /// The receiver time a managed appointment observed, below which its decision takes no system time: one floor of
    /// the decision's grant (SHARD-v1 §3 step 2). `None` for every other funding input.
    pub fn receiver_time(self) -> Option<Timestamp> {
        self.managed_appointment_namespace().and(self.appointment_observed_at())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct StageOrder {
    cut: Cut,
    fingerprint: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Appointment {
    intent: [u8; 32],
    address: [u8; 32],
    prepared: StageOrder,
    stage: AppointmentStage,
}

impl Appointment {
    pub(super) fn spends(&self) -> bool { !matches!(self.stage, AppointmentStage::Prepared) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum AppointmentStage {
    Prepared,
    Activated(Activation),
    Consumed { activation: Activation, sample: AppointmentSample },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Activation {
    order: StageOrder,
    sample: AppointmentSample,
}

pub(in crate::transact) enum AppointmentDecision {
    Replay(Receipt),
    Prepare(FundedReceipt),
    Activate { appointment: FundedReceipt, sample: Timestamp },
    Consume { appointment: FundedReceipt, sample: Timestamp },
}

struct ReceiptPoint<'a> {
    table: &'a TableRef,
    id: &'a EntityId,
    at: Timestamp,
}

impl<'a> ReceiptPoint<'a> {
    fn decode(guard: &'a Guard) -> Option<Self> {
        match guard {
            Guard::Version { table, id, valid_at: Some(at), expect: Version::Absent } => Some(Self { table, id, at: *at }),
            _ => None,
        }
    }

    fn address(&self) -> Result<[u8; 32]> {
        let coordinate = serde_json::to_vec(&(self.table, self.id, self.at)).map_err(|_| appointment_invalid())?;
        Ok(Sha256::digest(coordinate).into())
    }

    fn absent(&self, view: &View<'_>) -> Result<()> {
        if Rows::row(view, self.table, self.id, self.at)?.is_some() {
            return Err(appointment_conflict("The Original receipt point already has an ordered result"));
        }
        Ok(())
    }

    fn check_ops(&self, ops: &[Op], consuming: bool) -> Result<()> {
        let mut writes = 0;
        for op in ops {
            match op {
                Op::Put { table, rows, if_absent, .. } if table == self.table => {
                    for row in rows.iter().filter(|row| &row.id == self.id) {
                        if !*if_absent { return Err(appointment_invalid()); }
                        writes += 1;
                    }
                }
                Op::Delete { table, ids, .. } if table == self.table && ids.contains(self.id) =>
                    return Err(appointment_invalid()),
                Op::DeletePlaced { table, rows, .. } if table == self.table && rows.iter().any(|row| &row.id == self.id) =>
                    return Err(appointment_invalid()),
                _ => {}
            }
        }
        if writes != usize::from(consuming) { return Err(appointment_invalid()); }
        Ok(())
    }

    fn check_effects(&self, effects: &[Effect], consuming: bool) -> Result<()> {
        let mut writes = 0;
        for effect in effects {
            if effect.is_tally() { continue; }
            let Some((table, id)) = effect.row_key() else { return Err(appointment_invalid()); };
            if table != self.table || &id != self.id { continue; }
            match effect {
                Effect::Put { valid, .. } if valid.contains(self.at) => writes += 1,
                Effect::Put { .. } => {}
                _ => return Err(appointment_invalid()),
            }
        }
        if writes != usize::from(consuming) { return Err(appointment_invalid()); }
        Ok(())
    }
}

impl Transact {
    pub(in crate::transact) fn check_appointment_address(&self, point: &Point) -> Result<()> {
        self.appointment_point(ReceiptPoint { table: &point.table, id: &point.id, at: point.valid_at }.address()?)?;
        Ok(())
    }

    pub fn prepare_funded_appointment(key: Vec<u8>, absent: Guard, before: Timestamp) -> Result<Self> {
        validate_key(&key)?;
        if ReceiptPoint::decode(&absent).is_none() || before.0 <= 0 { return Err(appointment_invalid()); }
        Ok(Self {
            key, require: vec![FUNDED_APPOINTMENT.into()], window: Window { not_before: None, before: Some(before) },
            guards: Vec::new(), ops: Vec::new(), otherwise: Vec::new(), requires: vec![absent],
            custody_request_digest: None, request_memory: None, anchor: Default::default(),
        })
    }

    fn appointment_point(&self, address: [u8; 32]) -> Result<ReceiptPoint<'_>> {
        let mut point = None;
        for candidate in self.requires.iter().filter_map(ReceiptPoint::decode) {
            if candidate.address()? == address {
                if point.is_some() { return Err(appointment_invalid()); }
                point = Some(candidate);
            }
        }
        point.ok_or_else(appointment_invalid)
    }

    fn check_activation_fences(&self, activation: Basis) -> Result<()> {
        let controls = self.requires.iter().filter_map(|guard| match guard {
            Guard::Version { table, id, valid_at: Some(_), expect: Version::Written(basis) }
                if *basis == activation => Some((table, id)),
            _ => None,
        }).collect::<BTreeSet<_>>();
        if controls.len() < 2 { return Err(appointment_invalid()); }
        Ok(())
    }

    fn check_activation_writes(&self, effects: &[Effect]) -> Result<()> {
        let controls = effects.iter().filter_map(|effect| {
            let Effect::Put { table, valid, .. } = effect else { return None; };
            let (_, written) = effect.row_key()?;
            let guarded = self.requires.iter().any(|guard| matches!(guard,
                Guard::Version { table: relation, id, valid_at: Some(at), expect: Version::Absent | Version::Written(_) }
                    if relation == table && id == &written && valid.contains(*at)
            ));
            guarded.then_some((table, written))
        }).collect::<BTreeSet<_>>();
        if controls.len() < 2 { return Err(appointment_invalid()); }
        Ok(())
    }

    pub fn check_appointment_shape(&self, command: AppointmentCommand) -> Result<()> {
        if !self.require.iter().any(|feature| feature == FUNDED_APPOINTMENT)
            || self.require.iter().any(|feature| feature == DECISION_CLOCK_OFFER)
            || self.custody_request_digest.is_some()
            || self.window.not_before.zip(self.window.before).is_some_and(|(start, end)| start >= end)
            || self.ops.iter().chain(&self.otherwise).any(|op| {
                !matches!(op, Op::Put { .. } | Op::Delete { .. }) || op.uses_custody()
            })
        {
            return Err(appointment_invalid());
        }
        match command {
            AppointmentCommand::Prepare { .. }
                if self.ops.is_empty() && self.otherwise.is_empty() && self.guards.is_empty()
                    && self.require.len() == 1 && self.window.not_before.is_none()
                    && self.window.before.is_some_and(|before| before.0 > 0)
                    && matches!(self.requires.as_slice(), [guard] if ReceiptPoint::decode(guard).is_some()) =>
                Ok(()),
            AppointmentCommand::Activate { .. }
                if !self.ops.is_empty() && self.otherwise.is_empty() && self.requires.len() > 1 =>
                Ok(()),
            AppointmentCommand::Consume { .. } if !self.ops.is_empty() => Ok(()),
            _ => Err(appointment_invalid()),
        }
    }
}

impl AppointmentCommand {
    fn booking(self) -> [u8; 16] {
        match self {
            Self::Prepare { booking, .. } | Self::Activate { booking } | Self::Consume { booking, .. } => booking,
        }
    }

    fn admits(self, owner: [u8; 32], offer: FundedReceipt, state: Appointment) -> bool {
        offer.belongs_to(owner) && match self {
            Self::Prepare { predecessor, intent, .. } => offer.predecessor == predecessor && state.intent == intent,
            Self::Activate { booking } => booking == offer.booking,
            Self::Consume { booking, intent } => booking == offer.booking && intent == state.intent,
        }
    }

    pub(super) async fn verify(
        self, owner: [u8; 32], request: &Transact, previous: Option<&StoredReceipt>, original: Option<Basis>,
        clock: &dyn DecisionClock, managed_until: Option<Timestamp>,
    ) -> Option<AppointmentSample> {
        if request.check_appointment_shape(self).is_err() { return None; }
        match self {
            Self::Prepare { .. } if previous.is_none() => {
                let original = original?;
                let observation = clock.observe().await.ok()?;
                let reading = clock_slot_reading(observation.instant)?;
                let end = Timestamp(reading.0.checked_add(1_000_000)?);
                let before = request.window.before?.min(end).min(managed_until.unwrap_or(Timestamp::MAX));
                authorize(clock, original, observation, before).await
            }
            Self::Activate { .. } | Self::Consume { .. } => {
                let offer = previous?.receipt.decision_clock?;
                let Phase::Appointment(state) = offer.phase else { return None; };
                if !self.admits(owner, offer, state) { return None; }
                let before = match (self, state.stage) {
                    (Self::Activate { .. }, AppointmentStage::Prepared) => offer.reading().min(offer.before()),
                    (Self::Consume { .. }, AppointmentStage::Activated(_)) => offer.clock.log_before,
                    _ => return None,
                };
                let observation = clock.observe().await.ok()?;
                if !observation.covers(offer.clock.issued)
                    || clock.funded_certificate(offer.original, observation) != Some(offer.clock.certificate)
                {
                    return None;
                }
                if matches!(self, Self::Consume { .. }) && managed_until.is_none_or(|until| until >= before) && (
                    request.window.before.is_none_or(|limit| limit >= before)
                        || observation.instant >= offer.before().min(request.window.before.unwrap_or(before))
                ) {
                    return Some(AppointmentSample {
                        observation, decision_before: offer.before(),
                        log_before: before, certificate: offer.clock.certificate,
                    });
                }
                let bound = before.min(request.window.before.unwrap_or(Timestamp::MAX))
                    .min(managed_until.unwrap_or(Timestamp::MAX));
                authorize(clock, offer.original, observation, bound).await
            }
            _ => None,
        }
    }
}

async fn authorize(
    clock: &dyn DecisionClock, predecessor: Basis, observation: DecisionObservation, before: Timestamp,
) -> Option<AppointmentSample> {
    let cutoff = clock.authorize_offer(predecessor, observation, before).await.ok()?;
    if clock.funded_certificate(predecessor, observation) != Some(cutoff.db_log.certificate_sha256())
        || cutoff.decision_before <= observation.instant || cutoff.db_log.before() < cutoff.decision_before
        || cutoff.db_log.before() > before
    {
        return None;
    }
    Some(AppointmentSample {
        observation, decision_before: cutoff.decision_before, log_before: cutoff.db_log.before(),
        certificate: cutoff.db_log.certificate_sha256(),
    })
}

impl AppointmentSample {
    fn covers(self, offer: FundedReceipt) -> bool {
        DecisionObservation::decode(&self.observation.encode()).is_ok()
            && self.observation.covers(offer.clock.issued)
            && self.certificate == offer.clock.certificate
    }

    fn valid(self, offer: FundedReceipt, latest_decision: Timestamp, latest_log: Timestamp) -> bool {
        self.covers(offer) && self.observation.instant < self.decision_before
            && self.decision_before <= latest_decision && self.decision_before <= self.log_before
            && self.log_before <= latest_log
    }

    fn log_guard(self) -> Result<(Timestamp, Timestamp, TimedLogCutoff)> {
        Ok((self.observation.instant, self.decision_before, TimedLogCutoff::new(self.log_before, self.certificate)?))
    }
}

impl FundedReceipt {
    pub(in crate::transact) fn portable_appointment(self) -> Option<([u8; 32], Option<Cut>)> {
        let Phase::Appointment(appointment) = self.phase else { return None };
        let activated = match appointment.stage {
            AppointmentStage::Prepared => None,
            AppointmentStage::Activated(activation) | AppointmentStage::Consumed { activation, .. } => Some(activation.order.cut),
        };
        Some((appointment.intent, activated))
    }

    pub fn is_appointment(self) -> bool { matches!(self.phase, Phase::Appointment(_)) }

    pub(in crate::transact) fn check_managed_appointment(self, scope: &FundedAppointmentScope) -> Result<()> {
        let Phase::Appointment(appointment) = self.phase else { return Err(unknown_receipt()); };
        let receipt = &scope.receipt;
        let address = ReceiptPoint { table: &receipt.table, id: &receipt.id, at: receipt.valid_at }.address()?;
        if appointment.address != address || appointment.intent != scope.intent_sha256 { return Err(unknown_receipt()); }
        Ok(())
    }

    pub(super) fn is_pending_appointment(self) -> bool {
        matches!(self.phase, Phase::Appointment(Appointment { stage: AppointmentStage::Prepared | AppointmentStage::Activated(_), .. }))
    }

    pub fn appointment_cut(self) -> Option<Cut> {
        let Phase::Appointment(state) = self.phase else { return None; };
        Some(match state.stage {
            AppointmentStage::Prepared => state.prepared.cut,
            AppointmentStage::Activated(activation) | AppointmentStage::Consumed { activation, .. } => activation.order.cut,
        })
    }

    pub fn appointment_log_cutoff(self) -> Option<TimedLogCutoff> {
        self.is_appointment().then(|| TimedLogCutoff::new(self.clock.log_before, self.clock.certificate).ok()).flatten()
    }

    pub(in crate::transact) fn appointment_address(self) -> Option<[u8; 32]> {
        match self.phase { Phase::Appointment(state) => Some(state.address), _ => None }
    }

    pub(in crate::transact) fn appointment_guard(self) -> Result<Option<(Timestamp, Timestamp, TimedLogCutoff)>> {
        let Phase::Appointment(state) = self.phase else { return Err(invalid_record()); };
        match state.stage {
            AppointmentStage::Prepared => Ok(None),
            AppointmentStage::Activated(activation) => activation.sample.log_guard().map(Some),
            AppointmentStage::Consumed { sample, .. } => sample.log_guard().map(Some),
        }
    }

    pub(in crate::transact) fn appointment_matches_previous(self, previous: Option<FundedReceipt>) -> bool {
        let Phase::Appointment(state) = self.phase else { return false; };
        let phase = match state.stage {
            AppointmentStage::Prepared => return previous.is_none(),
            AppointmentStage::Activated(_) => AppointmentStage::Prepared,
            AppointmentStage::Consumed { activation, .. } => AppointmentStage::Activated(activation),
        };
        previous == Some(Self { phase: Phase::Appointment(Appointment { stage: phase, ..state }), ..self })
    }

    pub(in crate::transact) fn check_appointment_admission(self, tx: &ResolvedTransact, request: &Transact) -> Result<()> {
        let Phase::Appointment(state) = self.phase else { return Err(invalid_record()); };
        let receipt = &tx.receipt;
        let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
        let current = StageOrder { cut, fingerprint: tx.fingerprint };
        let (command, order) = match state.stage {
            AppointmentStage::Prepared => (AppointmentCommand::Prepare {
                predecessor: self.predecessor, booking: self.booking, intent: state.intent,
            }, state.prepared),
            AppointmentStage::Activated(activation) => (AppointmentCommand::Activate { booking: self.booking }, activation.order),
            AppointmentStage::Consumed { .. } => (AppointmentCommand::Consume { booking: self.booking, intent: state.intent }, current),
        };
        if tx.receipt_namespace.is_some_and(|namespace| namespace != self.owner)
            || tx.before != tx.funded_before()? || tx.workload.is_some() || receipt.erasure.is_some()
            || receipt.key != request.key || request.logical_sha256()? != tx.fingerprint || order != current
            || !self.appointment_valid(cut) || matches!(receipt.outcome, Outcome::Refused { .. })
            || tx.receipt_namespace.is_some() && !self.managed_appointment_time_valid(cut)
        {
            return Err(invalid_record());
        }
        request.check_appointment_shape(command).map_err(|_| invalid_record())?;
        let point = request.appointment_point(state.address).map_err(|_| invalid_record())?;
        match state.stage {
            AppointmentStage::Prepared if receipt.outcome == Outcome::Then && tx.effects.is_empty()
                && request.window.before.is_some_and(|before| self.clock.log_before <= before) => Ok(()),
            AppointmentStage::Activated(activation) if receipt.outcome == Outcome::Then && !tx.effects.is_empty()
                && request.window.before.is_none_or(|before| activation.sample.log_before <= before)
                && request.window.not_before.is_none_or(|start| activation.sample.observation.instant >= start) => {
                point.check_ops(&request.ops, false)
                    .and_then(|()| point.check_effects(&tx.effects, false))
                    .and_then(|()| request.check_activation_writes(&tx.effects))
                    .map_err(|_| invalid_record())
            }
            AppointmentStage::Consumed { activation, sample } if request.window.before.is_none_or(|before| sample.log_before <= before)
                && request.window.not_before.is_none_or(|start| sample.observation.instant >= start) => {
                request.check_activation_fences(activation.order.cut.basis).map_err(|_| invalid_record())?;
                let ops = match receipt.outcome {
                    Outcome::Then => &request.ops,
                    Outcome::Otherwise { .. } => &request.otherwise,
                    Outcome::Refused { .. } | Outcome::StoreDenied | Outcome::StoreWriterClosed { .. } => return Err(invalid_record()),
                };
                point.check_ops(ops, true).and_then(|()| point.check_effects(&tx.effects, true)).map_err(|_| invalid_record())
            }
            _ => Err(invalid_record()),
        }
    }

    pub(in crate::transact) fn appointment_valid(self, cut: Cut) -> bool {
        let Phase::Appointment(state) = self.phase else { return false; };
        let original = self.original;
        let clock = self.clock;
        let ordered = |left: Basis, right: Basis| left.database_id() == right.database_id() && left < right;
        let prepared = state.prepared.cut;
        if self.booking == [0; 16] || self.owner == [0; 32] || state.intent == [0; 32] || state.address == [0; 32]
            || original != self.predecessor || !ordered(original, prepared.basis)
            || DecisionObservation::decode(&clock.issued.encode()).is_err()
            || clock_slot_reading(clock.issued.instant) != Some(clock.reading)
            || clock.reading >= clock.before || clock.before > clock.log_before
            || clock.reading.0.checked_add(1_000_000).is_none_or(|end| clock.log_before.0 > end)
            || TimedLogCutoff::new(clock.log_before, clock.certificate).is_err()
        {
            return false;
        }
        let activation_valid = |activation: Activation| {
            ordered(prepared.basis, activation.order.cut.basis)
                && prepared.system_time <= activation.order.cut.system_time
                && activation.sample.valid(self, clock.reading, clock.reading)
        };
        match state.stage {
            AppointmentStage::Prepared => cut == prepared,
            AppointmentStage::Activated(activation) => cut == activation.order.cut && activation_valid(activation),
            AppointmentStage::Consumed { activation, sample } => activation_valid(activation)
                && ordered(activation.order.cut.basis, cut.basis)
                && activation.order.cut.system_time <= cut.system_time
                && sample.observation.covers(activation.sample.observation)
                && sample.observation.instant >= clock.reading
                && sample.valid(self, clock.before, clock.log_before),
        }
    }

    pub(in crate::transact) fn managed_appointment_time_valid(self, cut: Cut) -> bool {
        let Phase::Appointment(state) = self.phase else { return false; };
        let reading = self.reading();
        if !(self.clock.issued.instant..reading).contains(&state.prepared.cut.system_time) { return false; }
        let activation = match state.stage {
            AppointmentStage::Prepared => return true,
            AppointmentStage::Activated(activation) | AppointmentStage::Consumed { activation, .. } => activation,
        };
        if !(activation.sample.observation.instant..activation.sample.decision_before).contains(&activation.order.cut.system_time) {
            return false;
        }
        match state.stage {
            AppointmentStage::Consumed { sample, .. } =>
                (sample.observation.instant..sample.decision_before).contains(&cut.system_time),
            _ => true,
        }
    }

    fn replay_appointment(self, key: &[u8], order: StageOrder, stage: AppointmentStage) -> Receipt {
        let Phase::Appointment(state) = self.phase else { unreachable!("appointment phase") };
        Receipt {
            key: key.to_vec(), basis: order.cut.basis, system_time: order.cut.system_time,
            outcome: Outcome::Then, replayed: true, erasure: None,
            decision_clock: Some(Self { phase: Phase::Appointment(Appointment { stage, ..state }), ..self }),
            store_reading: None,
            adapter: None,
        }
    }

    pub(in crate::transact) fn appointment_checkpoint(self, stored: &StoredReceipt, cut: Basis) -> Option<StoredReceipt> {
        let Phase::Appointment(state) = self.phase else { return None; };
        let activation = match state.stage {
            AppointmentStage::Prepared => None,
            AppointmentStage::Activated(activation) | AppointmentStage::Consumed { activation, .. } => Some(activation),
        };
        let (order, stage) = match activation.filter(|activation| activation.order.cut.basis <= cut) {
            Some(activation) => (activation.order, AppointmentStage::Activated(activation)),
            None if state.prepared.cut.basis <= cut => (state.prepared, AppointmentStage::Prepared),
            None => return None,
        };
        let mut receipt = self.replay_appointment(&stored.receipt.key, order, stage);
        receipt.replayed = false;
        Some(StoredReceipt {
            receipt,
            fingerprint: stored.fingerprint.project_retained(order.fingerprint),
            installed: None,
            ..stored.clone()
        })
    }
}

/// The `rtdb$receipts` namespace of the marker rows that retain each appointment's receipt
/// point: a point carries at most one appointment.
pub(in crate::transact) const APPOINTMENT_ADDRESS_NAMESPACE: [u8; 32] = *b"rtdb/v1/appointment-address\0\0\0\0\0";

/// The marker row a prepared appointment writes for its receipt point.
pub(in crate::transact) fn address_marker(address: [u8; 32], key: &[u8]) -> Effect {
    let row = db_writer::ReceiptRow {
        namespace: Some(APPOINTMENT_ADDRESS_NAMESPACE), key: address.to_vec(), encoded: key.to_vec(), anchor: rtdb_value::id::Place::Home,
    };
    Effect::Put { table: receipts_table(), valid: Interval::ALL, cells: row.cells() }
}

/// The marker read a fresh appointment preparation makes.
pub(in crate::transact) fn address_read_key(request: &Transact) -> Option<ReadKey> {
    if !request.require.iter().any(|feature| feature == FUNDED_APPOINTMENT) { return None; }
    let [guard] = request.requires.as_slice() else { return None; };
    let address = ReceiptPoint::decode(guard)?.address().ok()?;
    Some(db_writer::ReceiptRow::read_key(Some(APPOINTMENT_ADDRESS_NAMESPACE), &address))
}

pub(in crate::transact) struct AppointmentResolve<'a> {
    pub(in crate::transact) request: &'a Transact,
    pub(in crate::transact) owner: [u8; 32],
    pub(in crate::transact) command: AppointmentCommand,
    pub(in crate::transact) sample: Option<AppointmentSample>,
    pub(in crate::transact) previous: Option<&'a StoredReceipt>,
    pub(in crate::transact) cut: Cut,
    pub(in crate::transact) fingerprint: [u8; 32],
}

pub(in crate::transact) fn resolve_appointment(view: &View<'_>, input: AppointmentResolve<'_>) -> Result<AppointmentDecision> {
    let AppointmentResolve { request, owner, command, sample, previous, cut, fingerprint } = input;
    request.check_appointment_shape(command)?;
    if owner == [0; 32] || command.booking() == [0; 16] { return Err(appointment_invalid()); }
    let order = StageOrder { cut, fingerprint };
    if let Some(previous) = previous {
        let offer = previous.receipt.decision_clock.filter(|offer| offer.is_appointment()).ok_or_else(conflicting_key)?;
        let Phase::Appointment(state) = offer.phase else { return Err(invalid_record()); };
        if !command.admits(owner, offer, state) { return Err(conflicting_key()); }
        let replay_stage = |order: StageOrder, stage| {
            if order.fingerprint != fingerprint { return Err(conflicting_key()); }
            Ok(AppointmentDecision::Replay(offer.replay_appointment(&request.key, order, stage)))
        };
        match (command, state.stage) {
            (AppointmentCommand::Prepare { .. }, _) =>
                replay_stage(state.prepared, AppointmentStage::Prepared),
            (AppointmentCommand::Activate { .. }, AppointmentStage::Activated(activation) | AppointmentStage::Consumed { activation, .. }) =>
                replay_stage(activation.order, AppointmentStage::Activated(activation)),
            (AppointmentCommand::Consume { .. }, AppointmentStage::Consumed { .. }) => {
                if previous.fingerprint != fingerprint { return Err(conflicting_key()); }
                Ok(AppointmentDecision::Replay(replay(&previous.receipt)))
            }
            (AppointmentCommand::Activate { .. }, AppointmentStage::Prepared) => {
                let point = request.appointment_point(state.address)?;
                point.absent(view)?;
                point.check_ops(&request.ops, false)?;
                let sample = sample.ok_or_else(appointment_unavailable)?;
                let start = request.window.not_before.unwrap_or(Timestamp::MIN);
                if sample.observation.instant < start { return Err(window_pending()); }
                if !sample.valid(offer, offer.reading(), offer.reading()) {
                    return Err(appointment_unavailable());
                }
                let activation = Activation { order, sample };
                let appointment = FundedReceipt {
                    phase: Phase::Appointment(Appointment { stage: AppointmentStage::Activated(activation), ..state }),
                    ..offer
                };
                Ok(AppointmentDecision::Activate { appointment, sample: sample.observation.instant })
            }
            (AppointmentCommand::Consume { .. }, AppointmentStage::Activated(activation)) => {
                request.check_activation_fences(activation.order.cut.basis)?;
                let point = request.appointment_point(state.address)?;
                point.absent(view)?;
                point.check_ops(&request.ops, true)?;
                if !request.otherwise.is_empty() { point.check_ops(&request.otherwise, true)?; }
                let sample = sample.ok_or_else(appointment_unavailable)?;
                let start = request.window.not_before.unwrap_or(offer.reading()).max(offer.reading());
                if sample.observation.instant < start { return Err(window_pending()); }
                let decision_before = offer.before().min(sample.decision_before)
                    .min(request.window.before.unwrap_or(Timestamp::MAX));
                if sample.observation.instant >= decision_before {
                    return Err(appointment_conflict("The funded window is closed; resolve the Original receipt point"));
                }
                if !sample.valid(offer, offer.before(), offer.clock.log_before)
                    || !sample.observation.covers(activation.sample.observation)
                {
                    return Err(appointment_unavailable());
                }
                let appointment = FundedReceipt {
                    phase: Phase::Appointment(Appointment { stage: AppointmentStage::Consumed { activation, sample }, ..state }),
                    ..offer
                };
                Ok(AppointmentDecision::Consume { appointment, sample: sample.observation.instant })
            }
            (AppointmentCommand::Consume { .. }, AppointmentStage::Prepared) =>
                Err(appointment_conflict("The appointment has no ordered activation")),
        }
    } else {
        let AppointmentCommand::Prepare { predecessor, booking, intent } = command else { return Err(appointment_invalid()); };
        if intent == [0; 32] { return Err(appointment_invalid()); }
        let original = view.exact(predecessor)?.basis;
        let point = ReceiptPoint::decode(&request.requires[0]).ok_or_else(appointment_invalid)?;
        let address = point.address()?;
        if view.reads.receipt(Some(APPOINTMENT_ADDRESS_NAMESPACE), &address)?.is_some() {
            return Err(appointment_conflict("The Original receipt point already has a retained appointment"));
        }
        point.absent(view)?;
        let sample = sample.ok_or_else(appointment_unavailable)?;
        let reading = clock_slot_reading(sample.observation.instant).ok_or_else(appointment_invalid)?;
        let clock = OfferClock {
            issued: sample.observation, reading, before: sample.decision_before,
            log_before: sample.log_before, certificate: sample.certificate,
        };
        let state = Appointment { intent, address, prepared: order, stage: AppointmentStage::Prepared };
        let offer = FundedReceipt { booking, owner, predecessor, original, clock, phase: Phase::Appointment(state) };
        if !offer.appointment_valid(cut) { return Err(appointment_unavailable()); }
        Ok(AppointmentDecision::Prepare(offer))
    }
}

pub(in crate::transact) fn check_appointment_effects(
    request: &Transact, offer: FundedReceipt, outcome: &Outcome, effects: &[Effect],
) -> Result<()> {
    let Phase::Appointment(state) = offer.phase else { return Err(invalid_record()); };
    match state.stage {
        AppointmentStage::Prepared => Ok(()),
        AppointmentStage::Activated(_) if *outcome == Outcome::Then && !effects.is_empty() => {
            request.appointment_point(state.address)?.check_effects(effects, false)?;
            request.check_activation_writes(effects)
        }
        AppointmentStage::Activated(_) => Err(appointment_conflict("The activation guards did not select the writes")),
        AppointmentStage::Consumed { .. } =>
            request.appointment_point(state.address)?.check_effects(effects, true),
    }
}

fn window_pending() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/window-pending", "The funded window has not opened")
}

pub fn appointment_invalid() -> Anomaly {
    Anomaly::incorrect("rtdb/funded-appointment", "The funded appointment requires its exact Original receipt and command")
}

pub fn appointment_unavailable() -> Anomaly {
    Anomaly::unsupported("rtdb/funded-appointment", "The route has no eligible certified funded appointment")
}

fn appointment_conflict(message: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/funded-appointment", message)
}

#[cfg(test)]
mod tests;
