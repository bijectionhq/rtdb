//! Orders queued submissions, stages distinct requests and settles exact append groups.

use super::*;
use rtdb_value::{outcome::OutcomeEffect, retry_identity::RetryIdentity};
use super::stages::{Published, queue};
#[cfg(test)]
use super::stages::{reply, sparse};
use super::submission_time::{BurstTime, FrontierEvent};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod burst_step;
mod receipt_span;
use burst_step::{Ended, SendGate, holds_none, may_send, sends_again, write_state};
use receipt_span::Examined;

pub(super) type Staged = queue::Staged<Work, Append>;

/// One batch of a burst in flight (Logkeeper API-v1 §5.4): the writes it carries, in position order, and its outcome.
struct InFlight {
    waiters: Vec<Work>,
    writer_epoch: AppendAuthority,
    sent: Sent,
    sent_at: Tick,
    through: Lsn,
    bytes: u64,
}

fn flight_bytes(flight: &VecDeque<InFlight>) -> u64 {
    flight.iter().map(|batch| batch.bytes).fold(0u64, u64::saturating_add)
}

/// One group encoding and validating off the writer actor while earlier batches are in flight.
/// Waiters stay on the actor so cancellation on failure settles them in exact submission order.
struct Preparing {
    waiters: Vec<Work>,
    through: Lsn,
    started: Tick,
    task: AbortOnDropHandle<(Authority, std::result::Result<Prepared, AttemptError>)>,
}

/// Owned background full-pack archiver for one burst turn.
/// At most one pack upload runs at a time; newer boundaries coalesce into one pending job.
#[derive(Default)]
struct EvidenceArchiver {
    active: Option<AbortOnDropHandle<Result<()>>>,
    pending: Option<super::super::cut_evidence::FullEvidenceWork>,
}

impl EvidenceArchiver {
    fn is_active(&self) -> bool { self.active.is_some() }

    fn enqueue(&mut self, work: super::super::cut_evidence::FullEvidenceWork) {
        if self.active.is_none() {
            self.active = Some(AbortOnDropHandle::new(tokio::spawn(work.run())));
        } else if self.pending.as_ref().is_none_or(|queued| work.through() > queued.through()) {
            self.pending = Some(work);
        }
    }

    /// How the running job ended. A job that stopped without an answer archived nothing that anyone may rely on, so it is a
    /// failure too: the archive's index still lacks its packs, and the next full pack or the roll asks for them again.
    async fn ready(&mut self) -> Result<()> {
        let Some(task) = self.active.as_mut() else { return std::future::pending().await };
        let outcome = task.await.unwrap_or_else(|stopped| {
            Err(order_error(&format!("The task that archives seal packs stopped before it answered: {}", rtdb_effects::task_stopped(&stopped))))
        });
        self.active = None;
        if let Some(next) = self.pending.take() {
            self.active = Some(AbortOnDropHandle::new(tokio::spawn(next.run())));
        }
        outcome
    }
}

fn submitted(flight: &VecDeque<InFlight>) -> Option<(WriterEpoch, Lsn)> {
    flight.back().map(|batch| (batch.writer_epoch.epoch, batch.through))
}

/// Sealed pipeline state owning `Authority` across open sends, off-actor preparation,
/// send gating (`Busy` / `Drain`), and terminal pre-claim stop.
/// Illegal combinations (holding `Authority` while preparing, preparing while stopped,
/// or sending without `Authority`) are unrepresentable at compile time.
enum BurstStage<A, P, W, E> {
    /// No authority acquired yet, or cleared after refresh failure or wall-ahead rewind.
    Idle,
    /// Owns the append authority locally with its current send gate.
    Ready { authority: A, gate: SendGate },
    /// Authority is lent to an off-actor preparation task while earlier batches are in flight.
    Preparing { preparing: P, gate: SendGate },
    /// A failure occurred before claim; no further preparation or sends start until `flight` drains.
    Stopped { waiters: Vec<W>, error: E },
}

impl<A, P, W, E> BurstStage<A, P, W, E> {
    fn can_dispatch(&self, flight_len: usize, pipeline_depth: usize, back_holds: bool) -> bool {
        let gate = match self {
            Self::Idle => None,
            Self::Ready { gate, .. } => Some(*gate),
            Self::Preparing { .. } | Self::Stopped { .. } => return false,
        };
        may_send(gate, flight_len, pipeline_depth, back_holds)
    }

    fn allows_intake(&self) -> bool {
        matches!(
            self,
            Self::Idle
                | Self::Ready { gate: SendGate::Open | SendGate::Busy, .. }
                | Self::Preparing { gate: SendGate::Open | SendGate::Busy, .. }
        )
    }

    fn is_idle(&self) -> bool { matches!(self, Self::Idle) }

    fn is_preparing(&self) -> bool { matches!(self, Self::Preparing { .. }) }

    fn is_stopped(&self) -> bool { matches!(self, Self::Stopped { .. }) }

    fn assert_invariants(&self, flight_len: usize, unclaimed_len: usize) {
        match self {
            Self::Idle => debug_assert!(flight_len == 0 && unclaimed_len == 0, "Idle stage requires empty flight and unclaimed"),
            Self::Ready { gate, .. } | Self::Preparing { gate, .. } => {
                if flight_len == 0 {
                    debug_assert_eq!(*gate, SendGate::Open, "empty flight requires Open send gate");
                }
            }
            Self::Stopped { .. } => {}
        }
    }

    fn acquire(&mut self, authority: A) {
        debug_assert!(matches!(self, Self::Idle));
        *self = Self::Ready { authority, gate: SendGate::Open };
    }

    fn stop(&mut self, waiters: Vec<W>, error: E) {
        debug_assert!(!matches!(self, Self::Preparing { .. } | Self::Stopped { .. }));
        *self = Self::Stopped { waiters, error };
    }

    fn authority(&self) -> Option<&A> {
        match self {
            Self::Ready { authority, .. } => Some(authority),
            Self::Idle | Self::Preparing { .. } | Self::Stopped { .. } => None,
        }
    }

    fn authority_mut(&mut self) -> Option<&mut A> {
        match self {
            Self::Ready { authority, .. } => Some(authority),
            Self::Idle | Self::Preparing { .. } | Self::Stopped { .. } => None,
        }
    }

    #[allow(clippy::unreachable, reason = "The caller holds the authority of a ready stage. Without it nothing says what may be sent, so the writer must stop.")]
    fn start_preparing(&mut self, build: impl FnOnce(A) -> P) {
        let Self::Ready { authority, gate } = std::mem::replace(self, Self::Idle) else {
            unreachable!("start_preparing requires Ready stage");
        };
        debug_assert_eq!(gate, SendGate::Open);
        *self = Self::Preparing { preparing: build(authority), gate };
    }

    fn preparing_mut(&mut self) -> Option<&mut P> {
        match self {
            Self::Preparing { preparing, .. } => Some(preparing),
            Self::Idle | Self::Ready { .. } | Self::Stopped { .. } => None,
        }
    }

    fn take_preparing(&mut self) -> Option<(P, SendGate)> {
        match std::mem::replace(self, Self::Idle) {
            Self::Preparing { preparing, gate } => Some((preparing, gate)),
            other => {
                *self = other;
                None
            }
        }
    }

    fn finish_preparing<B>(
        &mut self,
        gate: SendGate,
        waiters: Vec<W>,
        outcome: std::result::Result<(A, std::result::Result<B, E>), E>,
        unclaimed: &mut VecDeque<(Vec<W>, B)>,
    ) {
        debug_assert!(matches!(self, Self::Idle));
        match outcome {
            Ok((authority, Ok(batch))) => {
                unclaimed.push_back((waiters, batch));
                *self = Self::Ready { authority, gate };
            }
            Ok((_, Err(error))) | Err(error) => {
                *self = Self::Stopped { waiters, error };
            }
        }
    }

    #[allow(clippy::unreachable, reason = "Only a ready stage sends. In any other the order of the refused batch is not known, so the writer must stop.")]
    fn on_send_busy<B>(&mut self, waiters: Vec<W>, batch: B, flight_non_empty: bool, unclaimed: &mut VecDeque<(Vec<W>, B)>) {
        let Self::Ready { gate, .. } = self else {
            unreachable!("on_send_busy requires Ready stage");
        };
        if flight_non_empty {
            *gate = SendGate::Busy;
        }
        unclaimed.push_front((waiters, batch));
    }

    #[allow(clippy::unreachable, reason = "Only a ready stage sends. In any other the order of the refused batch is not known, so the writer must stop.")]
    fn on_send_refused<B>(
        &mut self,
        waiters: Vec<W>,
        batch: B,
        error: E,
        flight_non_empty: bool,
        unclaimed: &mut VecDeque<(Vec<W>, B)>,
    ) {
        if flight_non_empty {
            let Self::Ready { gate, .. } = self else {
                unreachable!("on_send_refused requires Ready stage");
            };
            *gate = SendGate::Drain;
            unclaimed.push_front((waiters, batch));
        } else {
            *self = Self::Stopped { waiters, error };
        }
    }

    fn on_landing(&mut self, remaining_flight: usize) {
        match self {
            Self::Ready { gate, .. } | Self::Preparing { gate, .. } => {
                *gate = gate.after_landing(remaining_flight);
            }
            Self::Idle | Self::Stopped { .. } => {}
        }
    }

    fn reopen_gate(&mut self) {
        match self {
            Self::Ready { gate, .. } | Self::Preparing { gate, .. } => *gate = SendGate::Open,
            Self::Idle | Self::Stopped { .. } => {}
        }
    }

    fn clear_to_idle(&mut self) {
        debug_assert!(matches!(self, Self::Ready { .. }));
        *self = Self::Idle;
    }

    fn take_stopped(&mut self) -> Option<(Vec<W>, E)> {
        match std::mem::replace(self, Self::Idle) {
            Self::Stopped { waiters, error } => Some((waiters, error)),
            other => {
                *self = other;
                None
            }
        }
    }

    fn drain_pending_waiters(&mut self, preparing_waiters: impl FnOnce(P) -> Vec<W>) -> Vec<W> {
        match std::mem::replace(self, Self::Idle) {
            Self::Idle | Self::Ready { .. } => Vec::new(),
            Self::Preparing { preparing, .. } => preparing_waiters(preparing),
            Self::Stopped { waiters, .. } => waiters,
        }
    }

    #[cfg(test)]
    fn pending_waiter_count(&self, preparing_waiters: impl Fn(&P) -> usize) -> usize {
        match self {
            Self::Idle | Self::Ready { .. } => 0,
            Self::Preparing { preparing, .. } => preparing_waiters(preparing),
            Self::Stopped { waiters, .. } => waiters.len(),
        }
    }
}

/// A released publication gets the next turn after one resident window.
/// An ordinary turn may refill until policy work is due or its finite intake budget is spent.
pub(super) enum Turn<'a> {
    BeforePublication,
    Foreground(Option<&'a CutTask>),
}

impl Turn<'_> {
    fn yield_due(&self, database: &WriterCore) -> bool {
        match self {
            Self::BeforePublication => false,
            Self::Foreground(Some(CutTask::Files { task, .. })) => task.is_finished(),
            Self::Foreground(Some(CutTask::Checkpoint { task, .. })) => task.is_finished(),
            Self::Foreground(None) => {
                // This hint can only stop intake. The writer reacquires settlement after the burst.
                let Some(state) = database.seat.phase.prefix() else { return true };
                database.flush_start(state, super::super::flush::Trigger::Policy).is_some()
            }
        }
    }
}

/// Soft byte bound per submit group, keeping groups below Logkeeper's 4 MiB `APPEND_BYTES`.
const MAX_GROUP_BYTES: u64 = 2 * 1024 * 1024;

/// A resident slot is reusable only after a successful ordered publication.
/// Replays, joined retries, and refusals conservatively keep their slot until the turn ends.
struct Intake {
    capacity: usize,
    budget: usize,
    published: usize,
}

impl Intake {
    fn new(capacity: usize, depth: usize, turn: &Turn<'_>) -> Self {
        let windows = match turn {
            Turn::BeforePublication => 1,
            Turn::Foreground(_) => depth.clamp(1, capacity),
        };
        Self { capacity, budget: capacity.saturating_mul(windows), published: 0 }
    }

    fn limit(&self, admitted: usize) -> usize {
        let resident = admitted - self.published;
        let free = self.capacity - resident;
        free.min(self.budget - admitted)
    }
}

/// Count the submitted work even after the prefetched proof is consumed.
/// Both branches can require reads, while applying either is still one transaction.
fn mutations(request: &GuardedWrite) -> u64 {
    if let Some((_, submit)) = request.adapter_submit() {
        return submit.decision_records().max(1) as u64;
    }
    use rtdb_tx::transact::RowEffect;
    request.then.rows.iter().chain(&request.otherwise.rows).map(|effect| match effect {
        RowEffect::Put { rows, .. } => rows.len(),
        RowEffect::Delete { ids, .. } | RowEffect::Erase { ids, .. } => ids.len(),
        RowEffect::DeletePlaced { rows, .. } | RowEffect::ErasePlaced { rows, .. } => rows.len(),
    }).fold(0usize, usize::saturating_add).max(1) as u64
}

fn estimate_bytes(mutations: u64, canonical: Option<u64>) -> u64 {
    canonical.unwrap_or_else(|| mutations.saturating_mul(512).saturating_add(1024)).max(512)
}

impl Work {
    /// Without the evidence of a decision that was withdrawn, and with a time that only a round gives.
    fn decided_again(mut self) -> Self {
        self.force_stamped = true;
        self.prefetched = None;
        self.preparation = Preparation::Pinned;
        self
    }
}

impl Staged {
    fn estimated_cost(&self) -> (u64, u64) {
        let count = mutations(&self.work.request);
        let requested = self.write.transaction().and_then(|tx| tx.requested_bytes());
        (estimate_bytes(count, requested.map(|bytes| bytes as u64)), count)
    }
}

/// A soft limit on one contiguous prefix. The item crossing a limit stays
/// in order and intact. No lookahead consumes the following channel entry.
struct GroupBudget {
    bytes: u64,
    mutations: u64,
}

impl GroupBudget {
    fn open(database: &WriterCore, staged: &VecDeque<Staged>) -> Self {
        let mut budget = Self { bytes: MAX_GROUP_BYTES, mutations: database.flush_cut.flow.mutation_limit() };
        for item in staged {
            let (bytes, count) = item.estimated_cost();
            budget.charge(bytes, count);
            if budget.full() { break; }
        }
        budget
    }

    fn charge(&mut self, bytes: u64, mutations: u64) {
        self.bytes = self.bytes.saturating_sub(bytes);
        self.mutations = self.mutations.saturating_sub(mutations);
    }

    fn admit(&mut self, work: &Work) {
        let count = mutations(&work.request);
        let canonical = work.prefetched.as_ref().and_then(|p| p.resolved.as_ref())
            .and_then(|resolved| resolved.admission_bytes(&work.request));
        self.charge(estimate_bytes(count, canonical), count);
    }

    fn full(&self) -> bool { self.bytes == 0 || self.mutations == 0 }
}

/// Decides a bounded stream of batchable writes starting with `first`, in decision order on
/// the speculative head, and keeps several of their batches in flight (Logkeeper API-v1 §5.4): each batch claims its
/// positions when it is sent, in position order, and is published when it lands, oldest first, each write answered
/// with its own receipt.
///
/// - The seat bounds the batches in flight (`LogConfig::pipeline_depth`): a send it refuses `Busy` claims nothing, and
///   the burst sends it again once the oldest batch in flight returned, or, with none in flight, once the seat is ready.
/// - A group carrying row-deadline transitions can reserve a head once older appends have returned, and holds later
///   sends through settlement. A group the seat sends the rest of only after a roll in place also holds later sends.
/// - When a batch fails, every later batch in flight fails behind it. If no member holds any of them, they are sent
///   again, once per burst, as prepared, from the first one's position, where the log rewound its claims; a batch
///   refused `Gap` meanwhile is sent after them. Otherwise each later batch's writes are withdrawn (definite) or unknown,
///   and the writer recovers once, reading the end the reseal settled every batch at, and appends again after it.
pub(super) async fn burst(
    database: &mut WriterCore,
    status: &Observations,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mut mpsc::Receiver<Control>,
    pending: &mut Option<Control>,
    revocations: &mut RevocationPoll,
    first: Work,
    turn: Turn<'_>,
) {
    let pipeline_depth = database.db_log.seat().and_then(|seat| seat.log.append_capacity())
        .map_or(0, |capacity| capacity.pipeline_depth().get());
    let clock = database.monotonic();
    let started = clock.now();
    let mut time = BurstTime::default();
    let before = database.write_state.unpublished.unpublished();
    drive(database, status, input, barrier, controls, pending, revocations, Box::new(first), turn, pipeline_depth, &mut time).await;
    // Every write of the burst returned. Control work goes first, and a successor resolves what this writer leaves.
    if pending.is_none() && Box::pin(database.erasure_work().resolve_after_burst()).await {
        status.publish(database);
    }
    #[cfg(feature = "test-support")]
    drop(database.write_state.observe_pair.take());
    let elapsed = clock.now().saturating_duration_since(started);
    let after = database.write_state.unpublished.unpublished();
    database.flush_cut.flow.observe_turn(after.saturating_sub(before), elapsed);
    time.report(&database.options.database, elapsed, pipeline_depth);
}

/// The actor has already published. A missing or misdirected answer cannot certify non-application.
pub(super) fn applied_receipt(
    key: &RetryIdentity, position: Lsn, receipts: Published,
) -> Result<Answer> {
    receipts.only(key, position).ok_or_else(missing_receipt)
}

async fn drive(
    database: &mut WriterCore,
    status: &Observations,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mut mpsc::Receiver<Control>,
    pending: &mut Option<Control>,
    revocations: &mut RevocationPoll,
    first: Box<Work>,
    turn: Turn<'_>,
    pipeline_depth: usize,
    time: &mut BurstTime,
) {
    let capacity = database.write_view().burst_capacity();
    let clock = database.monotonic();
    let deciding = clock.now();
    let depth = pipeline_depth.max(1);
    // A request sent to side refresh may own no unpublished reservation yet.
    // Bind the entire resident population, including those requests, to the
    // opening byte window. Only successful publication renews a resident slot.
    let resident = decision_window(database, capacity).max(1);
    let mut intake = Intake::new(resident, depth, &turn);
    let mut staged = VecDeque::new();
    let mut joined = JoinedRetries::default();
    let mut side = SideRefresh::default();
    let mut admitted = 0usize;
    let mut pending_first: Option<(Box<Work>, usize, Tick)> = Some((first, intake.limit(0), deciding));
    let mut stage: BurstStage<Authority, Preparing, Work, AttemptError> = BurstStage::Idle;
    // Batches prepared and not claimed yet, in position order: refused `Busy` or `Gap`, or sent again after a failure.
    let mut unclaimed: VecDeque<(Vec<Work>, Prepared)> = VecDeque::new();
    let mut evidence = EvidenceArchiver::default();
    let mut flight: VecDeque<InFlight> = VecDeque::new();
    let mut resent = false;
    let mut input_open = true;
    let mut controls_open = true;
    loop {
        if let Some((first, first_limit, deciding)) = pending_first.take() {
            // Charge intake, including joins, immediate answers and refusals, exactly once per ordered submission.
            admitted += stage_ready(database, &mut staged, &mut joined, input, barrier, controls, first, first_limit, &mut side).await;
            time.stage(clock.now() - deciding, admitted - time.admitted);
            publish_decided(database, status, &mut staged);
            FrontierEvent::Decided.report(database, submitted(&flight));
        }
        while stage.can_dispatch(flight.len(), pipeline_depth, flight.back().is_some_and(|batch| batch.sent.holds))
            && database.db_log.seat().and_then(|seat| seat.log.append_capacity())
                .is_none_or(|capacity| capacity.can_dispatch(flight.len(), flight_bytes(&flight)))
        {
            // A record the decision stage appended on its own moved the log past the authority kept from the last landing.
            if flight.is_empty() && unclaimed.is_empty()
                && let (Some(authority), Some(front)) = (stage.authority(), staged.front())
                && authority.next != front.write.at
            {
                stage.clear_to_idle();
            }
            if stage.is_idle() {
                let Some(front) = staged.front() else { break };
                match database.write_view().append_authority(front.write.entry.epoch) {
                    Ok(fresh) => stage.acquire(fresh),
                    Err(error) => {
                        stage.stop(Vec::new(), AttemptError::Local(error));
                        break;
                    }
                }
            }
            let (waiters, batch) = match unclaimed.pop_front() {
                Some(unclaimed) => unclaimed,
                None => {
                    if staged.is_empty() { break; }
                    let Some((waiters, writes, through)) = queue::drain(
                        &mut staged, capacity, MAX_GROUP_BYTES, Append::stamp, |item| item.estimated_cost().0,
                    ) else {
                        stage.stop(Vec::new(), AttemptError::Local(order_error("No positive append interval fits the staged head")));
                        break;
                    };
                    let preparing_at = clock.now();
                    if !flight.is_empty() {
                        stage.start_preparing(|mut auth| {
                            let task = AbortOnDropHandle::new(tokio::spawn(async move {
                                let prepared = auth.prepare(writes).await;
                                (auth, prepared)
                            }));
                            Preparing { waiters, through, started: preparing_at, task }
                        });
                        break;
                    }
                    let Some(auth) = stage.authority_mut() else {
                        stage.stop(waiters, AttemptError::Local(order_error("The burst holds no append authority")));
                        break;
                    };
                    let prepared = auth.prepare(writes).await;
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                        through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth,
                        prepare_us = clock.now().duration_since(preparing_at).as_secs_f64() * 1_000_000.0);
                    match prepared {
                        Ok(batch) => (waiters, batch),
                        Err(error) => {
                            stage.stop(waiters, error);
                            break;
                        }
                    }
                }
            };
            if batch.row_deadlines.is_some() && !flight.is_empty() {
                unclaimed.push_front((waiters, batch));
                break;
            }
            let through = batch.cut.through;
            let encoded_group_bytes = batch.charge();
            if tracing::event_enabled!(target: "rtdb::writer::commit", tracing::Level::DEBUG) {
                let in_flight_byte_budget = database.db_log.seat().and_then(|seat| seat.log.append_capacity())
                    .map_or(0, |capacity| capacity.in_flight_byte_budget());
                tracing::debug!(target: "rtdb::writer::commit", encoded_group_bytes,
                    in_flight_byte_budget, pending_groups = flight.len() as u64);
            }
            #[cfg(feature = "test-support")]
            #[allow(clippy::indexing_slicing, reason = "The condition counts two members in both lists.")]
            if let Some(observe) = database.write_state.observe_pair.take()
                && waiters.len() == 2 && batch.records.len() == 2
            {
                let _ = observe.send(std::array::from_fn(|i| PreparedMember {
                    key: waiters[i].request.key.clone(),
                    position: batch.records[i].0,
                    commitment: batch.records[i].1.plain_commit,
                    retained_charge: batch.member_charge(i),
                }));
            }
            let submitting = clock.now();
            let Some(authority) = stage.authority() else {
                stage.stop(waiters, AttemptError::Local(order_error("The burst holds no append authority")));
                break;
            };
            let writer_epoch = authority.writer_epoch;
            let sending = authority.send(batch, AppendKind::Submits).await;
            match sending {
                Sending::Sent(sent) => {
                    let group_size = waiters.len();
                    time.sent(group_size, flight.len() + 1);
                    let sent_at = clock.now();
                    if tracing::event_enabled!(target: "rtdb::writer::burst", tracing::Level::DEBUG) {
                        let oldest = waiters.iter().filter_map(|work| work.timing?.ready()).min();
                        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                            through = through.0, group_size, submit_us = (sent_at - submitting).as_micros() as u64,
                            decided_to_submit_us = oldest.map(|at| submitting.saturating_duration_since(at).as_micros() as u64));
                    }
                    flight.push_back(InFlight { waiters, writer_epoch, sent, sent_at, through, bytes: encoded_group_bytes });
                    FrontierEvent::Submitted.report(database, submitted(&flight));
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                        through = through.0, group_size, batches_in_flight = flight.len(), pipeline_depth);
                }
                Sending::Busy(batch) => {
                    stage.on_send_busy(waiters, batch, !flight.is_empty(), &mut unclaimed);
                    break;
                }
                Sending::Refused(error, batch) => {
                    stage.on_send_refused(waiters, batch, error, !flight.is_empty(), &mut unclaimed);
                    break;
                }
            }
        }
        stage.assert_invariants(flight.len(), unclaimed.len());
        if flight.is_empty() {
            if let Some((waiters, error)) = stage.take_stopped() {
                status.snapshot.send_replace(None);
                withdraw_unclaimed(&mut joined, &mut unclaimed);
                abort_burst(database, status, &mut staged, &mut joined, &mut flight, &mut unclaimed, &mut side, Vec::new(), waiters, error, time, clock.as_ref()).await;
                return;
            }
            if !stage.is_preparing() && unclaimed.is_empty() && staged.is_empty() && side.is_empty() {
                joined.release(database).await;
                joined.withdraw_held();
                return;
            }
            if !unclaimed.is_empty() && let Some(authority) = stage.authority() {
                let waiting = clock.now();
                let room = authority.room().await;
                time.capacity += clock.now() - waiting;
                if let Err(error) = room {
                    // The command that asked goes ahead of the writes in the queue, which would find no room either.
                    if pending.is_none() { *pending = controls.try_recv().ok(); }
                    stage.stop(Vec::new(), error);
                }
                tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                    log_wait_us = clock.now().duration_since(waiting).as_secs_f64() * 1_000_000.0);
                continue;
            }
        }
        let limit = if stage.allows_intake() && pending.is_none() && barrier.is_none() && side.held.is_empty()
            && !turn.yield_due(database) && !GroupBudget::open(database, &staged).full() && database.takes_group()
        {
            decision_window(database, intake.limit(admitted))
        } else { 0 };
        let waiting = clock.now();
        enum BurstWake {
            Landed(std::result::Result<Appended, AppendFailed>),
            SideBatch(Vec<Work>, Tick),
            Continue,
        }
        let wake = tokio::select! {
            biased;
            landed = async {
                match flight.front_mut() {
                    Some(front) => (&mut front.sent).await,
                    None => std::future::pending().await,
                }
            } => BurstWake::Landed(landed),
            prepared = async {
                match stage.preparing_mut() {
                    Some(preparing) => (&mut preparing.task).await,
                    None => std::future::pending().await,
                }
            }, if stage.is_preparing() => {
                time.quorum += clock.now() - waiting;
                #[allow(clippy::expect_used, reason = "The task that just ended is the one this stage holds. Without it the prepared writes have no callers, so the writer must stop.")]
                let (Preparing { waiters, through, started, .. }, gate) = stage.take_preparing().expect("checked preparing");
                let group_size = waiters.len();
                let outcome = match prepared {
                    Ok(result) => Ok(result),
                    Err(_) => Err(AttemptError::Local(pipeline_closed())),
                };
                if outcome.is_ok() {
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                        through = through.0, group_size, batches_in_flight = flight.len(), pipeline_depth,
                        prepare_us = clock.now().duration_since(started).as_secs_f64() * 1_000_000.0);
                }
                stage.finish_preparing(gate, waiters, outcome, &mut unclaimed);
                BurstWake::Continue
            }
            (epoch, observation) = revocations.next(database), if pending.is_none() && barrier.is_none() => {
                time.quorum += clock.now() - waiting;
                *barrier = Some(Submission::RevocationPoll(epoch, observation));
                BurstWake::Continue
            }
            control = controls.recv(), if controls_open && pending.is_none() => {
                time.quorum += clock.now() - waiting;
                controls_open = control.is_some();
                *pending = control;
                BurstWake::Continue
            }
            queued = side.ready(), if stage.allows_intake() && !side.is_empty() => {
                let deciding = clock.now();
                time.quorum += deciding - waiting;
                if queued.is_empty() {
                    side.start_pending(database);
                    BurstWake::Continue
                } else {
                    BurstWake::SideBatch(queued, deciding)
                }
            }
            submission = input.recv(), if input_open
                && limit > 0 && !database.row_expiry_delay().is_some_and(|delay| delay.is_zero()) => {
                let deciding = clock.now();
                time.quorum += deciding - waiting;
                classify_submission(submission, &side, barrier, &mut pending_first, limit, deciding, &mut input_open);
                BurstWake::Continue
            }
            archived = evidence.ready(), if evidence.is_active() => {
                time.quorum += clock.now() - waiting;
                if let Err(error) = archived {
                    tracing::warn!(database = %database.options.database, code = %error.code.name,
                        "The background archive of seal packs failed; the packs stay owed until the next full pack or the roll keeps them");
                }
                BurstWake::Continue
            }
        };
        let landed = match wake {
            BurstWake::Landed(landed) => landed,
            BurstWake::SideBatch(queued, deciding) => {
                stage_batch_boxed(database, &mut staged, &mut joined, queued, &mut side).await;
                time.stage(clock.now() - deciding, 0);
                publish_decided(database, status, &mut staged);
                FrontierEvent::Decided.report(database, submitted(&flight));
                continue;
            }
            BurstWake::Continue => continue,
        };
        let landed_at = clock.now();
        // Preserve the claimed extent even when this is the last batch or a failure drains the FIFO.
        let claimed = submitted(&flight);
        #[allow(clippy::expect_used, reason = "The wait above polled the front batch, and nothing took it since. A landing of no batch leaves the log ahead of the writer, so it must stop.")]
        let InFlight { waiters, writer_epoch, sent_at, through, .. } = flight.pop_front().expect("the batch that landed");
        time.quorum += landed_at - waiting;
        time.settled(sent_at, landed_at);
        stage.on_landing(flight.len());
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth, landed_ok = landed.is_ok(),
            send_to_land_us = landed_at.duration_since(sent_at).as_secs_f64() * 1_000_000.0,
            log_wait_us = landed_at.duration_since(waiting).as_secs_f64() * 1_000_000.0);
        let Appended { accepted, .. } = match landed {
            Ok(appended) => appended,
            Err(failed) => {
                if handle_append_failure(
                    database, status, &mut stage, &mut staged, &mut joined, &mut unclaimed, &mut flight, &mut side,
                    waiters, failed, claimed, &mut resent, time, clock.as_ref(),
                ).await {
                    continue;
                }
                return;
            }
        };
        let publication = match LoggedGroup::confirm(writer_epoch, accepted, waiters, through) {
            Ok(logged) => {
                FrontierEvent::QuorumConfirmed(writer_epoch.epoch, through).report(database, claimed);
                let publishing = clock.now();
                publish_staged_burst_boxed(database, logged).await.map(|(waiters, applied)| (waiters, applied, publishing))
            }
            Err(failure) => Err(failure),
        };
        let (waiters, applied, publishing) = match publication {
            Ok(result) => result,
            Err((waiters, error)) => {
                status.snapshot.send_replace(None);
                let pending_waiters = stage.drain_pending_waiters(|prep| prep.waiters);
                abort_burst(database, status, &mut staged, &mut joined, &mut flight, &mut unclaimed, &mut side, pending_waiters, waiters, AttemptError::Unresolved(error), time, clock.as_ref()).await;
                return;
            }
        };
        let (receipts, full_evidence) = applied.into_parts();
        let mut answers = receipts.slots();
        if let Some(work) = full_evidence {
            evidence.enqueue(work);
        }
        status.publish(database);
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth,
            publish_us = clock.now().duration_since(publishing).as_secs_f64() * 1_000_000.0);
        FrontierEvent::Applied(writer_epoch.epoch).report(database, submitted(&flight));
        if flight.is_empty() && unclaimed.is_empty() {
            // Nothing of this authority's is in flight: refresh against the published head while retaining cached reactions.
            if let Some(auth) = stage.authority_mut() && auth.refresh_published(database.write_view()).is_err() {
                stage.clear_to_idle();
            }
        }
        let replying = clock.now();
        intake.published += waiters.len();
        for work in waiters {
            let key = work.key();
            let result = answers.answer(&key.key).ok_or_else(missing_receipt);
            let Work { origin, timing, .. } = work;
            joined.answer_parts(database, key, origin, timing, result).await;
        }
        joined.release(database).await;
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            through = through.0, reply_group_us = (clock.now() - replying).as_micros() as u64);
    }
}

#[inline(never)]
fn publish_staged_burst_boxed<'a>(
    database: &'a mut WriterCore,
    logged: LoggedGroup,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = std::result::Result<(Vec<Work>, AppliedGroup), (Vec<Work>, Anomaly)>> + Send + 'a>> {
    Box::pin(async move { database.writes().publish_staged_burst(logged).await })
}

#[inline(never)]
fn stage_batch_boxed<'a>(
    database: &'a mut WriterCore,
    staged: &'a mut VecDeque<Staged>,
    joined: &'a mut JoinedRetries,
    queued: Vec<Work>,
    side: &'a mut SideRefresh,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(stage_batch(database, staged, joined, queued, side))
}

#[inline(never)]
fn classify_submission(
    submission: Option<Submission>,
    side: &SideRefresh,
    barrier: &mut Option<Submission>,
    pending_first: &mut Option<(Box<Work>, usize, Tick)>,
    limit: usize,
    deciding: Tick,
    input_open: &mut bool,
) {
    match submission {
        Some(Submission::Write(work)) if !side.is_empty() && !can_bypass(&work) => {
            *barrier = Some(Submission::Write(work));
        }
        Some(Submission::Write(work)) if work.batchable() => {
            *pending_first = Some((Box::new(work), limit, deciding));
        }
        Some(submission) => *barrier = Some(submission),
        None => *input_open = false,
    }
}

/// Abandons in-flight/pending/side work and fails the burst on a cold error path.
#[cold]
#[allow(clippy::too_many_arguments)]
fn abort_burst<'a>(
    database: &'a mut WriterCore,
    status: &'a Observations,
    staged: &'a mut VecDeque<Staged>,
    joined: &'a mut JoinedRetries,
    flight: &'a mut VecDeque<InFlight>,
    unclaimed: &'a mut VecDeque<(Vec<Work>, Prepared)>,
    side: &'a mut SideRefresh,
    pending_waiters: Vec<Work>,
    waiters: Vec<Work>,
    error: AttemptError,
    time: &'a mut BurstTime,
    clock: &'a dyn logkeeper_contract::effects::Monotonic,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        if !flight.is_empty() || !unclaimed.is_empty() || !pending_waiters.is_empty() {
            abandon(joined, flight, unclaimed, pending_waiters, time, clock).await;
        }
        side.withdraw().await;
        fail(database, status, staged, joined, waiters, error).await;
    })
}

/// Handles a failed in-flight append batch: drains later in-flight batches, retries definite refusals / wall-ahead
/// once per burst, or fails the burst cleanly. Returns `true` to continue the burst loop.
#[cold]
#[allow(clippy::too_many_arguments)]
fn handle_append_failure<'a>(
    database: &'a mut WriterCore,
    status: &'a Observations,
    stage: &'a mut BurstStage<Authority, Preparing, Work, AttemptError>,
    staged: &'a mut VecDeque<Staged>,
    joined: &'a mut JoinedRetries,
    unclaimed: &'a mut VecDeque<(Vec<Work>, Prepared)>,
    flight: &'a mut VecDeque<InFlight>,
    side: &'a mut SideRefresh,
    waiters: Vec<Work>,
    failed: AppendFailed,
    claimed: Option<(WriterEpoch, Lsn)>,
    resent: &'a mut bool,
    time: &'a mut BurstTime,
    clock: &'a dyn logkeeper_contract::effects::Monotonic,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
    Box::pin(async move {
        // Every later batch in flight fails behind it, in position order (API-v1 §5.4).
        let mut failures = vec![(waiters, failed)];
        while let Some(InFlight { waiters, sent, sent_at, .. }) = flight.pop_front() {
            let waiting = clock.now();
            let failed = match sent.await {
                Err(failed) => failed,
                Ok(_) => AppendFailed::Unknown(AttemptError::Local(order_error("A batch committed behind one that failed"))),
            };
            let observed = clock.now();
            time.quorum += observed - waiting;
            time.settled(sent_at, observed);
            failures.push((waiters, failed));
        }
        let ends: Vec<Ended> = failures.iter().map(|(_, failed)| ended(failed)).collect();
        if holds_none(&ends) {
            FrontierEvent::Rewound.report(database, submitted(flight));
        } else {
            FrontierEvent::Unknown.report(database, claimed);
        }
        let wall_ahead = failures.iter().filter_map(|(_, failure)| match failure {
            AppendFailed::Definite {
                error: AttemptError::SegmentLog(SegmentLogError::WallAhead { wall_us }), batch,
            } if batch.member_ceiling.is_some() => Some(*wall_us),
            _ => None,
        }).max();
        if sends_again(&ends, wall_ahead.is_some(), *resent, stage.is_stopped()) {
            stage.reopen_gate();
            // Also before the writes are decided again: a task that still runs holds the room that they reserve anew.
            if let Some((prep, gate)) = stage.take_preparing() {
                let outcome = match prep.task.await {
                    Ok(result) => Ok(result),
                    Err(_) => Err(AttemptError::Local(pipeline_closed())),
                };
                stage.finish_preparing(gate, prep.waiters, outcome, unclaimed);
            }
            // §2.10-H.15.1: nothing past the acknowledged end was appended; the re-sends below are new gated
            // sends, each checked again and raising the sent extent afresh (H.19 U3). A lease that cannot be
            // republished keeps its higher extent, which only delays a settle.
            if let Some(writer) = database.seat.phase.writer()
                && let Some(gate) = stage.authority().and_then(|authority| authority.hold_gate.as_ref())
                    .or(writer.hold_gate.as_ref())
                && let Err(error) = gate.settle_recovered(writer.acknowledged).await
            {
                tracing::warn!(code = %error.code, "Could not republish the family hold lease after a definite refusal");
            }
            let again: Vec<_> = failures.into_iter().filter_map(|(waiters, failed)| match failed {
                AppendFailed::Definite { batch, .. } => Some((waiters, *batch)),
                AppendFailed::Unknown(_) => None,
            }).collect();
            if let Some(wall_us) = wall_ahead {
                let pending_waiters = stage.drain_pending_waiters(|prep| prep.waiters);
                return retry_wall_ahead(
                    database, status, staged, joined, unclaimed, side,
                    again, pending_waiters, wall_us, time, clock,
                ).await;
            }
            *resent = true;
            for batch in again.into_iter().rev() {
                unclaimed.push_front(batch);
            }
            return true;
        }
        let mut failures = failures.into_iter();
        #[allow(clippy::expect_used, reason = "The list starts with the batch that this call was given. Its failure decides the recovery, so it must not be lost.")]
        let (waiters, failed) = failures.next().expect("the batch that failed first");
        status.snapshot.send_replace(None);
        for (later, failed) in failures {
            let error = failed_behind(failed);
            for work in later {
                joined.fail(work, error.clone());
            }
        }
        for work in stage.drain_pending_waiters(|prep| prep.waiters) {
            joined.fail(work, withdrawn());
        }
        withdraw_unclaimed(joined, unclaimed);
        side.withdraw().await;
        fail(database, status, staged, joined, waiters, failed.into_error()).await;
        false
    })
}

/// Rewinds and re-stages a burst after a definite `WallAhead` refusal on a one-RTT append.
/// Returns `true` to continue the burst loop, or `false` if rewind failed and callers were failed.
#[cold]
#[allow(clippy::too_many_arguments)]
async fn retry_wall_ahead(
    database: &mut WriterCore,
    status: &Observations,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>,
    side: &mut SideRefresh,
    again: Vec<(Vec<Work>, Prepared)>,
    pending_waiters: Vec<Work>,
    wall_us: i64,
    time: &mut BurstTime,
    clock: &dyn logkeeper_contract::effects::Monotonic,
) -> bool {
    status.snapshot.send_replace(None);
    // The writes they were judged on are decided again, so they never held.
    joined.withdraw_held();
    let first = again.first().and_then(|(_, batch)| batch.first_version());
    let decided_wall_us = again.iter().filter_map(|(_, batch)| batch.decided_wall_us).min();

    // Drop every seal and admission before reserving room again, in original order.
    let retry = again.into_iter().chain(unclaimed.drain(..))
        .flat_map(|(waiters, _)| waiters)
        .chain(pending_waiters)
        .chain(staged.drain(..).map(|item| item.work))
        .map(Work::decided_again).collect();
    tracing::debug!(target: "rtdb::writer::burst", one_rtt_wall_ahead_retries = 1u64);
    let rewinding = clock.now();
    let rewound = match first {
        Some(first) => database.writes().rewind_wall_ahead(first, decided_wall_us, wall_us).await,
        None => Err(order_error("A refused batch holds no write")),
    };
    if let Err(error) = rewound {
        side.withdraw().await;
        fail(database, status, staged, joined, retry, AttemptError::BeforeAppend(error)).await;
        return false;
    }
    status.publish(database);
    let retry_start = clock.now();
    let mut retry = joined.rejoin(retry);
    prepare_rewound(database, &mut retry).await;
    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
        rewind_us = (retry_start - rewinding).as_micros() as u64,
        rebuild_reads_us = (clock.now() - retry_start).as_micros() as u64, retry_writes = retry.len());
    stage_batch(database, staged, joined, retry, side).await;
    time.stage(clock.now() - retry_start, 0);
    publish_decided(database, status, staged);
    FrontierEvent::Decided.report(database, None);
    true
}

fn ended(failed: &AppendFailed) -> Ended {
    match failed {
        AppendFailed::Definite { error: AttemptError::SegmentLog(SegmentLogError::Refused), .. } => Ended::Spent,
        AppendFailed::Definite { .. } => Ended::Absent,
        AppendFailed::Unknown(_) => Ended::MayHold,
    }
}

/// The reply to a write whose batch was in flight behind one that failed (Logkeeper API-v1 §5.4): withdrawn when no
/// member holds its batch, and unknown, never refused, when one may.
fn failed_behind(failed: AppendFailed) -> Anomaly {
    match write_state(ended(&failed)).effect() {
        OutcomeEffect::NotApplied => withdrawn(),
        OutcomeEffect::MayHaveApplied => interrupted(failed.into_error().into_anomaly()),
    }
}

/// A discarded speculative decision whose append definitely did not land.
pub(super) fn withdrawn() -> Anomaly {
    Anomaly::from_code(
        Kind::Interrupted(rtdb_value::error::InterruptedKind::Withdrawn).code(),
        "The writer discarded the speculative decision before it committed",
    )
}

/// Withdraws every batch prepared and not claimed: none of it was sent.
fn withdraw_unclaimed(joined: &mut JoinedRetries, unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>) {
    for (waiters, _) in unclaimed.drain(..) {
        for work in waiters {
            joined.fail(work, withdrawn());
        }
    }
}

/// Settles every batch still in flight once the writer can no longer publish what lands: a batch no member holds is
/// withdrawn, and one that landed or may have is unknown, which the writer's recovery settles and `TxStatus` reads.
async fn abandon(
    joined: &mut JoinedRetries,
    flight: &mut VecDeque<InFlight>,
    unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>,
    pending_waiters: Vec<Work>,
    time: &mut BurstTime,
    clock: &dyn logkeeper_contract::effects::Monotonic,
) {
    while let Some(InFlight { waiters, sent, sent_at, .. }) = flight.pop_front() {
        let waiting = clock.now();
        let error = match sent.await {
            Err(failed) => failed_behind(failed),
            Ok(_) => interrupted(order_error("The batch landed after the writer stopped publishing")),
        };
        let observed = clock.now();
        time.quorum += observed - waiting;
        time.settled(sent_at, observed);
        for work in waiters {
            joined.fail(work, error.clone());
        }
    }
    for work in pending_waiters {
        joined.fail(work, withdrawn());
    }
    withdraw_unclaimed(joined, unclaimed);
}

/// A definite WallAhead breaks the old stand. Rebuild only the read evidence,
/// after the rewind, on one immutable snapshot. The ordering pass acquires
/// the new stamp and decides the original sequence, including any read miss.
async fn prepare_rewound(database: &WriterCore, retry: &mut [Work]) {
    let Some(writer) = database.seat.phase.serving() else { return };
    let Ok(snapshot) = writer.pipeline.decision_snapshot() else { return };
    let seat = database.db_log.seat();
    let features = database.write_view().write_features();
    let memory = &database.write_state.prefetch_memory;
    let width = if database.options.monotonic.parallel() { PREPARE_WIDTH } else { 1 };
    for chunk in retry.chunks_mut(width) {
        let reads = logkeeper_contract::effects::join_all(chunk.iter().map(|work| {
            work.prepare(&snapshot, seat, database.options.wall.as_ref(), features, &database.buffers, memory)
        })).await;
        for (work, result) in chunk.iter_mut().zip(reads) {
            work.prefetched = result.ok();
        }
    }
    tracing::debug!(target: "rtdb::writer::burst", rewound_writes = retry.len(),
        rewound_prepared = retry.iter().filter(|work| work.prefetched.is_some()).count());
}

fn decision_window(database: &WriterCore, slots: usize) -> usize {
    let budget = &database.write_state.unpublished;
    database.flush_cut.flow.window(budget.limits().unpublished_bytes, budget.unpublished(), slots)
}

/// Extend the contiguous staged prefix from ready arrivals without waiting for a timer.
/// Every pass spends resident credit even if every request replays. A queued barrier,
/// due deadline or control closes the group before another pass can start.
/// With no cut to release space the first request can always attempt exact admission.
async fn stage_ready(
    database: &mut WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mpsc::Receiver<Control>,
    first: Box<Work>,
    limit: usize,
    side: &mut SideRefresh,
) -> usize {
    let mut budget = GroupBudget::open(database, staged);
    budget.admit(&first);
    let mut queued = vec![*first];
    fill(input, barrier, &mut queued, decision_window(database, limit).max(1), side, &mut budget);
    let mut admitted = queued.len();
    let seal = loop {
        stage_batch_boxed(database, staged, joined, queued, side).await;
        if admitted == limit { break "resident_limit"; }
        if budget.full() { break "cost_limit"; }
        if barrier.is_some() { break "barrier"; }
        if !database.takes_group() { break "family_erase"; }
        if side.has_priority() { break "refresh"; }
        if input.is_empty() { break "idle"; }
        if !controls.is_empty() { break "control"; }
        if database.row_expiry_delay().is_some_and(|delay| delay.is_zero()) { break "expiry"; }
        let mut arrivals = Vec::new();
        let window = decision_window(database, limit - admitted);
        if window == 0 { break "unpublished_pressure"; }
        fill(input, barrier, &mut arrivals, window, side, &mut budget);
        if arrivals.is_empty() { break "barrier"; }
        admitted += arrivals.len();
        queued = arrivals;
    };
    tracing::debug!(target: "rtdb::writer::commit", seal, ready_at_seal = input.len() as u64,
        staged_at_seal = staged.len() as u64);
    admitted
}

fn fill(
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    queued: &mut Vec<Work>,
    limit: usize,
    side: &SideRefresh,
    budget: &mut GroupBudget,
) {
    while queued.len() < limit && !budget.full() && barrier.is_none() && !side.has_priority() {
        match input.try_recv() {
            Ok(Submission::Write(work)) if !side.is_empty() && !can_bypass(&work) => {
                *barrier = Some(Submission::Write(work));
            }
            Ok(Submission::Write(work)) if work.batchable() => {
                budget.admit(&work);
                queued.push(work);
            }
            Ok(submission) => *barrier = Some(submission),
            Err(_) => break,
        }
    }
}

fn publish_decided(database: &WriterCore, status: &Observations, staged: &mut VecDeque<Staged>) {
    status.publish_snapshot(database);
    for Staged { work, write } in staged {
        status.notify_decided(&mut work.origin, write.version.0);
    }
}

pub(super) async fn stage_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
    side: &mut SideRefresh,
) {
    // A recovery that did not finish after an earlier failure is retried by the next write, before it is decided.
    if database.seat.phase.recovering() {
        Box::pin(database.writes().recover_after_failure()).await;
    }
    let clock = database.monotonic();
    let deciding = clock.now();
    let drained_batch_size = queued.len();
    let operations = queued.iter().map(|work| mutations(&work.request)).fold(0u64, u64::saturating_add);
    let before = database.write_state.unpublished.unpublished();
    let staged_before = staged.len();
    let mut distinct = Vec::new();
    let mut keys = BTreeSet::new();
    let mut deferred = Deferred::default();
    for mut work in queued {
        work.observe_queue(deciding);
        let key = work.key();
        if keys.contains(&key) {
            Box::pin(stage_distinct_batch(database, staged, joined, std::mem::take(&mut distinct), &mut deferred)).await;
            keys.clear();
        }
        // A staged key already passed retained-receipt lookup and stays reserved through settlement.
        if database.seat.phase.writer().is_some_and(|writer| writer.pipeline.is_deciding(&key)) {
            drop(work.prefetched.take());
            joined.retries.entry(key).or_default().push(work);
        } else if !deferred.held.is_empty() || (!deferred.missed.is_empty() && !can_bypass(&work)) {
            deferred.held.push(work);
        } else if let Some(retries) = side.blocked_keys.get_mut(&key) {
            retries.push(without_witness(work));
        } else if deferred.blocked_keys.contains(&key) {
            deferred.missed.push((work, None));
        } else {
            keys.insert(key);
            distinct.push(work);
        }
    }
    if !distinct.is_empty() {
        stage_distinct_batch(database, staged, joined, distinct, &mut deferred).await;
    }
    let after = database.write_state.unpublished.unpublished();
    let added = staged.len().saturating_sub(staged_before);
    let elapsed = clock.now().saturating_duration_since(deciding);
    database.flush_cut.flow.observe_group(after.saturating_sub(before), added);
    if added > 0 { database.flush_cut.flow.observe_decision(elapsed, operations); }
    tracing::debug!(target: "rtdb::writer::flow", database = %database.options.database,
        before_bytes = before, after_bytes = after, staged_writes = added,
        decision_batch_us = elapsed.as_micros() as u64, mutations = operations,
        cost_limit = database.flush_cut.flow.mutation_limit(),
        reserved_bytes = after.saturating_sub(before),
        live_bytes = database.seat.phase.prefix().map_or(0, |state| state.transactions.head().live().live_batch_bytes()));
    side.enqueue(database, deferred);
    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database, drained_batch_size,
        decide_us_per_write = clock.now().duration_since(deciding).as_secs_f64() * 1_000_000.0 / drained_batch_size as f64);
}

fn can_bypass(work: &Work) -> bool {
    work.preparation != Preparation::Pinned && work.request.publication_live_until().is_none()
        && work.request.fence_read_count().is_none() && work.batchable()
}

fn without_witness(mut work: Work) -> Work {
    if let Some(prepared) = &mut work.prefetched { prepared.witness = None; }
    work
}

#[derive(Default)]
struct Deferred {
    missed: Vec<(Work, Option<decisions::Repair>)>,
    blocked_keys: BTreeSet<TxKey>,
    held: Vec<Work>,
}

struct Refresh {
    _task: AbortOnDropHandle<()>,
    batches: mpsc::Receiver<Vec<Work>>,
    remaining: usize,
    clock: Arc<dyn logkeeper_contract::effects::Monotonic>,
    blocked_since: Option<Tick>,
    hold_tail: bool,
}

/// All members retain their original Intake slot through reentry.
/// Each blocked key owns its waiting retries until its leader returns to ordering.
#[derive(Default)]
pub(super) struct SideRefresh {
    active: Option<Refresh>,
    pending: Vec<(Work, Option<decisions::Repair>)>,
    blocked_keys: BTreeMap<TxKey, Vec<Work>>,
    held: Vec<Work>,
}

impl SideRefresh {
    fn is_empty(&self) -> bool {
        self.active.is_none() && self.pending.is_empty() && self.held.is_empty()
    }

    fn has_priority(&self) -> bool {
        !self.held.is_empty() || self.active.as_ref().is_some_and(|job| !job.batches.is_empty())
    }

    fn enqueue(&mut self, database: &WriterCore, deferred: Deferred) {
        let Deferred { missed, held, .. } = deferred;
        if !missed.is_empty() {
            tracing::debug!(target: "rtdb::writer::commit", side_refresh_deferred = missed.len() as u64,
                deferred_writes = missed.len() as u64);
            for (work, repair) in missed {
                use std::collections::btree_map::Entry;
                let work = without_witness(work);
                match self.blocked_keys.entry(work.key()) {
                    Entry::Vacant(slot) => {
                        slot.insert(Vec::new());
                        self.pending.push((work, repair));
                    }
                    Entry::Occupied(mut slot) => slot.get_mut().push(work),
                }
            }
        }
        if !held.is_empty() {
            // The pinned member closes intake and precedes any trailing chunks of this round.
            self.held.splice(..0, held.into_iter().map(without_witness));
            if let Some(job) = &mut self.active { job.hold_tail = true; }
        }
        self.start_pending(database);
    }

    fn start_pending(&mut self, database: &WriterCore) {
        if self.active.is_some() || self.pending.is_empty() { return; }
        let deferred = std::mem::take(&mut self.pending);
        let snapshot = database.seat.phase.serving().and_then(|writer| writer.pipeline.decision_snapshot().ok());
        let Some(snapshot) = snapshot else {
            let mut pinned = Vec::new();
            for (mut work, _) in deferred {
                work.preparation = Preparation::Pinned;
                self.release(work, &mut pinned);
            }
            pinned.append(&mut self.held);
            self.held = pinned;
            return;
        };
        let buffers = Arc::clone(&database.buffers);
        let memory = Arc::clone(&database.write_state.prefetch_memory);
        let wall = Arc::clone(&database.options.wall);
        let features = database.write_view().write_features();
        let seat = database.db_log.seat().cloned();
        let Some(members) = std::num::NonZeroUsize::new(deferred.len()) else { return };
        let remaining = members.get();
        let cohort = RefreshCohort::new(seat, members);
        let (send, batches) = mpsc::channel(remaining);
        let task = AbortOnDropHandle::new(tokio::spawn(async move {
            use futures::StreamExt;
            let mut prepared = futures::stream::iter(deferred.into_iter().map(|(mut work, partial)| {
                let (snapshot, cohort, wall, buffers, memory) = (&snapshot, &cohort, &wall, &buffers, &memory);
                async move {
                    work.prefetched = work.refresh(snapshot, cohort, partial, wall.as_ref(), features, buffers, memory).await.ok();
                    work.preparation = match (work.preparation, work.prefetched.is_some()) {
                        (Preparation::Initial, true) => Preparation::Refreshed,
                        _ => Preparation::Pinned,
                    };
                    work
                }
            })).buffered(remaining).ready_chunks(remaining);
            while let Some(batch) = prepared.next().await {
                if send.send(batch).await.is_err() { break; }
            }
        }));
        self.active = Some(Refresh {
            _task: task, batches, remaining, clock: database.monotonic(), blocked_since: None, hold_tail: false,
        });
    }

    fn release(&mut self, work: Work, queued: &mut Vec<Work>) {
        // Waiting retries live only in this map, so a key without an entry has none.
        let retries = self.blocked_keys.remove(&work.key()).unwrap_or_default();
        queued.push(work);
        queued.extend(retries);
    }

    /// The receiver and wait start survive cancellation by an older landing.
    async fn ready(&mut self) -> Vec<Work> {
        let Some(job) = &mut self.active else { return std::mem::take(&mut self.held) };
        let started = *job.blocked_since.get_or_insert_with(|| job.clock.now());
        let Some(batch) = job.batches.recv().await else {
            // A stopped child closed its own replies. Settle the waiting retries and pending work too.
            self.withdraw().await;
            return Vec::new();
        };
        let elapsed = job.clock.now() - started;
        job.blocked_since = None;
        tracing::debug!(target: "rtdb::writer::commit",
            refresh_block_us = elapsed.as_micros() as u64, remaining = job.remaining);
        let hold_tail = job.hold_tail;
        job.remaining -= batch.len();
        if job.remaining == 0 { self.active = None; }
        let mut queued = Vec::new();
        for work in batch { self.release(work, &mut queued); }
        if hold_tail {
            self.held.extend(queued.into_iter().map(without_witness));
            return Vec::new();
        }
        queued
    }

    async fn withdraw(&mut self) {
        // Unordered work may not yet have checked the retained receipt.
        let error = withdrawn().with_prior_use_unknown();
        if let Some(mut job) = self.active.take() {
            while let Some(batch) = job.batches.recv().await {
                for work in batch { work.origin.fail(error.clone()); }
            }
        }
        for (work, _) in self.pending.drain(..) { work.origin.fail(error.clone()); }
        for retry in std::mem::take(&mut self.blocked_keys).into_values().flatten() { retry.origin.fail(error.clone()); }
        for work in self.held.drain(..) { work.origin.fail(error.clone()); }
    }
}

async fn stage_distinct_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, mut queued: Vec<Work>,
    deferred: &mut Deferred,
) {
    if queued.iter().any(|work| work.request.publication_live_until().is_some() || work.request.fence_read_count().is_some()) {
        Box::pin(stage_distinct_batch_individual(database, staged, joined, queued)).await;
        return;
    }
    if let Some(writer) = database.seat.phase.serving() {
        advance_prepared_receipts(&writer.pipeline, &mut queued);
    }
    let append_context = database.seat.phase.serving().zip(database.db_log.seat()).map(|(writer, seat)| {
        let lower = writer.keeper_time.lower();
        (lower, append_ceiling(seat, database.options.wall.as_ref()), writer.pipeline.meta())
    });
    let requests = queued.iter_mut()
        .map(|work| decisions::DecisionInput {
            append_witness: append_context.as_ref().is_some_and(|(lower, ceiling, meta)| {
                work.prefetched.as_ref().is_some_and(|p| {
                    p.witness.is_none() && work.can_use_append_witness(&p.durable, *lower, *ceiling, meta)
                })
            }),
            request: &work.request,
            prefetched: &mut work.prefetched,
            order: work.origin.transaction(),
            premises: work.origin.premises(),
            preparation: work.preparation,
            claims: &work.claims,
        }).collect();
    let decisions = database.writes().decide_group(requests).await;
    let mut works = queued.into_iter();
    for decision in decisions {
        #[allow(clippy::expect_used, reason = "`decide_group` answers each request at most once. A decision with no request may be staged with no caller, so the writer must stop.")]
        let work = works.next().expect("each decision belongs to one request");
        match decision {
            decisions::GroupDecision::Decided(result) => {
                if !deferred.missed.is_empty() {
                    tracing::debug!(target: "rtdb::writer::commit", occ_bypasses = 1u64);
                }
                if let Some(unsent) = stage_sync(database, staged, joined, work, result) {
                    Box::pin(joined.answer_unsent(database, unsent)).await;
                }
            }
            decisions::GroupDecision::Missed(repair) => {
                deferred.blocked_keys.insert(work.key());
                deferred.missed.push((work, repair));
            }
        }
    }
    deferred.held.extend(works);
}

#[cold]
async fn stage_distinct_batch_individual(
    database: &mut WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    queued: Vec<Work>,
) {
    for mut work in queued {
        let prefetched = work.prefetched.take();
        let decision = database.writes().decide_one(
            &work.request,
            work.origin.transaction(),
            &work.claims,
            prefetched,
            work.origin.premises(),
        ).await;
        stage(database, staged, joined, work, decision).await;
    }
}

/// Advances prefetched durable receipt reads across intervening acknowledged commits in O(H + N)
/// by scanning receipt `EventHeader` iids once for the entire batch instead of decoding Arrow
/// receipt rows per write via `bring_forward`, falling back to `SpeculativeHead::advance_receipts`
/// whenever a receipt iid was written or an index/renewal change occurred.
fn advance_prepared_receipts(pipeline: &SpeculativeHead, queued: &mut [Work]) {
    let durable_cut = pipeline.durable().cut();
    let durable_pos = durable_cut.basis.position();
    let generation = pipeline.generation();
    let mut positions: Vec<u64> = queued.iter()
        .filter_map(|work| work.prefetched.as_ref())
        .filter(|p| p.mark.generation == generation && p.durable.cut() != durable_cut)
        .map(|p| p.durable.cut().basis.position())
        .filter(|&pos| pos < durable_pos)
        .collect();
    positions.sort_unstable();
    positions.dedup();

    // O(1) fast path via `SpeculativeHead::footprint_index`: if the retained interval covers `min_pos`
    // and no schema-wide write occurred after it, fresh non-retry receipts advance without scanning `written`.
    let indexed_min = positions.iter().copied().find(|&min_pos| {
        pipeline.has_retained_range(SnapshotMark { generation, position: min_pos }, durable_pos)
            && !pipeline.footprint_index().has_everything_after(min_pos)
    });
    let mut needs_fallback_scan = false;
    if let Some(min_pos) = indexed_min {
        let index = pipeline.footprint_index();
        let examined = Examined { from: min_pos, through: durable_pos, any: 0 };
        for work in queued.iter_mut() {
            let Some(prepared) = work.prefetched.as_mut() else { continue };
            let from = prepared.durable.cut();
            if from == durable_cut { continue; }
            let from_pos = from.basis.position();
            if prepared.mark.generation == generation && examined.covers(from_pos) {
                let namespace = work.origin.receipt_namespace();
                let iid = pipeline.durable().anchored_receipt_iid(&work.request.key, namespace, work.request.anchor);
                if !index.receipt_iid_touched_after(iid, from_pos)
                    && prepared.durable.advance_untouched_receipt(work.request.anchor, namespace, work.request.key.as_bytes(), durable_cut)
                {
                    let reads = std::mem::replace(&mut prepared.durable, ReadSet::empty(from));
                    match reads.rebase(durable_cut, ReadSet::empty(durable_cut)) {
                        Ok(current) => {
                            prepared.durable = current;
                            continue;
                        }
                        Err(error) => {
                            tracing::debug!(code = %error.code.name, "Receipt preparation needs a new snapshot");
                            continue;
                        }
                    }
                }
            }
            needs_fallback_scan = true;
        }
        if !needs_fallback_scan {
            return;
        }
    }

    let summary = positions.into_iter().find_map(|min_pos| {
        let (written, staged) = pipeline.staged_since(SnapshotMark { generation, position: min_pos })?;
        let receipts_table = rtdb_fold_core::temporal::time_map::receipts_table();
        let mut unsafe_pos = 0u64;
        let mut receipt_pos = std::collections::BTreeMap::new();
        for (footprint, write) in written.into_iter().zip(staged.into_iter()) {
            let pos = footprint.position();
            if pos > durable_pos { break; }
            if !write.index_changes().is_empty() || write.renews_tables() {
                unsafe_pos = pos;
                continue;
            }
            if let Some(ledger) = write.tables().get(&receipts_table) {
                match ledger.batch() {
                    Some(batch) => {
                        for header in batch.headers() {
                            receipt_pos.insert(header.iid, pos);
                        }
                    }
                    None => unsafe_pos = pos,
                }
            }
        }
        Some((Examined { from: min_pos, through: durable_pos, any: unsafe_pos }, receipt_pos))
    });

    for work in queued.iter_mut() {
        let Some(prepared) = work.prefetched.as_mut() else { continue };
        let from = prepared.durable.cut();
        if from == durable_cut { continue; }
        let from_pos = from.basis.position();
        if let Some((examined, ref receipt_pos)) = summary
            && prepared.mark.generation == generation
            && examined.covers(from_pos)
        {
            let namespace = work.origin.receipt_namespace();
            let iid = pipeline.durable().anchored_receipt_iid(&work.request.key, namespace, work.request.anchor);
            if examined.untouched(from_pos, receipt_pos.get(&iid).copied())
                && prepared.durable.advance_untouched_receipt(work.request.anchor, namespace, work.request.key.as_bytes(), durable_cut)
            {
                let reads = std::mem::replace(&mut prepared.durable, ReadSet::empty(from));
                match reads.rebase(durable_cut, ReadSet::empty(durable_cut)) {
                    Ok(current) => {
                        prepared.durable = current;
                        continue;
                    }
                    Err(error) => {
                        tracing::debug!(code = %error.code.name, "Receipt preparation needs a new snapshot");
                        continue;
                    }
                }
            }
        }
        let reads = std::mem::replace(&mut prepared.durable, ReadSet::empty(from));
        // An unprovable interval or exhausted preparation budget leaves no usable evidence.
        match pipeline.advance_receipts(prepared.mark.generation, reads, &mut prepared.admission) {
            Ok(Some(current)) => prepared.durable = current,
            Ok(None) => {}
            Err(error) => tracing::debug!(code = %error.code.name, "Receipt preparation needs a new snapshot"),
        }
    }
}

fn stage_sync(
    database: &WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    mut work: Work,
    decision: Result<Planned>,
) -> Option<Held> {
    match decision {
        Ok(Planned::Append(write)) => {
            if let Some(timing) = &mut work.timing { timing.decide(database.options.monotonic.now()); }
            if database.leased_receipts().is_none() { joined.unleased.insert(work.key()); }
            staged.push_back(Staged { work, write });
            None
        }
        Ok(Planned::Answer(unsent)) => {
            let Work { origin, timing, .. } = work;
            Some(Held { origin, timing, unsent })
        }
        // The decision's own refusal, already judged by [`WriterCore::answer_decided`]. No group rehearses.
        decision @ (Err(_) | Ok(Planned::Rehearsed(_))) => {
            let error = decision.err().unwrap_or_else(|| order_error("A member of a group was only rehearsed"));
            let key = work.key();
            joined.unleased.remove(&key);
            JoinedRetries::fail_parts(joined.retries.remove(&key), work.origin, error);
            None
        }
    }
}

async fn stage(
    database: &WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    work: Work,
    decision: Result<Planned>,
) {
    let decision = database.answer_decided(&work.request, decision).await;
    if let Some(unsent) = stage_sync(database, staged, joined, work, decision) {
        joined.answer_unsent(database, unsent).await;
    }
}

/// A decision that appended nothing, and the caller it answers.
struct Held {
    origin: Origin,
    timing: Option<submission_time::WriteTime>,
    unsent: Unsent,
}

#[derive(Default)]
pub(super) struct JoinedRetries {
    retries: BTreeMap<TxKey, Vec<Work>>,
    /// The keys of writes staged with no head lease. Nothing showed that their missed lookups read every record, and a
    /// successor that recorded such a key makes the log refuse the append. So a definite failure of one leaves its key
    /// unknown.
    unleased: BTreeSet<TxKey>,
    /// Refusals judged on a staged write the log has not acknowledged, in decision order. A refusal names what it was
    /// judged on, so it leaves only once that write is acknowledged, and is withdrawn when the write is.
    held: VecDeque<Held>,
}

impl JoinedRetries {
    #[cfg(test)]
    fn len(&self) -> usize { self.retries.values().map(Vec::len).sum() }

    #[cfg(test)]
    pub(super) async fn answer(&mut self, database: &WriterCore, work: Work, result: Result<Receipt>) {
        let key = work.key();
        let Work { origin, timing, .. } = work;
        self.answer_parts(database, key, origin, timing, result.map(Answer::fixture)).await;
    }

    async fn answer_unsent(&mut self, database: &WriterCore, held: Held) {
        if held.unsent.awaits(database) {
            self.held.push_back(held);
            return;
        }
        let Held { origin, timing, unsent } = held;
        // No retry joins an answer without an append: a retry of its key is decided on its own, and one that is staged
        // meanwhile keeps the retries that joined it.
        match unsent.answer(database).await {
            Ok(answer) => Self::settle_parts(database, None, origin, timing, answer).await,
            Err(error) => origin.fail(error),
        }
    }

    /// Answers the refusals whose judged version the writer has acknowledged. Decisions follow one another, so their
    /// versions never fall and the front is the lowest.
    async fn release(&mut self, database: &WriterCore) {
        while let Some(held) = self.held.pop_front() {
            if held.unsent.awaits(database) {
                self.held.push_front(held);
                return;
            }
            self.answer_unsent(database, held).await;
        }
    }

    /// The writes these refusals were judged on were discarded or are unknown. A refusal wrote nothing, so the caller
    /// may simply ask again.
    fn withdraw_held(&mut self) {
        for Held { origin, .. } in self.held.drain(..) {
            origin.fail(withdrawn());
        }
    }

    /// These writes are decided again. Each retry that joined one follows it in the order: it joins again when the write is
    /// staged again, and is decided on its own when the write now ends without an append.
    fn rejoin(&mut self, works: Vec<Work>) -> Vec<Work> {
        works.into_iter().flat_map(|work| {
            let key = work.key();
            // The write is staged again under the lease of that time, or answers without an append.
            self.unleased.remove(&key);
            let retries = self.retries.remove(&key).unwrap_or_default();
            std::iter::once(work).chain(retries.into_iter().map(Work::decided_again))
        }).collect()
    }

    async fn answer_parts(
        &mut self,
        database: &WriterCore,
        key: TxKey,
        origin: Origin,
        timing: Option<submission_time::WriteTime>,
        result: Result<Answer>,
    ) {
        self.unleased.remove(&key);
        let retries = self.retries.remove(&key);
        let answer = match result {
            Ok(answer) => answer,
            Err(error) => return Self::fail_parts(retries, origin, error),
        };
        Self::settle_parts(database, retries, origin, timing, answer).await;
    }

    async fn settle_parts(
        database: &WriterCore,
        retries: Option<Vec<Work>>,
        origin: Origin,
        timing: Option<submission_time::WriteTime>,
        answer: Answer,
    ) {
        let has_labels = origin.transaction().authority().and_then(|authority| authority.labels).is_some();
        let owes_frame = matches!(origin, Origin::Typed { .. });
        // A replay carries the admission its receipt row holds, so it needs no read before it answers.
        if retries.is_none() && !has_labels && !owes_frame {
            if let Some(timing) = timing { timing.report(database.options.monotonic.now()); }
            origin.reply_sync(database, Ok(answer));
            return;
        }
        Self::answer_parts_slow(database, retries, origin, timing, answer).await;
    }

    #[cold]
    fn answer_parts_slow<'a>(
        database: &'a WriterCore,
        retries: Option<Vec<Work>>,
        origin: Origin,
        timing: Option<submission_time::WriteTime>,
        answer: Answer,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Some(retries) = retries {
                Self::answer_joined_retries(database, retries).await;
            }
            let answer = database.write_view().project_answer(answer, origin.transaction().authority()).await
                .map_err(Anomaly::with_prior_use_unknown);
            if let Some(timing) = timing { timing.report(database.options.monotonic.now()); }
            origin.reply(database, answer).await;
        })
    }

    /// A retry that joined made no lookup of its own, and the error speaks of the write it joined. A successor can have
    /// recorded the key between that write's decision and the retry, so the retry's key stays unknown.
    fn fail_parts(retries: Option<Vec<Work>>, origin: Origin, error: Anomaly) {
        if let Some(retries) = retries {
            for retry in retries {
                retry.origin.fail(error.clone().with_prior_use_unknown());
            }
        }
        origin.fail(error);
    }

    /// A retry can join after its group was stored and before the writer publishes it, so the group's append is no
    /// evidence for it. One evidence taken here follows every retry that joined.
    #[cold]
    async fn answer_joined_retries(database: &WriterCore, retries: Vec<Work>) {
        let current = database.current_receipts().await;
        for retry in retries {
            let view = database.write_view();
            let scope = retry.origin.transaction().authority();
            // Joining reserves a turn, not an outcome. The committed row at the retry's anchor
            // decides even when a later member of the acknowledged group redacted the body.
            let answer = async {
                let current = current.as_ref().map_err(Clone::clone)?;
                let verdict = view.retry_receipt(&retry.request, scope, None).await.map_err(Anomaly::with_prior_use_unknown)?;
                let replayed = match verdict.map(|recorded| Answer::retried(recorded, current)).transpose()? {
                    Some(Ok(found)) => found,
                    Some(Err(found)) =>
                        return Err(view.retry_conflict(found, scope, &retry.request).await),
                    None => return Err(Anomaly::from_code(rtdb_tx::errors::UNKNOWN_TRANSACTION,
                        "The joined request has no receipt at its selected anchor").with_prior_use_unknown()),
                };
                view.project_answer(replayed, scope).await.map_err(Anomaly::with_prior_use_unknown)
            }.await;
            if let Some(timing) = retry.timing { timing.report(database.options.monotonic.now()); }
            retry.origin.reply(database, answer).await;
        }
    }

    /// Fails a write the burst staged and did not see stored.
    fn fail(&mut self, work: Work, error: Anomaly) {
        let key = work.key();
        let error = if self.unleased.remove(&key) { error.with_prior_use_unknown() } else { error };
        Self::fail_parts(self.retries.remove(&key), work.origin, error);
    }
}

async fn fail(
    database: &mut WriterCore,
    status: &Observations,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    waiters: Vec<Work>,
    error: AttemptError,
) {
    let error = database.writes().append_failed(error).await;
    status.publish(database);
    for work in waiters {
        joined.fail(work, error.clone());
    }
    for Staged { work, .. } in staged.drain(..) {
        joined.fail(work, withdrawn());
    }
    joined.withdraw_held();
    if database.seat.phase.writer().is_some() {
        database.writes().recover_after_failure().await;
    } else if let Err(error) = database.refresh().await {
        tracing::warn!(database = %database.options.database, code = %error.code.name, "Refresh after a failed write did not finish; the next read retries it");
    }
    status.publish(database);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    fn work(
        request: GuardedWrite, epoch: u64, basis: SpeculativeGeneration,
    ) -> (Work, oneshot::Receiver<Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>>) {
        let (reply, result) = oneshot::channel();
        let origin = Origin::Typed {
            epoch,
            grant: None,
            options: AdapterSubmitOptions { basis_generation: Some(basis), ..Default::default() },
            reply,
        };
        (Work { request, claims: VerifiedClaims::default(), origin, prefetched: None, timing: None, force_stamped: false, preparation: Preparation::Pinned }, result)
    }

    #[tokio::test]
    async fn an_archiving_task_that_stops_without_an_answer_is_a_failed_archive() {
        let stopped: Result<()> = {
            let mut archiver = EvidenceArchiver {
                active: Some(AbortOnDropHandle::new(tokio::spawn(async { panic!("the archive broke") }))),
                pending: None,
            };
            let ended = archiver.ready().await;
            assert!(!archiver.is_active(), "the next full pack can start another job");
            ended
        };
        assert!(stopped.unwrap_err().message.unwrap().contains("stopped before it answered"));

        let aborted = tokio::spawn(std::future::pending::<Result<()>>());
        aborted.abort();
        let mut archiver = EvidenceArchiver { active: Some(AbortOnDropHandle::new(aborted)), pending: None };
        assert!(archiver.ready().await.is_err());

        let mut archiver = EvidenceArchiver {
            active: Some(AbortOnDropHandle::new(tokio::spawn(async { Ok(()) }))), pending: None,
        };
        archiver.ready().await.unwrap();
    }

    #[tokio::test]
    async fn intake_charges_whole_typed_requests_across_passes_without_consuming_the_next_arrival() {
        use rtdb_typed::submit::{Alternative, BoundedAddGroup, Condition, Mutation, Submit};
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.serving().unwrap().pipeline.generation();
        let adds = |count| (0..count).map(|id: u8| {
            let mut add = super::super::transact_kind_tests::add();
            add.id = vec![id];
            add
        });
        let typed = |key, ops, alternative| GuardedWrite::adapter([4; 32], Submit {
            fence_lineage: None, blinding: None, database_id: [1; 32],
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(),
            guards: vec![], alternative, within: None, ops,
        });
        let condition = Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(adds(49).collect()).unwrap()),
            on_false: vec![Mutation::Add(super::super::transact_kind_tests::add())],
        };
        let (first, _) = work(typed(1, vec![], Some(condition)), epoch, basis);
        let (second, _) = work(typed(2, adds(100).map(Mutation::Add).collect(), None), epoch, basis);
        let (third, _) = work(put(3, 3, "next"), epoch, basis);
        let (send, mut input) = mpsc::channel(3);
        send.try_send(Submission::Write(second)).unwrap();
        send.try_send(Submission::Write(third)).unwrap();
        send.try_send(Submission::Flush(oneshot::channel().0)).unwrap();
        let side = SideRefresh::default();
        let mut budget = GroupBudget { bytes: MAX_GROUP_BYTES, mutations: 120 };
        budget.admit(&first);
        assert_eq!(budget.mutations, 70);
        let mut barrier = None;
        let mut arrivals = Vec::new();
        fill(&mut input, &mut barrier, &mut arrivals, 3, &side, &mut budget);
        assert_eq!(arrivals.len(), 1);
        assert_eq!(mutations(&arrivals[0].request), 100);
        assert_eq!(budget.bytes, MAX_GROUP_BYTES - 2 * 1024 - 150 * 512);
        assert!(budget.full());
        fill(&mut input, &mut barrier, &mut arrivals, 3, &side, &mut budget);
        assert_eq!(input.len(), 2);
        assert!(barrier.is_none());
        let mut next = GroupBudget::open(&writer, &VecDeque::new());
        let mut rest = Vec::new();
        fill(&mut input, &mut barrier, &mut rest, 3, &side, &mut next);
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].request.key, put(3, 3, "next").key);
        assert!(matches!(barrier, Some(Submission::Flush(_))));
    }

    #[tokio::test]
    async fn staged_group_uses_canonical_size_after_consuming_read_evidence() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.serving().unwrap().pipeline.generation();
        let (first, _) = work(put(1, 1, &"x".repeat(8192)), epoch, basis);
        let expected = first.request.canonical_request().unwrap().as_bytes().len() as u64;
        let mut staged = VecDeque::new();
        stage_batch(&mut writer, &mut staged, &mut JoinedRetries::default(), vec![first], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);
        let (bytes, count) = staged[0].estimated_cost();
        assert_eq!((bytes, count), (expected, 1));
        let mut budget = GroupBudget { bytes: 1024, mutations: 1 };
        budget.charge(bytes, count);
        assert!(budget.full());
        assert_eq!(queue::drain(&mut staged, 1, 1024, Append::stamp, |item| item.estimated_cost().0)
            .unwrap().0.len(), 1);
    }

    /// The successor recorded the key and the deposed writer has not seen it. The writer stages the retry, and the log then
    /// refuses its append. That refusal used to say that the write was not applied.
    #[tokio::test]
    async fn a_burst_that_staged_with_no_head_lease_fails_its_keys_as_unknown() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut displaced = cell.writer(DATABASE, 1).await;
        let local = |request| {
            let (reply, result) = oneshot::channel();
            (Work {
                request, claims: VerifiedClaims::default(), origin: Origin::Local(reply),
                prefetched: None, timing: None, force_stamped: false, preparation: Preparation::Pinned,
            }, result)
        };
        let mut successor = cell.writer(DATABASE, 2).await;
        successor.apply_transaction(&put(1, 1, "applied by the successor")).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(!displaced.db_log.seat().unwrap().has_head_lease());

        let (retry, reply) = local(put(1, 1, "applied by the successor"));
        let (mut staged, mut joined) = (VecDeque::new(), JoinedRetries::default());
        stage_batch(&mut displaced, &mut staged, &mut joined, vec![retry], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1, "the deposed writer misses the key and decides an append");
        for Staged { work, .. } in staged.drain(..) { joined.fail(work, withdrawn()); }
        assert!(reply.await.unwrap().unwrap_err().prior_use_unknown());

        let (leased, reply) = local(put(2, 2, "staged under the lease"));
        let (retry, joined_reply) = local(put(2, 2, "staged under the lease"));
        joined.retries.insert(leased.key(), vec![retry]);
        joined.fail(leased, withdrawn());
        assert!(!reply.await.unwrap().unwrap_err().prior_use_unknown());
        assert!(joined_reply.await.unwrap().unwrap_err().prior_use_unknown(), "the retry that joined had no lookup of its own");

        let (again, reply) = local(put(3, 3, "decided again under a lease"));
        joined.unleased.insert(again.key());
        let again = joined.rejoin(vec![again]).pop().unwrap();
        joined.fail(again, withdrawn());
        assert!(!reply.await.unwrap().unwrap_err().prior_use_unknown(), "only the last decision's lookup counts");
    }

    #[tokio::test]
    async fn rewound_reads_keep_order_and_leave_the_new_stamp_to_the_writer() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        let epoch = db.writes().adapter_writer().await.unwrap().epoch;
        let basis = db.seat.phase.serving().unwrap().pipeline.generation();
        let mut retry: Vec<_> = (1..=4).map(|id| {
            let (mut work, _) = work(put(id, id.into(), "retry"), epoch, basis);
            work.force_stamped = true;
            work
        }).collect();
        let keys: Vec<_> = retry.iter().map(Work::key).collect();
        let seat = db.db_log.seat().unwrap();
        let rounds = seat.stamp_rounds();
        prepare_rewound(&db, &mut retry).await;
        assert_eq!(rounds, seat.stamp_rounds());
        assert_eq!(retry.iter().map(Work::key).collect::<Vec<_>>(), keys);
        for work in retry {
            let prepared = work.prefetched.unwrap();
            assert_eq!(prepared.mark.generation, basis);
            assert!(prepared.witness.is_none());
            assert!(work.force_stamped);
        }
    }

    #[tokio::test]
    async fn a_refused_group_redecides_in_order_and_keeps_joined_waiters() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let database = cell.writer(DATABASE, 1).await;
        let seat = database.db_log.seat().unwrap().clone();
        let writer = WriterHandle::new(database);
        cell.at(1_000);
        cell.set_keeper_interval(500_000, 500_000);
        let (first, original) = oneshot::channel();
        let (second, later) = oneshot::channel();
        let (retry, duplicate) = oneshot::channel();
        let request = put(1, 1, "first");
        writer.enqueue_ready_writes([
            (request.clone(), Origin::Local(first)),
            (put(2, 2, "second"), Origin::Local(second)),
            (request, Origin::Local(retry)),
        ]).await;
        let original = original.await.unwrap().unwrap();
        let later = later.await.unwrap().unwrap();
        let duplicate = duplicate.await.unwrap().unwrap();
        assert!(seat.writer.propose_witness_ceiling(1_000) > 500_000);
        assert!(original.system_time < later.system_time);
        assert_eq!(later.basis.position(), original.basis.position() + 1);
        assert_eq!(duplicate, Receipt { replayed: true, ..original });
    }

    /// The keepers' clock is past the window of the first write, so the second decision refuses it, and the unit that the
    /// second write takes is never there. The retry of the second write joined it when both were still to be applied.
    #[tokio::test]
    async fn a_retry_is_answered_when_the_write_it_joined_is_decided_again_and_refused() {
        use super::super::decisions::tests::{typed_items_def, typed_items_table, typed_put, typed_submit};
        use rtdb_typed::submit::{Evidence, FieldDelta, HistoryWindow, Mutation, Refusal, WindowSide};
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        cell.at(1_000);
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let id = database.database_id();
        let vis = rtdb_value::labels::DecisionVisibility::unrestricted();
        for setup in [
            typed_submit(id, 1, vec![Mutation::Define(typed_items_def())], None),
            typed_submit(id, 2, vec![typed_put(b"p", b"hot", b"same", 0)], None),
        ] {
            database.writes().adapter_submit(epoch, [4; 32], setup, vis.clone()).await.unwrap();
        }
        let writer = WriterHandle::new(database);
        cell.set_keeper_interval(60_000_000, 60_000_000);
        let change = |key, delta, within| {
            let delta = Mutation::Delta(FieldDelta {
                table: typed_items_table(), place: b"p".to_vec(), id: b"hot".to_vec(), column: "count".into(),
                delta, min_bound: Some(0), max_bound: None,
            });
            let (reply, result) = oneshot::channel();
            let origin = Origin::Typed { epoch, grant: None, options: AdapterSubmitOptions::default(), reply };
            ((GuardedWrite::adapter_admitted([4; 32], typed_submit(id, key, vec![delta], within), vis.clone()), origin), result)
        };
        let (add, added) = change(3, 1, Some(HistoryWindow::Before(Timestamp(30_000_000))));
        let (take, taken) = change(4, -1, None);
        let (retry, retried) = change(4, -1, None);
        writer.enqueue_ready_writes([add, take, retry]).await;
        assert_eq!(added.await.unwrap().unwrap().0.adapter, Some(Evidence::Refused(Refusal::OutsideWindow(WindowSide::Late))));
        for reply in [taken, retried] {
            let refused = reply.await.expect("the writer answers each caller").unwrap().0;
            assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::CounterBound { mutation: 0 })));
        }
    }

    #[tokio::test]
    async fn a_refresh_holds_matching_arrivals_and_its_ready_prefix_precedes_new_intake() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (first, _first) = work(put(1, 1, "first"), epoch, basis);
        let (last, _last) = work(put(2, 2, "last"), epoch, basis);
        let (send, batches) = mpsc::channel(2);
        let mut side = SideRefresh::default();
        side.active = Some(Refresh {
            _task: AbortOnDropHandle::new(tokio::spawn(std::future::pending::<()>())),
            batches, remaining: 2, clock: writer.monotonic(), blocked_since: None, hold_tail: false,
        });
        side.blocked_keys.insert(first.key(), Vec::new());
        side.blocked_keys.insert(last.key(), Vec::new());
        let (mut retry, _retry) = work(first.request.clone(), epoch, basis);
        let (mut ready, _ready) = work(put(3, 3, "ready"), epoch, basis);
        for item in [&mut retry, &mut ready] {
            item.preparation = Preparation::Initial;
            item.prefetched = Some(writer.writes().prefetch_at_snapshot(&item.request, &item.claims).await.unwrap());
        }
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut barrier = None;
        let (arrivals, mut input) = mpsc::channel(2);
        arrivals.try_send(Submission::Write(retry)).unwrap();
        arrivals.try_send(Submission::Write(ready)).unwrap();
        let mut arrivals_batch = Vec::new();
        let mut budget = GroupBudget::open(&writer, &staged);
        fill(&mut input, &mut barrier, &mut arrivals_batch, 2, &side, &mut budget);
        stage_batch(&mut writer, &mut staged, &mut joined, arrivals_batch, &mut side).await;
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].work.request.key, put(3, 3, "ready").key);
        assert_eq!(side.blocked_keys[&first.key()].len(), 1);
        arrivals.try_send(Submission::Flush(oneshot::channel().0)).unwrap();
        send.send(vec![first]).await.unwrap();
        fill(&mut input, &mut barrier, &mut Vec::new(), 1, &side, &mut budget);
        assert!(barrier.is_none());
        assert_eq!(input.len(), 1);
        let prefix = side.ready().await;
        assert_eq!(prefix.len(), 2);
        assert_eq!(prefix[0].key(), prefix[1].key());
        assert!(!side.is_empty());
        send.send(vec![last]).await.unwrap();
        assert_eq!(side.ready().await.len(), 1);
        assert!(side.is_empty());
    }

    #[tokio::test]
    async fn flush_waits_for_a_refresh_even_without_an_append_in_flight() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut first, mut reply) = work(put(1, 1, "miss"), epoch, basis);
        first.preparation = Preparation::Initial;
        let (later, mut later_reply) = work(put(2, 2, "later"), epoch, basis);
        let (input, mut receive) = mpsc::channel(2);
        input.try_send(Submission::Flush(oneshot::channel().0)).unwrap();
        input.try_send(Submission::Write(later)).unwrap();
        let (_control, mut controls) = mpsc::channel(1);
        let status = Observations {
            status: watch::channel(WriterStatus::of(&writer)).0,
            fresh: Arc::new(std::sync::Mutex::new(None)),
            register: Arc::new(std::sync::Mutex::new(None)),
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(writer.monotonic().now());
        let mut barrier = None;
        burst(&mut writer, &status, &mut receive, &mut barrier, &mut controls, &mut None, &mut revocations,
            first, Turn::Foreground(None)).await;
        let receipt = reply.try_recv().unwrap().unwrap().0;
        assert_eq!(writer.head().cut().basis, receipt.basis);
        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert_eq!(receive.len(), 1);
        assert!(matches!(later_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    }

    #[tokio::test]
    async fn a_missing_round_releases_the_ready_prefix_and_keeps_retries_before_flush() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let next = writer.seat.phase.writer().unwrap().next;
        let (first, first_reply) = work(put(1, 1, "prefix"), epoch, basis);
        let request = put(2, 2, "refresh");
        let (mut second, mut second_reply) = work(request.clone(), epoch, basis);
        let (mut retry, retry_reply) = work(request.clone(), epoch, basis);
        retry.preparation = Preparation::Initial;
        retry.prefetched = Some(writer.writes().prefetch_at_snapshot(&request, &retry.claims).await.unwrap());
        let (later, _later_reply) = work(put(3, 3, "later"), epoch, basis);
        let mut incomplete = writer.writes().prefetch_at_snapshot(&request, &second.claims).await.unwrap();
        incomplete.reads = ReadSet::empty(incomplete.reads.cut());
        second.prefetched = Some(incomplete);
        second.preparation = Preparation::Initial;
        let (input, mut receive) = mpsc::channel(4);
        input.try_send(Submission::Write(second)).unwrap();
        input.try_send(Submission::Write(retry)).unwrap();
        input.try_send(Submission::Flush(oneshot::channel().0)).unwrap();
        input.try_send(Submission::Write(later)).unwrap();
        let (_control, controls) = mpsc::channel(1);
        let mut barrier = None;
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut side = SideRefresh::default();
        stage_ready(&mut writer, &mut staged, &mut joined, &mut receive, &mut barrier, &controls, Box::new(first), 4, &mut side).await;
        assert_eq!(staged.len(), 1);
        assert_eq!(side.blocked_keys.len(), 1);
        assert_eq!(side.blocked_keys.values().next().unwrap().len(), 1);
        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert_eq!(writer.seat.phase.writer().unwrap().next, Lsn(next.0 + 1));
        assert!(!writer.seat.phase.writer().unwrap().pipeline.is_deciding(&TxKey { namespace: None, key: request.key.clone() }));
        assert!(matches!(second_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        let authority = writer.authority().unwrap();
        let Staged { work, write } = staged.pop_front().unwrap();
        let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
        joined.answer(&writer, work, Ok(receipts.into_iter().next().unwrap())).await;
        let prefix = first_reply.await.unwrap().unwrap().0;
        while !side.is_empty() {
            let resumed = side.ready().await;
            assert_eq!(resumed[0].origin.premises().generation, Some(basis));
            stage_batch(&mut writer, &mut staged, &mut joined, resumed, &mut side).await;
        }
        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert_eq!(receive.len(), 1);
        assert_eq!(joined.len(), 1);
        assert_eq!(staged.len(), 1);
        let Staged { work, write } = staged.pop_front().unwrap();
        assert_eq!(write.at, Lsn(next.0 + 1));
        let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
        joined.answer(&writer, work, Ok(receipts.into_iter().next().unwrap())).await;
        let receipt = second_reply.await.unwrap().unwrap().0;
        assert_eq!(receipt.basis.position(), prefix.basis.position() + 1);
        assert_eq!(retry_reply.await.unwrap().unwrap().0, Receipt { replayed: true, ..receipt });
    }

    #[tokio::test]
    async fn repeated_misses_pin_the_turn_and_still_check_the_original_basis() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let next = writer.seat.phase.writer().unwrap().next;
        let (mut queued, reply) = work(put(1, 1, "missing"), epoch, basis);
        queued.preparation = Preparation::Initial;
        let mut side = SideRefresh::default();
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        for expected in [Preparation::Refreshed, Preparation::Pinned] {
            queued.prefetched = None;
            stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut side).await;
            assert!(staged.is_empty());
            queued = side.ready().await.pop().unwrap();
            assert!(queued.preparation == expected);
        }
        writer.seat.phase.writer_mut().unwrap().pipeline.next_generation();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut side).await;
        assert!(reply.await.unwrap().unwrap_err().is(&Kind::Conflict(ConflictKind::GenerationEnded)));
        assert!(side.is_empty());
        assert!(staged.is_empty());
        assert_eq!(writer.seat.phase.writer().unwrap().next, next);
    }

    #[tokio::test]
    async fn disjoint_ready_writes_keep_their_witnesses_and_only_the_miss_refreshes() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.options.row_deadline_store = None;
        cell.at(1_000);
        writer.apply_transaction(&put(200, 0, "seed")).await.unwrap();
        let authority = writer.authority().unwrap();
        let pipeline = writer.write_view().new_pipeline().unwrap();
        writer.seat.phase.writer_mut().unwrap().pipeline = pipeline;
        let epoch = authority.epoch.0;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut c, c_reply) = work(put(1, 1, "miss"), epoch, basis);
        let (mut d, d_reply) = work(put(2, 2, "ready"), epoch, basis);
        let (mut e, e_reply) = work(put(3, 3, "ready"), epoch, basis);
        for (item, at) in [(&mut c, 9_000), (&mut d, 10_000), (&mut e, 11_000)] {
            cell.at(at);
            item.preparation = Preparation::Initial;
            let mut reads = writer.writes().prefetch_at_snapshot(&item.request, &item.claims).await.unwrap();
            item.force_stamped = true;
            reads.witness = Some(writer.db_log.seat().unwrap().prepare_witness().await.unwrap());
            item.prefetched = Some(reads);
        }
        let reads = &mut c.prefetched.as_mut().unwrap().reads;
        *reads = ReadSet::empty(reads.cut());
        let keys = [c.key(), d.key(), e.key()];
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut side = SideRefresh::default();
        cell.at(20_000);
        stage_batch(&mut writer, &mut staged, &mut joined, vec![c, d, e], &mut side).await;
        assert_eq!(staged.len(), 2);
        assert_eq!(staged[0].work.key(), keys[1]);
        assert_eq!(staged[1].work.key(), keys[2]);
        assert_eq!(side.blocked_keys.len(), 1);
        assert!(side.blocked_keys.contains_key(&keys[0]));
        let resumed = side.ready().await;
        assert_eq!(resumed.len(), 1);
        assert!(resumed[0].preparation == Preparation::Refreshed);
        assert!(resumed[0].prefetched.as_ref().unwrap().witness.is_some());
        cell.at(30_000);
        stage_batch(&mut writer, &mut staged, &mut joined, resumed, &mut side).await;
        assert!(side.is_empty());
        assert_eq!(staged.len(), 3);
        assert_eq!(staged[2].work.key(), keys[0]);
        let (works, writes): (Vec<_>, Vec<_>) = staged.into_iter().map(|s| (s.work, s.write)).unzip();
        let receipts = writer.writes().commit_group(authority, writes).await.unwrap().receipts();
        for (work, receipt) in works.into_iter().zip(receipts) {
            joined.answer(&writer, work, Ok(receipt)).await;
        }
        // Each ready write keeps the witness it was prepared with; only the miss takes a
        // fresh one at 20s. The clock policy floor widens every interval by the same amount.
        let at = |reply: Timestamp, stamp: i64| reply.0 - stamp;
        let d = at(d_reply.await.unwrap().unwrap().0.system_time, 10_000);
        let e = at(e_reply.await.unwrap().unwrap().0.system_time, 11_000);
        let c = at(c_reply.await.unwrap().unwrap().0.system_time, 20_000);
        assert!(d >= 0);
        assert_eq!((d, e), (c, c));
    }

    #[tokio::test]
    async fn a_second_miss_pins_the_request_ahead_of_ready_work() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut first, _first) = work(put(1, 1, "miss"), epoch, basis);
        let (later, _later) = work(put(2, 2, "later"), epoch, basis);
        first.preparation = Preparation::Initial;
        let key = first.key();
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut side = SideRefresh::default();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![first], &mut side).await;
        let mut resumed = side.ready().await;
        assert!(resumed[0].preparation == Preparation::Refreshed);
        resumed[0].prefetched = None;
        resumed.push(later);
        stage_batch(&mut writer, &mut staged, &mut joined, resumed, &mut side).await;
        assert!(staged.is_empty());
        assert_eq!(side.held.len(), 1);
        let mut pinned = side.ready().await;
        assert!(pinned[0].preparation == Preparation::Pinned);
        pinned[0].prefetched = None;
        stage_batch(&mut writer, &mut staged, &mut joined, pinned, &mut side).await;
        assert_eq!(staged[0].work.key(), key);
        let tail = side.ready().await;
        stage_batch(&mut writer, &mut staged, &mut joined, tail, &mut side).await;
        assert_eq!(staged.len(), 2);
        assert!(side.is_empty());
    }

    #[tokio::test]
    async fn withdrawal_settles_active_pending_and_same_key_refresh_waiters() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut first, first_reply) = work(put(1, 1, "first"), epoch, basis);
        let (mut retry, retry_reply) = work(first.request.clone(), epoch, basis);
        let (mut next, next_reply) = work(put(2, 2, "pending"), epoch, basis);
        for item in [&mut first, &mut retry, &mut next] { item.preparation = Preparation::Initial; }
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut side = SideRefresh::default();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![first], &mut side).await;
        stage_batch(&mut writer, &mut staged, &mut joined, vec![retry, next], &mut side).await;
        assert_eq!(side.active.as_ref().unwrap().remaining, 1);
        assert_eq!(side.pending.len(), 1);
        assert_eq!(side.blocked_keys.len(), 2);
        side.withdraw().await;
        assert!(side.is_empty());
        assert!(side.blocked_keys.is_empty());
        for mut reply in [first_reply, retry_reply, next_reply] {
            let error = reply.try_recv().unwrap().unwrap_err();
            assert_eq!(error.code, withdrawn().code);
            assert!(error.prior_use_unknown());
        }
    }

    #[tokio::test]
    async fn a_refresh_cohort_has_finite_membership_and_one_interval() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let cohort = RefreshCohort::new(writer.db_log.seat().cloned(), std::num::NonZeroUsize::new(2).unwrap());
        let clock = &writer.seat.phase.serving().unwrap().keeper_time;
        cell.at(10_000);
        let first = cohort.witness().await.unwrap();
        cell.at(20_000);
        let second = cohort.witness().await.unwrap();
        assert!(cohort.witness().await.is_none());
        // Both members consume the one round taken at 10s: the same interval, whatever
        // width the clock policy floor gives it, and not a second round at 20s.
        let (first, second) = (clock.consume(first).unwrap(), clock.consume(second).unwrap());
        assert_eq!((first.lower(), first.upper()), (second.lower(), second.upper()));
        assert!(first.lower() <= Timestamp(10_000) && Timestamp(10_000) <= first.upper());
    }

    #[test]
    fn refill_requires_publication_and_stops_at_the_turn_budget() {
        let mut intake = Intake::new(8, 3, &Turn::Foreground(None));
        assert_eq!(intake.limit(0), 8);
        assert_eq!(intake.limit(8), 0);
        intake.published = 2;
        assert_eq!(intake.limit(8), 2);
        intake.published = 18;
        assert_eq!(intake.limit(23), 1);
        assert_eq!(intake.limit(24), 0);
    }

    #[test]
    fn maintenance_turn_never_recycles_and_one_slot_cannot_split() {
        let mut intake = Intake::new(5, 2, &Turn::BeforePublication);
        assert_eq!(intake.limit(0), 5);
        intake.published = 3;
        assert_eq!(intake.limit(3), 2);
        assert_eq!(intake.limit(5), 0);
        assert_eq!(Intake::new(1, 16, &Turn::Foreground(None)).limit(0), 1);
        assert_eq!(Intake::new(64, 1, &Turn::Foreground(None)).limit(0), 64);
    }

    #[test]
    fn burst_retries_busy_after_one_landing_but_drains_after_a_refusal() {
        assert!(SendGate::Busy.after_landing(2) == SendGate::Open);
        assert!(SendGate::Drain.after_landing(1) == SendGate::Drain);
        assert!(SendGate::Drain.after_landing(0) == SendGate::Open);
    }

    #[tokio::test]
    async fn burst_charges_replayed_receipts_even_without_an_append() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        writer.apply_transaction(&request).await.unwrap();
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (first, _reply) = work(request.clone(), epoch, basis);
        let (second, _second_reply) = work(request.clone(), epoch, basis);
        let (third, _third_reply) = work(request, epoch, basis);
        let (input, mut receive) = mpsc::channel(2);
        let (_control, controls) = mpsc::channel(1);
        input.try_send(Submission::Write(second)).unwrap();
        input.try_send(Submission::Write(third)).unwrap();
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let admitted = stage_ready(&mut writer, &mut staged, &mut joined, &mut receive, &mut None, &controls, Box::new(first), 2, &mut SideRefresh::default()).await;
        assert_eq!(admitted, 2);
        assert!(staged.is_empty());
        assert_eq!(receive.len(), 1);
    }

    #[tokio::test]
    async fn hot_delta_single_seal_stops_at_zero() {
        hot_delta_burst(false, 48).await;
    }

    #[tokio::test]
    #[ignore = "release throughput comparison with 64 outstanding requests"]
    async fn hot_delta_compare_guarded_put() {
        hot_delta_burst(true, 64).await;
        hot_delta_burst(false, 64).await;
    }

    async fn hot_delta_burst(guarded: bool, balance: i64) {
        use super::super::decisions::tests::{typed_items_def, typed_items_table, typed_put, typed_submit};
        use crate::pipeline::cut_evidence::HomeFrameLookup;
        use rtdb_typed::{filter::{Predicate, ValidSelect}, submit::{Evidence, FieldDelta, Guard, Mutation, Refusal}};
        use std::sync::Mutex;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        cell.at(10_000);
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let id = writer.database_id();
        let vis = rtdb_value::labels::DecisionVisibility::unrestricted();
        let define = typed_submit(id, 1, vec![Mutation::Define(typed_items_def())], None);
        writer.writes().adapter_submit(epoch, [4; 32], define, vis.clone()).await.unwrap();
        let put = |n| typed_put(b"p", b"hot", b"same", n);
        let seed = typed_submit(id, 2, vec![put(balance)], None);
        let (send, mut input) = mpsc::channel(64);
        let (_control, mut controls) = mpsc::channel(1);
        let status = Observations {
            status: watch::channel(WriterStatus::of(&writer)).0,
            fresh: Arc::new(Mutex::new(None)),
            register: Arc::new(Mutex::new(None)),
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(writer.monotonic().now());
        // A cold writer admits at most 32 requests until it measures a group's retained bytes.
        let seed_request = GuardedWrite::adapter_admitted([4; 32], seed, vis.clone());
        let (first, mut seeded) = work(seed_request, epoch, writer.seat.phase.writer().unwrap().pipeline.generation());
        burst(&mut writer, &status, &mut input, &mut None, &mut controls, &mut None,
            &mut revocations, first, Turn::Foreground(None)).await;
        let since = seeded.try_recv().unwrap().unwrap().0.basis.position();
        assert!(decision_window(&writer, writer.write_view().burst_capacity()) >= 64);
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let delta = |amount, max_bound| Mutation::Delta(FieldDelta {
            table: typed_items_table(), place: b"p".to_vec(), id: b"hot".to_vec(), column: "count".into(),
            delta: amount, min_bound: Some(0), max_bound,
        });
        let mut replies = Vec::new();
        for i in 0..64 {
            let op = if guarded { put(balance - 1) } else { delta(-1, None) };
            let mut submit = typed_submit(id, 3 + i, vec![op], None);
            if guarded {
                submit.guards.push(Guard::Unchanged { since, predicate: Predicate {
                    table: typed_items_table(), places: [b"p".to_vec()].into(),
                    families: Default::default(), valid: ValidSelect::All, filter: None,
                } });
            }
            let request = GuardedWrite::adapter_admitted([4; 32], submit, vis.clone());
            let (client, reply) = work(request, epoch, basis);
            send.try_send(Submission::Write(client)).unwrap();
            replies.push(reply);
        }
        cell.at(20_000);
        let Submission::Write(first) = input.try_recv().unwrap() else { unreachable!() };
        let start = std::time::Instant::now();
        burst(&mut writer, &status, &mut input, &mut None, &mut controls, &mut None,
            &mut revocations, first, Turn::Foreground(None)).await;
        let elapsed = start.elapsed();
        assert!(input.is_empty());
        let mut accepted = Vec::new();
        for (i, mut reply) in replies.into_iter().enumerate() {
            let receipt = reply.try_recv().unwrap().unwrap().0;
            match receipt.adapter {
                Some(Evidence::Applied { .. }) => {
                    assert_eq!(i, accepted.len());
                    accepted.push(receipt.basis);
                }
                Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. })) if guarded => {}
                Some(Evidence::Unrecorded(Refusal::CounterBound { mutation: 0 })) if !guarded => {}
                other => panic!("client {i}: {other:?}"),
            }
        }
        assert_eq!(accepted.len(), if guarded { 1 } else { balance as usize });
        let view = writer.write_view();
        let mut seal = None;
        for (i, cut) in accepted.iter().copied().enumerate() {
            assert_eq!(cut.position(), accepted[0].position() + i as u64);
            let frame = view.original_home_frame(cut, view.cut_lsn(cut.version()).unwrap(), HomeFrameLookup::Acknowledged, None)
                .await.unwrap().unwrap();
            assert_eq!(seal.get_or_insert_with(|| frame.witness.clone()), &frame.witness);
        }
        let expected = balance - accepted.len() as i64;
        let probe = typed_submit(id, 90, vec![delta(-expected, Some(0))], None);
        let exact = writer.writes().adapter_submit(epoch, [4; 32], probe, vis).await.unwrap();
        assert!(matches!(exact.adapter, Some(Evidence::Applied { .. })), "{:?}", exact.adapter);
        let conflicts = if guarded { 64 - accepted.len() } else { 0 };
        eprintln!("guarded={guarded} initial={balance} conflicts={conflicts}/64 applied={} elapsed_ns={} commits/s={:.2}",
            accepted.len(), elapsed.as_nanos(), accepted.len() as f64 / elapsed.as_secs_f64());
    }

    #[tokio::test]
    async fn burst_groups_arrivals_during_decision_up_to_the_first_barrier() {
        use std::sync::Mutex;

        struct Arrivals {
            input: mpsc::Sender<Submission>,
            queued: Mutex<Vec<Submission>>,
        }

        #[async_trait::async_trait]
        impl crate::CensusFenceReader for Arrivals {
            async fn read(&self, _: &rtdb_store::register::Cell, _: Db) -> Result<Option<i64>> {
                for submission in self.queued.lock().unwrap().drain(..) {
                    self.input.try_send(submission).unwrap();
                }
                Ok(None)
            }
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (first, first_reply) = work(put(1, 1, "first"), epoch, basis);
        let (mut second, _) = work(put(2, 2, "second"), epoch, basis);
        let (local, second_reply) = oneshot::channel();
        second.origin = Origin::Local(local);
        let (third, mut third_reply) = work(put(3, 3, "third"), epoch, basis);
        let (input, mut receive) = mpsc::channel(3);
        let (_control, mut controls) = mpsc::channel(1);
        writer.options.census_fence_reader = Some(Arc::new(Arrivals {
            input,
            queued: Mutex::new(vec![
                Submission::Write(second),
                Submission::Flush(oneshot::channel().0),
                Submission::Write(third),
            ]),
        }));
        let status = Observations {
            status: watch::channel(WriterStatus::of(&writer)).0,
            fresh: Arc::new(Mutex::new(None)),
            register: Arc::new(Mutex::new(None)),
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(writer.monotonic().now());
        let mut barrier = None;
        burst(&mut writer, &status, &mut receive, &mut barrier, &mut controls, &mut None, &mut revocations, first, Turn::Foreground(None)).await;

        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert!(matches!(third_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(matches!(receive.try_recv(), Ok(Submission::Write(_))));
        use crate::pipeline::cut_evidence::HomeFrameLookup;
        let a = first_reply.await.unwrap().unwrap().0;
        let b = second_reply.await.unwrap().unwrap();
        let (first, second) = (a.basis, b.basis);
        assert_eq!(second.position(), first.position() + 1);
        let stream = writer.state().stream;
        let left = stream.lsn(first.version()).unwrap();
        let right = stream.lsn(second.version()).unwrap();
        let answers = |rows| {
            let mut slots = Published::fixture(writer.database_id(), (left.0, right.0), rows).slots();
            let mut answer = |key| slots.answer(key).map(Answer::into_receipt);
            let pair = (answer(&a.key), answer(&b.key));
            assert_eq!(answer(&a.key), None);
            pair
        };
        assert_eq!(answers(vec![a.clone(), b.clone()]), (Some(a.clone()), Some(b.clone())));
        assert_eq!(answers(vec![b.clone()]), (None, Some(b.clone())));
        assert_eq!(answers(vec![a.clone()]), (Some(a.clone()), None));
        let wrong = Receipt { key: b.key.clone(), ..a.clone() };
        assert_eq!(answers(vec![wrong, b.clone()]), (None, Some(b.clone())));
        let mut guarded = b.clone();
        guarded.reservation_guard = Some(rtdb_typed::submit::Guard::Global {
            record: rtdb_typed::submit::GlobalRef::Named(vec![1]), generation: Version(1),
        });
        for rows in [
            vec![], vec![b.clone(), a.clone()], vec![a.clone(), b.clone(), b.clone()],
            vec![a.clone(), guarded],
            vec![a.clone(), Receipt { basis: Basis::new([0xff; 16], b.basis.position()), ..b.clone() }],
            vec![a.clone(), Receipt { basis: Basis::new(b.basis.database_id(), b.basis.position() + 1), ..b.clone() }],
            vec![a.clone(), Receipt { replayed: true, ..b.clone() }],
        ] {
            assert_eq!(answers(rows), (None, None));
        }
        let view = writer.write_view();
        let first_frame = view.original_home_frame(first, view.cut_lsn(first.version()).unwrap(), HomeFrameLookup::Acknowledged, None)
            .await.unwrap().unwrap();
        let second_frame = view.original_home_frame(second, view.cut_lsn(second.version()).unwrap(), HomeFrameLookup::Acknowledged, None)
            .await.unwrap().unwrap();
        assert_eq!(first_frame.witness, second_frame.witness);
    }

    #[tokio::test]
    async fn a_concurrent_retry_with_stale_epochs_joins_the_original_and_a_distinct_key_refuses() {
        use rtdb_tx::adapter::{EpochExpectation, EpochMismatch};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let generation = database.seat.phase.serving().unwrap().pipeline.generation();
        let writer = WriterHandle::new(database);
        let request = put(1, 1, "same");
        let (first, original) = work(request.clone(), epoch, generation);
        let (mut retry, joined) = work(request.clone(), epoch, generation);
        let (mut fresh, refused) = work(put(2, 2, "other"), epoch, generation);
        for pending in [&mut retry, &mut fresh] {
            let Origin::Typed { options, .. } = &mut pending.origin else { unreachable!() };
            options.epochs = EpochExpectation::new(Some(u64::MAX - 1), None, vec![]);
        }
        writer.enqueue_ready_writes([
            (first.request, first.origin), (retry.request, retry.origin), (fresh.request, fresh.origin),
        ]).await;
        let receipt = original.await.unwrap().unwrap().0;
        let replay = joined.await.unwrap().unwrap().0;
        assert!(replay.replayed);
        assert_eq!(replay.basis, receipt.basis);
        assert!(EpochMismatch::of_anomaly(&refused.await.unwrap().err().unwrap()).unwrap().changed.catalog);
        writer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn structural_epoch_refusal_leaves_the_key_fresh() {
        use rtdb_tx::adapter::{EpochExpectation, EpochMismatch, FreshPremises};
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let generation = writer.seat.phase.serving().unwrap().pipeline.generation();
        let (first, _) = work(put(1, 1, "same"), epoch, generation);
        let stale = EpochExpectation::new(Some(u64::MAX), None, vec![]).unwrap();
        let premises = |epochs| FreshPremises { generation: Some(generation), epochs: Some(epochs) };
        let error = writer.apply_serial_transaction(&first.request, TransactionOrder::Bound { epoch }, premises(&stale))
            .await.err().unwrap();
        let mismatch = EpochMismatch::of_anomaly(&error).unwrap();
        assert!(mismatch.changed.catalog);
        let fresh = EpochExpectation::new(Some(mismatch.observed.catalog), None, vec![]).unwrap();
        let receipt = writer.apply_serial_transaction(&first.request, TransactionOrder::Bound { epoch }, premises(&fresh)).await.unwrap().into_receipt();
        let replay = writer.apply_serial_transaction(&first.request, TransactionOrder::Bound { epoch }, premises(&stale)).await.unwrap().into_receipt();
        assert_eq!(receipt.basis, replay.basis);
    }

    #[tokio::test]
    async fn only_the_original_at_the_waiters_offset_can_answer_publication() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let generation = writer.seat.phase.serving().unwrap().pipeline.generation();
        let (first, _) = work(put(1, 1, "same"), epoch, generation);
        let (other, _) = work(put(2, 1, "same"), epoch, generation);
        let receipt = writer.apply_serial_transaction(&first.request, TransactionOrder::Bound { epoch },
            rtdb_tx::adapter::FreshPremises { generation: Some(generation), epochs: None }).await.unwrap().into_receipt();
        let at = writer.state().stream.lsn(receipt.basis.version()).unwrap();
        let key = first.key();
        let group = |rows| Published::fixture(writer.database_id(), (at.0, at.0 + 1), rows);
        assert_eq!(applied_receipt(&key.key, at, group(vec![receipt.clone()])).unwrap().into_receipt(), receipt);
        let database = writer.database_id();
        let at_version = |version| Receipt { basis: Basis::new(database, version), ..receipt.clone() };
        for (physical, offset, logical) in [(1, 2, 3), (5, -2, 3), (3 + (1 << 63), i64::MIN, 3)] {
            let row = at_version(logical);
            assert_eq!(reply::unique(vec![row.clone()], database, offset, physical, &key.key), Some(row.clone()));
            let mut cursor = sparse::slots(VecDeque::from([row.clone()]), physical, physical, database, offset);
            assert_eq!(cursor.answer(&key.key), Some(row));
            assert_eq!(cursor.answer(&key.key), None);
        }
        // Either endpoint can translate outside the logical domain.
        // A representable neighbour must still be answered at its slot.
        let mut low = sparse::slots(VecDeque::from([at_version(0)]), 1, 2, database, -2);
        assert_eq!(low.answer(&key.key), None);
        assert_eq!(low.answer(&key.key), Some(at_version(0)));
        assert_eq!(reply::unique(vec![at_version(0)], database, -2, 1, &key.key), None);
        let mut holes = sparse::slots(VecDeque::from([at_version(5), at_version(9)]), 1, 50, database, 4);
        assert_eq!(holes.answer(&other.key().key), None);
        for _ in 0..3 {
            assert_eq!(holes.answer(&key.key), None);
        }
        assert_eq!(holes.answer(&key.key), Some(at_version(9)));
        for _ in 0..50 {
            assert_eq!(holes.answer(&key.key), None);
        }
        let mut high = sparse::slots(VecDeque::from([at_version(u64::MAX)]), u64::MAX - 1, u64::MAX, database, 1);
        assert_eq!(high.answer(&key.key), Some(at_version(u64::MAX)));
        assert_eq!(high.answer(&key.key), None);
        assert_eq!(reply::unique(vec![at_version(u64::MAX)], database, 1, u64::MAX, &key.key), None);
        let foreign = Receipt { basis: Basis::new([0xff; 16], receipt.basis.position()), ..receipt.clone() };
        assert_eq!(applied_receipt(&key.key, at, group(vec![foreign.clone(), receipt.clone()])).unwrap().into_receipt(), receipt);
        for refusal in [
            applied_receipt(&key.key, at, group(vec![foreign])),
            applied_receipt(&key.key, at, group(vec![receipt.clone(), receipt.clone()])),
            applied_receipt(&key.key, at, group(vec![])),
            applied_receipt(&key.key, Lsn(at.0 + 1), group(vec![receipt.clone()])),
            applied_receipt(&key.key, at, Published::fixture(database, (at.0 + 1, at.0 + 2), vec![receipt.clone()])),
            applied_receipt(&key.key, at, Published::fixture([0xff; 16], (at.0, at.0 + 1), vec![receipt.clone()])),
            applied_receipt(&other.key().key, at, group(vec![receipt.clone()])),
            applied_receipt(&key.key, at, group(vec![Receipt { replayed: true, ..receipt }])),
        ] {
            let error = refusal.unwrap_err();
            assert_eq!(error.code, crate::errors::MISSING_RECEIPT);
            assert!(error.prior_use_unknown());
        }
    }

    #[tokio::test]
    async fn missing_publication_evidence_settles_joined_retries_even_after_a_receiver_drops() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.serving().unwrap().pipeline.generation();
        let request = put(1, 1, "same");
        let (original, mut primary) = work(request.clone(), epoch, basis);
        let (cancelled, lost) = work(request.clone(), epoch, basis);
        let (retry, mut remaining) = work(request, epoch, basis);
        let mut joined = JoinedRetries::default();
        joined.retries.insert(original.key(), vec![cancelled, retry]);
        drop(lost);

        joined.answer(&writer, original, Err(missing_receipt())).await;

        assert_eq!(joined.len(), 0);
        for reply in [&mut primary, &mut remaining] {
            let error = reply.try_recv().unwrap().unwrap_err();
            assert_eq!(error.code, crate::errors::MISSING_RECEIPT);
            assert!(error.prior_use_unknown());
        }
    }

    #[tokio::test]
    async fn lost_interior_reply_replays_from_the_successors_checkpoint() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let database = cell.writer(DATABASE, 1).await;
        let stream = database.state().stream;
        let seat = database.db_log.seat().unwrap().clone();
        let writer = WriterHandle::new(database);
        let (left, first) = oneshot::channel();
        let (middle, lost) = oneshot::channel();
        let (right, last) = oneshot::channel();
        let (duplicate, joined) = oneshot::channel();
        let request = put(2, 2, "same");
        writer.enqueue_ready_writes([
            (put(1, 1, "same"), Origin::Local(left)),
            (request.clone(), Origin::Local(middle)),
            (put(3, 3, "same"), Origin::Local(right)),
            (request.clone(), Origin::Local(duplicate)),
        ]).await;
        drop(lost);
        let first = first.await.unwrap().unwrap();
        let last = last.await.unwrap().unwrap();
        let original = writer.tx_status(&request.key).await.unwrap();
        let duplicate = joined.await.unwrap().unwrap();
        assert!(duplicate.replayed);
        assert_eq!((&duplicate.key, duplicate.basis, duplicate.system_time), (&original.key, original.basis, original.system_time));
        let at = stream.lsn(original.basis.version()).unwrap();
        let seal = seat.writer.committed_seal_holding(at).await.unwrap();
        assert_eq!(stream.lsn(first.basis.version()), Some(Lsn(at.0 - 1)));
        assert_eq!(stream.lsn(last.basis.version()), Some(Lsn(at.0 + 1)));
        assert!(seal.previous_last.0 < at.0 - 1 && seal.last.0 >= at.0 + 1);
        let checkpoint = writer.retained_root(None).await.unwrap();
        assert!(checkpoint.0 >= seal.last.0);
        writer.shutdown().await.unwrap();
        let mut successor = cell.writer(DATABASE, 2).await;
        assert!(successor.seat_status().opened_checkpoint().unwrap().0 >= checkpoint.0);
        let before = successor.head().cut();
        for member in [&first, &original, &last] {
            let found = successor.writes().tx_status(&member.key).await.unwrap();
            assert_eq!((&found.key, found.basis, found.system_time, &found.outcome),
                (&member.key, member.basis, member.system_time, &member.outcome));
        }
        let conflict = successor.writes().transact(&put(2, 2, "changed")).await.unwrap_err();
        assert_eq!(conflict.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
        let replay = successor.writes().transact(&request).await.unwrap();
        assert!(replay.replayed);
        assert_eq!((replay.key, replay.basis, replay.system_time, replay.outcome),
            (original.key, original.basis, original.system_time, original.outcome));
        assert_eq!(successor.head().cut(), before);
    }

    #[tokio::test]
    async fn a_queued_group_replays_a_retained_receipt_after_the_basis_ends() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "once");
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let pipeline = &writer.seat.phase.writer().unwrap().pipeline;
        let old_basis = pipeline.generation();
        let applied = writer.apply_serial_transaction(&request, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises { generation: Some(old_basis), ..rtdb_tx::adapter::FreshPremises::NONE })
            .await.unwrap().into_receipt();
        let pipeline = &mut writer.seat.phase.writer_mut().unwrap().pipeline;
        pipeline.next_generation();
        let current_basis = pipeline.generation();
        let (current, current_reply) = work(request.clone(), epoch, current_basis);
        let (ended, ended_reply) = work(request, epoch, old_basis);
        let (fresh, mut fresh_reply) = work(put(2, 2, "fresh"), epoch, current_basis);
        let (vacant, vacant_reply) = work(put(3, 3, "refused"), epoch, old_basis);
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![current, ended, fresh, vacant], &mut SideRefresh::default()).await;

        let expected = Receipt { replayed: true, ..applied };
        assert_eq!(current_reply.await.unwrap().unwrap().0, expected);
        assert_eq!(ended_reply.await.unwrap().unwrap().0, expected);
        let refusal = vacant_reply.await.unwrap().unwrap_err();
        assert!(refusal.is(&Kind::Conflict(ConflictKind::GenerationEnded)));
        assert!(refusal.prior_use_unknown());
        assert!(matches!(fresh_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert_eq!(staged.len(), 1);
        assert_eq!(writer.head().cut().basis, expected.basis);
    }

    #[tokio::test]
    async fn a_write_retries_the_recovery_an_earlier_interrupted_publication_left_unfinished() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let interrupted = writer.seat.phase.writer().unwrap().pipeline.generation();
        writer.seat.phase.recover(crate::pipeline::seat::RecoveryCause::Other);
        assert!(writer.authority().is_err());
        let (queued, reply) = work(put(1, 1, "decided before recovery"), epoch, interrupted);
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut SideRefresh::default()).await;

        assert!(!writer.seat.phase.recovering());
        assert!(writer.authority().is_ok());
        let refusal = reply.await.unwrap().unwrap_err();
        assert!(refusal.is(&Kind::Conflict(ConflictKind::GenerationEnded)), "{refusal:?}");
        assert!(refusal.prior_use_unknown());
        let current = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (retried, mut retried_reply) = work(put(1, 1, "decided before recovery"), epoch, current);
        stage_batch(&mut writer, &mut staged, &mut joined, vec![retried], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);
        assert!(matches!(retried_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    }

    #[tokio::test]
    async fn a_queued_retry_joins_the_original_decision_after_the_basis_ends() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let request = put(1, 1, "once");
        let (original, original_reply) = work(request.clone(), epoch, basis);
        let (mut retry, mut retry_reply) = work(request, epoch, basis);
        retry.prefetched = Some(writer.writes().prefetch_at_snapshot(&retry.request, &retry.claims).await.unwrap());
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![original], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);
        writer.seat.phase.writer_mut().unwrap().pipeline.next_generation();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![retry], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);
        assert_eq!(joined.len(), 1);
        assert!(joined.retries.values().flatten().all(|work| work.prefetched.is_none()));
        assert!(matches!(retry_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

        let Staged { work, write } = staged.pop_front().unwrap();
        let authority = writer.authority().unwrap();
        let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
        let [applied]: [Receipt; 1] = receipts.try_into().unwrap();
        joined.answer(&writer, work, Ok(applied.clone())).await;

        assert_eq!(original_reply.await.unwrap().unwrap().0, applied);
        assert_eq!(retry_reply.await.unwrap().unwrap().0, Receipt { replayed: true, ..applied });
    }

    /// The second delta is refused because the first one took the last unit, and the first is only staged. Until the log
    /// acknowledges the first, the refusal names a write that may never be stored.
    #[tokio::test]
    async fn a_refusal_judged_on_a_staged_write_waits_for_that_write() {
        use super::super::decisions::tests::{typed_items_def, typed_items_table, typed_put, typed_submit};
        use rtdb_typed::submit::{Evidence, FieldDelta, Mutation, Refusal};
        for stored in [true, false] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let id = writer.database_id();
            let vis = rtdb_value::labels::DecisionVisibility::unrestricted();
            for setup in [
                typed_submit(id, 1, vec![Mutation::Define(typed_items_def())], None),
                typed_submit(id, 2, vec![typed_put(b"p", b"hot", b"same", 1)], None),
            ] {
                writer.writes().adapter_submit(epoch, [4; 32], setup, vis.clone()).await.unwrap();
            }
            let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
            let take = |key| {
                let delta = Mutation::Delta(FieldDelta {
                    table: typed_items_table(), place: b"p".to_vec(), id: b"hot".to_vec(), column: "count".into(),
                    delta: -1, min_bound: Some(0), max_bound: None,
                });
                work(GuardedWrite::adapter_admitted([4; 32], typed_submit(id, key, vec![delta], None), vis.clone()), epoch, basis)
            };
            let (first, first_reply) = take(3);
            let (second, mut second_reply) = take(4);
            let mut staged = VecDeque::new();
            let mut joined = JoinedRetries::default();
            stage_batch(&mut writer, &mut staged, &mut joined, vec![first, second], &mut SideRefresh::default()).await;
            assert_eq!((staged.len(), joined.held.len()), (1, 1));
            joined.release(&writer).await;
            assert!(matches!(second_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

            let Staged { work, write } = staged.pop_front().unwrap();
            if stored {
                let authority = writer.authority().unwrap();
                let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
                let [applied]: [Receipt; 1] = receipts.try_into().unwrap();
                joined.answer(&writer, work, Ok(applied.clone())).await;
                joined.release(&writer).await;
                assert_eq!(first_reply.await.unwrap().unwrap().0, applied);
                let refused = second_reply.await.unwrap().unwrap().0;
                assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::CounterBound { mutation: 0 })));
                assert_eq!(refused.basis, applied.basis);
            } else {
                joined.fail(work, withdrawn());
                joined.withdraw_held();
                for reply in [first_reply, second_reply] {
                    let error = reply.await.unwrap().unwrap_err();
                    assert!(error.is(&Kind::Interrupted(rtdb_value::error::InterruptedKind::Withdrawn)), "{error:?}");
                }
            }
            assert!(joined.held.is_empty());
        }
    }

    /// The group is stored before the successor claims the head, and the retry joins before the writer publishes it. The
    /// group's own waiter is answered. The retry follows the successor, which may have undone the receipt by then.
    #[tokio::test]
    async fn a_retry_that_joined_a_deposed_writer_is_unknown_and_the_original_still_answers() {
        for deposed in [true, false] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
            let request = put(1, 1, "once");
            let (original, original_reply) = work(request.clone(), epoch, basis);
            let (retry, retry_reply) = work(request, epoch, basis);
            let mut staged = VecDeque::new();
            let mut joined = JoinedRetries::default();
            for arrival in [original, retry] {
                stage_batch(&mut writer, &mut staged, &mut joined, vec![arrival], &mut SideRefresh::default()).await;
            }
            assert_eq!((staged.len(), joined.len()), (1, 1));

            let Staged { work, write } = staged.pop_front().unwrap();
            let authority = writer.authority().unwrap();
            let [applied]: [Receipt; 1] = writer.writes().commit_one(authority, write).await.unwrap().receipts().try_into().unwrap();
            let _successor = if deposed { Some(cell.writer(DATABASE, 2).await) } else { None };
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            assert!(!writer.db_log.seat().unwrap().has_head_lease());
            joined.answer(&writer, work, Ok(applied.clone())).await;

            assert_eq!(original_reply.await.unwrap().unwrap().0, applied);
            let retried = retry_reply.await.unwrap();
            if deposed {
                let refused = retried.unwrap_err();
                assert_eq!(refused.code.name, "rtdb/no-writer");
                assert!(refused.prior_use_unknown());
            } else {
                assert_eq!(retried.unwrap().0, Receipt { replayed: true, ..applied });
            }
        }
    }

    #[tokio::test]
    async fn pipelined_preparation_commits_groups_in_order_and_handles_retry_with_preparing_batch() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        struct GatedFence {
            armed: AtomicBool,
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
        }

        #[async_trait::async_trait]
        impl crate::CensusFenceReader for GatedFence {
            async fn read(&self, _: &rtdb_store::register::Cell, _: Db) -> Result<Option<i64>> {
                if self.armed.swap(false, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                Ok(None)
            }
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let fence = Arc::new(GatedFence {
            armed: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        database.options.census_fence_reader = Some(Arc::clone(&fence) as Arc<dyn crate::CensusFenceReader>);
        let writer = WriterHandle::new(database);

        let (r1_tx, r1_rx) = oneshot::channel();
        let (r2_tx, r2_rx) = oneshot::channel();
        let (r3_tx, r3_rx) = oneshot::channel();
        writer.enqueue_ready_writes([(put(1, 1, "first"), Origin::Local(r1_tx))]).await;
        let first = tokio::time::timeout(Duration::from_secs(5), r1_rx).await.unwrap().unwrap().unwrap();

        fence.armed.store(true, Ordering::SeqCst);
        let release = Arc::clone(&fence);
        let releaser = tokio::spawn(async move {
            release.entered.notified().await;
            release.release.notify_one();
        });
        writer.enqueue_ready_writes([
            (put(2, 2, "second"), Origin::Local(r2_tx)),
            (put(3, 3, "third"), Origin::Local(r3_tx)),
        ]).await;
        let second = tokio::time::timeout(Duration::from_secs(5), r2_rx).await.unwrap().unwrap().unwrap();
        let third = tokio::time::timeout(Duration::from_secs(5), r3_rx).await.unwrap().unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(5), releaser).await.unwrap().unwrap();
        assert!(second.basis.position() > first.basis.position());
        assert_eq!(third.basis.position(), second.basis.position() + 1);
        assert!(first.system_time < second.system_time);
        assert!(second.system_time < third.system_time);
    }

    /// The first group is refused while the second is still being prepared. The second holds room for its writes until its
    /// preparation ends, so neither write is prepared again before that.
    #[tokio::test]
    async fn a_refused_group_is_decided_again_only_after_the_group_in_preparation_ended() {
        use std::{num::NonZeroUsize, sync::atomic::{AtomicBool, Ordering}, time::Duration};
        use crate::pipeline::test_support::gated::Gate;

        struct HeldFence {
            armed: AtomicBool,
            reads: watch::Sender<usize>,
            release: tokio::sync::Notify,
        }

        #[async_trait::async_trait]
        impl crate::CensusFenceReader for HeldFence {
            async fn read(&self, _: &rtdb_store::register::Cell, _: Db) -> Result<Option<i64>> {
                if self.armed.load(Ordering::SeqCst) {
                    let mut held = false;
                    self.reads.send_modify(|reads| { held = *reads == 0; *reads += 1; });
                    if held { self.release.notified().await; }
                }
                Ok(None)
            }
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let gate = Gate::new();
        let mut sent = gate.sent.subscribe();
        let mut database = cell.logs.gated_writer(DATABASE, 1, NonZeroUsize::new(2).unwrap(), &gate).await.unwrap();
        let fence = Arc::new(HeldFence { armed: AtomicBool::new(false), reads: watch::channel(0).0, release: tokio::sync::Notify::new() });
        let mut reads = fence.reads.subscribe();
        database.options.census_fence_reader = Some(Arc::clone(&fence) as Arc<dyn crate::CensusFenceReader>);
        let seat = database.db_log.seat().unwrap().clone();
        let writer = WriterHandle::new(database);
        cell.at(1_000);
        cell.set_keeper_interval(500_000, 500_000);
        assert!(seat.writer.propose_witness_ceiling(1_000) < 500_000, "the keepers refuse the first group by their clock");

        gate.arm();
        let (first, first_reply) = oneshot::channel();
        let (second, second_reply) = oneshot::channel();
        writer.enqueue_ready_writes([(put(1, 1, "first"), Origin::Local(first))]).await;
        tokio::time::timeout(Duration::from_secs(5), sent.wait_for(|groups| *groups >= 1)).await.unwrap().unwrap();
        fence.armed.store(true, Ordering::SeqCst);
        writer.enqueue_ready_writes([(put(2, 2, "second"), Origin::Local(second))]).await;
        tokio::time::timeout(Duration::from_secs(5), reads.wait_for(|reads| *reads >= 1)).await.unwrap().unwrap();

        gate.open();
        assert!(tokio::time::timeout(Duration::from_millis(100), reads.wait_for(|reads| *reads >= 2)).await.is_err(),
            "nothing is prepared again while the second group is");
        fence.release.notify_one();
        let first = tokio::time::timeout(Duration::from_secs(5), first_reply).await.unwrap().unwrap().unwrap();
        let second = tokio::time::timeout(Duration::from_secs(5), second_reply).await.unwrap().unwrap().unwrap();
        assert!(*reads.borrow() >= 2);
        assert!(first.system_time >= rtdb_value::timestamp::Timestamp(500_000), "the first group was refused and decided again");
        assert!(second.basis.position() > first.basis.position());
    }

    #[tokio::test]
    async fn burst_stage_drain_pending_cancels_preparing_task_and_returns_waiters() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (item, reply) = work(put(1, 1, "preparing"), epoch.epoch.0, basis);
        let (started_tx, started_rx) = oneshot::channel();
        let (dropped_tx, dropped_rx) = oneshot::channel::<()>();
        let mut stage: BurstStage<Authority, Preparing, Work, AttemptError> = BurstStage::Preparing {
            preparing: Preparing {
                waiters: vec![item],
                through: Lsn(2),
                started: writer.monotonic().now(),
                task: AbortOnDropHandle::new(tokio::spawn(async move {
                    let _guard = dropped_tx;
                    let _ = started_tx.send(());
                    std::future::pending::<(Authority, std::result::Result<Prepared, AttemptError>)>().await
                })),
            },
            gate: SendGate::Open,
        };
        started_rx.await.unwrap();
        let mut joined = JoinedRetries::default();
        for work in stage.drain_pending_waiters(|prep| prep.waiters) {
            joined.fail(work, withdrawn());
        }
        assert!(stage.is_idle());
        let error = reply.await.unwrap().unwrap_err();
        assert_eq!(error.code, withdrawn().code);
        assert!(dropped_rx.await.is_err());
    }

    #[test]
    fn burst_stage_interleaving_simulation_preserves_waiters_order_and_liveness() {
        use std::collections::BTreeSet;

        #[derive(Clone, Copy)]
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
            fn pick(&mut self, upper: usize) -> usize { (self.next() as usize) % upper }
            fn chance(&mut self, num: u64, den: u64) -> bool { (self.next() % den) < num }
        }

        #[derive(Clone, Copy, Debug)]
        struct SimAuth;
        #[derive(Clone, Debug)]
        struct SimBatch {
            lsns: Vec<u64>,
            has_ceiling: bool,
            row_deadlines: bool,
        }
        #[derive(Debug)]
        struct SimPrep {
            waiters: Vec<usize>,
            batch: SimBatch,
        }
        #[derive(Debug)]
        struct SimFlight {
            waiters: Vec<usize>,
            batch: SimBatch,
            holds: bool,
        }
        #[derive(Clone, Copy, Debug)]
        enum SimErr {
            Local,
            Unreachable,
            WallAhead,
            Unknown,
        }

        fn check_accounting(
            total_admitted: usize,
            committed_lsn: u64,
            stage: &BurstStage<SimAuth, SimPrep, usize, SimErr>,
            staged: &VecDeque<(usize, u64)>,
            unclaimed: &VecDeque<(Vec<usize>, SimBatch)>,
            flight: &VecDeque<SimFlight>,
            settled_ok: &[(usize, u64)],
            settled_err: &[usize],
        ) {
            stage.assert_invariants(flight.len(), unclaimed.len());
            let mut seen = BTreeSet::new();
            let mut record = |id: usize| {
                assert!(id < total_admitted, "waiter id {id} out of range {total_admitted}");
                assert!(seen.insert(id), "waiter id {id} duplicated");
            };
            for (id, _) in staged { record(*id); }
            for (ws, _) in unclaimed { for id in ws { record(*id); } }
            for f in flight { for id in &f.waiters { record(*id); } }
            match stage {
                BurstStage::Idle | BurstStage::Ready { .. } => {}
                BurstStage::Preparing { preparing, .. } => { for id in &preparing.waiters { record(*id); } }
                BurstStage::Stopped { waiters, .. } => { for id in waiters { record(*id); } }
            }
            for (id, _) in settled_ok { record(*id); }
            for id in settled_err { record(*id); }
            assert_eq!(seen.len(), total_admitted, "waiter accounting leak");
            let live_count = staged.len()
                + unclaimed.iter().map(|(w, _)| w.len()).sum::<usize>()
                + stage.pending_waiter_count(|p| p.waiters.len())
                + flight.iter().map(|f| f.waiters.len()).sum::<usize>();
            assert_eq!(live_count + settled_ok.len() + settled_err.len(), total_admitted);

            // Flight + unclaimed LSNs must be contiguous starting immediately after committed_lsn.
            let mut expected_lsn = committed_lsn + 1;
            for f in flight {
                for &lsn in &f.batch.lsns {
                    assert_eq!(lsn, expected_lsn, "in-flight LSN order mismatch");
                    expected_lsn += 1;
                }
            }
            for (_, b) in unclaimed {
                for &lsn in &b.lsns {
                    assert_eq!(lsn, expected_lsn, "unclaimed LSN order mismatch");
                    expected_lsn += 1;
                }
            }
        }

        for seed in 1u64..=256 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).max(1));
            let pipeline_depth = [1usize, 2, 3, 4][rng.pick(4)];
            let group_cap = [1usize, 2, 3][rng.pick(3)];
            let max_admitted = 4 + rng.pick(16);

            let mut stage: BurstStage<SimAuth, SimPrep, usize, SimErr> = BurstStage::Idle;
            let mut staged: VecDeque<(usize, u64)> = VecDeque::new();
            let mut unclaimed: VecDeque<(Vec<usize>, SimBatch)> = VecDeque::new();
            let mut flight: VecDeque<SimFlight> = VecDeque::new();
            let mut settled_ok: Vec<(usize, u64)> = Vec::new();
            let mut settled_err: Vec<usize> = Vec::new();

            let mut committed_lsn = 0u64;
            let mut next_lsn = 1u64;
            let mut total_admitted = 0usize;
            let mut resent = false;
            let mut wall_rewinds = 0usize;
            let mut flush_due = false;

            let initial = 1 + rng.pick(4);
            for _ in 0..initial.min(max_admitted) {
                staged.push_back((total_admitted, next_lsn));
                total_admitted += 1;
                next_lsn += 1;
            }

            let mut steps = 0usize;
            let mut terminated = false;
            while steps < 10_000 {
                steps += 1;
                check_accounting(total_admitted, committed_lsn, &stage, &staged, &unclaimed, &flight, &settled_ok, &settled_err);

                // Dispatch loop mirroring drive()
                while stage.can_dispatch(flight.len(), pipeline_depth, flight.back().is_some_and(|b| b.holds)) {
                    if stage.is_idle() {
                        if staged.is_empty() { break; }
                        if rng.chance(1, 20) {
                            stage.stop(Vec::new(), SimErr::Local);
                            break;
                        }
                        stage.acquire(SimAuth);
                    }
                    let (waiters, batch) = match unclaimed.pop_front() {
                        Some(pair) => pair,
                        None => {
                            if staged.is_empty() { break; }
                            let mut waiters = Vec::new();
                            let mut lsns = Vec::new();
                            while waiters.len() < group_cap && !staged.is_empty() {
                                let (id, lsn) = staged.pop_front().unwrap();
                                waiters.push(id);
                                lsns.push(lsn);
                            }
                            let batch = SimBatch {
                                lsns,
                                has_ceiling: rng.chance(3, 4),
                                row_deadlines: rng.chance(1, 10),
                            };
                            if !flight.is_empty() {
                                stage.start_preparing(|_auth| SimPrep { waiters, batch });
                                break;
                            }
                            if rng.chance(1, 20) {
                                stage.stop(waiters, SimErr::Local);
                                break;
                            }
                            (waiters, batch)
                        }
                    };
                    if batch.row_deadlines && !flight.is_empty() {
                        unclaimed.push_front((waiters, batch));
                        break;
                    }
                    // Simulate send outcome
                    let _ = stage.authority().expect("Ready holds authority");
                    match rng.pick(10) {
                        0..=6 => {
                            let holds = batch.row_deadlines || rng.chance(1, 8);
                            flight.push_back(SimFlight { waiters, batch, holds });
                        }
                        7 | 8 => {
                            stage.on_send_busy(waiters, batch, !flight.is_empty(), &mut unclaimed);
                            break;
                        }
                        _ => {
                            stage.on_send_refused(waiters, batch, SimErr::Unreachable, !flight.is_empty(), &mut unclaimed);
                            break;
                        }
                    }
                }

                check_accounting(total_admitted, committed_lsn, &stage, &staged, &unclaimed, &flight, &settled_ok, &settled_err);

                if flight.is_empty() {
                    if let Some((waiters, _error)) = stage.take_stopped() {
                        for (ws, _) in unclaimed.drain(..) { settled_err.extend(ws); }
                        settled_err.extend(waiters);
                        for (id, _) in staged.drain(..) { settled_err.push(id); }
                        terminated = true;
                        break;
                    }
                    if !stage.is_preparing() && unclaimed.is_empty() && staged.is_empty() {
                        terminated = true;
                        break;
                    }
                    if !unclaimed.is_empty() && stage.authority().is_some() {
                        // authority.ready().await completes -> retry send
                        continue;
                    }
                }

                // Choose one enabled async event from select!
                let can_land = !flight.is_empty();
                let can_prep = stage.is_preparing();
                let can_arrive = stage.allows_intake() && !flush_due && total_admitted < max_admitted;
                let mut choices = Vec::new();
                if can_land { choices.push(0); }
                if can_prep { choices.push(1); }
                if can_arrive { choices.push(2); }
                assert!(!choices.is_empty(), "deadlock in simulation seed {seed}");

                match choices[rng.pick(choices.len())] {
                    2 => {
                        if rng.chance(1, 5) {
                            flush_due = true;
                        } else {
                            let count = 1 + rng.pick(3).min(max_admitted - total_admitted);
                            for _ in 0..count {
                                staged.push_back((total_admitted, next_lsn));
                                total_admitted += 1;
                                next_lsn += 1;
                            }
                        }
                    }
                    1 => {
                        let (prep, gate) = stage.take_preparing().unwrap();
                        let outcome = match rng.pick(12) {
                            0 => Ok((SimAuth, Err(SimErr::Local))),
                            1 => Err(SimErr::Local),
                            _ => Ok((SimAuth, Ok(prep.batch))),
                        };
                        stage.finish_preparing(gate, prep.waiters, outcome, &mut unclaimed);
                    }
                    0 => {
                        let landed = flight.pop_front().unwrap();
                        stage.on_landing(flight.len());
                        match rng.pick(12) {
                            0..=7 => {
                                // Ok landing -> publish
                                if rng.chance(1, 20) {
                                    // publish_staged_burst failed -> abandon & fail
                                    let pending = stage.drain_pending_waiters(|p| p.waiters);
                                    for f in flight.drain(..) { settled_err.extend(f.waiters); }
                                    settled_err.extend(pending);
                                    for (ws, _) in unclaimed.drain(..) { settled_err.extend(ws); }
                                    settled_err.extend(landed.waiters);
                                    for (id, _) in staged.drain(..) { settled_err.push(id); }
                                    terminated = true;
                                    break;
                                }
                                for (id, lsn) in landed.waiters.into_iter().zip(landed.batch.lsns) {
                                    assert_eq!(lsn, committed_lsn + 1);
                                    committed_lsn = lsn;
                                    settled_ok.push((id, lsn));
                                }
                                if flight.is_empty() && unclaimed.is_empty() && stage.authority_mut().is_some() && rng.chance(1, 8) {
                                    stage.clear_to_idle();
                                }
                            }
                            8 | 9 => {
                                // Definite failure (Unreachable or WallAhead)
                                let is_wall = landed.batch.has_ceiling && wall_rewinds < 3 && rng.chance(1, 2);
                                let mut failures = vec![(landed.waiters, landed.batch, if is_wall { SimErr::WallAhead } else { SimErr::Unreachable })];
                                let mut all_definite = true;
                                while let Some(later) = flight.pop_front() {
                                    if rng.chance(1, 6) {
                                        all_definite = false;
                                        failures.push((later.waiters, later.batch, SimErr::Unknown));
                                    } else {
                                        failures.push((later.waiters, later.batch, SimErr::Unreachable));
                                    }
                                }
                                let wall_ahead = all_definite && failures.iter().any(|(_, b, e)| matches!(e, SimErr::WallAhead) && b.has_ceiling);
                                if all_definite && (wall_ahead || (!resent && !stage.is_stopped())) {
                                    stage.reopen_gate();
                                    if !wall_ahead && let Some((prep, gate)) = stage.take_preparing() {
                                        let outcome = if rng.chance(1, 6) {
                                            Ok((SimAuth, Err(SimErr::Local)))
                                        } else {
                                            Ok((SimAuth, Ok(prep.batch)))
                                        };
                                        stage.finish_preparing(gate, prep.waiters, outcome, &mut unclaimed);
                                    }
                                    if wall_ahead {
                                        wall_rewinds += 1;
                                        let pending = stage.drain_pending_waiters(|p| p.waiters);
                                        let retry: Vec<usize> = failures.into_iter().map(|(w, _, _)| w)
                                            .chain(unclaimed.drain(..).map(|(w, _)| w))
                                            .flatten()
                                            .chain(pending)
                                            .chain(staged.drain(..).map(|(id, _)| id))
                                            .collect();
                                        next_lsn = committed_lsn + 1;
                                        for id in retry {
                                            staged.push_back((id, next_lsn));
                                            next_lsn += 1;
                                        }
                                    } else {
                                        resent = true;
                                        for (w, b, _) in failures.into_iter().rev() {
                                            unclaimed.push_front((w, b));
                                        }
                                    }
                                } else {
                                    let mut iter = failures.into_iter();
                                    let (first_w, _, _) = iter.next().unwrap();
                                    for (later_w, _, _) in iter { settled_err.extend(later_w); }
                                    settled_err.extend(stage.drain_pending_waiters(|p| p.waiters));
                                    for (ws, _) in unclaimed.drain(..) { settled_err.extend(ws); }
                                    settled_err.extend(first_w);
                                    for (id, _) in staged.drain(..) { settled_err.push(id); }
                                    terminated = true;
                                    break;
                                }
                            }
                            _ => {
                                // Unknown landing -> drain rest of flight and fail
                                let mut all = vec![landed.waiters];
                                while let Some(later) = flight.pop_front() {
                                    all.push(later.waiters);
                                }
                                settled_err.extend(stage.drain_pending_waiters(|p| p.waiters));
                                for (ws, _) in unclaimed.drain(..) { settled_err.extend(ws); }
                                for ws in all { settled_err.extend(ws); }
                                for (id, _) in staged.drain(..) { settled_err.push(id); }
                                terminated = true;
                                break;
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }

            assert!(terminated, "simulation did not terminate for seed {seed}");
            check_accounting(total_admitted, committed_lsn, &stage, &staged, &unclaimed, &flight, &settled_ok, &settled_err);
            assert!(staged.is_empty() && unclaimed.is_empty() && flight.is_empty() && !stage.is_preparing() && !stage.is_stopped());
            assert_eq!(settled_ok.len() + settled_err.len(), total_admitted);
            for (idx, &(_, lsn)) in settled_ok.iter().enumerate() {
                assert_eq!(lsn, (idx as u64) + 1, "committed LSNs must be strictly contiguous 1..=N");
            }
        }
    }

    #[tokio::test]
    async fn burst_pipelines_small_groups_up_to_pipeline_depth_and_coalesces_at_cap() {
        use std::num::NonZeroUsize;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::Duration;
        use logkeeper_contract::{Next, SealEnvelope, Sealed};
        use crate::pipeline::test_support::gated::{Gate, GatedWriter};
        use rtdb_fold_persisted::durable_roots::ColdImage;
        use rtdb_log::{PoolLog, append_capacity::AppendCapacity};

        struct StepClock {
            origin: Tick,
            offset_ms: AtomicU64,
        }

        impl StepClock {
            fn advance_ms(&self, ms: u64) {
                self.offset_ms.fetch_add(ms, Ordering::AcqRel);
            }
        }

        impl logkeeper_contract::effects::Monotonic for StepClock {
            fn now(&self) -> Tick {
                self.origin + Duration::from_millis(self.offset_ms.load(Ordering::Acquire))
            }
            fn sleep_until(&self, deadline: Tick) -> logkeeper_contract::effects::Pause<'_> {
                Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(deadline.into_std())))
            }
            fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
            fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let step_clock = Arc::new(StepClock {
            origin: cell.storage.settings().monotonic.now(),
            offset_ms: AtomicU64::new(0),
        });
        let capacity = Arc::new(AppendCapacity::new(
            NonZeroUsize::new(2).unwrap(),
            Arc::clone(&step_clock) as Arc<dyn logkeeper_contract::effects::Monotonic>,
        ));
        let log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(cell.logs.handle(1)),
            cell.logs.segment_keys(),
            cell.logs.verifier(),
            rtdb_log::CellLimits::TEST_DEFAULT,
            crate::pipeline::test_support::cell_logs::CellLogs::scope(),
        ).with_append_capacity(Arc::clone(&capacity)).database(DATABASE);
        let current = log.head().await.unwrap();
        let root = ColdImage::of_cold_head(&current.value).unwrap();
        let Sealed::Hot { head, writer } = log.heads.seal(
            SealEnvelope::new(&log.db, current.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot seal") };
        let gate = Gate::new();
        let mut sent_rx = gate.sent.subscribe();
        let gated = Box::new(GatedWriter { inner: writer, gate: Arc::clone(&gate) });
        let mut database = cell.storage.writer_state(DATABASE).await.unwrap();
        database.options.monotonic = Arc::clone(&step_clock) as Arc<dyn logkeeper_contract::effects::Monotonic>;
        database.flush_cut = crate::pipeline::flush::FlushCut::new(
            &database.options.limits, Duration::MAX, Arc::clone(&database.options.memory),
        );
        database.seat_lifecycle().open_writer(crate::recovery::Won {
            log, writer: gated, version: head.version, root, tail: Vec::new(),
        }).await.unwrap();
        assert_eq!(capacity.pipeline_depth().get(), 2);
        assert_eq!(capacity.in_flight_byte_budget(), rtdb_log::append_capacity::MIN_INFLIGHT_BYTES);
        gate.arm();

        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let basis = database.seat.phase.writer().unwrap().pipeline.generation();
        let (input, mut receive) = mpsc::channel(32);
        let (_control, mut controls) = mpsc::channel(1);
        let status = Observations {
            status: watch::channel(WriterStatus::of(&database)).0,
            fresh: Arc::new(Mutex::new(None)),
            register: Arc::new(Mutex::new(None)),
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(database.monotonic().now());
        let mut barrier = None;

        let mut replies = Vec::new();
        let mut items = VecDeque::new();
        for i in 1..=5u8 {
            let (item, reply) = work(put(i, i64::from(i), "coalesced"), epoch, basis);
            items.push_back(item);
            replies.push(reply);
        }
        let first = items.pop_front().unwrap();

        let driver_gate = Arc::clone(&gate);
        let driver_clock = Arc::clone(&step_clock);
        let driver = async move {
            let wait_drained = |input: &mpsc::Sender<Submission>| {
                let input = input.clone();
                async move {
                    while input.capacity() < input.max_capacity() {
                        tokio::task::yield_now().await;
                    }
                }
            };
            // Cold start: W1 dispatches as group 1, and W2 immediately pipelines as group 2 without +1/RTT warmup.
            sent_rx.wait_for(|count| *count >= 1).await.unwrap();
            input.send(Submission::Write(items.pop_front().unwrap())).await.unwrap();
            sent_rx.wait_for(|count| *count >= 2).await.unwrap();
            assert_eq!(driver_gate.group_sizes.lock().unwrap().as_slice(), &[1, 1]);

            // Now flight.len() == 2 == hard pipeline_depth; W3..W5 must stay in staged and coalesce.
            for _ in 0..3 {
                input.send(Submission::Write(items.pop_front().unwrap())).await.unwrap();
                wait_drained(&input).await;
            }
            assert_eq!(driver_gate.group_sizes.lock().unwrap().as_slice(), &[1, 1]);

            // Releasing group 1 dispatches W3..W5 as one coalesced group.
            driver_clock.advance_ms(10);
            driver_gate.release_oldest();
            sent_rx.wait_for(|count| *count >= 3).await.unwrap();
            assert_eq!(driver_gate.group_sizes.lock().unwrap().as_slice(), &[1, 1, 3]);

            driver_gate.release_oldest();
            driver_gate.release_oldest();
            drop(input);
        };

        let mut pending = None;
        tokio::time::timeout(
            Duration::from_secs(10),
            async {
                logkeeper_contract::effects::join2(
                    burst(&mut database, &status, &mut receive, &mut barrier, &mut controls, &mut pending, &mut revocations,
                        first, Turn::Foreground(None)),
                    driver,
                ).await;
            },
        ).await.expect("burst must complete without deadlock");

        let mut prev = 0;
        for reply in replies {
            let pos = reply.await.unwrap().unwrap().0.basis.position();
            assert!(pos > prev);
            prev = pos;
        }
        assert_eq!(gate.group_sizes.lock().unwrap().as_slice(), &[1, 1, 3]);

        let basis = database.seat.phase.writer().unwrap().pipeline.generation();
        let (terminal, lost) = work(put(10, 10, "terminal"), epoch, basis);
        let (sibling, mut received) = work(put(11, 11, "sibling"), epoch, basis);
        let (input, mut receive) = mpsc::channel(1);
        let mut sent = gate.sent.subscribe();
        let split = async {
            sent.wait_for(|count| *count == 4).await.unwrap();
            input.send(Submission::Write(sibling)).await.unwrap();
            sent.wait_for(|count| *count == 5).await.unwrap();
            assert_eq!(&gate.group_sizes.lock().unwrap()[3..], &[1, 1]);
            gate.releases.lock().unwrap().pop_back().unwrap().send(()).unwrap();
            tokio::task::yield_now().await;
            assert!(matches!(received.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
            gate.release_oldest();
            drop(input);
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            logkeeper_contract::effects::join2(
                burst(&mut database, &status, &mut receive, &mut barrier, &mut controls, &mut pending, &mut revocations,
                    terminal, Turn::Foreground(None)),
                split,
            ).await;
        }).await.expect("two small appends can overlap within byte budget");
        drop(lost);
        assert_eq!(received.await.unwrap().unwrap().0.basis.position(), prev + 2);
        let retried = database.apply_transaction(&put(10, 10, "terminal")).await.unwrap();
        assert!(retried.replayed);
        assert_eq!(retried.basis.position(), prev + 1);
    }

    #[tokio::test]
    async fn burst_coalesces_arrivals_while_in_flight_bytes_fill_byte_budget() {
        use std::num::NonZeroUsize;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::Duration;
        use logkeeper_contract::{Next, SealEnvelope, Sealed};
        use crate::pipeline::test_support::gated::{Gate, GatedWriter};
        use rtdb_fold_persisted::durable_roots::ColdImage;
        use rtdb_log::{PoolLog, append_capacity::AppendCapacity};

        struct StepClock {
            origin: Tick,
            offset_ms: AtomicU64,
        }
        impl StepClock {
            fn advance_ms(&self, ms: u64) { self.offset_ms.fetch_add(ms, Ordering::AcqRel); }
        }
        impl logkeeper_contract::effects::Monotonic for StepClock {
            fn now(&self) -> Tick {
                self.origin + Duration::from_millis(self.offset_ms.load(Ordering::Acquire))
            }
            fn sleep_until(&self, deadline: Tick) -> logkeeper_contract::effects::Pause<'_> {
                Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(deadline.into_std())))
            }
            fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
            fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let step_clock = Arc::new(StepClock {
            origin: cell.storage.settings().monotonic.now(),
            offset_ms: AtomicU64::new(0),
        });
        let capacity = Arc::new(AppendCapacity::new(
            NonZeroUsize::new(16).unwrap(),
            Arc::clone(&step_clock) as Arc<dyn logkeeper_contract::effects::Monotonic>,
        ));
        let log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(cell.logs.handle(1)),
            cell.logs.segment_keys(),
            cell.logs.verifier(),
            rtdb_log::CellLimits::TEST_DEFAULT,
            crate::pipeline::test_support::cell_logs::CellLogs::scope(),
        ).with_append_capacity(Arc::clone(&capacity)).database(DATABASE);
        let current = log.head().await.unwrap();
        let root = ColdImage::of_cold_head(&current.value).unwrap();
        let Sealed::Hot { head, writer } = log.heads.seal(
            SealEnvelope::new(&log.db, current.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot seal") };
        let gate = Gate::new();
        let mut sent_rx = gate.sent.subscribe();
        let gated = Box::new(GatedWriter { inner: writer, gate: Arc::clone(&gate) });
        let mut database = cell.storage.writer_state(DATABASE).await.unwrap();
        database.options.monotonic = Arc::clone(&step_clock) as Arc<dyn logkeeper_contract::effects::Monotonic>;
        database.flush_cut = crate::pipeline::flush::FlushCut::new(
            &database.options.limits, Duration::MAX, Arc::clone(&database.options.memory),
        );
        database.seat_lifecycle().open_writer(crate::recovery::Won {
            log, writer: gated, version: head.version, root, tail: Vec::new(),
        }).await.unwrap();
        gate.arm();

        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let basis = database.seat.phase.writer().unwrap().pipeline.generation();
        let (input, mut receive) = mpsc::channel(32);
        let (_control, mut controls) = mpsc::channel(1);
        let status = Observations {
            status: watch::channel(WriterStatus::of(&database)).0,
            fresh: Arc::new(Mutex::new(None)),
            register: Arc::new(Mutex::new(None)),
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(database.monotonic().now());
        let mut barrier = None;

        // High-entropy payload (~400 KiB) stays above MIN_INFLIGHT_BYTES (256 KiB) after WAL compression.
        let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
        let heavy_text: String = (0..400_000).map(|_| {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            char::from(b'!' + ((rng >> 32) % 90) as u8)
        }).collect();

        let (heavy, r1) = work(put(1, 1, &heavy_text), epoch, basis);
        let (w2, r2) = work(put(2, 2, "coalesced"), epoch, basis);
        let (w3, r3) = work(put(3, 3, "coalesced"), epoch, basis);
        let (w4, r4) = work(put(4, 4, "coalesced"), epoch, basis);
        let (w5, r5) = work(put(5, 5, "pipelined"), epoch, basis);
        let replies = vec![r1, r2, r3, r4, r5];
        let mut tail = VecDeque::from([w2, w3, w4]);

        let driver_gate = Arc::clone(&gate);
        let driver_clock = Arc::clone(&step_clock);
        let driver = async move {
            let wait_drained = |input: &mpsc::Sender<Submission>| {
                let input = input.clone();
                async move {
                    while input.capacity() < input.max_capacity() {
                        tokio::task::yield_now().await;
                    }
                }
            };
            // Cold start: single oversized group (> 256 KiB) dispatches immediately on empty seat.
            sent_rx.wait_for(|count| *count >= 1).await.unwrap();
            assert_eq!(capacity.in_flight_byte_budget(), rtdb_log::append_capacity::MIN_INFLIGHT_BYTES);
            assert_eq!(driver_gate.group_sizes.lock().unwrap().as_slice(), &[1]);

            // While the >256 KiB group fills the byte budget, W2..W4 must coalesce despite flight.len() == 1 << 16.
            while let Some(item) = tail.pop_front() {
                input.send(Submission::Write(item)).await.unwrap();
                wait_drained(&input).await;
            }
            assert_eq!(driver_gate.group_sizes.lock().unwrap().as_slice(), &[1]);

            // Releasing the heavy group grows the BDP byte budget and dispatches W2..W4 as one coalesced group.
            driver_clock.advance_ms(10);
            driver_gate.release_oldest();
            sent_rx.wait_for(|count| *count >= 2).await.unwrap();
            assert!(capacity.in_flight_byte_budget() > rtdb_log::append_capacity::MIN_INFLIGHT_BYTES);
            assert_eq!(driver_gate.group_sizes.lock().unwrap().as_slice(), &[1, 3]);

            // With the small coalesced group in flight (< byte_budget), W5 pipelines immediately behind it.
            input.send(Submission::Write(w5)).await.unwrap();
            sent_rx.wait_for(|count| *count >= 3).await.unwrap();
            assert_eq!(driver_gate.group_sizes.lock().unwrap().as_slice(), &[1, 3, 1]);

            driver_gate.release_oldest();
            driver_gate.release_oldest();
            drop(input);
        };

        let mut pending = None;
        tokio::time::timeout(
            Duration::from_secs(30),
            async {
                logkeeper_contract::effects::join2(
                    burst(&mut database, &status, &mut receive, &mut barrier, &mut controls, &mut pending, &mut revocations,
                        heavy, Turn::Foreground(None)),
                    driver,
                ).await;
            },
        ).await.expect("byte-budget burst must complete without deadlock");

        let mut prev = 0;
        for reply in replies {
            let pos = reply.await.unwrap().unwrap().0.basis.position();
            assert!(pos > prev);
            prev = pos;
        }
        assert_eq!(gate.group_sizes.lock().unwrap().as_slice(), &[1, 3, 1]);
    }

    #[test]
    fn intake_allows_pipelined_second_group_while_first_full_group_is_in_flight() {
        let capacity = 256;
        let mut fg = Intake::new(capacity, 2, &Turn::Foreground(None));
        assert_eq!(fg.limit(0), capacity);
        // After admitting a 128-write first group, 128 resident slots remain immediately for group 2.
        assert_eq!(fg.limit(128), 128);
        // Once all 256 resident slots are occupied, intake pauses until publication frees slots.
        assert_eq!(fg.limit(capacity), 0);
        fg.published = 128;
        assert_eq!(fg.limit(capacity), 128);

        let before_pub = Intake::new(capacity, 2, &Turn::BeforePublication);
        assert_eq!(before_pub.limit(0), capacity);
        assert_eq!(before_pub.limit(capacity), 0);
    }

    #[tokio::test]
    async fn advance_prepared_receipts_fast_path_advances_untouched_and_preserves_retry_detection() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        // Commit a seed write so subsequent commits form a contiguous retained interval.
        database.apply_transaction(&put(200, 0, "seed")).await.unwrap();
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let basis = database.seat.phase.writer().unwrap().pipeline.generation();

        // Prefetch two writes at the seeded durable cut (before commit 2).
        let fresh_req = put(10, 10, "fresh");
        let retry_req = put(1, 1, "original");
        let (mut fresh_work, _) = work(fresh_req.clone(), epoch, basis);
        let (mut retry_work, _) = work(retry_req.clone(), epoch, basis);
        fresh_work.prefetched = Some(database.writes().prefetch_at_snapshot(&fresh_work.request, &fresh_work.claims).await.unwrap());
        retry_work.prefetched = Some(database.writes().prefetch_at_snapshot(&retry_work.request, &retry_work.claims).await.unwrap());

        // Commit retry_req so durable cut advances past the prefetched cut and writes retry_req's receipt.
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let (commit_work, _commit_reply) = work(retry_req.clone(), epoch, basis);
        stage_batch(&mut database, &mut staged, &mut joined, vec![commit_work], &mut SideRefresh::default()).await;
        let Staged { write, .. } = staged.pop_front().unwrap();
        let auth = database.authority().unwrap();
        let accepted = {
            let mut authority = database.write_view().append_authority(auth.epoch).unwrap();
            let Ok(appended) = authority.append(vec![write]).await else {
                panic!("commit append failed");
            };
            appended.accepted
        };
        database.writes().publish_staged(auth, accepted).await.unwrap();

        let durable_cut = database.durable_transactions().unwrap().cut();
        assert!(durable_cut.basis.position() > fresh_work.prefetched.as_ref().unwrap().durable.cut().basis.position());

        let mut batch = vec![fresh_work, retry_work];
        {
            let writer = database.seat.phase.serving().unwrap();
            advance_prepared_receipts(&writer.pipeline, &mut batch);
        }

        // Both receipts advanced to the new durable cut: fresh stays absent, retry sees the committed receipt.
        assert_eq!(batch[0].prefetched.as_ref().unwrap().durable.cut(), durable_cut);
        assert_eq!(batch[1].prefetched.as_ref().unwrap().durable.cut(), durable_cut);
        let fresh_receipt = batch[0].prefetched.as_ref().unwrap().durable
            .receipt(fresh_req.anchor, None, fresh_req.key.as_bytes()).unwrap();
        assert!(fresh_receipt.is_none());
        let retry_receipt = batch[1].prefetched.as_ref().unwrap().durable
            .receipt(retry_req.anchor, None, retry_req.key.as_bytes()).unwrap();
        assert!(retry_receipt.is_some());
    }

    /// A write in flight names the receipt, so the index of all decisions cannot answer and the acknowledged ones are scanned.
    #[tokio::test]
    async fn a_receipt_that_only_a_write_in_flight_names_is_absent_at_the_acknowledged_cut() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        database.apply_transaction(&put(200, 0, "seed")).await.unwrap();
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let basis = database.seat.phase.writer().unwrap().pipeline.generation();
        let (in_flight, acknowledged) = (put(10, 10, "in flight"), put(1, 1, "acknowledged"));
        let mut batch = Vec::new();
        for request in [&in_flight, &acknowledged] {
            let (mut work, _) = work(request.clone(), epoch, basis);
            work.prefetched = Some(database.writes().prefetch_at_snapshot(&work.request, &work.claims).await.unwrap());
            batch.push(work);
        }

        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let (first, _first_reply) = work(acknowledged.clone(), epoch, basis);
        stage_batch(&mut database, &mut staged, &mut joined, vec![first], &mut SideRefresh::default()).await;
        let Staged { write, .. } = staged.pop_front().unwrap();
        let auth = database.authority().unwrap();
        let accepted = {
            let mut authority = database.write_view().append_authority(auth.epoch).unwrap();
            let Ok(appended) = authority.append(vec![write]).await else { panic!("commit append failed") };
            appended.accepted
        };
        database.writes().publish_staged(auth, accepted).await.unwrap();
        let (second, _second_reply) = work(in_flight.clone(), epoch, basis);
        stage_batch(&mut database, &mut staged, &mut joined, vec![second], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);

        let cut = database.durable_transactions().unwrap().cut();
        advance_prepared_receipts(&database.seat.phase.serving().unwrap().pipeline, &mut batch);
        let known = |work: &Work, request: &GuardedWrite| {
            let reads = &work.prefetched.as_ref().unwrap().durable;
            assert_eq!(reads.cut(), cut);
            reads.receipt(request.anchor, None, request.key.as_bytes()).unwrap().is_some()
        };
        assert!(!known(&batch[0], &in_flight));
        assert!(known(&batch[1], &acknowledged));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn isolated_writer_actor_commits_and_shuts_down_cleanly_on_multi_thread_runtime() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let database = cell.writer(DATABASE, 1).await;
        let handle = WriterHandle::new(database);
        let mut receipts = Vec::new();
        for i in 1..=8i64 {
            let receipt = handle.transact(put(i as u8, i, &format!("mt-{i}"))).await.unwrap();
            receipts.push(receipt.basis.position());
        }
        assert!(receipts.windows(2).all(|pair| pair[1] > pair[0]));
        handle.shutdown().await.unwrap();
        drop(handle);
    }
}
