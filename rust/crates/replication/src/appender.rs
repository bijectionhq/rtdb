use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{envelope::{ReplicaBody, chained::{ChainedBody, ChainedReplicaFrame}}, log::proto};
use rtdb_index::{PreparedSearchDelta, PreparedWrite};
use rtdb_tx::TransactionResult;
use rtdb_tx::resolved_tx::{OwnedReplicaBody, ResolvedTx};
use rtdb_types::{Anomaly, ReplicaPosition, Result, Term, TermSequence, Timestamp, kernel::{Digest, Header, Pos}};
use rtdb_format::PlacedReservation;
use rtdb_tx::PlacedTerminal;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{PartitionLogs, ReplicaMetadata, ReplicationClock, progress::term_ended};
use crate::sequencer::{Reservation, Sequencer};
use crate::readback_identity::{ReplicaFingerprint, TransactionEvent, fingerprint, matching_present_integer, transaction_completion};

pub(crate) enum WriteBody { Resolved(Arc<ResolvedTx>, Option<PreparedSearchDelta>), Message(ReplicaBody), Kernel(ChainedBody) }

impl WriteBody {
    pub(crate) fn search_delta(&self) -> Option<&PreparedSearchDelta> {
        match self {
            Self::Resolved(_, delta) => delta.as_ref(),
            Self::Message(_) | Self::Kernel(_) => None,
        }
    }
}
#[derive(Clone, Debug)]
pub(crate) enum Applied { Transaction(Arc<TransactionResult>), Control, Publication(rtdb_index::catalog::Decision) }

pub(crate) struct AppendStamp {
    pub sequence: TermSequence,
    pub position: Pos,
    pub fingerprint: Option<ReplicaFingerprint>,
    pub chained: bool,
}

enum PlacedPublication {
    Reserved(PlacedTerminal),
    Direct(PlacedReservation),
}

pub(crate) struct PreparedInteractivePublication {
    pub body: OwnedReplicaBody,
    pub revision: Mutex<Option<PreparedWrite>>,
    pub io: Arc<MemoryBudget>,
    pub rejected: Option<Arc<MemoryBudget>>,
}

pub(crate) struct PendingWrite {
    pub body: WriteBody,
    placed: Option<PlacedPublication>,
    pub interactive: Option<PreparedInteractivePublication>,
    append: OnceLock<AppendStamp>,
    completion: Mutex<Option<oneshot::Sender<Result<Applied>>>>,
    _reservation: Arc<MemoryReservation>,
}
impl PendingWrite {
    pub fn new(body: WriteBody, completion: Option<oneshot::Sender<Result<Applied>>>, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let bytes = match &body {
            WriteBody::Resolved(..) => Ok(1024),
            WriteBody::Message(body) => Self::message_bound(body),
            WriteBody::Kernel(ChainedBody::DropTables(batch)) => batch.encoded_len_bound()
                .and_then(|length| length.checked_mul(4))
                .and_then(|length| length.checked_add(8192))
                .ok_or_else(|| Anomaly::fault("rtdb.replication/payload-size", "Pending table retirement allocation size overflow")),
            WriteBody::Kernel(ChainedBody::SketchesDropped(tables)) => tables.capacity()
                .checked_mul(size_of::<rtdb_format::db_log::DroppedSketches>())
                .and_then(|length| length.checked_add(8192))
                .ok_or_else(|| Anomaly::fault("rtdb.replication/payload-size", "Pending sketch drop allocation size overflow")),
            WriteBody::Kernel(ChainedBody::Removed(removed)) => removed
                .names
                .capacity()
                .checked_add(removed.names.len())
                .and_then(|names| names.checked_mul(size_of::<rtdb_types::kernel::ObjectName>()))
                .and_then(|bytes| bytes.checked_add(8192))
                .ok_or_else(|| {
                    Anomaly::fault(
                        "rtdb.replication/payload-size",
                        "Pending removal allocation size overflow",
                    )
                }),
            WriteBody::Kernel(_) => Ok(8192),
        };
        match bytes.and_then(|bytes| memory.reserve(bytes)) {
            Ok(reservation) => Ok(Self::reserved(body, completion, None, None, reservation)),
            Err(error) => {
                if let Some(sender) = completion { let _ = sender.send(Err(error.clone())); }
                Err(error)
            }
        }
    }
    pub fn placed(body: WriteBody, terminal: PlacedTerminal, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Ok(Self::reserved(body, None, Some(PlacedPublication::Reserved(terminal)), None, memory.reserve(1024)?))
    }
    pub fn direct_placed(body: WriteBody, admission: PlacedReservation, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Ok(Self::reserved(body, None, Some(PlacedPublication::Direct(admission)), None, memory.reserve(1024)?))
    }
    pub fn clone_message(body: &ReplicaBody, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let reservation = memory.reserve(Self::message_bound(body)?)?;
        Ok(Self::reserved(WriteBody::Message(body.clone()), None, None, None, reservation))
    }
    pub fn prepared_interactive(tx: Arc<ResolvedTx>, publication: PreparedInteractivePublication) -> Result<Arc<Self>> {
        let reservation = publication.io.reserve(1024)?;
        Ok(Self::reserved(WriteBody::Resolved(tx, None), None, None, Some(publication), reservation))
    }

    fn message_bound(body: &ReplicaBody) -> Result<usize> {
        body.encoded_len().checked_mul(4).and_then(|bytes| bytes.checked_add(8192))
            .ok_or_else(|| Anomaly::fault("rtdb.replication/payload-size", "Pending message allocation size overflow"))
    }
    fn reserved(body: WriteBody, completion: Option<oneshot::Sender<Result<Applied>>>, placed: Option<PlacedPublication>, interactive: Option<PreparedInteractivePublication>, reservation: Arc<MemoryReservation>) -> Arc<Self> {
        Arc::new(Self { body, placed, interactive, append: OnceLock::new(), completion: Mutex::new(completion), _reservation: reservation })
    }
    pub fn append_stamp(&self) -> Option<&AppendStamp> { self.append.get() }
    pub fn sequence(&self) -> Option<TermSequence> { self.append_stamp().map(|stamp| stamp.sequence) }
    fn stamp_append(&self, sequence: TermSequence, position: Pos, fingerprint: Option<ReplicaFingerprint>, chained: bool) -> Result<()> {
        self.append.set(AppendStamp { sequence, position, fingerprint, chained })
            .map_err(|_| Anomaly::fault("rtdb.replication/invalid-transition", "Pending replica write was submitted twice"))
    }
    pub fn finish(&self, result: Result<Applied>) { if let Some(completion) = self.completion.lock().take() { let _ = completion.send(result); } }
    pub fn finish_readback_failure(&self, error: Anomaly) {
        if let Some(outcome) = transaction_completion(TransactionEvent::ReadbackFailed(error)) {
            self.finish(outcome);
        }
    }
}
impl Drop for PendingWrite { fn drop(&mut self) { if let Some(completion) = self.completion.get_mut().take() { let _ = completion.send(Err(term_ended())); } } }

pub(crate) struct AppendRequest {
    pub(crate) pos: Pos,
    /// `None` for an abandoned reservation, which is completed as a NoOp.
    pub(crate) write: Option<Arc<PendingWrite>>,
    pub(crate) durable: Option<oneshot::Sender<Result<ReplicaMetadata>>>,
}

impl AppendRequest {
    fn fail(self, error: Anomaly) {
        if let Some(write) = self.write { write.finish(Err(error.clone())); }
        if let Some(sender) = self.durable { let _ = sender.send(Err(error)); }
    }
}

#[derive(Clone)]
pub(crate) struct AppenderHandle { sender: mpsc::UnboundedSender<AppendRequest>, sequencer: Arc<Sequencer> }
impl AppenderHandle {
    /// Reserves the next position, for a record whose content depends on it.
    pub fn reserve(&self) -> Result<Reservation> { Reservation::take(&self.sequencer, &self.sender) }
    /// Appends `write` at the next position.
    pub fn enqueue(&self, write: Arc<PendingWrite>) -> Result<()> { self.reserve()?.fill(write, None) }
    pub async fn append_durable(&self, reservation: Reservation, write: Arc<PendingWrite>) -> Result<ReplicaMetadata> {
        let (sender, receiver) = oneshot::channel();
        reservation.fill(write, Some(sender))?;
        receiver.await.map_err(|_| term_ended())?
    }
}

pub(crate) struct ReplicaAppender {
    logs: Arc<PartitionLogs>, memory: Arc<MemoryBudget>, term: Term, sequence: TermSequence,
    sequencer: Arc<Sequencer>,
    /// The position the next appended record must land at.
    next: Pos,
    queue: mpsc::UnboundedReceiver<AppendRequest>, assertion_interval: Duration, cancellation: CancellationToken, clock: ReplicationClock,
    heartbeat: bool,
    /// Predecessor chain and latest durable publication for the next kernel frame.
    header: Header,
    durable_commit_observer: Option<DurableCommitObserver>,
    execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommitLagBasis { Ordered, Staged }

type DurableCommitObserver = Arc<dyn Fn(CommitLagBasis, Option<Duration>) + Send + Sync>;

struct DurableCommitObservation {
    ordered_at: Timestamp,
    staging_clock_upper: Option<Timestamp>,
    clock: ReplicationClock,
    observer: DurableCommitObserver,
}

impl DurableCommitObservation {
    fn record(self) {
        let observed = (self.clock)();
        let observed_upper = observed.0.checked_add(1);
        let lag_since = |start: Timestamp| observed_upper
            .and_then(|upper| upper.checked_sub(start.0))
            .filter(|micros| *micros >= 0)
            .and_then(|micros| micros.checked_mul(1_000))
            .map(|nanos| Duration::from_nanos(nanos as u64));
        // An ordered timestamp can lead this wall clock. The stage sample already
        // includes rounding, so it can equal the observation's upper tick.
        let ordered = if observed < self.ordered_at { None } else { lag_since(self.ordered_at) };
        (self.observer)(CommitLagBasis::Ordered, ordered);
        if let Some(staged) = self.staging_clock_upper {
            (self.observer)(CommitLagBasis::Staged, lag_since(staged));
        }
    }
}

impl ReplicaAppender {
    /// `next` is the position after the term's claim: the leader is the log's only sequencer from there on.
    pub fn new(logs: Arc<PartitionLogs>, memory: Arc<MemoryBudget>, term: Term, next: Pos, assertion_interval: Duration, cancellation: CancellationToken, clock: ReplicationClock) -> (AppenderHandle, Self) {
        let (sender, queue) = mpsc::unbounded_channel();
        let sequencer = Sequencer::starting_at(next);
        (AppenderHandle { sender, sequencer: Arc::clone(&sequencer) }, Self { logs, memory, term, sequence: TermSequence(1), sequencer, next, queue, assertion_interval, cancellation, clock, heartbeat: true, header: Header { prev: [0; 32], replay_from: None }, durable_commit_observer: None, execution_observer: None })
    }
    pub fn with_heartbeat(mut self, heartbeat: bool) -> Self { self.heartbeat = heartbeat; self }
    /// Starts the term with the predecessor and replay pointer observed by its reader.
    pub fn chained_from(mut self, header: Header) -> Self {
        self.header = header;
        self
    }
    pub fn starting_at(mut self, sequence: TermSequence) -> Self { self.sequence = sequence; self }
    pub fn with_execution_observer(mut self, observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>) -> Self {
        self.execution_observer = observer;
        self
    }
    pub fn with_durable_commit_observer(mut self, observer: impl Fn(CommitLagBasis, Option<Duration>) + Send + Sync + 'static) -> Self {
        self.durable_commit_observer = Some(Arc::new(observer));
        self
    }
    fn durable_commit_observation(&self, body: &WriteBody) -> Option<DurableCommitObservation> {
        let observer = self.durable_commit_observer.as_ref()?;
        let WriteBody::Resolved(tx, _) = body else { return None; };
        (tx.result().committed() && tx.placed_attempt().is_some()).then(|| DurableCommitObservation {
            ordered_at: tx.result().tx_key().system_time,
            staging_clock_upper: tx.staging_clock_upper(),
            clock: Arc::clone(&self.clock),
            observer: Arc::clone(observer),
        })
    }
    pub async fn run(mut self) -> Result<()> {
        let mut timer = tokio::time::interval(self.assertion_interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        timer.tick().await;
        let mut receipts = Receipts::new();
        let mut parked = BTreeMap::<Pos, AppendRequest>::new();
        use futures::StreamExt;
        let outcome = 'pump: loop {
            tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => break 'pump Ok(()),
                receipt = receipts.next(), if !receipts.is_empty() => {
                    if let Some(Err(error)) = receipt { break 'pump Err(error); }
                },
                request = self.queue.recv() => {
                    let Some(request) = request else { break 'pump Ok(()); };
                    if request.pos < self.next || parked.contains_key(&request.pos) {
                        let error = Anomaly::fault("rtdb.replication/position-reused", "A replica position was reserved twice");
                        request.fail(error.clone());
                        break 'pump Err(error);
                    }
                    parked.insert(request.pos, request);
                    while let Some(request) = parked.remove(&self.next) {
                        if let Some(stopped) = self.append(request, &mut receipts).await { break 'pump stopped; }
                        timer.reset();
                    }
                }
                _ = timer.tick(), if self.heartbeat && parked.is_empty() && !self.logs.data_suspended() => {
                    let Some(pos) = self.sequencer.take_if_next(self.next) else { continue };
                    if let Some(stopped) = self.append(AppendRequest { pos, write: None, durable: None }, &mut receipts).await {
                        break 'pump stopped;
                    }
                }
            }
        };
        for (_, request) in std::mem::take(&mut parked) { request.fail(term_ended()); }
        self.queue.close();
        while let Ok(request) = self.queue.try_recv() {
            request.fail(term_ended());
        }
        drop(receipts);
        outcome
    }

    /// Appends the record reserved at `self.next`, and returns the pump's outcome if it has to stop.
    async fn append(&mut self, request: AppendRequest, receipts: &mut Receipts) -> Option<Result<()>> {
        let pos = request.pos;
        let sequence = self.sequence;
        self.sequence = match sequence.next() {
            Ok(next) => next,
            Err(error) => { request.fail(error.clone()); return Some(Err(error)); }
        };
        self.next = match pos.0.checked_add(1) {
            Some(next) => Pos(next),
            None => {
                let error = Anomaly::fault("rtdb.replication/positions-exhausted", "The replica log has no position left");
                request.fail(error.clone());
                return Some(Err(error));
            }
        };
        let Some(write) = request.write.clone() else {
            let heartbeat = ReplicaBody::NoOp(proto::NoOp::default());
            let header = self.logs.chains_replica(&heartbeat).then_some(self.header);
            let enqueue = self.logs.enqueue_replica_in(self.term, Some(sequence), &heartbeat, header,
                || (self.clock)(), false, |_| Ok(()), &self.memory);
            return match observe_enqueue(enqueue, &self.cancellation, receipts).await {
                EnqueueOutcome::Current(Ok(receipt)) => {
                    let receipt = track_receipt(receipt, pos, None, request.durable, None, None);
                    self.settle_receipt(receipt, header.is_some(), false, receipts).await
                }
                EnqueueOutcome::Current(Err(error)) | EnqueueOutcome::EarlierFailed(error) => Some(Err(error)),
                EnqueueOutcome::Cancelled => Some(Ok(())),
            };
        };
        if let WriteBody::Kernel(body) = &write.body {
            // Appended durably and in turn: the next kernel frame's `prev` is this one's stored chain.
            let frame = ChainedReplicaFrame { header: self.header, term: self.term, sequence, body: body.clone() };
            if let Err(error) = write.stamp_append(sequence, pos, None, true) {
                request.fail(error.clone());
                return Some(Err(error));
            }
            let appended = tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => { request.fail(term_ended()); return Some(Ok(())); }
                appended = self.logs.append_kernel(frame, (self.clock)(), &self.memory) => appended,
            };
            let appended = appended.and_then(|(metadata, stored)| {
                landed_at(metadata.position, pos, &self.logs)?;
                Ok((metadata, stored))
            });
            return match appended {
                Ok((metadata, stored)) => {
                    // `landed_at` has checked the publication is at its reserved position, which later frames replay from.
                    let replay_from = if matches!(body, ChainedBody::RootPublish(_)) { Some(pos) } else { self.header.replay_from };
                    self.header = Header { prev: rtdb_fold::digest::chain_link(self.header.prev, stored), replay_from };
                    if let Some(durable) = request.durable { let _ = durable.send(Ok(metadata)); }
                    None
                }
                Err(error) => { request.fail(error.clone()); Some(Err(error)) }
            };
        }
        let append_sample = matches!(&write.body, WriteBody::Resolved(..))
            .then(|| rtdb_plan::ExecutionSample::new(self.execution_observer.clone(), rtdb_observe::ExecutionTimer::ReplicaAppend));
        let resolved;
        let interactive = write.interactive.as_ref();
        let (body, allow_offload) = if let Some(interactive) = interactive {
            (interactive.body.body(), false)
        } else {
            match &write.body {
                WriteBody::Resolved(tx, _) => match tx.inline_replica_body() {
                    Some(body) => (body, false),
                    None => match tx.to_replica_body(&self.memory) {
                        Ok(body) => { resolved = body; (resolved.body(), true) }
                        Err(error) => { request.fail(error.clone()); return Some(Err(error)); }
                    },
                },
                WriteBody::Message(body) => (body, true),
                WriteBody::Kernel(_) => unreachable!("kernel frames are appended above"),
            }
        };
        let copy_bound = body.encoded_len().checked_mul(4).and_then(|bytes| bytes.checked_add(8192)).ok_or_else(|| Anomaly::fault("rtdb.replication/payload-size", "Append message copy size overflow"));
        let _copy_reservation = if interactive.is_some() { None } else {
            match copy_bound.and_then(|bytes| self.memory.reserve(bytes)) {
                Ok(reservation) => Some(reservation),
                Err(error) => { request.fail(error.clone()); return Some(Err(error)); }
            }
        };
        let updated;
        let search = write.body.search_delta().filter(|_| {
            matches!(body, ReplicaBody::ResolvedTx(tx) if tx.acceptance_stage.is_none())
        });
        let _search_charge = search.and_then(|delta| self.memory.reserve(delta.encoded.len().saturating_mul(8)).ok());
        let body = match body {
            ReplicaBody::ResolvedTx(tx) if write.placed.is_some() || _search_charge.is_some() => {
                let mut tx = tx.clone();
                match &write.placed {
                    Some(PlacedPublication::Reserved(terminal)) => tx.placed_slot_terminal = Some(terminal.encode()),
                    Some(PlacedPublication::Direct(admission)) => tx.placed_direct_admission = Some(admission.encode()),
                    None => {}
                }
                if let Some(delta) = search.filter(|_| _search_charge.is_some()) {
                    tx.search_delta = Some(delta.encoded.clone());
                }
                updated = ReplicaBody::ResolvedTx(tx);
                &updated
            }
            _ => body,
        };
        let guarded = match body {
            ReplicaBody::ResolvedTx(tx) => tx.acceptance_stage.is_some(),
            ReplicaBody::NoOp(message) => crate::serving::is_funded_original(message),
            _ => false,
        };
        let observation = self.durable_commit_observation(&write.body);
        let memory = interactive.map_or(&self.memory, |publication| &publication.io);
        let header = self.logs.chains_replica(body).then_some(self.header);
        let enqueue = self.logs.enqueue_replica_in(self.term, Some(sequence), body, header, || (self.clock)(), allow_offload,
            |body| {
                let expected = matches!(&write.body, WriteBody::Resolved(..)).then(|| fingerprint(body));
                write.stamp_append(sequence, pos, expected, header.is_some())
            }, memory);
        let enqueued = observe_enqueue(enqueue, &self.cancellation, receipts).await;
        drop(_copy_reservation);
        match enqueued {
            EnqueueOutcome::Current(Ok(receipt)) => {
                if let WriteBody::Resolved(tx, _) = &write.body
                    && let Some(outcome) = transaction_completion(TransactionEvent::Enqueued(tx.result()))
                {
                    write.finish(outcome.map(|result| Applied::Transaction(Arc::new(result.clone()))));
                }
                let receipt = track_receipt(receipt, pos, Some(Arc::clone(&write)), request.durable, observation, append_sample);
                self.settle_receipt(receipt, header.is_some(), guarded, receipts).await
            }
            EnqueueOutcome::Current(Err(error)) => { request.fail(error.clone()); Some(Err(error)) }
            EnqueueOutcome::EarlierFailed(error) => { request.fail(term_ended()); Some(Err(error)) }
            EnqueueOutcome::Cancelled => { request.fail(term_ended()); Some(Ok(())) }
        }
    }

    async fn settle_receipt(
        &mut self,
        receipt: futures::future::BoxFuture<'static, Result<Option<Digest>>>,
        chained: bool,
        guarded: bool,
        receipts: &mut Receipts,
    ) -> Option<Result<()>> {
        if !chained && !guarded {
            receipts.push(Box::pin(async move { receipt.await.map(|_| ()) }));
            return None;
        }
        use futures::StreamExt;
        tokio::pin!(receipt);
        let settled = loop {
            tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => return Some(Ok(())),
                earlier = receipts.next(), if !receipts.is_empty() => {
                    if let Some(Err(error)) = earlier { return Some(Err(error)); }
                }
                result = &mut receipt => break result,
            }
        };
        match settled {
            Ok(Some(stored)) => {
                self.header.prev = rtdb_fold::digest::chain_link(self.header.prev, stored);
                None
            }
            Ok(None) if chained => Some(Err(Anomaly::fault(
                "rtdb/log-regressed", "A chained append has no durable stored digest",
            ))),
            Ok(None) => None,
            Err(error) => Some(Err(error)),
        }
    }
}

type Receipts = futures::stream::FuturesUnordered<futures::future::BoxFuture<'static, Result<()>>>;

/// A record that lands anywhere but its reserved position means another writer appended to the log, so the
/// positions this term handed out no longer name their records.
fn landed_at(position: ReplicaPosition, reserved: Pos, logs: &PartitionLogs) -> Result<()> {
    if crate::open::kernel_position(position, logs)? != reserved {
        return Err(Anomaly::fault("rtdb.replication/position-moved", "A replica record landed away from its reserved position"));
    }
    Ok(())
}

enum EnqueueOutcome {
    Current(Result<crate::ReplicaReceipt>),
    EarlierFailed(Anomaly),
    Cancelled,
}

async fn observe_enqueue(
    enqueue: impl std::future::Future<Output = Result<crate::ReplicaReceipt>>,
    cancellation: &CancellationToken,
    receipts: &mut futures::stream::FuturesUnordered<futures::future::BoxFuture<'static, Result<()>>>,
) -> EnqueueOutcome {
    use futures::StreamExt;
    tokio::pin!(enqueue);
    loop {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return EnqueueOutcome::Cancelled,
            receipt = receipts.next(), if !receipts.is_empty() => {
                if let Some(Err(error)) = receipt { return EnqueueOutcome::EarlierFailed(error); }
            }
            receipt = &mut enqueue => return EnqueueOutcome::Current(receipt),
        }
    }
}

fn track_receipt(receipt: crate::ReplicaReceipt, reserved: Pos, write: Option<Arc<PendingWrite>>, durable: Option<oneshot::Sender<Result<ReplicaMetadata>>>, observation: Option<DurableCommitObservation>, sample: Option<rtdb_plan::ExecutionSample>) -> futures::future::BoxFuture<'static, Result<Option<Digest>>> {
    Box::pin(async move {
        let outcome = receipt.durable_at(reserved).await;
        drop(sample);
        if outcome.is_ok() && let Some(observation) = observation { observation.record(); }
        if let Some(sender) = durable { let _ = sender.send(outcome.clone().map(|(metadata, _)| metadata)); }
        if let Err(error) = &outcome { if let Some(write) = write { write.finish(Err(error.clone())); } }
        outcome.map(|(_, stored)| stored)
    })
}

pub(crate) fn complete_record(pending: &mut VecDeque<Arc<PendingWrite>>, sequence: Option<TermSequence>, result: Result<Applied>) {
    if let Some(index) = pending.iter().position(|item| item.sequence().is_some_and(|expected| {
        matching_present_integer(sequence.map(|sequence| sequence.0), expected.0)
    })) {
        if let Some(item) = pending.remove(index) { item.finish(result); }
    }
}
pub(crate) fn now() -> Timestamp { Timestamp(chrono::Utc::now().timestamp_micros()) }
pub(crate) fn join_error(error: tokio::task::JoinError) -> Anomaly { Anomaly::fault("rtdb.replication/child-task", error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use async_trait::async_trait;
    use bytes::Bytes;
    use rtdb_storage::{MemoryStore, cache::BufferPool, log::{AppendReceipt, Log, LogOffset, LogRecord, LogTail, MemoryLog}};
    use rtdb_format::envelope::ReplicaEnvelope;
    use rtdb_types::StorageEpoch;
    use tokio::sync::Notify;

    struct DelayedFailure {
        first: Mutex<Option<AppendReceipt>>,
        second_entered: Arc<Notify>,
    }

    struct ReceiptFailure { readable: MemoryLog, delayed: Option<DelayedFailure> }
    #[async_trait]
    impl Log for ReceiptFailure {
        async fn enqueue(&self, _: Bytes, _: Timestamp) -> rtdb_storage::Result<AppendReceipt> {
            if let Some(delayed) = &self.delayed {
                let first = delayed.first.lock().take();
                if let Some(first) = first { return Ok(first); }
                delayed.second_entered.notify_one();
                return std::future::pending().await;
            }
            let (sender, receiver) = oneshot::channel();
            let _ = sender.send(Err(rtdb_storage::Error::Closed("provider rejected durability".into())));
            Ok(AppendReceipt::new(receiver))
        }
        fn latest(&self) -> rtdb_storage::Result<LogOffset> { self.readable.latest() }
        async fn tail(&self, after: LogOffset) -> rtdb_storage::Result<Box<dyn LogTail>> { self.readable.tail(after).await }
        async fn range(&self, from: LogOffset, to: LogOffset) -> rtdb_storage::Result<Box<dyn rtdb_storage::log::LogRange>> { self.readable.range(from, to).await }
        async fn read_range(&self, from: LogOffset, to: LogOffset) -> rtdb_storage::Result<Vec<LogRecord>> { self.readable.read_range(from, to).await }
    }
    fn pump(interval: Duration) -> (AppenderHandle, ReplicaAppender, Arc<MemoryBudget>) {
        pump_with_failure(interval, None)
    }
    fn pump_with_failure(interval: Duration, delayed: Option<DelayedFailure>) -> (AppenderHandle, ReplicaAppender, Arc<MemoryBudget>) {
        let memory = MemoryBudget::new(1 << 24);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let source = Arc::new(MemoryLog::new(1 << 20));
        let replica = Arc::new(ReceiptFailure { readable: MemoryLog::new(1 << 20), delayed });
        let logs = PartitionLogs::new(source, replica, StorageEpoch(0), StorageEpoch(0), rtdb_format::keys::CURRENT_STORAGE_VERSION, StorageEpoch(0), store, cache, Arc::clone(&memory)).unwrap();
        let (handle, appender) = ReplicaAppender::new(logs, Arc::clone(&memory), Term(1), Pos(1), interval, CancellationToken::new(), Arc::new(now));
        (handle, appender, memory)
    }

    #[tokio::test]
    async fn recovery_appender_checks_local_reservations_using_frame_positions() {
        use rtdb_storage::log::{LocalLog, LocalLogOptions};
        use rtdb_types::kernel::Removed;

        let directory = tempfile::tempdir().unwrap();
        let (replica, writer) = LocalLog::open(
            directory.path().join("REPLICA_LOG"),
            LocalLogOptions { maximum_message_bytes: 4096, queue_capacity: 2 },
        ).unwrap();
        let cancellation = CancellationToken::new();
        let writer = tokio::spawn(writer.run(cancellation.clone()));
        let memory = MemoryBudget::new(1 << 20);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let epoch = StorageEpoch(0);
        let logs = PartitionLogs::new(
            Arc::new(MemoryLog::new(4096)), replica, epoch, epoch,
            rtdb_format::keys::CURRENT_STORAGE_VERSION, epoch, store, cache, Arc::clone(&memory),
        ).unwrap();
        let (handle, appender) = ReplicaAppender::new(
            Arc::clone(&logs), Arc::clone(&memory), Term(1), Pos(1),
            Duration::from_secs(60), cancellation.clone(), Arc::new(|| Timestamp(42)),
        );
        let appender = tokio::spawn(appender.with_heartbeat(false).run());
        let ordinary = WriteBody::Message(ReplicaBody::NoOp(proto::NoOp::default()));
        let chained = WriteBody::Kernel(ChainedBody::Removed(Removed { names: vec![] }));
        for (index, body) in [ordinary, chained].into_iter().enumerate() {
            let reserved = Pos(index as u64 + 1);
            let write = PendingWrite::new(body, None, &memory).unwrap();
            let receipt = handle.append_durable(handle.reserve().unwrap(), write).await.unwrap();
            assert_eq!(logs.kernel_position(receipt.position).unwrap(), reserved);
            assert_eq!(logs.replica_position(reserved).unwrap(), receipt.position);
        }
        assert!(logs.latest_replica_position().unwrap().0 > 1);
        cancellation.cancel();
        appender.await.unwrap().unwrap();
        writer.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn recovery_appender_carries_the_latest_durable_publication_in_the_next_header() {
        use rtdb_types::kernel::{RootPublish, Removed};

        let memory = MemoryBudget::new(1 << 20);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let logs = PartitionLogs::new(
            Arc::new(MemoryLog::new(1 << 20)),
            Arc::new(MemoryLog::new(1 << 20)),
            StorageEpoch(0),
            StorageEpoch(0),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
            store,
            cache,
            Arc::clone(&memory),
        )
        .unwrap();
        let cancellation = CancellationToken::new();
        let (handle, appender) = ReplicaAppender::new(
            Arc::clone(&logs),
            Arc::clone(&memory),
            Term(1),
            Pos(1),
            Duration::from_secs(60),
            cancellation.clone(),
            Arc::new(|| Timestamp(42)),
        );
        let initial = Header {
            prev: [0x53; 32],
            replay_from: None,
        };
        let job = tokio::spawn(appender.chained_from(initial).with_heartbeat(false).run());
        let root_publication = ChainedBody::RootPublish(RootPublish {
            through: Pos(0),
            root: [0x63; 32],
            codec: 1,
            chain: initial.prev,
            fold: [0x23; 32],
            t_through: Timestamp(42),
        });
        let removal = ChainedBody::Removed(Removed { names: vec![] });
        for body in [root_publication, removal] {
            let pending = PendingWrite::new(WriteBody::Kernel(body), None, &memory).unwrap();
            handle.append_durable(handle.reserve().unwrap(), pending).await.unwrap();
        }

        let first = logs
            .read_kafka_replica_at(Pos(1), Duration::ZERO)
            .await
            .unwrap();
        let second = logs
            .read_kafka_replica_at(Pos(2), Duration::ZERO)
            .await
            .unwrap();
        let root_published = ChainedReplicaFrame::decode(first.record.payload).unwrap();
        let removed = ChainedReplicaFrame::decode(second.record.payload).unwrap();
        assert_eq!(root_published.header, initial);
        assert_eq!(
            removed.header,
            Header {
                prev: rtdb_fold::digest::chain_link(initial.prev, first.digest),
                replay_from: Some(Pos(1)),
            }
        );
        cancellation.cancel();
        job.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_durability_failure_belongs_to_the_failed_append_during_a_later_enqueue() {
        let (release, first) = oneshot::channel();
        let second_entered = Arc::new(Notify::new());
        let delayed = DelayedFailure {
            first: Mutex::new(Some(AppendReceipt::new(first))),
            second_entered: Arc::clone(&second_entered),
        };
        let (handle, appender, memory) = pump_with_failure(Duration::from_secs(60), Some(delayed));
        let queue = |position| {
            let (sender, receiver) = oneshot::channel();
            let body = WriteBody::Message(ReplicaBody::NoOp(proto::NoOp { src_msg_id: Some(position), ..Default::default() }));
            handle.enqueue(PendingWrite::new(body, Some(sender), &memory).unwrap()).unwrap();
            receiver
        };
        let failed = queue(1);
        let abandoned = queue(2);
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(appender.run(), async {
                second_entered.notified().await;
                release.send(Err(rtdb_storage::Error::Closed("first append failed".into()))).unwrap();
            })
        }).await.unwrap();

        let error = outcome.unwrap_err();
        assert!(error.message.as_deref().is_some_and(|message| message.contains("first append failed")));
        assert_eq!(failed.await.unwrap().unwrap_err(), error);
        assert_eq!(abandoned.await.unwrap().unwrap_err(), term_ended());
    }

    #[tokio::test]
    async fn term_sequence_exhaustion_reaches_the_durability_waiter() {
        let (handle, appender, memory) = pump(Duration::from_secs(60));
        let body = WriteBody::Message(ReplicaBody::NoOp(proto::NoOp::default()));
        let write = PendingWrite::new(body, None, &memory).unwrap();
        let (outcome, receipt) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(appender.starting_at(TermSequence(i64::MAX)).run(), handle.append_durable(handle.reserve().unwrap(), write))
        }).await.unwrap();

        let error = outcome.unwrap_err();
        assert_eq!(error, TermSequence(i64::MAX).next().unwrap_err());
        assert_eq!(receipt.unwrap_err(), error);
    }
    #[tokio::test]
    async fn ordinary_append_receipt_failure_stops_pump_and_fails_its_completion() {
        let (handle, appender, memory) = pump(Duration::from_secs(60));
        let (sender, receiver) = oneshot::channel();
        let write = PendingWrite::new(WriteBody::Message(ReplicaBody::NoOp(proto::NoOp { src_msg_id: Some(1), ..Default::default() })), Some(sender), &memory).unwrap();
        handle.enqueue(write).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(1), appender.run()).await.unwrap().unwrap_err();
        assert!(error.message.as_deref().is_some_and(|message| message.contains("provider rejected durability")));
        assert!(receiver.await.unwrap().unwrap_err().message.as_deref().is_some_and(|message| message.contains("provider rejected durability")));
    }
    #[tokio::test]
    async fn heartbeat_receipt_failure_stops_pump_without_waiting_for_readback() {
        let (_handle, appender, _) = pump(Duration::from_millis(1));
        let error = tokio::time::timeout(Duration::from_secs(1), appender.run()).await.unwrap().unwrap_err();
        assert!(error.message.as_deref().is_some_and(|message| message.contains("provider rejected durability")));
    }

    #[tokio::test]
    async fn durability_measurement_uses_the_ordered_stamp_and_excludes_failed_acknowledgements() {
        let (_handle, appender, _) = pump(Duration::from_secs(60));
        let envelope = ReplicaEnvelope { term: Term(1), term_sequence: Some(TermSequence(1)), message: ReplicaBody::NoOp(proto::NoOp { src_msg_id: None, ..Default::default() }) };
        let receipt = appender.logs.enqueue_replica(&envelope, Timestamp(110)).await.unwrap();
        let samples = Arc::new(Mutex::new(Vec::new()));
        let observer: DurableCommitObserver = {
            let samples = Arc::clone(&samples);
            Arc::new(move |basis, lag| samples.lock().push((basis, lag)))
        };
        let observation = |ordered, staged: Option<i64>, observed| DurableCommitObservation {
            ordered_at: Timestamp(ordered), staging_clock_upper: staged.map(Timestamp),
            clock: Arc::new(move || Timestamp(observed)), observer: Arc::clone(&observer),
        };
        assert!(track_receipt(receipt, Pos(1), None, None, Some(observation(100, Some(115), 120)), None).await.is_err());
        assert!(samples.lock().is_empty());
        observation(100, Some(115), 120).record();
        observation(100, Some(121), 120).record();
        observation(100, Some(101), 99).record();
        observation(100, None, 120).record();
        assert_eq!(samples.lock().as_slice(), [
            (CommitLagBasis::Ordered, Some(Duration::from_micros(21))),
            (CommitLagBasis::Staged, Some(Duration::from_micros(6))),
            (CommitLagBasis::Ordered, Some(Duration::from_micros(21))),
            (CommitLagBasis::Staged, Some(Duration::ZERO)),
            (CommitLagBasis::Ordered, None),
            (CommitLagBasis::Staged, None),
            (CommitLagBasis::Ordered, Some(Duration::from_micros(21))),
        ]);
    }

    #[tokio::test]
    async fn term_cancellation_drops_backpressured_enqueue_without_waiting_for_provider_shutdown() {
        let cancellation = CancellationToken::new();
        let mut receipts = futures::stream::FuturesUnordered::new();
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct DropSignal(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for DropSignal { fn drop(&mut self) { self.0.store(true, Ordering::Release); } }
        let guard = DropSignal(Arc::clone(&dropped));
        let enqueue = async move { let _guard = guard; std::future::pending::<Result<crate::ReplicaReceipt>>().await };
        let cancel = async { tokio::task::yield_now().await; cancellation.cancel(); };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(observe_enqueue(enqueue, &cancellation, &mut receipts), cancel) }).await.unwrap();
        assert!(matches!(result, EnqueueOutcome::Cancelled));
        assert!(dropped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn a_leader_with_traffic_appends_no_heartbeats_and_an_idle_one_appends_after_the_interval() {
        let memory = MemoryBudget::new(1 << 24);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let replica = Arc::new(MemoryLog::new(1 << 20));
        let logs = PartitionLogs::new(Arc::new(MemoryLog::new(1 << 20)), replica.clone(), StorageEpoch(0), StorageEpoch(0), rtdb_format::keys::CURRENT_STORAGE_VERSION, StorageEpoch(0), store, cache, Arc::clone(&memory)).unwrap();
        let cancellation = CancellationToken::new();
        let (handle, appender) = ReplicaAppender::new(logs, Arc::clone(&memory), Term(1), Pos(1), Duration::from_millis(200), cancellation.clone(), Arc::new(now));
        let pump = tokio::spawn(appender.run());
        for source in 0..20 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let write = PendingWrite::new(WriteBody::Message(ReplicaBody::NoOp(proto::NoOp { src_msg_id: Some(source), ..Default::default() })), None, &memory).unwrap();
            handle.enqueue(write).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(replica.latest().unwrap(), LogOffset(19), "only the 20 writes were appended");
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(replica.latest().unwrap(), LogOffset(20), "one heartbeat after the idle interval");
        cancellation.cancel();
        pump.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn records_land_in_reserved_order_and_an_abandoned_position_becomes_a_noop() {
        let memory = MemoryBudget::new(1 << 24);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let replica = Arc::new(MemoryLog::new(1 << 20));
        let logs = PartitionLogs::new(Arc::new(MemoryLog::new(1 << 20)), replica.clone(), StorageEpoch(0), StorageEpoch(0), rtdb_format::keys::CURRENT_STORAGE_VERSION, StorageEpoch(0), store, cache, Arc::clone(&memory)).unwrap();
        let cancellation = CancellationToken::new();
        let (handle, appender) = ReplicaAppender::new(Arc::clone(&logs), Arc::clone(&memory), Term(1), Pos(1), Duration::from_secs(60), cancellation.clone(), Arc::new(now));
        let initial = rtdb_fold::digest::chain_seed(rtdb_types::kernel::DatabaseId([0; 32]));
        let pump = tokio::spawn(appender.chained_from(Header { prev: initial, replay_from: None }).run());
        let noop = |source| PendingWrite::new(WriteBody::Message(ReplicaBody::NoOp(proto::NoOp { src_msg_id: Some(source), ..Default::default() })), None, &memory).unwrap();
        let first = handle.reserve().unwrap();
        let abandoned = handle.reserve().unwrap();
        let third = handle.reserve().unwrap();
        third.fill(noop(3), None).unwrap();
        drop(abandoned);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(replica.latest().unwrap(), LogOffset(-1), "nothing is appended past an unfilled lower position");
        first.fill(noop(1), None).unwrap();
        let fourth = handle.append_durable(handle.reserve().unwrap(), noop(4)).await.unwrap();
        assert_eq!(crate::open::kernel_position(fourth.position, &logs).unwrap(), Pos(4));
        let records = replica.read_range(LogOffset(0), LogOffset(4)).await.unwrap();
        let mut previous = initial;
        let sources = records.iter().map(|record| {
            let frame = ChainedReplicaFrame::decode(record.payload.clone()).unwrap();
            assert_eq!(frame.header.prev, previous);
            let stored = rtdb_storage::log::stored_frame_digest(&record.payload);
            previous = rtdb_fold::digest::chain_link(previous, stored);
            let ChainedBody::Replica(ReplicaBody::NoOp(message)) = frame.body else {
                panic!("only chained NoOps were appended");
            };
            message.src_msg_id
        }).collect::<Vec<_>>();
        assert_eq!(sources, [Some(1), None, Some(3), Some(4)]);
        cancellation.cancel();
        pump.await.unwrap().unwrap();
    }
}
