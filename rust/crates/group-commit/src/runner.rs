//! One synchronous leader owns the WAL. Followers can submit through a
//! shared sender and wait independently, including while the leader does I/O.

use std::{
    collections::VecDeque,
    io,
    sync::{Arc, Mutex, MutexGuard, OnceLock, Weak},
};

use thiserror::Error;

use crate::{
    BatchFailure, CommitTicket, FlushBatch, GroupCommitConfig, GroupCommitPipeline,
    PipelineMetrics, SyncBatchId,
};

mod runner_step;
use runner_step as step;

/// Write all records in order in flush, then issue one durability barrier in
/// sync. The sink owns framing, short writes and recovery after an I/O error.
pub trait DurableWalSink {
    type Item;

    fn flush(&mut self, batch: FlushBatch<Self::Item>) -> io::Result<()>;
    fn sync(&mut self, batch_id: SyncBatchId) -> io::Result<()>;
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum CommitError {
    #[error("{0}")]
    Failed(Arc<BatchFailure>),
    #[error("group commit leader stopped")]
    Stopped,
    #[error("commit ticket space exhausted")]
    Exhausted,
    #[error("WAL completion does not match the outstanding batch")]
    Protocol,
}

impl CommitError {
    fn from_failure(failure: Option<BatchFailure>) -> Self {
        match failure {
            Some(failure) => Self::Failed(Arc::new(failure)),
            None => Self::Protocol,
        }
    }
}

type Outcome = Result<(), CommitError>;
type SharedOutcome = Arc<OnceLock<Outcome>>;

/// Only the queue or the active leader owns the right to publish a result.
#[derive(Default)]
struct Completion(SharedOutcome);

impl Drop for Completion {
    fn drop(&mut self) {
        // Also release outstanding waiters if the leader is dropped mid-batch.
        let _ = self.0.set(Err(CommitError::Stopped));
    }
}

pub struct CommitWaiter {
    ticket: CommitTicket,
    outcome: SharedOutcome,
}

impl CommitWaiter {
    pub fn ticket(&self) -> CommitTicket {
        self.ticket
    }

    pub fn try_result(&self) -> Option<Result<CommitTicket, CommitError>> {
        self.outcome
            .get()
            .map(|result| result.clone().map(|()| self.ticket))
    }

    /// Wait on a follower thread while the leader drives ready groups.
    pub fn wait(self) -> Result<CommitTicket, CommitError> {
        self.outcome.wait().clone().map(|()| self.ticket)
    }
}

struct Queue<T> {
    pipeline: GroupCommitPipeline<T>,
    // In lockstep with the pipeline's collecting groups, including the tail.
    completions: VecDeque<Completion>,
}

/// Holding a sender does not keep a dropped leader or its queue alive.
pub struct CommitSender<T> {
    queue: Weak<Mutex<Queue<T>>>,
}

impl<T> Clone for CommitSender<T> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
        }
    }
}

impl<T> CommitSender<T> {
    pub fn enqueue(
        &self,
        item: T,
        byte_len: usize,
        now_micros: u64,
    ) -> Result<CommitWaiter, CommitError> {
        let queue = self.queue.upgrade().ok_or(CommitError::Stopped)?;
        let mut queue = queue.lock().map_err(|_| CommitError::Stopped)?;
        let id = queue
            .pipeline
            .enqueue_in_batch(item, byte_len, now_micros)
            .ok_or(CommitError::Exhausted)?;
        if step::opens_batch(id.first.0, id.last.0) {
            queue.completions.push_back(Completion::default());
        }
        let completion = queue.completions.back().ok_or(CommitError::Protocol)?;
        Ok(CommitWaiter {
            ticket: id.last,
            outcome: completion.0.clone(),
        })
    }
}

/// The caller schedules the leader. No threads, sleeps or OS clock reads are
/// needed by the runner. Only the leader needs access to the sink.
pub struct GroupCommitRunner<S: DurableWalSink> {
    sink: S,
    queue: Arc<Mutex<Queue<S::Item>>>,
}

impl<S: DurableWalSink> GroupCommitRunner<S> {
    pub fn new(config: GroupCommitConfig, sink: S) -> Self {
        Self {
            sink,
            queue: Arc::new(Mutex::new(Queue {
                pipeline: GroupCommitPipeline::new(config),
                completions: VecDeque::new(),
            })),
        }
    }

    pub fn sender(&self) -> CommitSender<S::Item> {
        CommitSender {
            queue: Arc::downgrade(&self.queue),
        }
    }

    fn queue(&self) -> Result<MutexGuard<'_, Queue<S::Item>>, CommitError> {
        self.queue.lock().map_err(|_| CommitError::Stopped)
    }

    pub fn metrics(&self) -> Result<PipelineMetrics, CommitError> {
        Ok(self.queue()?.pipeline.metrics())
    }

    pub fn durable_ticket_watermark(&self) -> Result<CommitTicket, CommitError> {
        Ok(self.queue()?.pipeline.durable_ticket_watermark())
    }

    pub fn next_flush_micros(&self) -> Result<Option<u64>, CommitError> {
        Ok(self.queue()?.pipeline.next_flush_micros())
    }

    pub fn sink(&self) -> &S {
        &self.sink
    }

    pub fn sink_mut(&mut self) -> &mut S {
        &mut self.sink
    }

    /// Return the number of batches committed. Stop on the first failure so
    /// the owner can recover the sink before driving any queued successors.
    pub fn drive_ready(&mut self, now_micros: u64) -> Result<usize, CommitError> {
        let mut committed = 0;
        loop {
            let (batch, completion) = {
                let mut queue = self.queue()?;
                let Some(batch) = queue.pipeline.poll_ready_to_flush(now_micros) else {
                    return Ok(committed);
                };
                let completion = queue.completions.pop_front().ok_or(CommitError::Protocol)?;
                (batch, completion)
            };

            let outcome = self.write_batch(batch);
            let _ = completion.0.set(outcome.clone());
            outcome?;
            committed = step::committed_after(committed);
        }
    }

    /// Frees the write slot and issues the barrier of the batch. False where the
    /// pipeline holds another batch.
    fn issue_barrier(&mut self, id: SyncBatchId) -> Result<bool, CommitError> {
        let mut queue = self.queue()?;
        if !queue.pipeline.mark_flushed(id) {
            return Ok(false);
        }
        let issued = queue
            .pipeline
            .poll_ready_to_sync()
            .map(|issued| (issued.first.0, issued.last.0));
        Ok(step::issues_barrier(issued, id.first.0, id.last.0))
    }

    fn write_batch(&mut self, batch: FlushBatch<S::Item>) -> Outcome {
        let id = batch.batch_id;
        if let Err(error) = self.sink.flush(batch) {
            let reason = error.to_string();
            let failure = self.queue()?.pipeline.mark_flush_failed(id, reason);
            return Err(CommitError::from_failure(failure));
        }
        if !self.issue_barrier(id)? {
            return Err(CommitError::Protocol);
        }

        if let Err(error) = self.sink.sync(id) {
            let reason = error.to_string();
            let failure = self.queue()?.pipeline.mark_sync_failed(id, reason);
            return Err(CommitError::from_failure(failure));
        }
        if !self.queue()?.pipeline.finish_sync(id) {
            return Err(CommitError::Protocol);
        }
        Ok(())
    }
}

/// In-memory WAL with deterministic operation costs and a one-shot barrier
/// fault. Only a successful sync moves staged items into the durable log.
pub struct MockWalSink<T> {
    flush_micros: u64,
    sync_micros: u64,
    elapsed_micros: u64,
    sync_calls: u64,
    fail_on: Option<u64>,
    staged: Option<FlushBatch<T>>,
    durable: Vec<T>,
}

impl<T> MockWalSink<T> {
    pub fn new(flush_micros: u64, sync_micros: u64) -> Self {
        Self {
            flush_micros,
            sync_micros,
            elapsed_micros: 0,
            sync_calls: 0,
            fail_on: None,
            staged: None,
            durable: Vec::new(),
        }
    }

    /// Fail the specified one-based sync attempt after charging its latency.
    pub fn fail_sync_on(&mut self, attempt: u64) {
        self.fail_on = Some(attempt);
    }

    pub fn elapsed_micros(&self) -> u64 {
        self.elapsed_micros
    }

    pub fn sync_calls(&self) -> u64 {
        self.sync_calls
    }

    pub fn durable_items(&self) -> &[T] {
        &self.durable
    }
}

impl<T> DurableWalSink for MockWalSink<T> {
    type Item = T;

    fn flush(&mut self, batch: FlushBatch<T>) -> io::Result<()> {
        if !step::may_stage(self.staged.is_some()) {
            return Err(io::Error::other("previous group still awaits sync"));
        }
        self.elapsed_micros = step::charged(self.elapsed_micros, self.flush_micros);
        self.staged = Some(batch);
        Ok(())
    }

    fn sync(&mut self, batch_id: SyncBatchId) -> io::Result<()> {
        let batch = self
            .staged
            .take_if(|batch| batch.batch_id == batch_id)
            .ok_or_else(|| io::Error::other("unexpected WAL barrier"))?;
        self.elapsed_micros = step::charged(self.elapsed_micros, self.sync_micros);
        self.sync_calls = step::calls_after(self.sync_calls);
        if step::injects_fault(self.fail_on, self.sync_calls) {
            return Err(io::Error::other("injected WAL sync failure"));
        }
        self.durable.extend(batch.items);
        Ok(())
    }
}
