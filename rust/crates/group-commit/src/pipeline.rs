//! A single owner advances the pipeline. Returned batches own their payloads,
//! so neither a write nor a barrier keeps a borrow of the collection queue.

use std::collections::VecDeque;

use thiserror::Error;

mod pipeline_step;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupCommitConfig {
    pub max_batch_items: usize,
    pub max_batch_bytes: usize,
    pub max_wait_micros: u64,
}

impl Default for GroupCommitConfig {
    fn default() -> Self {
        Self {
            max_batch_items: 100,
            max_batch_bytes: 1024 * 1024,
            max_wait_micros: 200,
        }
    }
}

/// Tickets start at one and are local to one pipeline.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CommitTicket(pub u64);

impl CommitTicket {
    /// Empty durable prefix, or admission refused after u64::MAX tickets.
    pub const NONE: Self = Self(0);
}

/// An inclusive ticket interval uniquely identifies a sealed batch.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SyncBatchId {
    pub first: CommitTicket,
    pub last: CommitTicket,
}

impl SyncBatchId {
    pub fn tickets(self) -> impl Iterator<Item = CommitTicket> {
        (self.first.0..=self.last.0).map(CommitTicket)
    }
}

#[derive(Debug)]
pub struct FlushBatch<T> {
    pub batch_id: SyncBatchId,
    /// In WAL order, one item per ticket in batch_id.
    pub items: Vec<T>,
    pub byte_len: usize,
    pub opened_at_micros: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureStage {
    Flush,
    Sync,
}

#[derive(Debug, Eq, Error, PartialEq)]
#[error("WAL {stage:?} failed for {batch_id:?}: {reason}")]
pub struct BatchFailure {
    pub batch_id: SyncBatchId,
    pub stage: FailureStage,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct PipelineMetrics {
    /// Tickets acknowledged by successful barriers.
    pub total_commits: u64,
    /// Barriers issued, including outstanding and failed attempts.
    pub total_fsyncs: u64,
    pub avg_batch_size: f64,
    pub max_batch_size: usize,
    /// Calls avoided against one fsync per acknowledged ticket, floored at zero.
    pub fsync_amplification_saved: u64,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum FlushStage {
    Idle,
    Writing(SyncBatchId),
    Written(SyncBatchId),
}

pub struct GroupCommitPipeline<T> {
    config: GroupCommitConfig,
    last_ticket: CommitTicket,
    // All but the tail have hit a bound or could not fit the next item.
    collecting: VecDeque<FlushBatch<T>>,
    flushing: FlushStage,
    syncing: Option<SyncBatchId>,
    durable: CommitTicket,
    successful_syncs: u64,
    metrics: PipelineMetrics,
}

impl<T> GroupCommitPipeline<T> {
    pub fn new(config: GroupCommitConfig) -> Self {
        Self {
            config,
            last_ticket: CommitTicket::NONE,
            collecting: VecDeque::new(),
            flushing: FlushStage::Idle,
            syncing: None,
            durable: CommitTicket::NONE,
            successful_syncs: 0,
            metrics: PipelineMetrics::default(),
        }
    }

    /// Enqueue even while both I/O slots are occupied. An indivisible item
    /// above the byte cap travels alone. Zero caps also force singletons.
    /// Returns CommitTicket::NONE without queuing if ticket space is exhausted.
    pub fn enqueue(&mut self, item: T, byte_len: usize, now_micros: u64) -> CommitTicket {
        self.enqueue_in_batch(item, byte_len, now_micros)
            .map_or(CommitTicket::NONE, |id| id.last)
    }

    // The runner shares one completion among all followers in this group.
    pub(crate) fn enqueue_in_batch(
        &mut self,
        item: T,
        byte_len: usize,
        now_micros: u64,
    ) -> Option<SyncBatchId> {
        let ticket = CommitTicket(pipeline_step::next_ticket(self.last_ticket.0)?);
        self.last_ticket = ticket;
        if let Some(tail) = self.collecting.back_mut()
            && pipeline_step::joins_tail(
                tail.items.len(),
                tail.byte_len,
                byte_len,
                self.config.max_batch_items,
                self.config.max_batch_bytes,
            )
        {
            tail.items.push(item);
            tail.byte_len += byte_len;
            tail.batch_id.last = ticket;
            return Some(tail.batch_id);
        }

        let batch_id = SyncBatchId {
            first: ticket,
            last: ticket,
        };
        self.collecting.push_back(FlushBatch {
            batch_id,
            items: vec![item],
            byte_len,
            opened_at_micros: now_micros,
        });
        Some(batch_id)
    }

    /// Earliest time to poll the free write slot. A sealed head needs no timer.
    pub fn next_flush_micros(&self) -> Option<u64> {
        if self.flushing != FlushStage::Idle {
            return None;
        }
        let head = self.collecting.front()?;
        let sealed = pipeline_step::is_sealed(
            self.collecting.len(),
            head.items.len(),
            head.byte_len,
            self.config.max_batch_items,
            self.config.max_batch_bytes,
        );
        Some(pipeline_step::flush_time(
            sealed,
            head.opened_at_micros,
            self.config.max_wait_micros,
        ))
    }

    pub fn poll_ready_to_flush(&mut self, now_micros: u64) -> Option<FlushBatch<T>> {
        if !pipeline_step::is_due(now_micros, self.next_flush_micros()?) {
            return None;
        }
        let batch = self.collecting.pop_front()?;
        self.flushing = FlushStage::Writing(batch.batch_id);
        Some(batch)
    }

    /// A written batch holds the write slot until the barrier slot is free.
    pub fn mark_flushed(&mut self, batch_id: SyncBatchId) -> bool {
        if self.flushing != FlushStage::Writing(batch_id) {
            return false;
        }
        self.flushing = FlushStage::Written(batch_id);
        true
    }

    pub fn mark_flush_failed(
        &mut self,
        batch_id: SyncBatchId,
        reason: impl Into<String>,
    ) -> Option<BatchFailure> {
        if self.flushing != FlushStage::Writing(batch_id) {
            return None;
        }
        self.flushing = FlushStage::Idle;
        Some(BatchFailure {
            batch_id,
            stage: FailureStage::Flush,
            reason: reason.into(),
        })
    }

    pub fn poll_ready_to_sync(&mut self) -> Option<SyncBatchId> {
        let FlushStage::Written(batch_id) = self.flushing else {
            return None;
        };
        if self.syncing.is_some() {
            return None;
        }
        self.flushing = FlushStage::Idle;
        self.syncing = Some(batch_id);
        self.metrics.total_fsyncs += 1;
        Some(batch_id)
    }

    /// Retire exactly the issued barrier. A stale or out-of-order completion
    /// acknowledges nothing and leaves both slots untouched.
    pub fn mark_synced(&mut self, batch_id: SyncBatchId) -> Vec<CommitTicket> {
        if !self.finish_sync(batch_id) {
            return Vec::new();
        }
        batch_id.tickets().collect()
    }

    // The synchronous runner can wake the whole group without materializing
    // its tickets or allocating under the queue lock.
    pub(crate) fn finish_sync(&mut self, batch_id: SyncBatchId) -> bool {
        if self.syncing != Some(batch_id) {
            return false;
        }
        self.syncing = None;
        self.durable = CommitTicket(pipeline_step::durable_after(
            self.durable.0,
            batch_id.first.0,
            batch_id.last.0,
        ));

        // The range came from one Vec<T>, so its length fits in usize.
        let size = pipeline_step::batch_width(batch_id.first.0, batch_id.last.0);
        self.successful_syncs += 1;
        self.metrics.total_commits += size;
        self.metrics.max_batch_size =
            pipeline_step::widest(self.metrics.max_batch_size, size as usize);
        true
    }

    pub fn mark_sync_failed(
        &mut self,
        batch_id: SyncBatchId,
        reason: impl Into<String>,
    ) -> Option<BatchFailure> {
        if self.syncing != Some(batch_id) {
            return None;
        }
        self.syncing = None;
        Some(BatchFailure {
            batch_id,
            stage: FailureStage::Sync,
            reason: reason.into(),
        })
    }

    /// A failed ticket permanently ends this pipeline's contiguous durable
    /// prefix. Later successful batches still return their individual tickets.
    pub fn durable_ticket_watermark(&self) -> CommitTicket {
        self.durable
    }

    pub fn metrics(&self) -> PipelineMetrics {
        let mut metrics = self.metrics;
        if self.successful_syncs > 0 {
            metrics.avg_batch_size = metrics.total_commits as f64 / self.successful_syncs as f64;
        }
        metrics.fsync_amplification_saved =
            pipeline_step::calls_saved(metrics.total_commits, metrics.total_fsyncs);
        metrics
    }
}
