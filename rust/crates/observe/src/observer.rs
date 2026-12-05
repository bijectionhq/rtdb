use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionTimer { Query, TxAwait, TxSubmit, TxExecute, PgwireTransaction, TxOp, CompactorJob, DurableCommitLag, StagedCommitLag, BlockUpload, TrieDelete, BlockFileDelete, TableBlockFileDelete, OffloadedPayloadDelete, SourceAppend, ResolveSource, ReplicaAppend, ReadBackApply }
impl ExecutionTimer {
    pub fn name(self) -> &'static str { match self { Self::Query => "query.timer", Self::TxAwait => "node.tx.await", Self::TxSubmit => "node.tx.submit", Self::TxExecute => "node.tx.execute", Self::PgwireTransaction => "pgwire.tx.latency", Self::TxOp => "tx.op.timer", Self::CompactorJob => "compactor.job.timer", Self::DurableCommitLag => "rtdb.replica.commit.ordered_to_durable", Self::StagedCommitLag => "rtdb.replica.commit.staged_to_durable", Self::BlockUpload => "block.upload.timer", Self::TrieDelete => "xtdb.gc.tries.delete.timer", Self::BlockFileDelete => "xtdb.gc.block_files.delete.timer", Self::TableBlockFileDelete => "xtdb.gc.table_block_files.delete.timer", Self::OffloadedPayloadDelete => "xtdb.gc.offloaded_payloads.delete.timer",
        Self::SourceAppend => "rtdb.tx.source.append", Self::ResolveSource => "rtdb.tx.resolve",
        Self::ReplicaAppend => "rtdb.tx.replica.append", Self::ReadBackApply => "rtdb.tx.readback.apply" } }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionError { Query, Transaction }
impl ExecutionError { pub fn name(self) -> &'static str { match self { Self::Query => "query.error", Self::Transaction => "tx.error" } } }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionEvent { Opened, Cancelled, Refused }

/// The replica log records a follower times, as the reference's `FollowerLogProcessor` does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaRecordKind { ResolvedTx, TriesAdded, BlockBoundary, BlockUploaded, TriesDeleted }
impl ReplicaRecordKind {
    pub const ALL: [Self; 5] = [Self::ResolvedTx, Self::TriesAdded, Self::BlockBoundary, Self::BlockUploaded, Self::TriesDeleted];
    /// The reference's `msg.type` tag.
    pub fn name(self) -> &'static str {
        match self { Self::ResolvedTx => "ResolvedTx", Self::TriesAdded => "TriesAdded", Self::BlockBoundary => "BlockBoundary", Self::BlockUploaded => "BlockUploaded", Self::TriesDeleted => "TriesDeleted" }
    }
}

/// Callbacks complete synchronously and must not panic or retain operation payloads.
pub trait ExecutionObserver: Send + Sync {
    fn timer_instant(&self) -> Instant;
    fn record_duration(&self, timer: ExecutionTimer, elapsed: Duration);
    fn record_error(&self, error: ExecutionError);
    fn connection_event(&self, _event: ConnectionEvent) {}
    /// A query opened from a plan that carries warnings, upstream's `query.warning`.
    fn record_query_warning(&self) {}
    /// An acknowledged placed commit, measured from its ordered timestamp to local observation of durability.
    /// `None` reports that the ordered and observed wall-clock coordinates could not be compared.
    fn record_durable_commit_lag(&self, lag: Option<Duration>) {
        if let Some(lag) = lag { self.record_duration(ExecutionTimer::DurableCommitLag, lag); }
    }
    /// An acknowledged strict commit, measured from its rounded writer cutoff sample.
    /// `None` reports an incomparable clock sample.
    fn record_staged_commit_lag(&self, lag: Option<Duration>) {
        if let Some(lag) = lag { self.record_duration(ExecutionTimer::StagedCommitLag, lag); }
    }
    /// A follower applied one replica log record of `database`: the reference's `xtdb.replica.process.timer`.
    fn record_replica_process(&self, _database: &str, _kind: ReplicaRecordKind, _elapsed: Duration) {}
    /// A follower adopted a block of `database`, `elapsed` after its boundary, having held `records` records meanwhile:
    /// the reference's `xtdb.replica.block.buffer.timer` and `xtdb.replica.block.buffered.records`.
    fn record_replica_block_buffer(&self, _database: &str, _elapsed: Duration, _records: usize) {}
}

pub trait ThreadCpuClock: rtdb_budget::runtime::HostClock {
    fn thread_cpu_nanos(&self) -> Option<u64>;
}

pub trait ReclaimObserver: Send + Sync {
    fn record_bytes_held_unknown(&self, database: &str, bytes: u64);
}

static THREAD_CPU_CLOCK: OnceLock<&'static dyn ThreadCpuClock> = OnceLock::new();

pub fn install_thread_cpu_clock(clock: &'static dyn ThreadCpuClock) {
    let _ = THREAD_CPU_CLOCK.set(clock);
}

pub fn thread_cpu_clock() -> Option<&'static dyn ThreadCpuClock> {
    THREAD_CPU_CLOCK.get().copied()
}

pub struct ExecutionSample {
    timing: Option<(Arc<dyn ExecutionObserver>, ExecutionTimer, Instant)>,
}

impl ExecutionSample {
    pub fn new(observer: Option<Arc<dyn ExecutionObserver>>, timer: ExecutionTimer) -> Self {
        Self {
            timing: observer.map(|observer| {
                let started = observer.timer_instant();
                (observer, timer, started)
            }),
        }
    }
}

impl Drop for ExecutionSample {
    fn drop(&mut self) {
        if let Some((observer, timer, started)) = &self.timing {
            observer.record_duration(*timer, observer.timer_instant().saturating_duration_since(*started));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Observer {
        now: Mutex<Instant>,
        samples: Mutex<Vec<(ExecutionTimer, Duration)>>,
    }

    impl ExecutionObserver for Observer {
        fn timer_instant(&self) -> Instant { *self.now.lock().unwrap() }

        fn record_duration(&self, timer: ExecutionTimer, elapsed: Duration) {
            self.samples.lock().unwrap().push((timer, elapsed));
        }

        fn record_error(&self, _: ExecutionError) {}
    }

    #[test]
    fn dropping_a_sample_records_time_from_the_observer() {
        let start = Instant::now();
        let observer = Arc::new(Observer { now: Mutex::new(start), samples: Mutex::new(Vec::new()) });
        let sample = ExecutionSample::new(Some(observer.clone()), ExecutionTimer::Query);
        let elapsed = Duration::from_millis(17);
        *observer.now.lock().unwrap() = start + elapsed;
        assert!(observer.samples.lock().unwrap().is_empty());
        drop(sample);
        assert_eq!(*observer.samples.lock().unwrap(), [(ExecutionTimer::Query, elapsed)]);
    }
}
