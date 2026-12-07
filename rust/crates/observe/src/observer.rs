use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionTimer { Query, TxAwait, TxSubmit, TxExecute, PgwireTransaction, TxOp, CompactorJob, DurableCommitLag, StagedCommitLag, BlockUpload, TrieDelete, BlockFileDelete, TableBlockFileDelete, OffloadedPayloadDelete, SourceAppend, ResolveSource, ReplicaAppend, ReadBackApply }
impl ExecutionTimer {
    pub const ALL: [Self; 18] = [
        Self::Query, Self::TxAwait, Self::TxSubmit, Self::TxExecute, Self::PgwireTransaction,
        Self::TxOp, Self::CompactorJob, Self::DurableCommitLag, Self::StagedCommitLag,
        Self::BlockUpload, Self::TrieDelete, Self::BlockFileDelete, Self::TableBlockFileDelete,
        Self::OffloadedPayloadDelete, Self::SourceAppend, Self::ResolveSource,
        Self::ReplicaAppend, Self::ReadBackApply,
    ];

    pub const fn index(self) -> usize {
        self as usize
    }

    pub fn name(self) -> &'static str { match self { Self::Query => "query.timer", Self::TxAwait => "node.tx.await", Self::TxSubmit => "node.tx.submit", Self::TxExecute => "node.tx.execute", Self::PgwireTransaction => "pgwire.tx.latency", Self::TxOp => "tx.op.timer", Self::CompactorJob => "compactor.job.timer", Self::DurableCommitLag => "rtdb.replica.commit.ordered_to_durable", Self::StagedCommitLag => "rtdb.replica.commit.staged_to_durable", Self::BlockUpload => "block.upload.timer", Self::TrieDelete => "rtdb.gc.tries.delete.timer", Self::BlockFileDelete => "rtdb.gc.block_files.delete.timer", Self::TableBlockFileDelete => "rtdb.gc.table_block_files.delete.timer", Self::OffloadedPayloadDelete => "rtdb.gc.offloaded_payloads.delete.timer",
        Self::SourceAppend => "rtdb.tx.source.append", Self::ResolveSource => "rtdb.tx.resolve",
        Self::ReplicaAppend => "rtdb.tx.replica.append", Self::ReadBackApply => "rtdb.tx.readback.apply" } }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionError { Query, Transaction }
impl ExecutionError { pub fn name(self) -> &'static str { match self { Self::Query => "query.error", Self::Transaction => "tx.error" } } }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionEvent { Opened, Cancelled, Refused }

/// Callbacks complete synchronously and must not panic or retain operation payloads.
pub trait ExecutionObserver: Send + Sync {
    /// Starts a timed sample on this observer's own clock.
    /// Returning `None` falls back to recording a zero-duration completion when [`ExecutionSample`] drops.
    fn start_timer(self: Arc<Self>, _timer: ExecutionTimer) -> Option<Box<dyn Send + Sync>> { None }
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
}

enum SampleState {
    Guard(Box<dyn Send + Sync>),
    Fallback { observer: Arc<dyn ExecutionObserver>, timer: ExecutionTimer },
}

pub struct ExecutionSample {
    state: Option<SampleState>,
}

impl ExecutionSample {
    pub fn new(observer: Option<Arc<dyn ExecutionObserver>>, timer: ExecutionTimer) -> Self {
        let state = observer.map(|observer| match Arc::clone(&observer).start_timer(timer) {
            Some(guard) => SampleState::Guard(guard),
            None => SampleState::Fallback { observer, timer },
        });
        Self { state }
    }
}

impl Drop for ExecutionSample {
    fn drop(&mut self) {
        if let Some(SampleState::Fallback { observer, timer }) = self.state.take() {
            observer.record_duration(timer, Duration::ZERO);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Observer {
        now: Mutex<Duration>,
        samples: Mutex<Vec<(ExecutionTimer, Duration)>>,
    }

    impl ExecutionObserver for Observer {
        fn start_timer(self: Arc<Self>, timer: ExecutionTimer) -> Option<Box<dyn Send + Sync>> {
            struct Guard { observer: Arc<Observer>, timer: ExecutionTimer, started: Duration }
            impl Drop for Guard {
                fn drop(&mut self) {
                    let now = *self.observer.now.lock().unwrap();
                    self.observer.record_duration(self.timer, now.saturating_sub(self.started));
                }
            }
            let started = *self.now.lock().unwrap();
            Some(Box::new(Guard { observer: self, timer, started }))
        }

        fn record_duration(&self, timer: ExecutionTimer, elapsed: Duration) {
            self.samples.lock().unwrap().push((timer, elapsed));
        }

        fn record_error(&self, _: ExecutionError) {}
    }

    #[test]
    fn dropping_a_sample_records_time_from_the_observer() {
        let observer = Arc::new(Observer { now: Mutex::new(Duration::ZERO), samples: Mutex::new(Vec::new()) });
        let sample = ExecutionSample::new(Some(observer.clone()), ExecutionTimer::Query);
        let elapsed = Duration::from_millis(17);
        *observer.now.lock().unwrap() = elapsed;
        assert!(observer.samples.lock().unwrap().is_empty());
        drop(sample);
        assert_eq!(*observer.samples.lock().unwrap(), [(ExecutionTimer::Query, elapsed)]);
    }
}
