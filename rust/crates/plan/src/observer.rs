use std::sync::Arc;
use std::time::Instant;

use rtdb_observe::{ExecutionObserver, ExecutionTimer};

pub struct ExecutionSample { observer: Option<Arc<dyn ExecutionObserver>>, timer: ExecutionTimer, started: Instant }
impl ExecutionSample {
    /// Dropping the sample records one duration, including a cancelled operation's elapsed time.
    pub fn new(observer: Option<Arc<dyn ExecutionObserver>>, timer: ExecutionTimer) -> Self { Self { observer, timer, started: Instant::now() } }
}
impl Drop for ExecutionSample { fn drop(&mut self) { if let Some(observer) = &self.observer { observer.record_duration(self.timer, self.started.elapsed()); } } }
