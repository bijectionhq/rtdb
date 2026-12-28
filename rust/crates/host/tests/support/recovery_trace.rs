//! What a model run saw of recovery, as the events `RTDB.Recovery.Trace` replays.
//!
//! Every coordinate is a log position the run observed: the position of a committed transaction, and the cut a writer
//! has applied. A cut stands for its whole prefix, so an observed cut writes one `append` and one `apply` per position
//! up to it. The trace claims no announcement or trim, because the run observes neither.
//!
//! Without `RTDB_SIM_RECOVERY_TRACE_DIR` nothing is observed and no read is added, so a seed keeps its schedule.

use std::{fmt::Write as _, future::Future, path::PathBuf, sync::Mutex};

use rtdb_storage_encoding::position::TxId;

#[derive(Default)]
pub struct RecoveryTrace {
    path: Option<PathBuf>,
    /// Positions acknowledged to a client and not yet judged against a cut.
    acknowledged: Mutex<Vec<u64>>,
    log: tokio::sync::Mutex<Log>,
}

#[derive(Default)]
struct Log {
    lines: String,
    head: u64,
    applied: u64,
    /// A writer opened since the last cut that was read.
    reopened: bool,
}

impl Log {
    fn observe(&mut self, cut: u64, acknowledged: &[u64]) {
        for position in self.head + 1..=cut {
            writeln!(self.lines, r#"{{"append":{{"atPosition":{position}}}}}"#).unwrap();
        }
        self.head = self.head.max(cut);
        // A cut that went back without a restart is judged as one: it may not pass an acknowledgement either.
        if std::mem::take(&mut self.reopened) || cut < self.applied {
            writeln!(self.lines, r#"{{"reopen":{{"recovered":{cut}}}}}"#).unwrap();
        } else {
            for position in self.applied + 1..=cut {
                writeln!(self.lines, r#"{{"apply":{{"atPosition":{position}}}}}"#).unwrap();
            }
        }
        self.applied = cut;
        // `history_law` judges what a commit reads back as. This trace judges only where it stands in the log.
        for position in acknowledged {
            writeln!(
                self.lines,
                r#"{{"ack":{{"atPosition":{position},"durable":{cut},"readbackMatches":true}}}}"#
            )
            .unwrap();
        }
    }
}

impl RecoveryTrace {
    pub fn for_seed(seed: u64) -> Self {
        let mut trace = Self::default();
        trace.path = std::env::var_os("RTDB_SIM_RECOVERY_TRACE_DIR")
            .map(|directory| PathBuf::from(directory).join(format!("seed-{seed}.jsonl")));
        trace
    }

    pub fn acknowledged(&self, transaction: TxId) {
        if self.path.is_some() {
            let position = u64::try_from(transaction.0).expect("a commit has a log position");
            self.acknowledged.lock().unwrap().push(position);
        }
    }

    /// Reads the applied cut and judges against it every acknowledgement given before the read. A commit that lands
    /// during the read waits for the next one. `cut` is polled under the trace's lock, so cuts are recorded in the
    /// order they were read. A writer that has stepped down has no cut, and what it owes also waits.
    pub async fn observe(&self, reopened: bool, cut: impl Future<Output = Option<u64>>) {
        if self.path.is_none() {
            return;
        }
        let mut log = self.log.lock().await;
        log.reopened |= reopened;
        let before = self.acknowledged.lock().unwrap().len();
        if let Some(cut) = cut.await {
            let acknowledged: Vec<_> = self.acknowledged.lock().unwrap().drain(..before).collect();
            log.observe(cut, &acknowledged);
        }
    }
}

/// A failed seed keeps the trace it reached.
impl Drop for RecoveryTrace {
    fn drop(&mut self) {
        let Some(path) = &self.path else { return };
        let written = std::fs::write(path, &self.log.get_mut().lines);
        if !std::thread::panicking() {
            written.unwrap_or_else(|error| panic!("failed to write the recovery trace {}: {error}", path.display()));
        }
    }
}
