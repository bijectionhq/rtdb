//! What a database owes while no writer may be running, as the `due/` timers the control plane arms
//! (SPEC r4 §5.5). A timer never seals: on fire it sends a request into the pool, and the act re-reads what it depends on.
//!
//! A pin needs no timer: it expires by folded time, at the next fold past it.

use std::time::Duration;

pub use rtdb_directory::registers::DueKind;
use rtdb_types::{Result, Timestamp};

use super::{MultiDatabase, ObligationReason};

/// The cadence of the sampled erasure-verification sweep.
pub const SWEEP_EVERY: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// One timer a database owes: `kind` at `at`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Due {
    pub kind: DueKind,
    pub at: Timestamp,
}

impl MultiDatabase {
    /// The timers the database owes from its folded head. `root_moved` says whether this writer cut a root past the one
    /// it opened from, so that files may have retired since.
    ///
    /// - `Erasure`: each key deadline, the earliest by which key material must go: a rotation's retirement and erasure
    ///   deadlines, a pending rotation (due now) and a revoked custody group's destroy time.
    /// - `Sweep`: a sampled verification, `SWEEP_EVERY` after now, while any erasure deadline is owed.
    /// - `Collect`: now, when the root moved, so that a pass deletes what the park's roots retired.
    pub async fn due(&self, root_moved: bool) -> Result<Vec<Due>> {
        let now = (self.clock)();
        let mut due: Vec<Due> = self.obligations().await?.obligations.into_iter().filter_map(|obligation| match obligation.reason {
            ObligationReason::FinishRotation | ObligationReason::RetirementDeadline | ObligationReason::ErasureDeadline
                | ObligationReason::CustodyDestroy => Some(Due { kind: DueKind::Erasure, at: obligation.at }),
            // Erasure reaches descendants through the shared keyrings, not by waking them.
            ObligationReason::WakeLaggards => None,
            ObligationReason::Collect => Some(Due { kind: DueKind::Collect, at: obligation.at }),
        }).collect();
        if !due.is_empty() {
            let micros = i64::try_from(SWEEP_EVERY.as_micros()).unwrap_or(i64::MAX);
            due.push(Due { kind: DueKind::Sweep, at: Timestamp(now.0.saturating_add(micros)) });
        }
        if root_moved {
            due.push(Due { kind: DueKind::Collect, at: now });
        }
        due.sort_by_key(|due| (due.at, due.kind));
        due.dedup();
        Ok(due)
    }
}
