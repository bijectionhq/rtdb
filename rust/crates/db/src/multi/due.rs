//! What a database owes while no writer may be running, as the `due/` timers the control plane arms
//! (SPEC r4 §5.5). A timer never seals: on fire it sends a request into the pool, and the act re-reads what it depends on.
//!
//! A pin is inert once a keeper-witnessed lower bound passes its expiry, with nothing folded or written
//! ([`rtdb_index::fold_meta::FoldMeta::live_pins`]): a parked database's expired pin needs only a `Collect` then, whose
//! collector fetches its own witness, to let its history go. Nothing wakes the database for it.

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
    /// - `Erasure`: now, while an erase is open, for its erase job.
    /// - `Sweep`: a sampled verification, `SWEEP_EVERY` after now, while any erasure deadline is owed.
    /// - `Sweep`: now, while a revoked custody key's destroy or a Store closure scan step is owed; it wakes the database.
    /// - `Collect`: now, when the root moved, so that a pass deletes what the park's roots retired.
    /// - `Collect`: at each live pin's expiry, when the pin stops holding back collection.
    /// - `Source`: now, while the database runs an external source, so that a parked database polls upstream.
    pub async fn due(&self, root_moved: bool) -> Result<Vec<Due>> {
        let now = (self.clock)();
        let mut due: Vec<Due> = self.obligations().await?.obligations.into_iter().map(|obligation| match obligation.reason {
            ObligationReason::Erase => Due { kind: DueKind::Erasure, at: obligation.at },
            ObligationReason::Collect => Due { kind: DueKind::Collect, at: obligation.at },
            ObligationReason::Revoke | ObligationReason::Closure => Due { kind: DueKind::Sweep, at: obligation.at },
        }).collect();
        if !due.is_empty() {
            let micros = i64::try_from(SWEEP_EVERY.as_micros()).unwrap_or(i64::MAX);
            due.push(Due { kind: DueKind::Sweep, at: Timestamp(now.0.saturating_add(micros)) });
        }
        if root_moved {
            due.push(Due { kind: DueKind::Collect, at: now });
        }
        if self.state().transactions.head().meta.running_source().is_some() {
            due.push(Due { kind: DueKind::Source, at: now });
        }
        due.extend(self.state().transactions.head().meta.live_pins(None).map(|(_, pin)| Due { kind: DueKind::Collect, at: pin.expires }));
        due.sort_by_key(|due| (due.at, due.kind));
        due.dedup();
        Ok(due)
    }
}
