//! What a database owes while no writer may be running, as the `due/` timers the control plane arms
//! (SPEC r4 §5.5). A timer never seals: on fire it sends a request into the pool, and the act re-reads what it depends on.
//!
//! A pin is inert once a keeper-witnessed lower bound passes its expiry, with nothing folded or written
//! (`FoldMeta::live_pins`): a parked database's expired pin needs only a `Collect` then, whose
//! collector fetches its own witness, to let its history go. Nothing wakes the database for it.

use std::time::Duration;

pub use rtdb_writer::due::{
    AppDue, DeriveInput, Disposition, DueKey, DuePurpose, DueReporter, DueSet, EndDisposition,
    PendingRelease, Release, ReportApplied, ReportPosition, ReportStage, RowDeadlineDue,
    SourceDemand, derive,
};

use rtdb_store::directory::{Millis, obligations::{ObligationReason, Owing}};
use crate::registers::due::DueKind;

/// The cadence of the sampled erasure-verification sweep.
pub const SWEEP_EVERY: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// One timer a database owes: `kind` at `at` (pacing milliseconds).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Due {
    pub kind: DueKind,
    pub at: Millis,
}

fn pacing_millis(due: rtdb_log::Due) -> Millis {
    match due {
        rtdb_log::Due::Now => 0,
        rtdb_log::Due::By(deadline) => deadline.pacing_millis(),
    }
}

/// The timers `owing` calls for, earliest first.
///
/// - `Erasure`: now, while an erase is open, for its erase job.
/// - `Sweep`: a sampled verification, `SWEEP_EVERY` after `now_millis`, while any erasure deadline is owed.
/// - `Sweep`: now, while a revoked custody key's destroy or a Store closure scan step is owed; it wakes the database.
/// - `Collect`: now, when the root moved, so that a pass deletes what the park's roots retired.
/// - `Collect`: at each live pin's expiry, when the pin stops holding back collection.
pub fn due(owing: &Owing, now_millis: Millis) -> Vec<Due> {
    let mut due: Vec<Due> = owing.obligations.obligations.iter().map(|obligation| {
        let at = pacing_millis(obligation.due);
        match obligation.reason {
            ObligationReason::Erase => Due { kind: DueKind::Erasure, at },
            ObligationReason::Collect => Due { kind: DueKind::Collect, at },
            ObligationReason::Revoke | ObligationReason::Closure => Due { kind: DueKind::Sweep, at },
        }
    }).collect();
    if !due.is_empty() {
        let millis = i64::try_from(SWEEP_EVERY.as_millis()).unwrap_or(i64::MAX);
        due.push(Due { kind: DueKind::Sweep, at: now_millis.saturating_add(millis) });
    }
    if owing.root_moved {
        due.push(Due { kind: DueKind::Collect, at: 0 });
    }
    due.extend(owing.pin_expiries.iter().map(|deadline| Due { kind: DueKind::Collect, at: deadline.pacing_millis() }));
    due.sort_by_key(|due| (due.at, due.kind));
    due.dedup();
    due
}

#[cfg(test)]
mod tests {
    use rtdb_log::WitnessedDeadline;
    use rtdb_store::directory::obligations::{Obligation, ObligationSet};

    use super::*;

    fn owing(obligations: Vec<Obligation>) -> Owing {
        Owing {
            obligations: ObligationSet { through: 7, obligations },
            root_moved: false,
            pin_expiries: Vec::new(),
        }
    }

    #[test]
    fn an_open_erase_owes_its_job_now_and_a_sampled_sweep_a_week_on() {
        let sweep_at = 100 + i64::try_from(SWEEP_EVERY.as_millis()).unwrap();
        assert_eq!(due(&owing(vec![Obligation { due: rtdb_log::Due::Now, reason: ObligationReason::Erase }]), 100),
            [Due { kind: DueKind::Erasure, at: 0 }, Due { kind: DueKind::Sweep, at: sweep_at }]);
        assert!(due(&owing(Vec::new()), 100).is_empty(), "nothing owed arms nothing");
    }

    #[test]
    fn a_running_source_owes_no_timer_beside_collection_for_a_moved_root_and_pins() {
        let owing = Owing {
            root_moved: true,
            pin_expiries: vec![WitnessedDeadline::from_micros(300_000), WitnessedDeadline::from_micros(100_000)],
            ..owing(Vec::new())
        };
        assert_eq!(due(&owing, 50), [
            Due { kind: DueKind::Collect, at: 0 },
            Due { kind: DueKind::Collect, at: 100 },
            Due { kind: DueKind::Collect, at: 300 },
        ]);
    }
}
