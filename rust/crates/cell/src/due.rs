//! What a database owes while no writer may be running, as the `due/` timers the control plane arms
//! (SPEC r4 §5.5). A timer never seals: on fire it sends a request into the pool, and the act re-reads what it depends on.
//!
//! A pin is inert once a keeper-witnessed lower bound passes its expiry, with nothing folded or written
//! (`FoldMeta::live_pins`): a parked database's expired pin needs only a `Collect` then, whose
//! collector fetches its own witness, to let its history go. Nothing wakes the database for it.

use std::time::Duration;

use rtdb_store::directory::obligations::{ObligationReason, Owing};
use rtdb_store::directory::registers::due::DueKind;
use rtdb_types::Timestamp;

/// The cadence of the sampled erasure-verification sweep.
pub const SWEEP_EVERY: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// One timer a database owes: `kind` at `at`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Due {
    pub kind: DueKind,
    pub at: Timestamp,
}

/// The timers `owing` calls for, earliest first.
///
/// - `Erasure`: now, while an erase is open, for its erase job.
/// - `Sweep`: a sampled verification, `SWEEP_EVERY` after now, while any erasure deadline is owed.
/// - `Sweep`: now, while a revoked custody key's destroy or a Store closure scan step is owed; it wakes the database.
/// - `Collect`: now, when the root moved, so that a pass deletes what the park's roots retired.
/// - `Collect`: at each live pin's expiry, when the pin stops holding back collection.
/// - `Source`: now, while the database runs an external source, so that a parked database polls upstream.
pub fn due(owing: &Owing) -> Vec<Due> {
    let now = owing.now;
    let mut due: Vec<Due> = owing.obligations.obligations.iter().map(|obligation| match obligation.reason {
        ObligationReason::Erase => Due { kind: DueKind::Erasure, at: obligation.at },
        ObligationReason::Collect => Due { kind: DueKind::Collect, at: obligation.at },
        ObligationReason::Revoke | ObligationReason::Closure => Due { kind: DueKind::Sweep, at: obligation.at },
    }).collect();
    if !due.is_empty() {
        let micros = i64::try_from(SWEEP_EVERY.as_micros()).unwrap_or(i64::MAX);
        due.push(Due { kind: DueKind::Sweep, at: Timestamp(now.0.saturating_add(micros)) });
    }
    if owing.root_moved {
        due.push(Due { kind: DueKind::Collect, at: now });
    }
    if owing.runs_source {
        due.push(Due { kind: DueKind::Source, at: now });
    }
    due.extend(owing.pin_expiries.iter().map(|&at| Due { kind: DueKind::Collect, at }));
    due.sort_by_key(|due| (due.at, due.kind));
    due.dedup();
    due
}

#[cfg(test)]
mod tests {
    use rtdb_store::directory::obligations::{Obligation, ObligationSet};

    use super::*;

    fn owing(obligations: Vec<Obligation>) -> Owing {
        Owing {
            now: Timestamp(100), obligations: ObligationSet { through: 7, obligations }, root_moved: false, runs_source: false,
            pin_expiries: Vec::new(),
        }
    }

    #[test]
    fn an_open_erase_owes_its_job_now_and_a_sampled_sweep_a_week_on() {
        let sweep_at = Timestamp(100 + i64::try_from(SWEEP_EVERY.as_micros()).unwrap());
        assert_eq!(due(&owing(vec![Obligation { at: Timestamp(100), reason: ObligationReason::Erase }])),
            [Due { kind: DueKind::Erasure, at: Timestamp(100) }, Due { kind: DueKind::Sweep, at: sweep_at }]);
        assert!(due(&owing(Vec::new())).is_empty(), "nothing owed arms nothing");
    }

    #[test]
    fn a_moved_root_a_running_source_and_each_live_pin_owe_their_own_timers_without_a_sweep() {
        let owing = Owing { root_moved: true, runs_source: true, pin_expiries: vec![Timestamp(300), Timestamp(100)], ..owing(Vec::new()) };
        assert_eq!(due(&owing), [
            Due { kind: DueKind::Collect, at: Timestamp(100) },
            Due { kind: DueKind::Source, at: Timestamp(100) },
            Due { kind: DueKind::Collect, at: Timestamp(300) },
        ]);
    }
}
