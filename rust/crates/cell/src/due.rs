//! What a database owes while no writer may be running, as the `due/` timers the control plane arms
//! (SPEC r4 §5.5). A timer never seals: on fire it sends a request into the pool, and the act re-reads what it depends on.
//!
//! A pin is inert once a keeper-witnessed lower bound passes its expiry, with nothing folded or written
//! (`DbHead::live_pins`): a parked database's expired pin needs only a `Collect` then, whose
//! collector fetches its own witness, to let its history go. Nothing wakes the database for it.

use std::time::Duration;

pub use rtdb_writer::due::{
    AfterErase, AppDue, DeriveInput, Disposition, DueKey, DuePurpose, DueReporter, DueSet, DueTarget, EndDisposition, OwedAfterErase,
    PendingRelease, Release, ReportApplied, ReportPosition, ReportStage, RowDeadlineDue,
    SourceDemand, derive, derive_from_reclaim,
};

use rtdb_store::register::Millis;
use crate::due_queue::DueKind;

/// The cadence of the sampled erasure-verification sweep.
pub const SWEEP_EVERY: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// One timer a database owes: `kind` at `at` (pacing milliseconds).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Due {
    pub kind: DueKind,
    pub at: Millis,
}

fn pacing_millis(at_micros: Option<i64>) -> Millis {
    at_micros.map_or(0, |micros| (micros / 1_000).max(0))
}

/// The commit-time pool due items derived from a whole [`DueSet`] without adding a sampled sweep.
pub fn due_commit(set: &DueSet) -> Vec<Due> {
    let mut items = Vec::new();
    for purpose in &set.entries {
        match purpose {
            DuePurpose::Erase { due_at_micros } => {
                items.push(Due { kind: DueKind::Erasure, at: pacing_millis(*due_at_micros) });
            }
            DuePurpose::Collect { due_at_micros } => {
                items.push(Due { kind: DueKind::Collect, at: pacing_millis(*due_at_micros) });
            }
            DuePurpose::PinExpiry { at_micros } => {
                items.push(Due { kind: DueKind::Collect, at: pacing_millis(Some(*at_micros)) });
            }
            DuePurpose::Dispose { at_micros } => {
                items.push(Due { kind: DueKind::Dispose, at: pacing_millis(Some(*at_micros)) });
            }
            DuePurpose::RowExpiry { at_micros } => {
                items.push(Due { kind: DueKind::RowExpiry, at: crate::due_queue::pacing_millis(*at_micros) });
            }
            _ => {}
        }
    }
    items.sort_by_key(|due| (due.at, due.kind));
    items.dedup();
    items
}

/// The timers a parked [`DueSet`] calls for, earliest first.
///
/// - `Erasure`: at the erase's due instant (or now), while an erase is open, for its erase job.
/// - `Sweep`: a sampled verification, `SWEEP_EVERY` after `now_millis`, while any erasure is owed.
/// - `Collect`: now when collection is pending, and at the earliest live pin's expiry.
/// - `Dispose`: at the disposal instant when a dropped head still awaits disposal.
/// - `RowExpiry`: at the next expiry the parked database's writer owes.
pub fn due(set: &DueSet, now_millis: Millis) -> Vec<Due> {
    let mut items = due_commit(set);
    if set.entries.iter().any(|purpose| matches!(purpose, DuePurpose::Erase { .. })) {
        let millis = i64::try_from(SWEEP_EVERY.as_millis()).unwrap_or(i64::MAX);
        items.push(Due { kind: DueKind::Sweep, at: now_millis.saturating_add(millis) });
    }
    items.sort_by_key(|due| (due.at, due.kind));
    items.dedup();
    items
}

#[cfg(test)]
pub(crate) fn source_test_demand(db: rtdb_store::register::Db) -> SourceDemand {
    use rtdb_source_state::{CredentialRef, MapperSpec, SourceFoldContext, SourceKindId, SourceRegister, SourceSection};

    let register = SourceRegister::default().apply_section(&SourceSection::Bind {
        kind: SourceKindId::Postgres,
        settings: vec![],
        credential: CredentialRef::new("source").unwrap(),
        decode_env: Default::default(),
        mapper: MapperSpec::mirror(vec![]),
        refusal_policy: Default::default(),
        cursor: None,
        frontier: None,
        upstream: None,
        from_start: true,
    }, SourceFoldContext { database_id: *db.0.as_bytes(), record_position: 1 }).unwrap();
    SourceDemand::from_register(&register, *db.0.as_bytes()).unwrap()
}

#[cfg(test)]
pub(crate) fn lease_test_release(db: rtdb_store::register::Db, generation: u64) -> PendingRelease {
    use rtdb_source_state::{CredentialRef, SourceKindId, UpstreamLease};

    PendingRelease {
        kind: SourceKindId::Postgres,
        credential: CredentialRef::new("source").unwrap(),
        lease: UpstreamLease::postgres_slot(*db.0.as_bytes(), generation),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_expiry_sweep_paces_the_wake_at_or_after_the_writer_due_time() {
        let set = DueSet::from_iter([DuePurpose::RowExpiry { at_micros: 10_001 }]);
        assert_eq!(due_commit(&set), [Due { kind: DueKind::RowExpiry, at: 11 }]);
        assert_eq!(DueKind::RowExpiry.as_str(), "row_expiry");
        assert!(crate::decide::owed_after_move(DueKind::RowExpiry));
    }

    #[test]
    fn an_open_erase_owes_its_job_now_and_a_sampled_sweep_a_week_on() {
        let sweep_at = 100 + i64::try_from(SWEEP_EVERY.as_millis()).unwrap();
        let set = DueSet::from_iter([DuePurpose::Erase { due_at_micros: None }]);
        assert_eq!(due(&set, 100), [Due { kind: DueKind::Erasure, at: 0 }, Due { kind: DueKind::Sweep, at: sweep_at }]);
        assert!(due(&DueSet::empty(), 100).is_empty(), "nothing owed arms nothing");
    }

    #[test]
    fn a_running_source_owes_no_timer_beside_collection_for_a_moved_root_and_pins() {
        let set = DueSet::from_iter([
            DuePurpose::Collect { due_at_micros: None },
            DuePurpose::PinExpiry { at_micros: 100_000 },
        ]);
        assert_eq!(due(&set, 50), [
            Due { kind: DueKind::Collect, at: 0 },
            Due { kind: DueKind::Collect, at: 100 },
        ]);
    }
}
