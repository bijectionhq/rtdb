//! The maintenance passes that run for a database here, so that none is begun beside another of its kind.
//!
//! A second pass over the catalog would cancel the jobs of the first ([`crate::seat::Seat::bind_maintenance`]).

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use bijection_effects::Tick;
use parking_lot::Mutex;
use crate::maintenance::{due_queue::DueKind, due_runner::{MaintenanceWork, limits::STOPPED_AFTER}};
use rtdb_store::register::Db;
use rtdb_value::error::Anomaly;

use super::pass_step::{Begins, Last, begins};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod asked_passes_step;
use asked_passes_step::{Asked, AskedBy, Slot};

/// How long an asker waits for the end of a pass. It is well below the time that the asker gives its whole question
/// ([`super::seat_watch_types::TAKEOVER_WITHIN`]), so that the answer still arrives.
pub(super) const PASS_ANSWERED_WITHIN: Duration = Duration::from_secs(15);

const _: () = assert!(asked_passes_step::answers_in_time(PASS_ANSWERED_WITHIN.as_secs(), super::seat_watch_types::TAKEOVER_WITHIN.as_secs()));

fn asked(work: &MaintenanceWork) -> Asked {
    match work {
        MaintenanceWork::Pass => Asked::Pass,
        MaintenanceWork::ActivateIndex(_) => Asked::ActivateIndex,
        MaintenanceWork::FinishErase => Asked::FinishErase,
        MaintenanceWork::ReplaceDamagedRoot { .. } => Asked::DamagedRoot,
        MaintenanceWork::PruneHistory => Asked::PruneHistory,
        MaintenanceWork::SettleHoldLease => Asked::HoldLease,
        MaintenanceWork::RowExpiry => Asked::RowExpiry,
    }
}

fn key_of(db: Db, work: &MaintenanceWork) -> Key { (db, asked_passes_step::slot_of(asked(work))) }

/// The kind of the due that asks for `work`.
pub(super) fn due_kind(work: &MaintenanceWork) -> DueKind {
    match asked_passes_step::asker_of(asked(work)) {
        AskedBy::Maintenance => DueKind::Maintenance,
        AskedBy::IndexActivation => DueKind::IndexActivation,
        AskedBy::FinishErase => DueKind::FinishErase,
        AskedBy::Collect => DueKind::Collect,
        AskedBy::Awake => DueKind::Awake,
        AskedBy::RowExpiry => DueKind::RowExpiry,
    }
}

type Key = (Db, Slot);

enum Pass {
    Running,
    /// It failed after its asker had left, and nobody has been told.
    Failed { work: MaintenanceWork, error: Anomaly, at: Tick },
}

impl Pass {
    fn is_running(&self) -> bool { matches!(self, Self::Running) }

    /// How long ago it failed, in nanoseconds. A pass that runs has no such age.
    fn failure_age(&self, now: Tick) -> Option<u128> {
        match self {
            Self::Running => None,
            Self::Failed { at, .. } => Some(now.saturating_duration_since(*at).as_nanos()),
        }
    }

    /// Whether it failed at `work`, or at other work of its kind. A pass that runs has not failed.
    fn failed_same(&self, work: &MaintenanceWork) -> Option<bool> {
        match self {
            Self::Running => None,
            Self::Failed { work: failed, .. } => Some(failed == work),
        }
    }

    fn last(&self, work: &MaintenanceWork) -> Last {
        match self.failed_same(work) {
            None => Last::Running,
            Some(same) => Last::Failed { same },
        }
    }
}

#[derive(Default)]
pub(super) struct AskedPasses(Mutex<BTreeMap<Key, Pass>>);

pub(super) enum Begun {
    /// This one runs now, and no other of its kind until the value is dropped.
    Pass(RunningPass),
    /// Another one runs.
    Running,
    /// The last one for the same work failed unheard. This one has not begun.
    Failed(Anomaly),
}

impl AskedPasses {
    /// Begins a pass for `work`. Only a failure is handed on: an earlier success says nothing about what is owed now.
    pub(super) fn begin(self: &Arc<Self>, db: Db, work: &MaintenanceWork, now: Tick) -> Begun {
        let key = key_of(db, work);
        let mut passes = self.0.lock();
        passes.retain(|_, pass| asked_passes_step::stays(pass.failure_age(now), STOPPED_AFTER.as_nanos()));
        match begins(passes.get(&key).map(|pass| pass.last(work))) {
            Begins::Waits => return Begun::Running,
            Begins::Tells => if let Some(Pass::Failed { error, .. }) = passes.remove(&key) { return Begun::Failed(error); },
            Begins::Pass => {}
        }
        passes.insert(key, Pass::Running);
        Begun::Pass(RunningPass { passes: Arc::clone(self), key, failed: None })
    }

    /// Begins a local catalog pass if none is already running for `db`. Preserves any unheard failure
    /// from an earlier peer-asked pass so the due runner still observes it.
    pub(super) fn try_begin_local(self: &Arc<Self>, db: Db) -> Option<RunningPass> {
        let key = (db, Slot::Jobs);
        let mut passes = self.0.lock();
        if !asked_passes_step::admits_local(passes.get(&key).map(Pass::is_running)) {
            return None;
        }
        let prior_failed = passes.insert(key, Pass::Running);
        Some(RunningPass { passes: Arc::clone(self), key, failed: prior_failed })
    }

    /// The asker heard how its pass for `work` ended.
    pub(super) fn told(&self, db: Db, work: &MaintenanceWork) {
        let key = key_of(db, work);
        let mut passes = self.0.lock();
        let same = passes.get(&key).and_then(|pass| pass.failed_same(work));
        if asked_passes_step::was_heard(same) { passes.remove(&key); }
    }
}

#[must_use = "the pass ends when this is dropped"]
pub(super) struct RunningPass {
    passes: Arc<AskedPasses>,
    key: Key,
    failed: Option<Pass>,
}

impl RunningPass {
    /// Ends the pass as failed, for an asker that may have left.
    pub(super) fn failed(mut self, work: MaintenanceWork, error: Anomaly, at: Tick) {
        self.failed = Some(Pass::Failed { work, error, at });
    }
}

impl Drop for RunningPass {
    fn drop(&mut self) {
        let mut passes = self.passes.0.lock();
        match self.failed.take() {
            Some(failed) => { passes.insert(self.key, failed); }
            None => { passes.remove(&self.key); }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_second_pass_waits_for_the_first_and_a_failure_is_told_once() {
        let passes = Arc::new(AskedPasses::default());
        let (db, other) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)));
        let now = rtdb_effects::system::monotonic().now();
        let Begun::Pass(first) = passes.begin(db, &MaintenanceWork::Pass, now) else { panic!("nothing runs yet") };
        assert!(matches!(passes.begin(db, &MaintenanceWork::Pass, now), Begun::Running));
        assert!(matches!(passes.begin(db, &MaintenanceWork::FinishErase, now), Begun::Pass(_)), "it cancels no jobs");
        assert!(matches!(passes.begin(other, &MaintenanceWork::Pass, now), Begun::Pass(_)));

        let error = || Anomaly::from_code(rtdb_cell_registers::errors::DUE_STOPPED, "stopped");
        first.failed(MaintenanceWork::Pass, error(), now);
        assert!(matches!(passes.begin(db, &MaintenanceWork::Pass, now), Begun::Failed(_)));
        let Begun::Pass(second) = passes.begin(db, &MaintenanceWork::Pass, now) else { panic!("the failure was told") };
        second.failed(MaintenanceWork::Pass, error(), now);
        passes.told(db, &MaintenanceWork::Pass);
        let Begun::Pass(third) = passes.begin(db, &MaintenanceWork::Pass, now) else { panic!("the asker had heard it") };
        third.failed(MaintenanceWork::Pass, error(), now);
        assert!(matches!(passes.begin(db, &MaintenanceWork::Pass, now + STOPPED_AFTER), Begun::Pass(_)), "it is too old to tell");
        assert!(passes.0.lock().is_empty());
    }

    #[test]
    fn local_backlog_pass_waits_for_running_pass_and_preserves_unheard_failure() {
        let passes = Arc::new(AskedPasses::default());
        let db = Db(uuid::Uuid::from_u128(9));
        let now = rtdb_effects::system::monotonic().now();
        let Begun::Pass(running) = passes.begin(db, &MaintenanceWork::Pass, now) else { panic!("starts") };
        assert!(passes.try_begin_local(db).is_none());
        let error = Anomaly::from_code(rtdb_cell_registers::errors::DUE_STOPPED, "stopped");
        running.failed(MaintenanceWork::Pass, error, now);
        {
            let local = passes.try_begin_local(db).expect("local backlog pass runs while idle");
            assert!(passes.try_begin_local(db).is_none());
            drop(local);
        }
        assert!(matches!(passes.begin(db, &MaintenanceWork::Pass, now), Begun::Failed(_)));
    }
}
