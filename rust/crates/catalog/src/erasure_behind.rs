//! The standing of one database's physical removal against its deadlines (SHARD-v2 §5.1 K11, X20).
//!
//! The removal job projects, from the rewrites it still owes, when each will finish. While every projected finish is within its
//! deadline the database is [`ErasureStage::OnTrack`]. The first evaluation that projects a finish past a deadline moves it to
//! [`ErasureStage::Reprioritized`]: the job alerts `erasure-behind` and runs its rewrites earliest deadline first ahead of every
//! other job. Only an evaluation made under that reprioritization, which still projects a finish past a deadline, moves it to
//! [`ErasureStage::Throttled`]: the database's writes (never its erases) are refused Busy `erasure-behind` until an evaluation
//! projects every finish inside its deadline again. A pass that could not read every table makes no such evaluation, so a table that
//! stays unreadable keeps a throttle that already stands.
//!
//! One [`ErasureBehind`] belongs to one database, and with one database per shard (SHARD-v2) that is one shard database: the throttle is
//! per shard database, narrower than per logical database, so only the shard that is behind its deadlines refuses its writes and a throttle
//! never reaches a sibling shard, its pool or its cell. Every evaluation is judged on keeper-witnessed time through the effects port, never
//! on a wall clock.

use std::{collections::BTreeMap, sync::Arc};

use parking_lot::Mutex;
use uuid::Uuid;

/// How far the removal job has gone to meet a database's deadlines.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ErasureStage {
    /// Every projected finish is inside its deadline.
    #[default]
    OnTrack,
    /// A projected finish was past its deadline: the job alerts and runs its rewrites ahead of every other job, earliest
    /// deadline first. Writes are admitted.
    Reprioritized,
    /// Reprioritization did not bring the projection inside the deadlines: the database's writes are refused.
    Throttled,
}

/// The verdict of one evaluation, which the removal job acts on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErasureStep {
    /// The stage did not change.
    Held(ErasureStage),
    /// The database fell behind its deadlines: the job raises its `erasure-behind` alert and reprioritizes.
    Alerted,
    /// Reprioritization failed: writes are refused from here.
    Throttled,
    /// The projection is inside the deadlines again: reprioritization and any throttle end.
    Recovered,
}

/// One database's standing, written by its removal job and read by its writers' admission.
#[derive(Debug, Default)]
pub struct ErasureBehind {
    stage: Mutex<ErasureStage>,
}

impl ErasureBehind {
    pub fn stage(&self) -> ErasureStage { *self.stage.lock() }

    /// Whether the job runs its rewrites ahead of every other job, earliest deadline first.
    pub fn reprioritized(&self) -> bool { self.stage() != ErasureStage::OnTrack }

    /// Whether the database's writes are refused.
    pub fn throttled(&self) -> bool { self.stage() == ErasureStage::Throttled }

    /// One evaluation of the removal job's projection: `within` says whether every rewrite it still owes is projected to finish
    /// inside its deadline. The throttle is reachable only from [`ErasureStage::Reprioritized`], so an evaluation that finds
    /// the database behind for the first time alerts and reprioritizes, and never throttles.
    pub fn evaluate(&self, within: bool) -> ErasureStep {
        let mut stage = self.stage.lock();
        let (next, step) = match (*stage, within) {
            (ErasureStage::OnTrack, true) => (ErasureStage::OnTrack, ErasureStep::Held(ErasureStage::OnTrack)),
            (ErasureStage::OnTrack, false) => (ErasureStage::Reprioritized, ErasureStep::Alerted),
            (ErasureStage::Reprioritized, false) => (ErasureStage::Throttled, ErasureStep::Throttled),
            (ErasureStage::Throttled, false) => (ErasureStage::Throttled, ErasureStep::Held(ErasureStage::Throttled)),
            (ErasureStage::Reprioritized | ErasureStage::Throttled, true) => (ErasureStage::OnTrack, ErasureStep::Recovered),
        };
        *stage = next;
        step
    }
}

/// Every database's [`ErasureBehind`] on a node, by database id, shared by the removal job that writes it and the writers that
/// read it. A database no job has evaluated is on track.
#[derive(Debug, Default)]
pub struct ErasureBehindRegistry {
    databases: Mutex<BTreeMap<Uuid, Arc<ErasureBehind>>>,
}

impl ErasureBehindRegistry {
    /// The standing of `database`, created on track at first ask.
    pub fn of(&self, database: Uuid) -> Arc<ErasureBehind> {
        Arc::clone(self.databases.lock().entry(database).or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_database_behind_for_the_first_time_is_reprioritized_never_throttled() {
        let behind = ErasureBehind::default();
        assert_eq!(behind.evaluate(false), ErasureStep::Alerted);
        assert!(behind.reprioritized());
        assert!(!behind.throttled(), "reprioritization comes first and admits writes");
    }

    #[test]
    fn the_throttle_engages_only_when_reprioritization_left_the_projection_past_a_deadline() {
        let behind = ErasureBehind::default();
        assert_eq!(behind.evaluate(true), ErasureStep::Held(ErasureStage::OnTrack));
        assert_eq!(behind.evaluate(false), ErasureStep::Alerted);
        assert_eq!(behind.evaluate(false), ErasureStep::Throttled);
        assert!(behind.throttled());
        assert_eq!(behind.evaluate(false), ErasureStep::Held(ErasureStage::Throttled));
    }

    #[test]
    fn reprioritization_that_brings_the_projection_inside_its_deadlines_never_throttles() {
        let behind = ErasureBehind::default();
        assert_eq!(behind.evaluate(false), ErasureStep::Alerted);
        assert_eq!(behind.evaluate(true), ErasureStep::Recovered);
        assert_eq!(behind.stage(), ErasureStage::OnTrack);
        assert_eq!(behind.evaluate(false), ErasureStep::Alerted, "a later lag starts again from reprioritization");
    }

    #[test]
    fn the_throttle_releases_once_the_projection_is_inside_its_deadlines() {
        let behind = ErasureBehind::default();
        behind.evaluate(false);
        behind.evaluate(false);
        assert!(behind.throttled());
        assert_eq!(behind.evaluate(true), ErasureStep::Recovered);
        assert!(!behind.throttled());
        assert!(!behind.reprioritized());
    }

    #[test]
    fn a_throttle_on_one_database_never_reaches_a_sibling() {
        let registry = ErasureBehindRegistry::default();
        let (behind, sibling) = (Uuid::from_u128(1), Uuid::from_u128(2));
        registry.of(behind).evaluate(false);
        registry.of(behind).evaluate(false);
        assert!(registry.of(behind).throttled());
        assert_eq!(registry.of(sibling).stage(), ErasureStage::OnTrack);
        assert!(Arc::ptr_eq(&registry.of(behind), &registry.of(behind)), "a database has one standing");
        assert!(!Arc::ptr_eq(&registry.of(behind), &registry.of(sibling)));
    }
}
