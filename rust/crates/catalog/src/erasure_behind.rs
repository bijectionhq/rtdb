//! The standing of one database's physical removal against its deadlines (SHARD-v2 §5.1 K11, X20).
//!
//! The removal job projects, from the rewrites it still owes, when each will finish. While every projected finish is within its
//! deadline the database is [`ErasureStage::OnTrack`]. The first evaluation that projects a finish past a deadline moves it to
//! [`ErasureStage::Reprioritized`]: the job alerts `erasure-behind` and runs its rewrites earliest deadline first ahead of every
//! other job. Only an evaluation made under that reprioritization, which still projects a finish past a deadline, moves it to
//! [`ErasureStage::Throttled`]: the database's writes (never its erases) are refused Busy `erasure-behind` until an evaluation
//! projects every finish inside its deadline again. What a pass could not read is not in that projection. So a throttle that ends
//! with a table unread goes back to [`ErasureStage::Reprioritized`], and the writes to that table alone stay refused until a pass
//! reads it.
//!
//! One [`ErasureBehind`] belongs to one database, and with one database per shard (SHARD-v2) that is one shard database: the throttle is
//! per shard database, narrower than per logical database, so only the shard that is behind its deadlines refuses its writes and a throttle
//! never reaches a sibling shard, its pool or its cell. Every evaluation is judged on keeper-witnessed time through the effects port, never
//! on a wall clock.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use parking_lot::Mutex;
use rtdb_value::id::TableRef;
use uuid::Uuid;

pub use crate::erasure_stage_step::ErasureStage;
use crate::erasure_stage_step::{refused_alone, stage_after};

/// The verdict of one evaluation, which the removal job acts on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErasureStep {
    /// The stage did not change.
    Held(ErasureStage),
    /// The database fell behind its deadlines: the job raises its `erasure-behind` alert and reprioritizes.
    Alerted,
    /// Reprioritization failed: writes are refused from here.
    Throttled,
    /// What could be read is inside the deadlines again and some table could not be read: only writes to a table that was unread
    /// when the throttle ended stay refused.
    Eased,
    /// The projection is inside the deadlines again: reprioritization and any throttle end.
    Recovered,
}

/// One database's standing, written by its removal job and read by its writers' admission.
#[derive(Debug, Default)]
pub struct ErasureBehind(Mutex<Standing>);

#[derive(Debug)]
struct Standing {
    stage: ErasureStage,
    /// The unread tables that go on refusing writes since a throttle ended. Empty at every stage but
    /// [`ErasureStage::Reprioritized`].
    refused: BTreeSet<TableRef>,
}

impl Default for Standing {
    fn default() -> Self { Self { stage: ErasureStage::OnTrack, refused: BTreeSet::new() } }
}

impl ErasureBehind {
    pub fn stage(&self) -> ErasureStage { self.0.lock().stage }

    /// Whether the job runs its rewrites ahead of every other job, earliest deadline first.
    pub fn reprioritized(&self) -> bool { self.stage() != ErasureStage::OnTrack }

    /// Whether every write of the database is refused.
    pub fn throttled(&self) -> bool { self.stage() == ErasureStage::Throttled }

    /// The tables whose writes are refused while those to the others are taken.
    pub fn refused_alone(&self) -> BTreeSet<TableRef> { self.0.lock().refused.clone() }

    /// The first of `tables` whose writes alone are refused.
    pub(crate) fn refuses<'a>(&self, tables: &[&'a TableRef]) -> Option<&'a TableRef> {
        let standing = self.0.lock();
        tables.iter().find(|table| standing.refused.contains(**table)).copied()
    }

    /// One evaluation of the removal job's projection: `in_time` says whether every rewrite that it still owes, of the files that
    /// could be read, is projected to finish inside its deadline, and `unread` names the tables that could not be read whole.
    pub fn evaluate(&self, in_time: bool, unread: &BTreeSet<TableRef>) -> ErasureStep {
        let mut standing = self.0.lock();
        let before = standing.stage;
        let after = stage_after(before, in_time, unread.is_empty());
        // A table that is not in `unread` is never refused alone.
        let refused = unread.iter()
            .filter(|table| refused_alone(before, after, standing.refused.contains(*table), true)).cloned().collect();
        *standing = Standing { stage: after, refused };
        match (before, after) {
            (before, after) if before == after => ErasureStep::Held(after),
            (_, ErasureStage::OnTrack) => ErasureStep::Recovered,
            (_, ErasureStage::Throttled) => ErasureStep::Throttled,
            (ErasureStage::OnTrack, ErasureStage::Reprioritized) => ErasureStep::Alerted,
            (_, ErasureStage::Reprioritized) => ErasureStep::Eased,
        }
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

    impl ErasureBehind {
        /// An evaluation that read every table.
        fn whole(&self, in_time: bool) -> ErasureStep { self.evaluate(in_time, &BTreeSet::new()) }
    }

    /// Unrun.
    #[test]
    fn a_table_that_cannot_be_read_refuses_its_own_writes_and_no_others() {
        let table = |name: &str| TableRef { schema: "public".into(), table: name.into() };
        let (lost, other, late) = (table("lost"), table("other"), table("late"));
        let unread = BTreeSet::from([lost.clone()]);
        let behind = ErasureBehind::default();
        assert_eq!(behind.evaluate(true, &unread), ErasureStep::Held(ErasureStage::OnTrack));
        behind.evaluate(false, &unread);
        assert_eq!(behind.evaluate(false, &unread), ErasureStep::Throttled);
        assert!(behind.refused_alone().is_empty(), "every write is refused");
        assert_eq!(behind.evaluate(true, &unread), ErasureStep::Eased);
        assert!(!behind.throttled());
        assert_eq!((behind.refuses(&[&other]), behind.refuses(&[&other, &lost])), (None, Some(&lost)));

        let two = BTreeSet::from([lost.clone(), late.clone()]);
        assert_eq!(behind.evaluate(true, &two), ErasureStep::Held(ErasureStage::Reprioritized));
        assert_eq!(behind.refused_alone(), unread, "a table that became unreadable under no throttle takes writes");
        assert_eq!(behind.evaluate(true, &BTreeSet::from([late])), ErasureStep::Held(ErasureStage::Reprioritized));
        assert_eq!(behind.refuses(&[&lost]), None, "it was read again");
        assert_eq!(behind.whole(true), ErasureStep::Recovered);
    }

    #[test]
    fn a_database_behind_for_the_first_time_is_reprioritized_never_throttled() {
        let behind = ErasureBehind::default();
        assert_eq!(behind.whole(false), ErasureStep::Alerted);
        assert!(behind.reprioritized());
        assert!(!behind.throttled(), "reprioritization comes first and admits writes");
    }

    #[test]
    fn the_throttle_engages_only_when_reprioritization_left_the_projection_past_a_deadline() {
        let behind = ErasureBehind::default();
        assert_eq!(behind.whole(true), ErasureStep::Held(ErasureStage::OnTrack));
        assert_eq!(behind.whole(false), ErasureStep::Alerted);
        assert_eq!(behind.whole(false), ErasureStep::Throttled);
        assert!(behind.throttled());
        assert_eq!(behind.whole(false), ErasureStep::Held(ErasureStage::Throttled));
    }

    #[test]
    fn reprioritization_that_brings_the_projection_inside_its_deadlines_never_throttles() {
        let behind = ErasureBehind::default();
        assert_eq!(behind.whole(false), ErasureStep::Alerted);
        assert_eq!(behind.whole(true), ErasureStep::Recovered);
        assert_eq!(behind.stage(), ErasureStage::OnTrack);
        assert_eq!(behind.whole(false), ErasureStep::Alerted, "a later lag starts again from reprioritization");
    }

    #[test]
    fn the_throttle_releases_once_the_projection_is_inside_its_deadlines() {
        let behind = ErasureBehind::default();
        behind.whole(false);
        behind.whole(false);
        assert!(behind.throttled());
        assert_eq!(behind.whole(true), ErasureStep::Recovered);
        assert!(!behind.throttled());
        assert!(!behind.reprioritized());
    }

    #[test]
    fn a_throttle_on_one_database_never_reaches_a_sibling() {
        let registry = ErasureBehindRegistry::default();
        let (behind, sibling) = (Uuid::from_u128(1), Uuid::from_u128(2));
        registry.of(behind).whole(false);
        registry.of(behind).whole(false);
        assert!(registry.of(behind).throttled());
        assert_eq!(registry.of(sibling).stage(), ErasureStage::OnTrack);
        assert!(Arc::ptr_eq(&registry.of(behind), &registry.of(behind)), "a database has one standing");
        assert!(!Arc::ptr_eq(&registry.of(behind), &registry.of(sibling)));
    }
}
