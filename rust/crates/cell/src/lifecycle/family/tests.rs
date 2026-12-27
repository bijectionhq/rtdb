use std::collections::BTreeMap;

use async_trait::async_trait;
use rtdb_cell_registers::{
    records::{DropCounters, DropBasis, DropOrigin, DropCoverage, DropStatement},
    standing::Standing,
};
use rtdb_store::register::RegisterStore;
use rtdb_value::error::{BusyKind, Kind};
use uuid::Uuid;

use super::*;
use crate::lifecycle::{desk::{ForksView, HeadView, SealedView}, fork_list_step::ForkGrowth};

/// A pool that keeps its databases in memory. Each names its parent and its state.
#[derive(Default)]
struct Tree {
    members: parking_lot::Mutex<BTreeMap<Db, (Db, ForkState)>>,
    dropped: parking_lot::Mutex<Vec<(Db, DropRecord)>>,
    /// The members whose drop is refused.
    stuck: parking_lot::Mutex<BTreeSet<Db>>,
}

impl Tree {
    fn of(members: &[(u128, u128, ForkState)]) -> Self {
        Self {
            members: parking_lot::Mutex::new(members.iter().map(|(child, parent, state)| (db(*child), (db(*parent), *state))).collect()),
            ..Self::default()
        }
    }

    fn ended(&self) -> Vec<Db> { self.dropped.lock().iter().map(|(db, _)| *db).collect() }
}

#[async_trait]
impl ActDispatcher for Tree {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _: &DispatchBudget) -> Result<LifecycleOutcome> {
        assert_eq!(pool, &Pool::new("p"));
        let LifecycleAct::Drop { db, record, scope: DropScope::Ordinary, lost: None, .. } = act else { panic!("unexpected act {act:?}") };
        if self.stuck.lock().contains(&db) { return Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "not now")); }
        self.members.lock().get_mut(&db).expect("only a member is dropped").1 = ForkState::Ended;
        self.dropped.lock().push((db, record.clone()));
        Ok(LifecycleOutcome::Dropped { database: db, end_position: 1, record })
    }

    /// One fork a page, so that every list has a cursor.
    async fn read(&self, _: &Pool, read: LifecycleRead, _: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        let LifecycleRead::Forks { db: parent, after } = read else { panic!("unexpected read {read:?}") };
        let mut forks: Vec<_> = self.members.lock().iter().filter(|(child, (of, _))| *of == parent && Some(**child) > after)
            .map(|(child, (_, state))| ForkEntry { child: *child, birth: None, state: *state }).collect();
        let next = (forks.len() > 1).then(|| forks[0].child);
        forks.truncate(1);
        let head = SealedView::of(HeadView {
            version: 1, position: rtdb_value::coord::Lsn(1), time_micros: None, writer_epoch: 1, standing: Standing::default(),
        }, None)?;
        Ok(LifecycleReadAnswer::Forks(Some(ForksView { head, growth: ForkGrowth::Never, forks, next })))
    }

    async fn arm_birth(&self, _: &Pool, _: Db, _: &DispatchBudget) -> Result<()> { unreachable!() }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { unreachable!() }
}

fn db(id: u128) -> Db { Db(Uuid::from_u128(id)) }

fn root_drop(cascade_forks: bool) -> DropRecord {
    DropRecord {
        admitted_at_micros: Some(1), unreadable_by_micros: 90, counters: DropCounters::ordered(false),
        origin: DropOrigin { caller_label: b"owner".to_vec(), scope_epoch: Some(3), cascade_forks, ..DropOrigin::default() },
        basis: DropBasis::Ordered(DropStatement { dropped: db(1), listed: db(1), restore: None, coverage: DropCoverage::TargetOnly }),
    }
}

async fn end(tree: &Tree, dropped: &DropRecord) -> Result<()> {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let budget = DispatchBudget::standard(rtdb_effects::system::effects().monotonic());
    Families { cell: &Cell::new("c"), pool: &Pool::new("p"), records: &records, acts: tree }.end(db(1), dropped, &budget).await
}

async fn require_here(tree: &Tree) -> Result<()> {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let budget = DispatchBudget::standard(rtdb_effects::system::effects().monotonic());
    Families { cell: &Cell::new("c"), pool: &Pool::new("p"), records: &records, acts: tree }.require_here(db(1), &budget).await
}

#[tokio::test]
async fn a_cascade_ends_every_descendant_after_its_parent_and_under_the_decision_of_the_root() {
    let tree = Tree::of(&[
        (2, 1, ForkState::Living), (3, 1, ForkState::Ended), (4, 1, ForkState::BirthUnderWay), (5, 1, ForkState::Lost { successor: db(8) }),
        (6, 2, ForkState::Living), (7, 3, ForkState::Living), (8, 5, ForkState::Living),
    ]);
    let root = root_drop(true);

    end(&tree, &root).await.unwrap();

    assert_eq!(tree.ended(), [2, 6, 7, 8].map(db), "the forks of an ended and of a lost fork end too");
    for (_, record) in tree.dropped.lock().iter() {
        assert_eq!(Some(record), root.of_descendant(db(1)).as_ref());
        assert_eq!((record.unreadable_by_micros, record.origin.scope_epoch, record.counters.abandoned), (90, None, true));
        assert!(!record.origin.cascade_forks, "only the root decides about a tree");
    }
    end(&tree, &root).await.unwrap();
    assert_eq!(tree.ended().len(), 4, "a repeat drops nobody again");
}

#[tokio::test]
async fn a_drop_without_the_cascade_ends_no_fork() {
    let tree = Tree::of(&[(2, 1, ForkState::Living)]);

    end(&tree, &root_drop(false)).await.unwrap();

    assert!(tree.ended().is_empty());
}

#[tokio::test]
async fn a_member_that_does_not_end_now_holds_back_the_answer_and_nobody_else() {
    let tree = Tree::of(&[(2, 1, ForkState::Living), (3, 1, ForkState::Living), (4, 2, ForkState::Living)]);
    tree.stuck.lock().insert(db(2));

    assert!(end(&tree, &root_drop(true)).await.unwrap_err().is(&Kind::Busy(BusyKind::Busy)));
    assert_eq!(tree.ended(), [db(3)], "a living parent can still bear forks, so its own wait for it");

    tree.stuck.lock().clear();
    end(&tree, &root_drop(true)).await.unwrap();
    assert_eq!(tree.ended(), [3, 2, 4].map(db));
}

#[tokio::test]
async fn a_tree_with_a_member_of_another_pool_is_refused_before_anything_ends() {
    let tree = Tree::of(&[(2, 1, ForkState::Living), (3, 2, ForkState::Unread)]);

    let refused = require_here(&tree).await.unwrap_err();

    assert_eq!(refused.code, rtdb_cell_registers::errors::FAMILY_ELSEWHERE);
    assert!(tree.ended().is_empty());
    assert_eq!(end(&tree, &root_drop(true)).await.unwrap_err().code, rtdb_cell_registers::errors::FAMILY_ELSEWHERE,
        "a member that moved after the decision keeps the drop open");
    tree.members.lock().remove(&db(3));
    require_here(&tree).await.unwrap();
}
