//! The end of a whole fork tree under one decision.
//!
//! The Drop of a root says in its record whether it also ends every database that descends from the root
//! ([`DropOrigin::cascade_forks`](rtdb_cell_registers::records::DropOrigin::cascade_forks)). Its End selects that record with one
//! write, so the decision about the tree is made or not made, never in part. What follows only carries it out: each descendant
//! is dropped under the record of the root, and an end that stands is passed over. So everybody who finds the decision can
//! finish it. The caller's repeat does, and so does the timer that disposes of the root, which cannot free the root before its
//! descendants went.
//!
//! A database is dropped before its forks are listed, and a dropped database admits no fork. So no fork escapes the walk.

use std::collections::{BTreeSet, VecDeque};

use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_registers::{name::DatabaseName, records::{ControlRecords, DropRecord, LifecycleOutcome}};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use super::desk::{ActDispatcher, DropScope, ForkEntry, ForkState, LifecycleAct, LifecycleDesk, LifecycleRead, LifecycleReadAnswer};

/// The fork trees of one pool, as its nodes answer for them.
pub(crate) struct Families<'a> {
    pub(crate) cell: &'a Cell,
    pub(crate) pool: &'a Pool,
    pub(crate) records: &'a ControlRecords,
    pub(crate) acts: &'a dyn ActDispatcher,
}

impl Families<'_> {
    /// Ends every descendant of `root` that `dropped`, the drop of `root`, decided about. It does nothing for a drop that
    /// decided about `root` alone.
    ///
    /// One descendant that cannot be ended now keeps nobody else alive: the walk goes on, and the first refusal is answered.
    pub(crate) async fn end(&self, root: Db, dropped: &DropRecord, budget: &DispatchBudget) -> Result<()> {
        let Some(record) = dropped.of_descendant(root) else { return Ok(()) };
        let mut walk = Walk::from(root);
        let mut refused = None;
        while let Some(parent) = walk.next() {
            let forks = match self.forks(parent, budget).await {
                Ok(forks) => forks,
                Err(error) => { refused.get_or_insert(error); continue; }
            };
            for ForkEntry { child, state, .. } in forks {
                let ended = match state {
                    // Its parent ended, so no head is published under the attempt any more, and its own timer clears it.
                    ForkState::BirthUnderWay => continue,
                    ForkState::Ended | ForkState::Lost { .. } => Ok(()),
                    ForkState::Living => self.drop_member(child, &record, budget).await,
                    ForkState::Unread => Err(elsewhere(root, child)),
                };
                match ended {
                    Ok(()) => walk.add(child),
                    Err(error) => { refused.get_or_insert(error); }
                }
            }
        }
        refused.map_or(Ok(()), Err)
    }

    /// Refuses a drop of the whole tree of `root` while this pool cannot answer for one of its members.
    pub(crate) async fn require_here(&self, root: Db, budget: &DispatchBudget) -> Result<()> {
        let mut walk = Walk::from(root);
        while let Some(parent) = walk.next() {
            for ForkEntry { child, state, .. } in self.forks(parent, budget).await? {
                match state {
                    ForkState::BirthUnderWay => {}
                    ForkState::Living | ForkState::Ended | ForkState::Lost { .. } => walk.add(child),
                    ForkState::Unread => return Err(elsewhere(root, child)),
                }
            }
        }
        Ok(())
    }

    async fn drop_member(&self, db: Db, record: &DropRecord, budget: &DispatchBudget) -> Result<()> {
        let bound = self.records.binding(self.cell, db).await?.and_then(|binding| binding.birth.name);
        let name = DatabaseName::parse(&bound.unwrap_or_else(|| db.to_string()))?;
        let act = LifecycleAct::Drop { name, db, record: record.clone(), scope: DropScope::Ordinary, lost: None };
        match self.acts.dispatch(self.pool, act, budget).await? {
            LifecycleOutcome::Dropped { .. } => Ok(()),
            _ => Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "A node answered the drop of a fork with something else")),
        }
    }

    /// Every database that was born of `parent`, or may still be.
    async fn forks(&self, parent: Db, budget: &DispatchBudget) -> Result<Vec<ForkEntry>> {
        let (mut forks, mut after) = (Vec::new(), None);
        loop {
            match self.acts.read(self.pool, LifecycleRead::Forks { db: parent, after }, budget).await? {
                LifecycleReadAnswer::Forks(Some(page)) => {
                    forks.extend(page.forks);
                    if page.next.is_none() { return Ok(forks); }
                    after = page.next;
                }
                LifecycleReadAnswer::Forks(None) => return Err(Anomaly::from_code(
                    rtdb_cell_registers::errors::DATABASE_UNDER_WAY, format!("{parent} has no head whose forks could be listed"),
                )),
                _ => return Err(Anomaly::from_code(
                    rtdb_cell_registers::errors::READ_ANSWER, "A node answered a lifecycle read with something else",
                )),
            }
        }
    }
}

/// The members of a tree, a parent before its forks and each one once.
struct Walk {
    seen: BTreeSet<Db>,
    ahead: VecDeque<Db>,
}

impl Walk {
    fn from(root: Db) -> Self { Self { seen: BTreeSet::from([root]), ahead: VecDeque::from([root]) } }

    fn add(&mut self, member: Db) {
        if self.seen.insert(member) { self.ahead.push_back(member); }
    }

    fn next(&mut self) -> Option<Db> { self.ahead.pop_front() }
}

impl LifecycleDesk {
    /// Refuses a drop of `root` with its forks unless `pool` answers for every one of them. Nothing is decided yet, so the
    /// caller can still resume `root`.
    pub async fn require_family_here(&self, pool: &Pool, root: Db) -> Result<()> {
        self.families(pool).require_here(root, &DispatchBudget::standard(self.monotonic())).await
    }

    /// Carries out what `dropped`, the drop of `root`, decided about the forks. `Ok` says that every one of them ended.
    pub async fn end_family(&self, pool: &Pool, root: Db, dropped: &DropRecord) -> Result<()> {
        self.families(pool).end(root, dropped, &DispatchBudget::standard(self.monotonic())).await
    }

    fn families<'a>(&'a self, pool: &'a Pool) -> Families<'a> {
        Families { cell: self.cell(), pool, records: self.records(), acts: self.dispatcher() }
    }
}

fn elsewhere(root: Db, member: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::FAMILY_ELSEWHERE, format!(
        "{member} descends from {root}, and this pool cannot tell whether it lives. If another pool serves it, move it here or drop \
         it there, and repeat the drop"
    ))
}

/// The answer to an order for the whole tree of `root` when an earlier drop ended `root` alone.
pub fn dropped_alone(root: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::DROPPED_ALONE, format!(
        "{root} was already dropped without its forks, and its drop is not decided again. Drop each fork that is left"
    ))
}

#[cfg(test)]
mod tests;
