use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

use rtdb_plan::{Relation, RelationNode};
use rtdb_query::PreparedQuery;
use rtdb_value::error::Result;

use super::transaction_sql::PlannedStatement;
use crate::lower::dml::{Lowered, RowWrite};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mutation_plans_step;

/// Statements a resolver planned and lowered for earlier transactions, by statement text, so that one submitted again is
/// neither planned nor optimized again. A transaction reuses one only while its prepare options match and its own
/// catalog answers the planning's lookups the same, as an operation already does from one argument row to the next.
///
/// A kept plan retains no transaction's memory: only plans that retain nothing their planning reserved are kept, and
/// the cache's own scope of the resolver's budget is charged for the plan, its prepared query and its lookups.
pub(crate) struct MutationPlans {
    memory: Arc<MemoryBudget>,
    plans: std::sync::Mutex<Plans>,
}

/// A kept plan, its lookups' charge, and when it was last used.
struct Kept { planned: PlannedStatement, _lookups: Arc<MemoryReservation>, used: u64 }

#[derive(Default)]
struct Plans {
    entries: BTreeMap<Box<str>, Kept>,
    clock: u64,
}

impl Plans {
    fn tick(&mut self) -> u64 {
        self.clock = mutation_plans_step::ticked(self.clock);
        self.clock
    }

    /// Takes out the least recently used plan if one under `sql` finds no room.
    fn make_way(&mut self, sql: &str) -> Option<Kept> {
        let present = self.entries.contains_key(sql);
        if !mutation_plans_step::makes_way(self.entries.len(), MutationPlans::MAXIMUM_PLANS, present) { return None; }
        let oldest = self.entries.iter().reduce(older)?.0.clone();
        self.entries.remove(&oldest)
    }

    /// Puts a plan in and hands back those that it displaced, to be dropped outside the lock.
    fn keep(&mut self, sql: &str, mut kept: Kept) -> (Option<Kept>, Option<Kept>) {
        kept.used = self.tick();
        (self.make_way(sql), self.entries.insert(sql.into(), kept))
    }
}

fn older<'p, K>(oldest: (K, &'p Kept), next: (K, &'p Kept)) -> (K, &'p Kept) {
    if mutation_plans_step::is_older(next.1.used, oldest.1.used) { next } else { oldest }
}

impl MutationPlans {
    /// Statements longer than this are planned for their transaction alone.
    pub(crate) const MAXIMUM_SQL_BYTES: usize = 4096;
    const MAXIMUM_PLANS: usize = 256;

    pub(crate) fn new(memory: &Arc<MemoryBudget>) -> Arc<Self> {
        Arc::new(Self { memory: memory.scope(), plans: Default::default() })
    }

    fn plans(&self) -> std::sync::MutexGuard<'_, Plans> { self.plans.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }

    pub(super) fn get(&self, sql: &str) -> Option<PlannedStatement> {
        let mut plans = self.plans();
        let clock = plans.tick();
        let kept = plans.entries.get_mut(sql)?;
        kept.used = clock;
        Some(kept.planned.clone())
    }

    /// Keeps `planned`, which still holds `retained_bytes` its planning reserved, with its input prepared; the least
    /// recently used plan makes way. A plan that holds memory or literal rows, or a statement too long to key, is not kept.
    pub(super) fn remember(&self, sql: &str, planned: &PlannedStatement, retained_bytes: usize) {
        if !mutation_plans_step::is_keyable(retained_bytes, sql.len(), Self::MAXIMUM_SQL_BYTES) || !shareable(&planned.lowered) { return; }
        let Ok(kept) = self.prepared(planned) else { return; };
        let displaced = self.plans().keep(sql, kept);
        drop(displaced);
    }

    /// `planned` with its input prepared, charged to this cache. The prepared query's charge, twice its relation's bound,
    /// covers the source relation kept beside it.
    fn prepared(&self, planned: &PlannedStatement) -> Result<Kept> {
        let query = input_query(&planned.lowered, &self.memory)?;
        let lookups = self.memory.reserve(planned.lookups.retained_bytes()?)?;
        Ok(Kept { planned: PlannedStatement { query, ..planned.clone() }, _lookups: lookups, used: 0 })
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize { self.plans().entries.len() }
}

/// Whether a plan may outlive its transaction: a put, patch, delete or erase whose input carries no literal pages.
fn shareable(lowered: &Lowered) -> bool { mutation_plans_step::is_shareable(input(lowered).map(|input| literal(input))) }

/// Whether a relation holds literal pages.
fn literal(relation: &Relation) -> bool {
    matches!(relation.node(), RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. })
        || relation.children().into_iter().any(|child| literal(child))
}

/// The input of a put, patch, delete or erase.
fn input(lowered: &Lowered) -> Option<&Arc<Relation>> {
    match lowered {
        Lowered::Rows(RowWrite { input, .. }) => Some(input),
        Lowered::Assert { .. } | Lowered::Catalog(_) => None,
    }
}

/// The input of a put, patch, delete or erase, prepared for execution.
fn input_query(lowered: &Lowered, memory: &Arc<MemoryBudget>) -> Result<Option<PreparedQuery>> {
    input(lowered).map(|input| PreparedQuery::new_in(Arc::clone(input), memory)).transpose()
}
