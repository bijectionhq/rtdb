use std::{collections::BTreeMap, sync::{Arc, atomic::{AtomicU64, Ordering}}};

use parking_lot::Mutex;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{CatalogLookups, SqlNotice};
use rtdb_sql::{CachedReadSyntax, ParsedStatement};
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::logical::LogicalType,
    rtdb_budget::memory::MemoryBudget,
};

use rtdb_query::{CatalogSnapshot, PreparedQuery};
use crate::shared_plan_entries::{admit, evict_oldest, find, touch};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shared_plans_step;

use crate::shared_plan_key::{PlanLookup, SharedPlanKey};

impl SharedPlanKey {
    fn retained_bytes(&self) -> Result<usize> {
        let source = match &self.source {
            std::borrow::Cow::Owned(text) => text.capacity(),
            std::borrow::Cow::Borrowed(text) => text.len(),
        };
        let mut bytes = grown(source, self.options.default_timezone.capacity(), 1024)?;
        for path in &self.options.search_path { bytes = grown(bytes, path.capacity(), 64)?; }
        for ty in self.options.parameter_types.values() { bytes = grown(bytes, ty.retained_bytes()?, 256)?; }
        Ok(bytes)
    }
}

/// `bytes` with one more part of a retained size and the `overhead` of keeping it.
fn grown(bytes: usize, part: usize, overhead: usize) -> Result<usize> {
    shared_plans_step::grown(bytes, part, overhead).ok_or_else(size_error)
}

/// What a plan retains beside its raw expressions.
fn plan_bytes(
    key: &SharedPlanKey, lookups: &CatalogLookups, parameter_types: &BTreeMap<usize, LogicalType>, notices: &[SqlNotice],
) -> Result<usize> {
    let mut bytes = grown(key.retained_bytes()?, lookups.retained_bytes()?, 0)?;
    for ty in parameter_types.values() { bytes = grown(bytes, ty.retained_bytes()?, 256)?; }
    for notice in notices { bytes = grown(bytes, notice.message.capacity(), 64)?; }
    Ok(bytes)
}

/// A plan, what its planning read from the catalog, and what binding inferred alongside it.
pub(crate) struct SharedPlan {
    pub lookups: Arc<CatalogLookups>,
    pub query: PreparedQuery,
    pub parameter_types: BTreeMap<usize, LogicalType>,
    pub notices: Vec<SqlNotice>,
    _metadata: Arc<MemoryReservation>,
}

/// Cumulative counters and current charges for a node's read cache.
pub(crate) struct SharedPlanCacheStats {
    pub read_preparations: u64,
    pub plan_misses: u64,
    pub syntax_hits: u64,
    pub syntax_misses: u64,
    pub plan_charged_bytes: usize,
    pub syntax_retained_bytes: usize,
}

/// Read-only cached parsed SQL AST handle returned by [`SharedPlans::peek_cached_read`].
#[derive(Clone)]
pub struct CachedSqlRead(pub(crate) Arc<CachedReadSyntax>);

impl CachedSqlRead {
    pub fn source(&self) -> &str { self.0.source() }
}

struct SyntaxSlot {
    key: Arc<str>,
    value: Arc<CachedReadSyntax>,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Bounded LRU cache for immutable parsed read-query ASTs, keyed by exact SQL text.
#[derive(Default)]
struct SyntaxLru {
    slots: Vec<Option<SyntaxSlot>>,
    free: Vec<usize>,
    index: BTreeMap<Arc<str>, usize>,
    head: Option<usize>, // oldest (LRU)
    tail: Option<usize>, // newest (MRU)
}

impl SyntaxLru {
    fn len(&self) -> usize { self.index.len() }
    fn is_empty(&self) -> bool { self.index.is_empty() }

    fn contains(&self, source: &str) -> bool {
        self.index.contains_key(source)
    }

    #[allow(clippy::indexing_slicing, clippy::expect_used, reason = "The index, the links and both ends name only filled slots, and an eviction takes a slot out of all of them.")]
    fn slot(&mut self, at: usize) -> &mut SyntaxSlot { self.slots[at].as_mut().expect("a linked slot is filled") }

    #[allow(clippy::indexing_slicing, clippy::expect_used, reason = "The index, the links and both ends name only filled slots, and an eviction takes a slot out of all of them.")]
    fn vacate(&mut self, at: usize) -> SyntaxSlot { self.slots[at].take().expect("a linked slot is filled") }

    fn get(&mut self, source: &str) -> Option<Arc<CachedReadSyntax>> {
        let &slot = self.index.get(source)?;
        self.move_to_tail(slot);
        Some(Arc::clone(&self.slot(slot).value))
    }

    fn push(&mut self, value: Arc<CachedReadSyntax>, capacity: usize) {
        if self.index.contains_key(value.source()) { return; }
        if shared_plans_step::is_full(self.len(), capacity) || rtdb_buggify::buggify!("session::evict_oldest_syntax") {
            self.pop_oldest();
        }
        let key: Arc<str> = Arc::from(value.source());
        let entry = Some(SyntaxSlot { key: Arc::clone(&key), value, prev: self.tail, next: None });
        let slot = shared_plans_step::slot_for(self.free.pop(), self.slots.len());
        self.fill(slot, entry);
        self.set_next(self.tail, Some(slot));
        (self.head, self.tail) = shared_plans_step::with_slot(self.head, self.tail, slot);
        self.index.insert(key, slot);
    }

    fn fill(&mut self, at: usize, entry: Option<SyntaxSlot>) {
        match self.slots.get_mut(at) {
            Some(free) => *free = entry,
            None => self.slots.push(entry),
        }
    }

    fn set_next(&mut self, at: Option<usize>, next: Option<usize>) {
        if let Some(at) = at { self.slot(at).next = next; }
    }

    fn set_prev(&mut self, at: Option<usize>, prev: Option<usize>) {
        if let Some(at) = at { self.slot(at).prev = prev; }
    }

    fn pop_oldest(&mut self) -> Option<Arc<CachedReadSyntax>> {
        let oldest = self.head?;
        let removed = self.vacate(oldest);
        (self.head, self.tail) = shared_plans_step::without_slot(self.head, self.tail, None, removed.next);
        self.set_prev(self.head, None);
        self.index.remove(removed.key.as_ref());
        self.free.push(oldest);
        Some(removed.value)
    }

    /// Drops the oldest entry, or gives the slots back and answers false where none is left.
    fn evict(&mut self) -> bool {
        if self.pop_oldest().is_some() { return true; }
        self.clear();
        false
    }

    fn clear(&mut self) {
        self.slots.clear();
        self.free.clear();
        self.index.clear();
        self.head = None;
        self.tail = None;
    }

    fn move_to_tail(&mut self, slot: usize) {
        if shared_plans_step::is_newest(self.tail, slot) { return; }
        let (prev, next) = {
            let node = self.slot(slot);
            (node.prev, node.next)
        };
        self.set_next(prev, next);
        self.set_prev(next, prev);
        let (head, old_tail) = shared_plans_step::without_slot(self.head, self.tail, prev, next);
        self.set_next(old_tail, Some(slot));
        let node = self.slot(slot);
        node.prev = old_tail;
        node.next = None;
        (self.head, self.tail) = shared_plans_step::with_slot(head, old_tail, slot);
    }
}

/// Read plans and resolved syntax shared between a node's sessions.
/// A plan is reused for an equal key where its catalog lookups and join estimates still agree.
pub struct SharedPlans {
    memory: Arc<MemoryBudget>,
    entry_bytes: usize,
    entries: Mutex<Vec<(SharedPlanKey, Arc<SharedPlan>)>>,
    syntax_memory: Arc<MemoryBudget>,
    syntax: Mutex<SyntaxLru>,
    read_preparations: AtomicU64,
    plan_misses: AtomicU64,
    syntax_hits: AtomicU64,
    syntax_misses: AtomicU64,
}

impl SharedPlans {
    const ENTRIES: usize = 128;
    const SYNTAX_ENTRIES: usize = 256;
    const ENTRY_BYTES: usize = 512 << 10;
    const SYNTAX_ENTRY_BYTES: usize = 128 << 10;

    pub(crate) fn new(memory: &Arc<MemoryBudget>) -> Self {
        let memory = memory.scope_with_limit(shared_plans_step::cache_limit(memory.limit_bytes()));
        let (plan_limit, syntax_limit) = shared_plans_step::shares(memory.limit_bytes());
        let syntax_memory = memory.scope_with_limit(syntax_limit);
        let memory = memory.scope_with_limit(plan_limit);
        let entry_bytes = shared_plans_step::entry_limit(Self::ENTRY_BYTES, memory.limit_bytes());
        Self {
            memory, entry_bytes, entries: Mutex::new(Vec::new()),
            syntax_memory, syntax: Mutex::new(SyntaxLru::default()),
            read_preparations: AtomicU64::new(0), plan_misses: AtomicU64::new(0),
            syntax_hits: AtomicU64::new(0), syntax_misses: AtomicU64::new(0),
        }
    }

    /// Counts an initial preparation of a shareable read, including requests that miss the plan cache.
    pub(crate) fn record_read_preparation(&self) {
        self.read_preparations.fetch_add(1, Ordering::Relaxed);
    }

    /// Samples node-wide activity without retaining statement identities.
    pub(crate) fn stats(&self) -> SharedPlanCacheStats {
        SharedPlanCacheStats {
            read_preparations: self.read_preparations.load(Ordering::Relaxed),
            plan_misses: self.plan_misses.load(Ordering::Relaxed),
            syntax_hits: self.syntax_hits.load(Ordering::Relaxed),
            syntax_misses: self.syntax_misses.load(Ordering::Relaxed),
            plan_charged_bytes: self.memory.used_bytes(),
            syntax_retained_bytes: self.syntax_memory.used_bytes(),
        }
    }

    /// Speculatively looks up a cached read-query AST by exact SQL text without counting a miss,
    /// allowing protocol layers (such as pgwire) to bypass lexing/parsing on repeated SQL statements.
    pub fn peek_cached_read(&self, source: &str) -> Option<CachedSqlRead> {
        let syntax = self.syntax.lock().get(source)?;
        self.syntax_hits.fetch_add(1, Ordering::Relaxed);
        Some(CachedSqlRead(syntax))
    }

    /// Looks up resolved syntax by complete input, independent of the current binding options.
    pub(crate) fn read_syntax(&self, source: &str) -> Option<Arc<CachedReadSyntax>> {
        let Some(syntax) = self.syntax.lock().get(source) else {
            self.syntax_misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        self.syntax_hits.fetch_add(1, Ordering::Relaxed);
        Some(syntax)
    }

    /// Checks eligibility and the per-entry ceiling before extending the syntax lifetime.
    pub(crate) fn can_keep_read_syntax(&self, parsed: &ParsedStatement<'_>) -> bool {
        let limit = shared_plans_step::entry_limit(Self::SYNTAX_ENTRY_BYTES, self.syntax_memory.limit_bytes());
        shared_plans_step::may_keep(parsed.cacheable_read_bytes(), limit)
    }

    /// Admits resolved syntax, evicting the least recently used entries from the syntax budget.
    pub(crate) fn remember_read_syntax(&self, parsed: &ParsedStatement<'_>) {
        if !self.can_keep_read_syntax(parsed) { return; }
        let mut entries = self.syntax.lock();
        if entries.contains(parsed.source()) { return; }
        while !self.keeps_syntax(&mut entries, parsed) && entries.evict() {}
    }

    /// Charges the syntax to its budget and keeps it, or answers false where the budget is short.
    fn keeps_syntax(&self, entries: &mut SyntaxLru, parsed: &ParsedStatement<'_>) -> bool {
        let Some(syntax) = parsed.retain_read_syntax(&self.syntax_memory) else { return false };
        entries.push(Arc::new(syntax), Self::SYNTAX_ENTRIES);
        true
    }

    /// The budget to plan a statement in before `insert`ing it, since a plan's raw expression metadata stays charged to
    /// the budget it was parsed in.
    /// Evicts the least recently used plans until a plan of the largest admitted size fits within the cache's own limit.
    pub(crate) fn entry_budget(&self) -> Arc<MemoryBudget> {
        let mut entries = self.entries.lock();
        while shared_plans_step::lacks_room(self.memory.limit_bytes(), self.memory.used_bytes(), self.entry_bytes)
            && evict_oldest(&mut entries).is_some() {}
        self.memory.scope_with_limit(self.entry_bytes)
    }

    /// Returns a retained plan for this catalog snapshot and propagates catalog lookup errors.
    pub(crate) fn get(&self, key: &PlanLookup<'_>, catalog: &CatalogSnapshot) -> Result<Option<Arc<SharedPlan>>> {
        let Some((index, plan)) = self.held(key) else { return Ok(self.missed()) };
        if !still_holds(&plan, catalog)? || rtdb_buggify::buggify!("session::shared_plan_miss") {
            return Ok(self.missed());
        }
        promote(&mut self.entries.lock(), index, &plan);
        Ok(Some(plan))
    }

    fn held(&self, key: &PlanLookup<'_>) -> Option<(usize, Arc<SharedPlan>)> {
        let entries = self.entries.lock();
        let index = find(&entries, key)?;
        let (_, plan) = entries.get(index)?;
        Some((index, Arc::clone(plan)))
    }

    fn missed(&self) -> Option<Arc<SharedPlan>> {
        self.plan_misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Keeps `query`, planned in an `entry_budget`, evicting least recently used plans while the cache is full or its budget is short.
    /// A plan whose metadata exceeds the whole budget is not kept, and the answer is None; sizing errors propagate.
    pub(crate) fn insert(
        &self, key: SharedPlanKey, lookups: Arc<CatalogLookups>, query: PreparedQuery,
        parameter_types: BTreeMap<usize, LogicalType>, notices: Vec<SqlNotice>,
    ) -> Result<Option<Arc<SharedPlan>>> {
        let bytes = plan_bytes(&key, &lookups, &parameter_types, &notices)?;
        let mut entries = self.entries.lock();
        if let Some(index) = find(&entries, &key) { entries.remove(index); }
        let _metadata = loop {
            if let Some(reservation) = self.memory.try_reserve(bytes) { break reservation; }
            if evict_oldest(&mut entries).is_none() { return Ok(None); }
        };
        let plan = Arc::new(SharedPlan { lookups, query, parameter_types, notices, _metadata });
        admit(&mut entries, key, Arc::clone(&plan), Self::ENTRIES);
        Ok(Some(plan))
    }
}

/// Catalog revalidation runs without the cache lock. If the entry moved in the meantime,
/// only the exact plan we held may be promoted. Its replacement has a different Arc.
fn promote<V>(entries: &mut Vec<(SharedPlanKey, Arc<V>)>, index: usize, plan: &Arc<V>) {
    let same = |(_, kept): &(SharedPlanKey, Arc<V>)| Arc::ptr_eq(kept, plan);
    let at = if entries.get(index).is_some_and(same) { Some(index) } else { entries.iter().position(same) };
    if let Some(at) = at && at + 1 < entries.len() { touch(entries, at); }
}

/// Whether the catalog still answers what the planning read, and the join estimates still agree.
fn still_holds(plan: &SharedPlan, catalog: &CatalogSnapshot) -> Result<bool> {
    Ok(plan.lookups.replay(catalog)? && plan.query.join_statistics_match(catalog)?)
}

fn size_error() -> Anomaly { Anomaly::from_code(crate::errors::SHARED_PLAN_SIZE, "Shared plan retained size exceeds usize") }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn promotion_follows_a_moved_plan_but_never_its_replacement() {
        let options = rtdb_sql::PrepareOptions::default();
        let key = |sql| PlanLookup::new(sql, &options).into_owned();
        let old = Arc::new(1);
        let mut entries = vec![(key("SELECT 1"), Arc::clone(&old)), (key("SELECT 2"), Arc::new(2))];
        let second = Arc::clone(&entries[1].1);
        promote(&mut entries, 0, &old);
        promote(&mut entries, 1, &second);
        assert!(Arc::ptr_eq(&entries[1].1, &second));
        let replacement = Arc::new(1);
        admit(&mut entries, key("SELECT 1"), Arc::clone(&replacement), 2);
        promote(&mut entries, 0, &second);
        promote(&mut entries, 0, &old);
        assert!(Arc::ptr_eq(&entries[0].1, &replacement));
        assert!(Arc::ptr_eq(&entries[1].1, &second));
    }

    #[test]
    fn syntax_lru_promotes_hits_and_evicts_least_recently_used_entry() {
        let memory = MemoryBudget::new(4 << 20);
        let retain = |sql: &str| {
            let mut stmts = rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &memory).unwrap();
            Arc::new(stmts.pop().unwrap().retain_read_syntax(&memory).unwrap())
        };
        let mut lru = SyntaxLru::default();
        lru.push(retain("SELECT 1"), 2);
        lru.push(retain("SELECT 2"), 2);
        assert!(lru.get("SELECT 1").is_some());
        lru.push(retain("SELECT 3"), 2);
        assert!(lru.get("SELECT 2").is_none());
        assert!(lru.get("SELECT 1").is_some());
        assert!(lru.get("SELECT 3").is_some());
        lru.clear();
        assert_eq!(memory.used_bytes(), 0);
    }
}
