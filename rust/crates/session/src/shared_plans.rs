#![allow(clippy::disallowed_types, reason = "the index is looked up by SQL text and never walked; eviction follows the list")]

use std::{collections::{BTreeMap, HashMap}, sync::{Arc, atomic::{AtomicU64, Ordering}}};

use parking_lot::Mutex;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{CatalogLookups, SqlNotice};
use rtdb_sql::{CachedReadSyntax, ParsedStatement};
use {rtdb_value::{error::{Anomaly, Result}, logical::LogicalType}, rtdb_budget::memory::MemoryBudget};

use rtdb_query::{CatalogSnapshot, PreparedQuery};
use crate::shared_plan_entries::{admit, evict_oldest, find, touch};

/// Everything besides its catalog lookups that planning a SQL statement reads.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SharedPlanKey {
    pub source: String,
    pub search_path: Vec<String>,
    pub parameter_types: BTreeMap<usize, LogicalType>,
    pub timezone: String,
    pub generate_series_end_exclusive: bool,
}

impl SharedPlanKey {
    fn retained_bytes(&self) -> Result<usize> {
        let mut bytes = self.source.capacity().checked_add(self.timezone.capacity()).and_then(|n| n.checked_add(1024)).ok_or_else(size_error)?;
        for path in &self.search_path { bytes = bytes.checked_add(path.capacity()).and_then(|n| n.checked_add(64)).ok_or_else(size_error)?; }
        for ty in self.parameter_types.values() { bytes = bytes.checked_add(ty.retained_bytes()?).and_then(|n| n.checked_add(256)).ok_or_else(size_error)?; }
        Ok(bytes)
    }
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

/// Bounded O(1) LRU cache for immutable parsed read-query ASTs, keyed by exact SQL text.
#[derive(Default)]
struct SyntaxLru {
    slots: Vec<Option<SyntaxSlot>>,
    free: Vec<usize>,
    index: HashMap<Arc<str>, usize>,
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
        if self.len() >= capacity || rtdb_effects::buggify!("session::evict_oldest_syntax") {
            self.pop_oldest();
        }
        let key: Arc<str> = Arc::from(value.source());
        let entry = Some(SyntaxSlot { key: Arc::clone(&key), value, prev: self.tail, next: None });
        let slot = self.free.pop().unwrap_or(self.slots.len());
        match self.slots.get_mut(slot) {
            Some(free) => *free = entry,
            None => self.slots.push(entry),
        }
        if let Some(prev_tail) = self.tail {
            self.slot(prev_tail).next = Some(slot);
        } else {
            self.head = Some(slot);
        }
        self.tail = Some(slot);
        self.index.insert(key, slot);
    }

    fn pop_oldest(&mut self) -> Option<Arc<CachedReadSyntax>> {
        let oldest = self.head?;
        let removed = self.vacate(oldest);
        self.head = removed.next;
        if let Some(new_head) = self.head {
            self.slot(new_head).prev = None;
        } else {
            self.tail = None;
        }
        self.index.remove(removed.key.as_ref());
        self.free.push(oldest);
        Some(removed.value)
    }

    fn clear(&mut self) {
        self.slots.clear();
        self.free.clear();
        self.index.clear();
        self.head = None;
        self.tail = None;
    }

    fn move_to_tail(&mut self, slot: usize) {
        if self.tail == Some(slot) { return; }
        let (prev, next) = {
            let node = self.slot(slot);
            (node.prev, node.next)
        };
        match prev {
            Some(p) => self.slot(p).next = next,
            None => self.head = next,
        }
        if let Some(n) = next {
            self.slot(n).prev = prev;
        }
        let old_tail = self.tail;
        if let Some(t) = old_tail {
            self.slot(t).next = Some(slot);
        } else {
            self.head = Some(slot);
        }
        let node = self.slot(slot);
        node.prev = old_tail;
        node.next = None;
        self.tail = Some(slot);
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
        let memory = memory.scope_with_limit((memory.limit_bytes() / 64).min(16 << 20));
        let syntax_limit = memory.limit_bytes() / 8;
        let syntax_memory = memory.scope_with_limit(syntax_limit);
        let memory = memory.scope_with_limit(memory.limit_bytes() - syntax_limit);
        let entry_bytes = Self::ENTRY_BYTES.min(memory.limit_bytes() / 4);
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
        let limit = Self::SYNTAX_ENTRY_BYTES.min(self.syntax_memory.limit_bytes() / 4);
        parsed.cacheable_read_bytes().is_some_and(|bytes| bytes <= limit)
    }

    /// Admits resolved syntax, evicting the least recently used entries from the syntax budget.
    pub(crate) fn remember_read_syntax(&self, parsed: &ParsedStatement<'_>) {
        if !self.can_keep_read_syntax(parsed) { return; }
        let mut entries = self.syntax.lock();
        if entries.contains(parsed.source()) { return; }
        loop {
            if let Some(syntax) = parsed.retain_read_syntax(&self.syntax_memory) {
                entries.push(Arc::new(syntax), Self::SYNTAX_ENTRIES);
                return;
            }
            if entries.is_empty() {
                entries.clear();
                return;
            }
            entries.pop_oldest();
        }
    }

    /// The budget to plan a statement in before `insert`ing it, since a plan's raw expression metadata stays charged to
    /// the budget it was parsed in.
    /// Evicts the least recently used plans until a plan of the largest admitted size fits within the cache's own limit.
    pub(crate) fn entry_budget(&self) -> Arc<MemoryBudget> {
        let mut entries = self.entries.lock();
        while self.memory.limit_bytes().saturating_sub(self.memory.used_bytes()) < self.entry_bytes && evict_oldest(&mut entries).is_some() {}
        self.memory.scope_with_limit(self.entry_bytes)
    }

    /// Returns a retained plan for this catalog snapshot and propagates catalog lookup errors.
    pub(crate) fn get(&self, key: &SharedPlanKey, catalog: &CatalogSnapshot) -> Result<Option<Arc<SharedPlan>>> {
        let plan = {
            let entries = self.entries.lock();
            let Some((_, plan)) = find(&entries, key).and_then(|index| entries.get(index)) else {
                self.plan_misses.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            };
            Arc::clone(plan)
        };
        if !plan.lookups.replay(catalog)? || !plan.query.join_statistics_match(catalog)?
            || rtdb_effects::buggify!("session::shared_plan_miss")
        {
            self.plan_misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        let mut entries = self.entries.lock();
        if let Some(index) = find(&entries, key) && entries.get(index).is_some_and(|(_, kept)| Arc::ptr_eq(kept, &plan)) {
            touch(&mut entries, index);
        }
        Ok(Some(plan))
    }

    /// Keeps `query`, planned in an `entry_budget`, evicting least recently used plans while the cache is full or its budget is short.
    /// A plan whose metadata exceeds the whole budget is not kept, and the answer is None; sizing errors propagate.
    pub(crate) fn insert(
        &self, key: SharedPlanKey, lookups: Arc<CatalogLookups>, query: PreparedQuery,
        parameter_types: BTreeMap<usize, LogicalType>, notices: Vec<SqlNotice>,
    ) -> Result<Option<Arc<SharedPlan>>> {
        let metadata = || -> Result<usize> {
            let mut bytes = key.retained_bytes()?.checked_add(lookups.retained_bytes()?).ok_or_else(size_error)?;
            for ty in parameter_types.values() { bytes = bytes.checked_add(ty.retained_bytes()?).and_then(|n| n.checked_add(256)).ok_or_else(size_error)?; }
            for notice in &notices { bytes = bytes.checked_add(notice.message.capacity()).and_then(|n| n.checked_add(64)).ok_or_else(size_error)?; }
            Ok(bytes)
        };
        let bytes = metadata()?;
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

fn size_error() -> Anomaly { Anomaly::from_code(crate::errors::SHARED_PLAN_SIZE, "Shared plan retained size exceeds usize") }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn syntax_lru_promotes_hits_and_evicts_least_recently_used_entry() {
        let memory = MemoryBudget::new(4 << 20);
        let retain = |sql: &str| {
            let mut stmts = rtdb_sql::parse_in(sql, &memory).unwrap();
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
