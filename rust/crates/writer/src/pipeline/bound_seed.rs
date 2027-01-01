//! Seeding of bounds begun on a table with rows (SHARD-v2 R59, transaction.allium `SeedBound`). The stage that prepares such a bound
//! records a seed row that counts no table row. The writer reads the table's rows in storage key order, a page at a time, and
//! each page's commit adds its rows to the ledger and moves the seed past them. The seed row is the walk's only position, so an
//! opened writer continues where the last page committed.

use std::{collections::BTreeMap, time::Duration};

use bijection_effects::Tick;
use rtdb_tx::{record_effect::Effect, request::RequestKind, transact::ResolvedTransact, typed::cells};
use rtdb_bounds::bound::{self, SeedRow};
use rtdb_submit::submit::{BoundSeedPage, Evidence, SEED_PAGE_SIZE, SWEEP_PAGE_SIZE};
use rtdb_schema::model::Defined;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::persisted::{KeySeek, seek_ranges};
use rtdb_format::event::StoredEvent;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::{EntityId, TypedRange}};

use super::{
    Role, WriterCore, bound_reclaim::walk_step::{self, Walked, after, may_walk, reads_on, resume, walked}, expiry::{CLOCK_RETRY, STUCK_RETRY, never_fits},
    writer::fewer_rows,
};

#[path = "bound_seed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_seed_step;
use bound_seed_step as step;
#[path = "bound_seed_w33_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_seed_w33_step;
use bound_seed_w33_step as walk;

/// The least time between two pages that go ahead of fresh writes.
pub(super) const TURN: Duration = Duration::from_millis(20);

#[derive(Default)]
pub(super) struct BoundSeeding {
    /// A seed may be unfinished. Only a walk of every row of `rtdb.bound_seeds` that finds none clears it.
    armed: bool,
    /// A failed page is tried again then. The wall clock can fall back, and would make this wait longer.
    retry_at: Option<Tick>,
    /// The key of `rtdb.bound_seeds` the walk continues from.
    from: Vec<u8>,
    /// The walk read every key before `from` and found no seed to go on with, and no commit has written one since.
    clean: bool,
    /// The seeds whose next row alone fits no record or no memory, each with the time from which it is tried again. The walk goes
    /// on behind them. Entries leave only where a walk starts, so one that skipped a seed cannot end as if there were none.
    stuck: BTreeMap<Vec<u8>, Tick>,
}

/// Whether a decided transaction writes a seed row.
pub(super) fn begins_seed(tx: &ResolvedTransact) -> bool {
    let seeds = bound::bound_seeds_table().table.table_ref();
    tx.effects().iter().any(|effect| walk_step::writes_marker(match effect {
        Effect::Put { table, .. } => Some(*table == seeds),
        _ => None,
    }))
}

impl BoundSeeding {
    /// A commit wrote a seed row. A new one waits for no seed that is stuck.
    pub(super) fn arm(&mut self) {
        (self.armed, self.clean) = walk_step::armed_walk();
        self.retry_at = None;
    }

    pub(super) fn restart(&mut self) { *self = Self::default(); self.arm(); }
}

impl WriterCore {
    pub(in crate::pipeline) fn bound_seed_delay(&self) -> Option<Duration> {
        if !may_walk(self.bound_seed.armed, matches!(self.role(), Role::Writer(_))) || self.require_admitted(RequestKind::Write).is_err() {
            return None;
        }
        Some(self.bound_seed.retry_at.map_or(Duration::ZERO, |at| at.saturating_duration_since(self.options.monotonic.now())))
    }

    pub(in crate::pipeline) fn defer_bound_seed(&mut self) {
        self.bound_seed.retry_at = Some(self.options.monotonic.now().saturating_add(CLOCK_RETRY));
    }

    /// Counts the next page of one unfinished seed. Answers whether it appended.
    ///
    /// This writer orders every decision, and it is held from the read to the page's own. No row can enter the page's range between
    /// them, and the judge drops the page if another decision did.
    pub(in crate::pipeline) async fn seed_bound_page(&mut self) -> Result<bool> {
        self.require_admitted(RequestKind::Write)?;
        self.settled_prefix()?;
        let Some(wanted) = step::first_request(self.bound_seed.armed, SEED_PAGE_SIZE) else { return Ok(false) };
        self.bound_seed.retry_at = None;
        let Some((key, seed)) = self.next_seed().await? else { return Ok(false) };
        if let Some(refused) = self.count_fitting_page(&key, &seed, wanted).await? {
            self.pass_stuck_seed(key, &seed, &refused);
            return Ok(false);
        }
        Ok(true)
    }

    /// Counts the largest page that fits, of at most `wanted` rows. Answers the refusal of a row that alone does not fit.
    async fn count_fitting_page(&mut self, key: &[u8], seed: &SeedRow, mut wanted: usize) -> Result<Option<Anomaly>> {
        // The size of a page is known only once it is decided. What a smaller one leaves is read by the next.
        loop {
            let refused = match self.count_seed_page(seed, wanted).await {
                Ok(whole) => {
                    if whole { self.bound_seed.from = after(key); }
                    return Ok(None);
                }
                Err(refused) => never_fits(refused)?,
            };
            let Some(fewer) = fewer_rows(wanted) else { return Ok(Some(refused)) };
            wanted = fewer;
        }
    }

    /// Goes on behind a seed whose next row alone fits no record or no memory. Its bound stays unready, and nothing is counted twice
    /// or left out, because the seed row stays where it is.
    fn pass_stuck_seed(&mut self, key: Vec<u8>, seed: &SeedRow, refused: &Anomaly) {
        let (database, table, bound) = (self.options.database, &seed.table, &seed.index);
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::BOUND_SEED_STUCK_TOTAL, refused.code.name,
            format!("The bound {bound} of {table} can not count the next stored row, because that row alone fits no record or no \
                memory. The bound does not become ready. The other bounds go on, and this one is tried again: {refused}"),
        ).with_database(database.to_string()));
        tracing::warn!(metric = crate::incidents::BOUND_SEED_STUCK_TOTAL, %database, %table, %bound, code = %refused.code.name,
            "A bound can not count a stored row");
        self.bound_seed.from = after(&key);
        self.bound_seed.stuck.insert(key, self.options.monotonic.now().saturating_add(STUCK_RETRY));
    }

    /// Reads at most `wanted` rows behind `seed` and orders their count. Answers whether they were the table's last.
    async fn count_seed_page(&mut self, seed: &SeedRow, wanted: usize) -> Result<bool> {
        let basis = { let head = self.applied_head()?; head.cut().frontier(head.applied_version()).0 };
        let from = seed.reached.as_deref().map_or_else(Vec::new, after);
        let found = self.ledger_keys(&seed.table, &from, &[], wanted).await?;
        // The page reaches past retired keys too, so tombstones cannot hold the walk.
        let cursor = step::page_cursor(found.len(), wanted);
        let through = cursor.and_then(|i| found.get(i)).map(|(key, _)| key.clone());
        let keys = found.into_iter().filter(|(_, live)| *live).map(|(key, _)| key).collect();
        let page = BoundSeedPage {
            table: seed.table.clone(), index: seed.index.clone(), generation: seed.generation, basis, after: seed.reached.clone(),
            through, keys,
        };
        let answer = self.order_bound_seed(page).await?.adapter;
        // A page ordered against a different decision must be read again after a delay.
        step::page_result(matches!(&answer, Some(Evidence::Applied { .. })), cursor).ok_or_else(|| {
            Anomaly::from_code(crate::errors::BOUND_SEED, format!("Bound seeding at {basis} answered {answer:?}"))
        })
    }

    /// The next unfinished seed from the walk's place. A walk that began past the first key starts over before it can disarm.
    async fn next_seed(&mut self) -> Result<Option<(Vec<u8>, SeedRow)>> {
        let from = self.bound_seed.from.clone();
        if from.is_empty() {
            let now = self.options.monotonic.now();
            self.bound_seed.stuck.retain(|_, again| now < *again);
        }
        let rows = self.seed_rows(&from).await?;
        let last = resume(rows.last(), rows.len(), SWEEP_PAGE_SIZE).map(|(key, _)| key.clone());
        let found = self.pending_seed(rows).await?;
        let first = walk::stays_clean(found.is_some(), reads_on(from.is_empty(), self.bound_seed.clean));
        self.bound_seed.clean = first;
        if found.is_none() { self.end_seed_page(last, first); }
        Ok(found)
    }

    /// The first of `rows` that still has table rows to count and is not stuck.
    async fn pending_seed(&self, rows: Vec<(Vec<u8>, Option<SeedRow>)>) -> Result<Option<(Vec<u8>, SeedRow)>> {
        for (key, seed) in rows {
            let Some(seed) = seed.filter(|seed| walk::is_pending(seed.whole, self.bound_seed.stuck.contains_key(&key))) else { continue };
            // A withdrawn stage ended its generation. Reclamation deletes the seed row.
            if !self.ended(&key).await? { return Ok(Some((key, seed))); }
        }
        Ok(None)
    }

    /// Moves the walk behind a page without work. `last` is the last key of a full page, `first` says that every key was read.
    fn end_seed_page(&mut self, last: Option<Vec<u8>>, first: bool) {
        match walked(last.is_some(), first) {
            Walked::On => self.bound_seed.from = last.map_or_else(Vec::new, |last| after(&last)),
            Walked::Again => self.bound_seed.from.clear(),
            // Only stuck seeds are left, if any. The next walk starts at the first key once the earliest may be tried again.
            Walked::Over => {
                self.bound_seed.from.clear();
                self.bound_seed.retry_at = self.bound_seed.stuck.values().min().copied();
                self.bound_seed.armed = self.bound_seed.retry_at.is_some();
            }
        }
    }

    /// Whether the generation of the seed row at `key` has ended.
    async fn ended(&self, key: &[u8]) -> Result<bool> {
        let end = bound::end_key(&bound::bound_seeds_table().table, key)
            .ok_or_else(|| Anomaly::from_code(crate::errors::BOUND_SEED, "A bound's seed row is not one"))?;
        let found = self.ledger_keys(&bound::bound_ends_table().table, &end, &after(&end), 1).await?;
        Ok(found.iter().fold(false, |ended, (_, live)| step::generation_ended(ended, *live)))
    }

    /// A page of `rtdb.bound_seeds` from `from`: each key with the seed stored there, `None` where it was deleted.
    async fn seed_rows(&self, from: &[u8]) -> Result<Vec<(Vec<u8>, Option<SeedRow>)>> {
        let invalid = || Anomaly::from_code(crate::errors::BOUND_SEED, "A bound's seed row is not one");
        let defined = Defined::fresh(bound::bound_seeds_table());
        let (head, table) = (self.applied_head()?, defined.def.table.table_ref());
        if !walk_step::must_read(head.snapshot().contains_table(&table), head.catalog().flushed(&table).is_some()) { return Ok(Vec::new()); }
        let resident = head.make_resident(std::slice::from_ref(&table)).await?;
        let range = TypedRange::between(&EntityId::Binary(from.to_vec()), None)?;
        let seek = KeySeek { range: &range, reverse: false, wanted: Some(SWEEP_PAGE_SIZE) };
        let mut admission = Admission::read(&self.options.memory)?;
        let found = seek_ranges(&resident, &self.buffers, &table, head.cut(), &[seek], &|_: &[StoredEvent]| true, &mut admission).await?;
        found.entries.into_iter().flatten().map(|(id, events)| {
            let EntityId::Binary(key) = id else { return Err(invalid()) };
            let rows = cells::visible_rows(&defined, &key, events.iter())?;
            let seed = step::visible_seed(rows.len()).and_then(|i| rows.get(i))
                .map(|row| SeedRow::read(row).ok_or_else(invalid)).transpose()?;
            Ok((key, seed))
        }).collect()
    }
}
