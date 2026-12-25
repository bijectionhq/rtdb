//! Seeding of bounds begun on a table with rows (SHARD-v2 R59, transaction.allium `SeedBound`). The stage that prepares such a bound
//! records a seed row that counts no table row. The writer reads the table's rows in storage key order, a page at a time, and
//! each page's commit adds its rows to the ledger and moves the seed past them. The seed row is the walk's only position, so an
//! opened writer continues where the last page committed.

use std::time::Duration;

use logkeeper_contract::effects::Tick;
use rtdb_tx::{record_effect::Effect, request::RequestKind, transact::ResolvedTransact, typed::cells};
use rtdb_typed::{bound::{self, SeedRow}, model::Defined, submit::{BoundSeedPage, Evidence, SEED_PAGE_SIZE, SWEEP_PAGE_SIZE}};
use rtdb_catalog::Admission;
use rtdb_fold_persisted::persisted::{KeySeek, seek_ranges};
use rtdb_format::event::StoredEvent;
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TypedRange}};

use super::{Role, WriterCore, bound_reclaim::{Walked, after, walked}, expiry::CLOCK_RETRY};

/// The least time between two pages that go ahead of fresh writes.
pub(super) const TURN: Duration = Duration::from_millis(20);

#[derive(Default)]
pub(super) struct BoundSeeding {
    /// A seed may be unfinished. Only a walk of every row of `sys.bound_seeds` that finds none clears it.
    armed: bool,
    /// A failed page is tried again then. The wall clock can fall back, and would make this wait longer.
    retry_at: Option<Tick>,
    /// The key of `sys.bound_seeds` the walk continues from.
    from: Vec<u8>,
}

/// Whether a decided transaction writes a seed row.
pub(super) fn begins_seed(tx: &ResolvedTransact) -> bool {
    let seeds = bound::bound_seeds_table().table.table_ref();
    tx.effects().iter().any(|effect| matches!(effect, Effect::Put { table, .. } if *table == seeds))
}

impl BoundSeeding {
    pub(super) fn arm(&mut self) { self.armed = true; }

    pub(super) fn restart(&mut self) { *self = Self { armed: true, ..Self::default() }; }
}

impl WriterCore {
    pub(in crate::pipeline) fn bound_seed_delay(&self) -> Option<Duration> {
        if !self.bound_seed.armed || !matches!(self.role(), Role::Writer(_)) || self.require_admitted(RequestKind::Write).is_err() {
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
        if !self.bound_seed.armed { return Ok(false); }
        self.bound_seed.retry_at = None;
        let Some((key, seed)) = self.next_seed().await? else { return Ok(false) };
        let basis = { let head = self.applied_head()?; head.cut().frontier(head.applied_version()).0 };
        let from = seed.reached.as_deref().map_or_else(Vec::new, after);
        let found = self.ledger_keys(&seed.table, &from, &[], SEED_PAGE_SIZE).await?;
        // The page reaches past retired keys too, so tombstones cannot hold the walk.
        let through = (found.len() == SEED_PAGE_SIZE).then(|| found.last().map(|(key, _)| key.clone())).flatten();
        let keys = found.into_iter().filter(|(_, live)| *live).map(|(key, _)| key).collect();
        let whole = through.is_none();
        let page = BoundSeedPage {
            table: seed.table, index: seed.index, generation: seed.generation, basis, after: seed.reached, through, keys,
        };
        match self.order_bound_seed(page).await?.adapter {
            Some(Evidence::Applied { .. }) => {}
            // The page followed another decision than the one it was read at. It is read again after a delay.
            other => return Err(Anomaly::from_code(crate::errors::BOUND_SEED, format!("Bound seeding at {basis} answered {other:?}"))),
        }
        if whole { self.bound_seed.from = after(&key); }
        Ok(true)
    }

    /// The next unfinished seed from the walk's place. A walk that began past the first key starts over before it can disarm.
    async fn next_seed(&mut self) -> Result<Option<(Vec<u8>, SeedRow)>> {
        let from = self.bound_seed.from.clone();
        let rows = self.seed_rows(&from).await?;
        let last = rows.last().filter(|_| rows.len() == SWEEP_PAGE_SIZE).map(|(key, _)| key.clone());
        for (key, seed) in rows {
            let Some(seed) = seed.filter(|seed| !seed.whole) else { continue };
            // A withdrawn stage ended its generation. Reclamation deletes the seed row.
            if !self.ended(&key).await? { return Ok(Some((key, seed))); }
        }
        match walked(last.is_some(), from.is_empty()) {
            Walked::On => self.bound_seed.from = last.map_or_else(Vec::new, |last| after(&last)),
            Walked::Again => self.bound_seed.from.clear(),
            Walked::Over => self.bound_seed.armed = false,
        }
        Ok(None)
    }

    /// Whether the generation of the seed row at `key` has ended.
    async fn ended(&self, key: &[u8]) -> Result<bool> {
        let end = bound::end_key(&bound::bound_seeds_table().table, key)
            .ok_or_else(|| Anomaly::from_code(crate::errors::BOUND_SEED, "A bound's seed row is not one"))?;
        let found = self.ledger_keys(&bound::bound_ends_table().table, &end, &after(&end), 1).await?;
        Ok(found.iter().any(|(_, live)| *live))
    }

    /// A page of `sys.bound_seeds` from `from`: each key with the seed stored there, `None` where it was deleted.
    async fn seed_rows(&self, from: &[u8]) -> Result<Vec<(Vec<u8>, Option<SeedRow>)>> {
        let invalid = || Anomaly::from_code(crate::errors::BOUND_SEED, "A bound's seed row is not one");
        let defined = Defined::fresh(bound::bound_seeds_table());
        let (head, table) = (self.applied_head()?, defined.def.table.table_ref());
        if !head.snapshot().contains_table(&table) && head.catalog().flushed(&table).is_none() { return Ok(Vec::new()); }
        let resident = head.make_resident(std::slice::from_ref(&table)).await?;
        let range = TypedRange::between(&EntityId::Binary(from.to_vec()), None)?;
        let seek = KeySeek { range: &range, reverse: false, wanted: Some(SWEEP_PAGE_SIZE) };
        let mut admission = Admission::read(&self.options.memory)?;
        let found = seek_ranges(&resident, &self.buffers, &table, head.cut(), &[seek], &|_: &[StoredEvent]| true, &mut admission).await?;
        found.entries.into_iter().flatten().map(|(id, events)| {
            let EntityId::Binary(key) = id else { return Err(invalid()) };
            let seed = match cells::visible_rows(&defined, &key, events.iter())?.first() {
                Some(row) => Some(SeedRow::read(row).ok_or_else(invalid)?),
                None => None,
            };
            Ok((key, seed))
        }).collect()
    }
}
