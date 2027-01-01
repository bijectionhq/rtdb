//! Reclamation of ended bound generations (SHARD-v2 R59, transaction.allium `ReclaimEndedBound`). A definition that ends a bound
//! records the end and deletes nothing. While nothing else is ready, the writer deletes that generation's ledger rows in pages, and
//! its end row with the last of them. Nothing reads or writes a row of an ended generation, so the pages race with no decision.

use std::{sync::Arc, time::Duration};

use bijection_effects::Tick;
use rtdb_fold_persisted::expiry_entries::expiry_keys;
use rtdb_tx::{record_effect::Effect, request::RequestKind, transact::ResolvedTransact};
use rtdb_bounds::bound::{self, BOUND_PLACE, GENERATION_PREFIX};
use rtdb_submit::submit::{Evidence, LedgerRow, SWEEP_PAGE_SIZE};
use rtdb_schema::model::TableName;
use rtdb_storage_encoding::coord::HOME_OWNER;
use rtdb_value::error::{Anomaly, Result};

use super::{Role, WriterCore, expiry::CLOCK_RETRY};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod walk_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_reclaim_w35_step;
use bound_reclaim_w35_step::first_live;
use walk_step::{Page, Walked, after, may_walk, reads_on, resume, walked};

/// Where the writer's walk over the ended generations stands. It is not durable: an opened writer walks from the start.
#[derive(Default)]
pub(super) struct BoundReclaim {
    /// An end row may exist. Only a walk of every key of `rtdb.bound_ends` that finds none clears it.
    armed: bool,
    /// A failed page is tried again then. The wall clock can fall back, and would make this wait longer.
    retry_at: Option<Tick>,
    /// The key of `rtdb.bound_ends` the walk continues from.
    ends: Vec<u8>,
    /// The walk read every key before `ends` and found no end there, and no commit has ended a bound since.
    clean: bool,
    walk: Option<Walk>,
}

/// The walk over one ended generation's rows.
#[derive(Clone)]
struct Walk {
    end: Vec<u8>,
    generation: [u8; GENERATION_PREFIX],
    /// How many of [`ledgers`] hold no more of its rows.
    table: usize,
    /// The key of the current ledger to continue from, empty at its start.
    from: Vec<u8>,
}

impl Walk {
    /// Where the next page begins in a ledger whose rows of the generation begin at `first`.
    fn start<'k>(&'k self, first: &'k [u8]) -> &'k [u8] { if self.from.is_empty() { first } else { &self.from } }

    /// Goes on behind `last`, the last key of a full page, or else in the next ledger.
    fn advance(&mut self, last: Option<&(Vec<u8>, bool)>) {
        match last {
            Some((last, _)) => self.from = after(last),
            None => { self.table += 1; self.from.clear(); }
        }
    }
}

/// The rows of `table` whose keys are still live.
fn live_rows(table: &TableName, keys: Vec<(Vec<u8>, bool)>) -> Vec<LedgerRow> {
    keys.into_iter().filter(|(_, live)| *live).map(|(key, _)| LedgerRow { table: table.clone(), key }).collect()
}

/// The tables a generation's rows lie in, each with the logical place of its rows. Every block lies at `Home`.
fn ledgers() -> [(TableName, Vec<u8>); 4] {
    [
        (bound::bound_times_table().table, BOUND_PLACE.to_vec()),
        (bound::bound_blocks_table().table, u64::from(HOME_OWNER).to_be_bytes().to_vec()),
        (bound::bounds_table().table, BOUND_PLACE.to_vec()),
        (bound::bound_seeds_table().table, BOUND_PLACE.to_vec()),
    ]
}

/// Whether a decided transaction ends a bound.
pub(super) fn ends_bound(tx: &ResolvedTransact) -> bool {
    let ends = bound::bound_ends_table().table.table_ref();
    tx.effects().iter().any(|effect| walk_step::writes_marker(match effect {
        Effect::Put { table, .. } => Some(*table == ends),
        _ => None,
    }))
}

impl BoundReclaim {
    pub(super) fn arm(&mut self) {
        (self.armed, self.clean) = walk_step::armed_walk();
    }

    pub(super) fn restart(&mut self) { *self = Self::default(); self.arm(); }
}

impl WriterCore {
    pub(in crate::pipeline) fn bound_reclaim_delay(&self) -> Option<Duration> {
        if !may_walk(self.bound_reclaim.armed, matches!(self.role(), Role::Writer(_))) || self.require_admitted(RequestKind::Write).is_err() {
            return None;
        }
        Some(self.bound_reclaim.retry_at.map_or(Duration::ZERO, |at| at.saturating_duration_since(self.options.monotonic.now())))
    }

    pub(in crate::pipeline) fn defer_bound_reclaim(&mut self) {
        self.bound_reclaim.retry_at = Some(self.options.monotonic.now().saturating_add(CLOCK_RETRY));
    }

    /// Reads one page of keys and deletes the ledger rows among them. Answers whether it appended. The walk advances only once the
    /// page is decided, so a failed page is read again.
    pub(in crate::pipeline) async fn reclaim_bound_page(&mut self) -> Result<bool> {
        self.require_admitted(RequestKind::Write)?;
        self.settled_prefix()?;
        if !self.bound_reclaim.armed { return Ok(false); }
        self.bound_reclaim.retry_at = None;
        let Some(mut walk) = self.bound_reclaim.walk.clone() else {
            self.next_ended_bound().await?;
            return Ok(false);
        };
        let (rows, complete) = self.read_bound_page(&mut walk).await?;
        let page = self.delete_bound_rows(rows).await?;
        let (next, appended) = walk_step::settle(page, complete, walk)?;
        self.bound_reclaim.walk = next;
        Ok(appended)
    }

    /// Orders the deletion of `rows` and answers what became of the page.
    async fn delete_bound_rows(&mut self, rows: Vec<LedgerRow>) -> Result<Page<Anomaly>> {
        if rows.is_empty() { return Ok(Page::Empty); }
        let basis = self.applied_head()?.cut().basis;
        Ok(match self.order_bound_reclaim(rows).await?.adapter {
            Some(Evidence::Applied { .. }) => Page::Applied,
            Some(Evidence::Validated { .. }) => Page::Validated,
            other @ (None | Some(Evidence::Refused(_) | Evidence::Unrecorded(_))) => Page::Rejected(Anomaly::from_code(
                crate::errors::BOUND_RECLAIM, format!("Bound reclamation at {} answered {other:?}", basis.position()))),
        })
    }

    async fn read_bound_page(&self, walk: &mut Walk) -> Result<(Vec<LedgerRow>, bool)> {
        let mut rows = Vec::new();
        let mut read = 0;
        let ledgers = ledgers();
        while let Some((table, place)) = ledgers.get(walk.table) && let Some(wanted) = walk_step::page_room(read, SWEEP_PAGE_SIZE) {
            let (lo, hi) = bound::generation_range(place, &walk.generation);
            let keys = self.ledger_keys(table, walk.start(&lo), &hi, wanted).await?;
            read += keys.len();
            walk.advance(resume(keys.last(), keys.len(), wanted));
            rows.extend(live_rows(table, keys));
        }
        let complete = walk_step::remove_end(walk.table, ledgers.len());
        if complete { rows.push(LedgerRow { table: bound::bound_ends_table().table, key: walk.end.clone() }); }
        Ok((rows, complete))
    }

    /// Moves the walk to the next ended generation. A walk that began past the first key starts over before it can disarm.
    async fn next_ended_bound(&mut self) -> Result<()> {
        let from = self.bound_reclaim.ends.clone();
        let keys = self.ledger_keys(&bound::bound_ends_table().table, &from, &[], SWEEP_PAGE_SIZE).await?;
        if let Some((end, _)) = first_live(&keys).and_then(|at| keys.get(at)) {
            let generation = bound::ended_generation(end)
                .ok_or_else(|| Anomaly::from_code(crate::errors::BOUND_RECLAIM, "A bound's end names no generation"))?;
            self.bound_reclaim.ends = after(end);
            self.bound_reclaim.clean = false;
            self.bound_reclaim.walk = Some(Walk { end: end.clone(), generation, table: 0, from: Vec::new() });
            return Ok(());
        }
        self.leave_ends_page(from.is_empty(), resume(keys.last(), keys.len(), SWEEP_PAGE_SIZE));
        Ok(())
    }

    /// Moves the walk behind a page that names no ended generation. `start` says that the page began at the first key, `last` is
    /// the last key of a full one.
    fn leave_ends_page(&mut self, start: bool, last: Option<&(Vec<u8>, bool)>) {
        let first = reads_on(start, self.bound_reclaim.clean);
        self.bound_reclaim.clean = first;
        match walked(last.is_some(), first) {
            Walked::On => self.bound_reclaim.ends = last.map_or_else(Vec::new, |(last, _)| after(last)),
            Walked::Again => self.bound_reclaim.ends.clear(),
            Walked::Over => self.bound_reclaim.armed = false,
        }
    }

    pub(super) async fn ledger_keys(&self, table: &TableName, from: &[u8], to: &[u8], wanted: usize) -> Result<Vec<(Vec<u8>, bool)>> {
        let (head, table) = (self.applied_head()?, table.table_ref());
        // A flushed table may lie only in the catalog. A seed that read it as empty would leave its rows uncounted.
        if !walk_step::must_read(head.snapshot().contains_table(&table), head.catalog().flushed(&table).is_some()) { return Ok(Vec::new()); }
        let resident = head.make_resident(std::slice::from_ref(&table)).await?;
        expiry_keys(&resident, &self.buffers, &self.options.memory, &table, head.cut(), from, to, wanted).await
    }
}
