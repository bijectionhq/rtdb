//! Expiry nomination for the unsharded writer and the page planner still consumed by the shard runtime.

mod owner;
pub(super) use owner::OwnerExpiry;

use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::{
    catalog::Admission,
    HeadState,
    persisted::{KeySeek, seek_ranges},
};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::place::row_key;
use rtdb_unit_store::cache::BufferPool;
use {
    rtdb_typed::{submit::{ExpiryEntry, SWEEP_PAGE_SIZE}, seek as index},
};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{EntityId, TableRef, TypedRange},
};

use super::WriterCore;

/// Reads the wall in microseconds, to arm a timer and bound what a pass nominates; no decision reads it (SHARD-v2 §6). A
/// shard holds this reading and never the wall clock itself.
pub type ArmingClock = Arc<dyn Fn() -> i64 + Send + Sync>;

impl WriterCore {
    /// The arming clock of the shards this writer runs: this node's wall.
    pub fn arming_clock(&self) -> ArmingClock {
        let wall = Arc::clone(&self.options.wall);
        Arc::new(move || wall.now().as_micros())
    }
}

/// Delay before retrying a failed seek/append or checking a keeper clock behind the local wall clock.
pub const CLOCK_RETRY_MICROS: i64 = 1_000_000;

/// The expiry index and inclusive lower bound of the next seek within it.
#[derive(Clone)]
pub struct Cursor {
    index: TableRef,
    from: Vec<u8>,
}

impl Cursor {
    fn after(&self, mut key: Vec<u8>) -> Self {
        key.push(0);
        Self { index: self.index.clone(), from: key }
    }
}

/// The pass's cutoff stays fixed across pages, so busy places cannot extend its range indefinitely.
#[derive(Clone)]
pub struct Scan {
    pub cursor: Option<Cursor>,
    pub through: i64,
    pub next_expiry: Option<i64>,
    pub basis: u64,
    pub revisit: bool,
}

#[derive(Default)]
pub enum Work {
    #[default]
    Inspect,
    Scan(Scan),
    /// Nothing is due before `next_expiry` at the head `basis`, under the placement map `placement` (the version of its
    /// last `Place`; always 0 at N = 1, whose places never move).
    Armed { basis: u64, placement: u64, next_expiry: Option<i64> },
}

/// Passive state, confined to the writer. A cold head begins another inspection on wake.
#[derive(Default)]
pub struct Schedule {
    pub work: Work,
    pub retry_at: Option<i64>,
}

impl Schedule {
    /// When the next sweep is due: the earliest future expiry the last complete pass found, while the head and the
    /// placement map are the ones it found it at, and otherwise now, to inspect again.
    pub fn due(&self, basis: u64, placement: u64, inspect_at: i64) -> Option<i64> {
        match self.work {
            Work::Armed { basis: checked, placement: seen, next_expiry } if basis == checked && placement == seen => next_expiry,
            Work::Inspect | Work::Scan(_) | Work::Armed { .. } => Some(inspect_at),
        }
    }

    /// Begins another inspection: a place moved to or from the writer, or a successor took over its seat.
    pub fn invalidate(&mut self) {
        self.work = Work::Inspect;
        self.retry_at = None;
    }

    /// The delay before the sweep due at `at`, no sooner than a retry the writer deferred to.
    pub fn delay(&self, at: i64, now: i64) -> Duration {
        let at = self.retry_at.map_or(at, |retry| at.max(retry));
        Duration::from_micros(at.saturating_sub(now).max(0) as u64)
    }
}

pub enum Step {
    Page { after: Cursor, entries: Vec<ExpiryEntry> },
    Place { after: Cursor, next_expiry: i64 },
    Skip(Cursor),
    End,
}

pub fn expiry_indexes(head: &HeadState) -> impl Iterator<Item = &TableRef> {
    let snapshot = head.snapshot();
    head.meta.tables(head.cut().basis)
        .map(|(table, _)| table)
        .filter(move |table| index::expiry_table(table).is_some() && (
            snapshot.iter_segments(table).next().is_some()
                || head.catalog().flushed(table).is_some()
                || !snapshot.trie_entries(table).is_empty()
        ))
}

pub(super) fn has_expiry_indexes(head: &HeadState, cut: rtdb_value::coord::TimedCut) -> bool {
    head.meta.tables(cut.basis).any(|(table, _)| index::expiry_table(table).is_some())
}

/// The next step of the pass `scan` at `head`: a bounded page of due entries at the next occupied place `owns` holds, the
/// place's earliest future expiry, or a place or an index skipped. A shard passes the places it owns at its cut, so its
/// pass seeks and iterates its cursor over those places alone (SHARD-v2 R11); `owns` judges a place under the typed table
/// whose expiry index is scanned, since the table's placement locates it.
pub async fn expiry_step(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>, scan: &Scan,
    owns: &(dyn Fn(&TableRef, &[u8]) -> bool + Sync),
) -> Result<Step> {
    let Some(table) = expiry_indexes(head).find(|index| scan.cursor.as_ref().is_none_or(|cursor| *index >= &cursor.index)) else {
        return Ok(Step::End);
    };
    let cursor = scan.cursor.as_ref().filter(|cursor| &cursor.index == table).cloned()
        .unwrap_or_else(|| Cursor { index: table.clone(), from: Vec::new() });
    let missing = head.unresident([table]);
    let resident;
    let head = if missing.is_empty() {
        head
    } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    // Find the next occupied place with one key. At that place the due range is strictly bounded by the cutoff.
    let mut first = expiry_keys(head, buffers, memory, table, head.cut(), &cursor.from, &[], 1).await?;
    let Some((first, live)) = first.pop() else {
        return Ok(match expiry_indexes(head).find(|next| *next > table) {
            Some(next) => Step::Skip(Cursor { index: next.clone(), from: Vec::new() }),
            None => Step::End,
        });
    };
    let (place, expires, _) = index::split_expires_key(&first)
        .ok_or_else(|| sweep_error("Malformed expiry index key"))?;
    let typed = index::expiry_table(table).ok_or_else(|| sweep_error("Expected a typed expiry index"))?;
    if !owns(&typed.table_ref(), &place) {
        // A place another shard owns at the cut is that shard's to sweep: the cursor moves past all of it.
        return Ok(Step::Skip(Cursor { index: table.clone(), from: index::place_entries(&place).1 }));
    }
    if expires > scan.through {
        return Ok(if live {
            Step::Place {
                after: Cursor { index: table.clone(), from: index::place_entries(&place).1 },
                next_expiry: expires,
            }
        } else {
            Step::Skip(cursor.after(first))
        });
    }

    let (start, end) = index::expiring_at(&place, None, scan.through.checked_add(1));
    let keys = expiry_keys(head, buffers, memory, table, head.cut(), first.as_slice().max(start.as_slice()), &end, SWEEP_PAGE_SIZE).await?;
    let last = keys.last().ok_or_else(|| sweep_error("A repeated seek at the same cut lost its first expiry key"))?;
    let after = cursor.after(last.0.clone());
    let entries = keys.into_iter().filter(|(_, live)| *live).map(|(key, _)| {
        let (_, expires, id) = index::split_expires_key(&key)
            .ok_or_else(|| sweep_error("Malformed expiry index key"))?;
        Ok(ExpiryEntry { table: typed.clone(), key: row_key(&place, id), expires })
    }).collect::<Result<_>>()?;
    Ok(Step::Page { after, entries })
}

async fn expiry_keys(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>, table: &TableRef,
    cut: rtdb_value::coord::TimedCut, from: &[u8], to: &[u8], wanted: usize,
) -> Result<Vec<(Vec<u8>, bool)>> {
    let end = (!to.is_empty()).then(|| EntityId::Binary(to.to_vec()));
    let range = TypedRange::between(&EntityId::Binary(from.to_vec()), end.as_ref())?;
    let seek = KeySeek { range: &range, reverse: false, wanted: Some(wanted) };
    let mut admission = Admission::read(memory)?;
    // Count every resolved key, including retired ones, so tombstones cannot make a page unbounded.
    let found = seek_ranges(head, buffers, table, cut, &[seek], &|_: &[StoredEvent]| true, &mut admission).await?;
    found.entries.into_iter().flatten().map(|(id, events)| match id {
        EntityId::Binary(key) => Ok((key, events.iter().any(|e| matches!(e.operation, StoredOperation::Put(_))))),
        _ => Err(sweep_error("A typed expiry index contains a non-binary key")),
    }).collect()
}

pub fn sweep_error(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::EXPIRY_SWEEP, message)
}
