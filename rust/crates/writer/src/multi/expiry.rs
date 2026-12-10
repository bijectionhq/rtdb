//! The expiry inspection and one ordered sweep page per turn: the single-shard writer's, and each shard's over the places it
//! owns at its cut (SHARD-v2 R11, [`crate::multi::shard::expiry`]), which share the page planner below.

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
    rtdb_typed::{submit::{Evidence, ExpiryEntry, Refusal, Submit, SWEEP_PAGE_SIZE, SWEEP_PRINCIPAL, WindowSide}, seek as index},
    rtdb_tx::request::RequestKind,
};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{EntityId, TableRef, TypedRange},
};

use super::{Role, WriterCore};

/// Reads the wall in microseconds, to arm a timer and bound what a pass nominates; no decision reads it (SHARD-v2 §6). A
/// shard holds this reading and never the wall clock itself.
pub(in crate::multi) type ArmingClock = Arc<dyn Fn() -> i64 + Send + Sync>;

impl WriterCore {
    /// The arming clock of the shards this writer runs: this node's wall.
    pub(in crate::multi) fn arming_clock(&self) -> ArmingClock {
        let wall = Arc::clone(&self.options.wall);
        Arc::new(move || wall.now().as_micros())
    }
}

/// Delay before retrying a failed seek/append or checking a keeper clock behind the local wall clock.
pub(in crate::multi) const CLOCK_RETRY_MICROS: i64 = 1_000_000;

/// The expiry index and inclusive lower bound of the next seek within it.
#[derive(Clone)]
pub(in crate::multi) struct Cursor {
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
pub(in crate::multi) struct Scan {
    pub(in crate::multi) cursor: Option<Cursor>,
    pub(in crate::multi) through: i64,
    pub(in crate::multi) next_expiry: Option<i64>,
    pub(in crate::multi) basis: u64,
    pub(in crate::multi) revisit: bool,
}

#[derive(Default)]
pub(in crate::multi) enum Work {
    #[default]
    Inspect,
    Scan(Scan),
    /// Nothing is due before `next_expiry` at the head `basis`, under the placement map `placement` (the version of its
    /// last `Place`; always 0 at N = 1, whose places never move).
    Armed { basis: u64, placement: u64, next_expiry: Option<i64> },
}

/// Passive state, confined to the writer. A cold head begins another inspection on wake.
#[derive(Default)]
pub(in crate::multi) struct Schedule {
    pub(in crate::multi) work: Work,
    pub(in crate::multi) retry_at: Option<i64>,
}

impl Schedule {
    /// When the next sweep is due: the earliest future expiry the last complete pass found, while the head and the
    /// placement map are the ones it found it at, and otherwise now, to inspect again.
    pub(in crate::multi) fn due(&self, basis: u64, placement: u64, inspect_at: i64) -> Option<i64> {
        match self.work {
            Work::Armed { basis: checked, placement: seen, next_expiry } if basis == checked && placement == seen => next_expiry,
            Work::Inspect | Work::Scan(_) | Work::Armed { .. } => Some(inspect_at),
        }
    }

    /// Begins another inspection: a place moved to or from the writer, or a successor took over its seat.
    pub(in crate::multi) fn invalidate(&mut self) {
        self.work = Work::Inspect;
        self.retry_at = None;
    }

    /// The delay before the sweep due at `at`, no sooner than a retry the writer deferred to.
    pub(in crate::multi) fn delay(&self, at: i64, now: i64) -> Duration {
        let at = self.retry_at.map_or(at, |retry| at.max(retry));
        Duration::from_micros(at.saturating_sub(now).max(0) as u64)
    }
}

pub(in crate::multi) enum Step {
    Page { after: Cursor, entries: Vec<ExpiryEntry> },
    Place { after: Cursor, next_expiry: i64 },
    Skip(Cursor),
    End,
}

pub(in crate::multi) fn expiry_indexes(head: &HeadState) -> impl Iterator<Item = &TableRef> {
    let snapshot = head.snapshot();
    head.meta.tables(head.cut().basis)
        .map(|(table, _)| table)
        .filter(move |table| index::expiry_table(table).is_some() && (
            snapshot.iter_segments(table).next().is_some()
                || head.catalog().flushed(table).is_some()
                || !snapshot.trie_entries(table).is_empty()
        ))
}

impl WriterCore {
    /// The serving timer, or the invitation that a park hands to the cell.
    pub(super) fn row_expiry_due(&self) -> Option<i64> {
        if self.options.shards.get() != 1 || self.is_sharded() {
            return None;
        }
        let head = self.head();
        let cut = head.cut();
        expiry_indexes(&head).next()?;
        self.row_expiry.due(cut.basis.position(), 0, cut.system_time.0)
    }

    pub(super) fn row_expiry_delay(&self) -> Option<Duration> {
        if !matches!(self.role(), Role::Writer(_)) || self.require_admitted(RequestKind::Write).is_err() {
            return None;
        }
        let at = self.row_expiry_due()?;
        Some(self.row_expiry.delay(at, self.options.wall.now().as_micros()))
    }

    pub(super) fn defer_row_expiry(&mut self) {
        self.row_expiry.retry_at = Some(self.options.wall.now().as_micros().saturating_add(CLOCK_RETRY_MICROS));
    }

    pub(super) async fn sweep_row_expiry_page(&mut self) -> Result<bool> {
        self.require_admitted(RequestKind::Write)?;
        let Role::Writer(epoch) = self.role() else { return Err(rtdb_log::no_writer()); };
        let head = self.head();
        let cut = head.cut();
        let basis = cut.basis.position();
        let mut scan = match &self.row_expiry.work {
            Work::Scan(scan) => scan.clone(),
            Work::Inspect | Work::Armed { .. } => Scan {
                cursor: None,
                through: self.commit_time().await?.0.max(cut.system_time.0),
                next_expiry: None,
                basis,
                revisit: false,
            },
        };
        // A write behind the cursor may have made another row eligible. Finish this pass, then rescan.
        scan.revisit |= scan.basis != basis;
        scan.basis = basis;
        let step = expiry_step(&head, &self.buffers, &self.options.memory, &scan, &|_, _| true).await?;
        let mut wrote = false;
        match step {
            Step::Page { after, entries } => {
                if !entries.is_empty() {
                    let database = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(self.database_id())).bytes();
                    let submit = Submit::sweep(database, basis, entries);
                    let receipt = self.writes().adapter_submit(epoch.0, SWEEP_PRINCIPAL, submit, rtdb_value::labels::DecisionVisibility::unrestricted()).await?;
                    match receipt.adapter {
                        Some(Evidence::Applied { .. }) => wrote = true,
                        Some(Evidence::Validated { .. }) => {}
                        Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))) => {
                            self.defer_row_expiry();
                            return Ok(false);
                        }
                        other => return Err(sweep_error(format!("Expiry sweep at {basis} answered {other:?}"))),
                    }
                    let applied = self.head().cut().basis.position();
                    scan.revisit |= applied != receipt.basis.position();
                    scan.revisit |= !wrote && applied != basis;
                    scan.basis = applied;
                }
                scan.cursor = Some(after);
            }
            Step::Place { after, next_expiry } => {
                scan.next_expiry = Some(scan.next_expiry.map_or(next_expiry, |old| old.min(next_expiry)));
                scan.cursor = Some(after);
            }
            Step::Skip(after) => scan.cursor = Some(after),
            Step::End => {
                self.row_expiry.work = if scan.revisit {
                    Work::Inspect
                } else {
                    Work::Armed { basis, placement: 0, next_expiry: scan.next_expiry }
                };
                self.row_expiry.retry_at = None;
                if scan.next_expiry.is_some_and(|at| at <= self.options.wall.now().as_micros()) {
                    self.defer_row_expiry();
                }
                return Ok(false);
            }
        }
        self.row_expiry.work = Work::Scan(scan);
        self.row_expiry.retry_at = None;
        Ok(wrote)
    }
}

/// The next step of the pass `scan` at `head`: a bounded page of due entries at the next occupied place `owns` holds, the
/// place's earliest future expiry, or a place or an index skipped. A shard passes the places it owns at its cut, so its
/// pass seeks and iterates its cursor over those places alone (SHARD-v2 R11); `owns` judges a place under the typed table
/// whose expiry index is scanned, since the table's placement locates it.
pub(in crate::multi) async fn expiry_step(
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
    let mut first = expiry_keys(head, buffers, memory, table, &cursor.from, &[], 1).await?;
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
    let keys = expiry_keys(head, buffers, memory, table, first.as_slice().max(start.as_slice()), &end, SWEEP_PAGE_SIZE).await?;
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
    from: &[u8], to: &[u8], wanted: usize,
) -> Result<Vec<(Vec<u8>, bool)>> {
    let end = (!to.is_empty()).then(|| EntityId::Binary(to.to_vec()));
    let range = TypedRange::between(&EntityId::Binary(from.to_vec()), end.as_ref())?;
    let seek = KeySeek { range: &range, reverse: false, wanted: Some(wanted) };
    let mut admission = Admission::read(memory)?;
    // Count every resolved key, including retired ones, so tombstones cannot make a page unbounded.
    let found = seek_ranges(head, buffers, table, head.cut(), &[seek], &|_: &[StoredEvent]| true, &mut admission).await?;
    found.entries.into_iter().flatten().map(|(id, events)| match id {
        EntityId::Binary(key) => Ok((key, events.iter().any(|e| matches!(e.operation, StoredOperation::Put(_))))),
        _ => Err(sweep_error("A typed expiry index contains a non-binary key")),
    }).collect()
}

pub(in crate::multi) fn sweep_error(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::EXPIRY_SWEEP, message)
}
