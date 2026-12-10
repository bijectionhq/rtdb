//! The single-shard writer's expiry inspection and one ordered sweep page per turn.

use std::time::Duration;

use rtdb_fold_persisted::{
    catalog::Admission,
    HeadState,
    persisted::{KeySeek, seek_ranges},
};
use rtdb_format::{event::{StoredEvent, StoredOperation}, place::row_key};
use rtdb_tx::{
    adapter_request::{Evidence, ExpiryEntry, Refusal, Submit, SWEEP_PAGE_SIZE, SWEEP_PRINCIPAL, WindowSide},
    request::RequestKind,
    typed::index,
};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{EntityId, TableRef, TypedRange},
};

use super::{Role, WriterCore};

/// Delay before retrying a failed seek/append or checking a keeper clock behind the local wall clock.
const CLOCK_RETRY_MICROS: i64 = 1_000_000;

/// The expiry index and inclusive lower bound of the next seek within it.
#[derive(Clone)]
struct Cursor {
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
struct Scan {
    cursor: Option<Cursor>,
    through: i64,
    next_expiry: Option<i64>,
    basis: u64,
    revisit: bool,
}

#[derive(Default)]
enum Work {
    #[default]
    Inspect,
    Scan(Scan),
    Armed { basis: u64, next_expiry: Option<i64> },
}

/// Passive state, confined to the writer. A cold head begins another inspection on wake.
#[derive(Default)]
pub(super) struct Schedule {
    work: Work,
    retry_at: Option<i64>,
}

impl Schedule {
    fn due(&self, basis: u64, inspect_at: i64) -> Option<i64> {
        match self.work {
            Work::Armed { basis: checked, next_expiry } if basis == checked => next_expiry,
            Work::Inspect | Work::Scan(_) | Work::Armed { .. } => Some(inspect_at),
        }
    }
}

enum Step {
    Page { after: Cursor, entries: Vec<ExpiryEntry> },
    Place { after: Cursor, next_expiry: i64 },
    Skip(Cursor),
    End,
}

fn expiry_indexes(head: &HeadState) -> impl Iterator<Item = &TableRef> {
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
        if self.options.shards.get() != 1 || self.sharded.is_some() {
            return None;
        }
        let head = self.head();
        let cut = head.cut();
        expiry_indexes(&head).next()?;
        self.row_expiry.due(cut.basis.position(), cut.system_time.0)
    }

    pub(super) fn row_expiry_delay(&self) -> Option<Duration> {
        if !matches!(self.role(), Role::Writer(_)) || self.require_admitted(RequestKind::Write).is_err() {
            return None;
        }
        let at = self.row_expiry_due()?;
        let at = self.row_expiry.retry_at.map_or(at, |retry| at.max(retry));
        let delay = at.saturating_sub(self.options.wall.now().as_micros()).max(0);
        Some(Duration::from_micros(delay as u64))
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
        let step = self.expiry_step(&head, &scan).await?;
        let mut wrote = false;
        match step {
            Step::Page { after, entries } => {
                if !entries.is_empty() {
                    let database = rtdb_budget::kernel::log_database_id(self.database_id()).0;
                    let submit = Submit::sweep(database, basis, entries);
                    let receipt = self.writes().adapter_submit(epoch.0, SWEEP_PRINCIPAL, submit).await?;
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
                    Work::Armed { basis, next_expiry: scan.next_expiry }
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

    async fn expiry_step(&self, head: &HeadState, scan: &Scan) -> Result<Step> {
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
        let mut first = self.expiry_keys(head, table, &cursor.from, &[], 1).await?;
        let Some((first, live)) = first.pop() else {
            return Ok(match expiry_indexes(head).find(|next| *next > table) {
                Some(next) => Step::Skip(Cursor { index: next.clone(), from: Vec::new() }),
                None => Step::End,
            });
        };
        let (place, expires, _) = index::split_expires_key(&first)
            .ok_or_else(|| sweep_error("Malformed expiry index key"))?;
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
        let keys = self.expiry_keys(head, table, first.as_slice().max(start.as_slice()), &end, SWEEP_PAGE_SIZE).await?;
        let last = keys.last().ok_or_else(|| sweep_error("A repeated seek at the same cut lost its first expiry key"))?;
        let after = cursor.after(last.0.clone());
        let typed = index::expiry_table(table).ok_or_else(|| sweep_error("Expected a typed expiry index"))?;
        let entries = keys.into_iter().filter(|(_, live)| *live).map(|(key, _)| {
            let (_, expires, id) = index::split_expires_key(&key)
                .ok_or_else(|| sweep_error("Malformed expiry index key"))?;
            Ok(ExpiryEntry { table: typed.clone(), key: row_key(&place, id), expires })
        }).collect::<Result<_>>()?;
        Ok(Step::Page { after, entries })
    }

    async fn expiry_keys(
        &self, head: &HeadState, table: &TableRef, from: &[u8], to: &[u8], wanted: usize,
    ) -> Result<Vec<(Vec<u8>, bool)>> {
        let end = (!to.is_empty()).then(|| EntityId::Binary(to.to_vec()));
        let range = TypedRange::between(&EntityId::Binary(from.to_vec()), end.as_ref())?;
        let seek = KeySeek { range: &range, reverse: false, wanted: Some(wanted) };
        let mut admission = Admission::read(&self.options.memory)?;
        // Count every resolved key, including retired ones, so tombstones cannot make a page unbounded.
        let found = seek_ranges(head, &self.buffers, table, head.cut(), &[seek], &|_: &[StoredEvent]| true, &mut admission).await?;
        found.entries.into_iter().flatten().map(|(id, events)| match id {
            EntityId::Binary(key) => Ok((key, events.iter().any(|e| matches!(e.operation, StoredOperation::Put(_))))),
            _ => Err(sweep_error("A typed expiry index contains a non-binary key")),
        }).collect()
    }
}

fn sweep_error(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::EXPIRY_SWEEP, message)
}
