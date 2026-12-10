use std::collections::BTreeMap;
use rtdb_fold_persisted::history::RestoreCoverage;
use rtdb_fold_persisted::row_deadlines::{FiredKey, FiredRow, RowAddress, RowDeadlineIndex, RowRange};
use rtdb_budget::memory::MemoryBudget;
use rtdb_log::{deadline::{RowDeadlineHead, RowDeadlineRoots, row::{Armed, FiredPending, Slot}}, scoped_head::HeadObservation};
use crate::fired_dues::{FiredDue, FiredDuePosition, FiredSelection};
use crate::records::WriterAdmission;
use rtdb_value::{error::Anomaly, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use crate::lifecycle::restore_points::RestoreMark;

use super::*;

/// Where a pending-dues page left off: the fired root, cut and writer epoch it was read at, and the fired key
/// (row, then firing) of its last due.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingRowPosition {
    pub root: [u8; 32],
    pub cut: u64,
    pub writer_epoch: u64,
    pub terminal: bool,
    pub after: FiredKey,
}

pub struct PendingRowDues {
    pub writer_epoch: u64,
    pub cut: u64,
    pub time_micros: Option<i64>,
    pub terminal: bool,
    pub seal: Option<WriterSeal>,
    pub last_restore: Option<RestoreMark>,
    pub rows: Vec<FiredRow>,
    pub resume: Option<PendingRowPosition>,
}

#[derive(Debug)]
pub enum PendingRowDuesError {
    Read(SealedChangesError),
    CursorExpired { last_restore: Option<RestoreMark> },
    /// A continuation cursor predated an in-place restore recorded at `mark.at`.
    Restored(RestoreMark),
}

impl From<Anomaly> for PendingRowDuesError {
    fn from(error: Anomaly) -> Self { Self::Read(SealedChangesError::Read(error)) }
}

impl From<SealedChangesError> for PendingRowDuesError {
    fn from(error: SealedChangesError) -> Self { Self::Read(error) }
}

struct RowDeadlineRead {
    observed: HeadObservation,
    log: DatabaseLog,
    handle: DatabaseHandle,
    terminal: bool,
    roots: RowDeadlineRoots,
}

/// Decides whether a caller may list fired deadlines of a database.
#[async_trait::async_trait]
pub trait FiredDueGate: Send {
    async fn admits(&mut self, db: Db) -> Result<bool>;
}

/// The most due-queue index entries one page of armed deadlines examines.
pub const ARMED_DEADLINE_SCAN: usize = 1024;

/// The most fired-index entries one page of fired, unclaimed deadlines examines.
pub const FIRED_DEADLINE_SCAN: usize = 1024;

/// One fired, unclaimed row deadline, as its database's head holds it: the database, its writer epoch at that head,
/// and the pending fired slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredRowDue {
    pub db: Db,
    pub writer_epoch: u64,
    pub row: FiredRow,
}

/// One page of fired, unclaimed row deadlines, and where the next page resumes when this one stopped early.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredDuePage {
    pub dues: Vec<FiredRowDue>,
    pub resume: Option<FiredDuePosition>,
}

/// What a database's head says of one entry of the pool's fired index.
enum FiredStanding {
    /// Its slot holds the entry's event fired and pending: it is listed.
    Pending { writer_epoch: u64, slot: FiredPending },
    /// Its slot holds the entry's event armed, or the database has no head in this pool yet (a pool move stages the
    /// destination's entries before it adopts the head): a fire or an adoption may still publish it, so it is kept and
    /// not listed.
    Undecided,
    /// The head no longer holds the event (claimed, re-armed, cleared, its fire undone or lost) or can never be claimed
    /// here (ended, moved or sealed): the entry is spurious.
    Spurious,
}

impl HeadAccess {
    /// One page of `pool`'s armed row deadlines whose due time lies in `window` (inclusive, Store microseconds) and
    /// that `select` admits: read from the due queue's per-shard time index ([`crate::due_queue::DueRegisters::armed_row_deadlines`]),
    /// never from a database's own log, so a page costs one list per due shard it reaches and one subject read per
    /// listed entry, at most [`ARMED_DEADLINE_SCAN`] entries, whatever the number of databases.
    pub async fn armed_row_deadlines(
        &self, pool: &str, window: (i64, i64), resume: Option<&ArmedDeadlinePosition>, limit: usize,
        select: impl Fn(Db, &RowDeadlineTimer) -> bool,
    ) -> Result<ArmedDeadlinePage> {
        let window = (crate::due_queue::pacing_millis(window.0), window.1.div_euclid(1_000));
        self.registers.timers()
            .armed_row_deadlines(&Pool::new(pool), window, resume, limit, ARMED_DEADLINE_SCAN, select).await
    }

    /// One page of `pool`'s fired, unclaimed row deadlines that `selection` names (one table, one purpose, a row-key
    /// prefix), in row-key order, read from the pool's fired index ([`crate::fired_dues::FiredDues`]) and verified
    /// against each database's head: an entry is listed only while its slot holds that event fired and pending.
    ///
    /// A page examines at most [`FIRED_DEADLINE_SCAN`] entries and lists at most `limit`; each examined entry costs one
    /// head read and one slot read of its database, and the selection's entries are the only ones listed, so a page
    /// costs what the fired deadlines it reaches cost, never an armed deadline or a database without one. An entry found
    /// spurious is forgotten (and recorded again if a head CAS made it pending meanwhile), so it costs one page once.
    /// `admits` filters by database (the caller's capability); an entry it refuses is examined but not listed.
    pub async fn fired_row_deadlines(
        &self, pool: &str, selection: &FiredSelection<'_>, resume: Option<&FiredDuePosition>, limit: usize,
        mut admits: impl FiredDueGate,
    ) -> Result<FiredDuePage> {
        let pool = Pool::new(pool);
        let fired = self.registers.fired_dues();
        let mut dues = Vec::new();
        let mut examined = 0;
        let mut after = resume.cloned();
        loop {
            let want = (FIRED_DEADLINE_SCAN - examined).min(crate::fired_dues::LIST_PAGE);
            let entries = fired.row_page(&pool, selection, after.as_ref(), want).await?;
            let complete = entries.len() < want;
            for entry in entries {
                examined += 1;
                after = FiredDuePosition::from_name(entry.name);
                let Some(due) = entry.due.filter(|due| selection.admits(due)) else { continue };
                let Some(due) = self.verified_fired(&pool, due).await? else { continue };
                if !admits.admits(due.db).await? { continue; }
                dues.push(due);
                if dues.len() >= limit {
                    return Ok(FiredDuePage { dues, resume: after });
                }
            }
            if complete { return Ok(FiredDuePage { dues, resume: None }); }
            if examined >= FIRED_DEADLINE_SCAN { return Ok(FiredDuePage { dues, resume: after }); }
        }
    }

    /// `db`'s fired, unclaimed row deadlines in `pool`, at most `limit`, read from the pool's fired index by database and
    /// verified as [`Self::fired_row_deadlines`] verifies them. The pool watch's row dues are read here.
    pub async fn fired_row_deadlines_of(&self, pool: &str, db: Db, limit: usize) -> Result<Vec<FiredRowDue>> {
        let pool = Pool::new(pool);
        let mut dues = Vec::new();
        for due in self.registers.fired_dues().of_database(&pool, db, limit).await? {
            if let Some(due) = self.verified_fired(&pool, due).await? {
                dues.push(due);
            }
        }
        Ok(dues)
    }

    /// The listed form of `due` when its database's head holds it fired and pending; forgets it when the head shows it
    /// spurious, then records it again if a head CAS between the read and the forget made it pending (a restore), so a
    /// reader never forgets a pending deadline.
    async fn verified_fired(&self, pool: &Pool, due: FiredDue) -> Result<Option<FiredRowDue>> {
        match self.fired_standing(pool, &due).await? {
            FiredStanding::Pending { writer_epoch, slot } => Ok(Some(listed(due, writer_epoch, slot))),
            FiredStanding::Undecided => Ok(None),
            FiredStanding::Spurious => {
                let fired = self.registers.fired_dues();
                fired.forget(pool, &due).await?;
                if let FiredStanding::Pending { .. } = self.fired_standing(pool, &due).await? {
                    fired.record(pool, &due).await?;
                }
                Ok(None)
            }
        }
    }

    async fn fired_standing(&self, pool: &Pool, due: &FiredDue) -> Result<FiredStanding> {
        let log = self.logs.of(pool)?.database(due.db.0);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(FiredStanding::Undecided),
            Err(error) => return Err(keeper_refusal(error)),
        };
        let roots = match log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)? {
            RowDeadlineHead::Open(roots) => roots,
            RowDeadlineHead::Moving(_) | RowDeadlineHead::Frozen { .. } | RowDeadlineHead::Gone => return Ok(FiredStanding::Spurious),
        };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), &memory, pool, due.db);
        let row = RowAddress { table: due.timer.table.clone(), row_key: due.timer.row_key.clone() };
        Ok(match index.slots(roots, &row).await?.get(&due.timer.role) {
            Some(Slot::FiredPending(slot)) if slot.armed.event_id == due.timer.event_id =>
                FiredStanding::Pending { writer_epoch: observed.writer_epoch, slot },
            Some(Slot::Armed(armed)) if armed.event_id == due.timer.event_id => FiredStanding::Undecided,
            _ => FiredStanding::Spurious,
        })
    }

    async fn row_deadline_read(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid, admit_terminal: bool,
    ) -> std::result::Result<Option<RowDeadlineRead>, SealedChangesError> {
        if reader.pool.as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable).into()); }
        self.registers.control_records().require_clear_quarantine(&self.cell, Db(database)).await?;
        let log = self.logs.of(&reader.pool)?.database(database);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(keeper_refusal(error).into()),
        };
        let read = log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)?;
        let (terminal, roots) = match read {
            RowDeadlineHead::Open(roots) => (false, roots),
            RowDeadlineHead::Frozen { fired, .. } if admit_terminal => (true, RowDeadlineRoots { slots: None, fired }),
            _ => return Ok(None),
        };
        let opened = if terminal {
            let hold = self.confirm_sealed_hold(reader, pool, database).await?;
            if hold.head != observed.head { return Err(changed().into()); }
            reader.opener.sealed_reader_at_head(log.clone(), hold.head).await?
        } else {
            let buffers = reader.opener.buffers();
            reader.opener.reader_at_head(log.clone(), observed.head.clone(), buffers.object_store().as_ref(), None).await?
        };
        Ok(Some(RowDeadlineRead { log, observed, handle: DatabaseHandle::open(opened), terminal, roots }))
    }

    pub async fn snapshot_row_dues(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid, cut: u64,
        selected: impl IntoIterator<Item = RowAddress>,
    ) -> std::result::Result<(u64, BTreeMap<RowAddress, Vec<FiredRow>>), SealedChangesError> {
        let Some(read) = self.row_deadline_read(reader, pool, database, false).await? else {
            return Err(changed().into());
        };
        let writer_epoch = read.observed.writer_epoch;
        if read.roots.fired.is_none() { return Ok((writer_epoch, BTreeMap::new())); }
        let head = read.handle.current_head().await?;
        if head.cut().basis.position() != cut { return Err(changed().into()); }
        let files = read.handle.files();
        let memory = &reader.opener.settings().memory;
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), memory, &reader.pool, Db(database));
        let mut pending = BTreeMap::new();
        for row in selected {
            let slots = index.slots(read.roots, &row).await?;
            let fired = slots.pending().map(|(role, slot)| FiredRow { row: row.clone(), role: role.to_owned(), slot }).collect::<Vec<_>>();
            if !fired.is_empty() && row_is_visible(&head, &files, &row).await? {
                pending.insert(row, fired);
            }
        }
        read.confirm().await?;
        Ok((writer_epoch, pending))
    }

    pub async fn pending_row_dues(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid,
        selection: RowRange<'_>, resume: Option<PendingRowPosition>, limit: usize,
    ) -> std::result::Result<PendingRowDues, PendingRowDuesError> {
        if !(1..=128).contains(&limit) {
            return Err(Anomaly::from_code(crate::errors::PENDING_ROW_DUES, "Invalid pending row due page size").into());
        }
        let Some(read) = self.row_deadline_read(reader, pool, database, true).await? else {
            return Err(SealedChangesError::Gone(NameGone::Unknown).into());
        };
        let head = read.handle.current_head().await?;
        let files = read.handle.files();
        let cut = head.cut().basis.position();
        let writer_epoch = read.observed.writer_epoch;
        let last_restore = match head.fold().meta.restore_coverage(cut) {
            RestoreCoverage::Last(mark) => Some(RestoreMark {
                cap: mark.position,
                at: mark.at,
                cap_time_micros: (mark.position > 0 && mark.cap != Timestamp::MIN).then_some(mark.cap.0),
            }),
            RestoreCoverage::None => None,
        };
        let is_suspended = || async {
            Ok::<_, Anomaly>(!read.terminal && matches!(
                self.registers.control_records().suspension_admission(&self.cell, Db(database)).await?,
                WriterAdmission::Suspended { .. }
            ))
        };
        let suspended = is_suspended().await?;
        let cursor_root = pending_cursor_root(read.roots, suspended);
        if let Some(resume) = &resume {
            if let Some(mark) = last_restore && mark.at > resume.cut {
                return Err(PendingRowDuesError::Restored(mark));
            }
            if Some(resume.root) != cursor_root || resume.cut != cut || resume.writer_epoch != writer_epoch || resume.terminal != read.terminal {
                return Err(PendingRowDuesError::CursorExpired { last_restore });
            }
        }
        let memory = &reader.opener.settings().memory;
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), memory, &reader.pool, Db(database));
        let start_after = resume.map(|resume| resume.after);
        let mut fired_after = start_after.clone();
        let mut rows = Vec::new();
        // Only the selected rows' part of the fired index is read, in fired-key order, until one visible row past the
        // page.
        while rows.len() <= limit {
            let mut scanned = Vec::new();
            index.visit_fired(read.roots.fired, selection, fired_after.as_ref(), |row| {
                scanned.push(row);
                Ok(scanned.len() < 64)
            }).await?;
            let complete = scanned.len() < 64;
            for row in scanned {
                fired_after = Some(row.key());
                if !row_is_visible(&head, &files, &row.row).await? { continue; }
                rows.push(row);
                if rows.len() > limit { break; }
            }
            if complete { break; }
        }
        if suspended && read.roots.slots.is_some() {
            let now_micros = KeeperTime::new(&read.log).bounded().await?.lower().0;
            let mut deferred = Vec::new();
            index.visit_armed(read.roots, |timer| {
                if timer.at_micros <= now_micros {
                    let row = FiredRow {
                        row: RowAddress { table: timer.table, row_key: timer.row_key },
                        role: timer.role,
                        slot: FiredPending {
                            armed: Armed { at_micros: timer.at_micros, event_id: timer.event_id },
                            fired_at_micros: timer.at_micros,
                        },
                    };
                    if start_after.as_ref().is_none_or(|after| row.key() > *after) && selection.contains(&row.row) {
                        deferred.push(row);
                    }
                }
                std::future::ready(Ok(()))
            }).await?;
            deferred.sort_by_key(FiredRow::key);
            let mut visible_deferred = Vec::new();
            for row in deferred {
                if !row_is_visible(&head, &files, &row.row).await? { continue; }
                visible_deferred.push(row);
                if visible_deferred.len() > limit { break; }
            }
            if !visible_deferred.is_empty() {
                rows.extend(visible_deferred);
                rows.sort_by_key(FiredRow::key);
                rows.truncate(limit + 1);
            }
        }
        let resume = if rows.len() > limit {
            rows.pop();
            cursor_root.zip(rows.last()).map(|(root, last)| PendingRowPosition {
                root, cut, writer_epoch, terminal: read.terminal, after: last.key(),
            })
        } else { None };
        let seal = if cut == 0 { None } else {
            let exact = read.handle.adapter_exact_seal(cut).await?;
            Some(exact.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::FRAME_UNAVAILABLE, "The pending due cut has no Exact seal"))?)
        };
        read.confirm().await?;
        if suspended && !is_suspended().await? { return Err(changed().into()); }
        if read.terminal { self.confirm_sealed_hold(reader, pool, database).await?; }
        Ok(PendingRowDues {
            writer_epoch, cut, time_micros: (cut > 0).then_some(head.cut().system_time.0),
            terminal: read.terminal, seal, last_restore, rows, resume,
        })
    }
}

fn listed(due: FiredDue, writer_epoch: u64, slot: FiredPending) -> FiredRowDue {
    let FiredDue { db, timer } = due;
    FiredRowDue {
        db, writer_epoch,
        row: FiredRow { row: RowAddress { table: timer.table, row_key: timer.row_key }, role: timer.role, slot },
    }
}

impl RowDeadlineRead {
    async fn confirm(&self) -> Result<()> {
        let current = self.log.head().await.map_err(keeper_refusal)?;
        if current == self.observed.head { Ok(()) } else { Err(changed()) }
    }
}

fn pending_cursor_root(roots: RowDeadlineRoots, suspended: bool) -> Option<[u8; 32]> {
    if !suspended {
        return roots.fired;
    }
    if roots.fired.is_none() && roots.slots.is_none() {
        return None;
    }
    let mut digest = Sha256::new();
    digest.update(b"rtdb.cell/pending-row-dues-suspended\0");
    for root in [roots.fired, roots.slots] {
        match root {
            Some(root) => {
                digest.update([1]);
                digest.update(root);
            }
            None => digest.update([0]),
        }
    }
    Some(digest.finalize().into())
}

fn changed() -> Anomaly {
    Anomaly::from_code(crate::errors::ROW_DEADLINE_READ_MOVED, "The row deadline head changed during the read")
}

const ROW_DEADLINE_VISIBILITY_READ_BYTES: u64 = 64 << 20;

async fn row_is_visible(
    head: &crate::database_handle::read_capture::CapturedHead,
    storage: &crate::database_handle::read_files::DatabaseFiles,
    row: &RowAddress,
) -> Result<bool> {
    use crate::database_handle::{ordered_reads::SeenRangeErase, read_capture};
    use rtdb_format::{census::COUNTER_FIELD, event::StoredOperation};
    use rtdb_tx::typed::model::{EXPIRES, PLACE};
    use rtdb_value::value::Value;

    let current = head.cut();
    rtdb_fold_persisted::read::check_erasure_pending(head.fold(), current, &[row.table.clone()]).await?;
    let mut through = row.row_key.clone();
    through.push(0);
    let bounds = [(row.row_key.clone(), Some(through.clone()))];
    let mut budget = crate::database_handle::read_files::ReadBudget::new(ROW_DEADLINE_VISIBILITY_READ_BYTES)?;
    let histories = storage.range_histories(head, current, &row.table, &bounds, &mut budget).await?;
    let masks = rtdb_fold_persisted::read::masks(head.fold());
    for (key, events) in histories.range(&row.table, &row.row_key, &through)? {
        if key != &row.row_key { continue; }
        let mut seen_erase = SeenRangeErase::default();
        let mut unmasked = Vec::new();
        for event in events {
            if matches!(event.operation, StoredOperation::Erase) {
                seen_erase.observe(event);
                continue;
            }
            if rtdb_fold_persisted::snapshot::hides_stored_event(&masks, &row.table, event)
                || seen_erase.covers(event)
            {
                continue;
            }
            unmasked.push(event);
        }
        return Ok(unmasked.into_iter().filter(|event| event.system_from <= current.system_time)
            .find(|event| event.valid_time.contains(current.system_time))
            .is_some_and(|event| matches!(
                &event.operation,
                StoredOperation::Put(cells)
                    if matches!(cells.get(COUNTER_FIELD), Some(Value::I64(_)))
                        || matches!(cells.get(PLACE), Some(Value::Binary(_)))
                        || matches!(cells.get(EXPIRES), Some(Value::Timestamp { .. }))
            )));
    }
    Ok(false)
}
