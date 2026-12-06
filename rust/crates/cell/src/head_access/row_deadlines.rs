use std::collections::BTreeMap;
use rtdb_fold_persisted::row_deadlines::{FiredPosition, FiredRow, RowAddress, RowDeadlineIndex};
use rtdb_log::{deadline::{RowDeadlineHead, RowDeadlineRoots}, scoped_head::HeadObservation};
use rtdb_value::error::{Anomaly, AnomalyCategory};

use crate::pool_watch::row_feed::row_is_visible;

use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PendingRowPosition {
    pub root: [u8; 32],
    pub cut: u64,
    pub writer_epoch: u64,
    pub terminal: bool,
    pub after: FiredPosition,
}

pub struct PendingRowDues {
    pub writer_epoch: u64,
    pub cut: u64,
    pub time_micros: Option<i64>,
    pub terminal: bool,
    pub seal: Option<WriterSeal>,
    pub rows: Vec<FiredRow>,
    pub resume: Option<PendingRowPosition>,
}

pub struct PendingRowSelection<'a> {
    pub table: Option<&'a rtdb_value::id::TableRef>,
    pub start: &'a [u8],
    pub end: Option<&'a [u8]>,
}

pub enum PendingRowDuesError {
    Read(SealedChangesError),
    CursorExpired,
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

impl HeadAccess {
    async fn row_deadline_read(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid, admit_terminal: bool,
    ) -> std::result::Result<Option<RowDeadlineRead>, SealedChangesError> {
        if reader.pool.as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable).into()); }
        self.registers.shared().quarantines().require_clear(&self.cell, Db(database)).await?;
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
            reader.storage.sealed_reader_at_head(log.clone(), hold.head).await?
        } else {
            let buffers = reader.storage.buffers();
            reader.storage.reader_at_head(log.clone(), observed.head.clone(), buffers.object_store().as_ref(), None).await?
        };
        Ok(Some(RowDeadlineRead { log, observed, handle: DatabaseHandle::open(opened), terminal, roots }))
    }

    pub async fn visible_row_due(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid, key: FiredPosition,
    ) -> std::result::Result<Option<(u64, FiredRow)>, SealedChangesError> {
        let Some(read) = self.row_deadline_read(reader, pool, database, false).await? else { return Ok(None); };
        let memory = &reader.storage.options().memory;
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), memory, &reader.pool, Db(database));
        let Some(row) = index.fired_at(read.roots.fired, key).await? else { return Ok(None); };
        let head = read.handle.current_head().await?;
        let files = read.handle.files();
        if !row_is_visible(&head, &files, &row.row).await? { return Ok(None); }
        read.confirm().await?;
        Ok(Some((read.observed.writer_epoch, row)))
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
        let memory = &reader.storage.options().memory;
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
        selection: PendingRowSelection<'_>, resume: Option<PendingRowPosition>, limit: usize,
    ) -> std::result::Result<PendingRowDues, PendingRowDuesError> {
        if !(1..=128).contains(&limit) {
            return Err(Anomaly::incorrect("rtdb.cell/pending-row-dues", "Invalid pending row due page size").into());
        }
        let Some(read) = self.row_deadline_read(reader, pool, database, true).await? else {
            return Err(SealedChangesError::Gone(NameGone::Unknown).into());
        };
        let head = read.handle.current_head().await?;
        let files = read.handle.files();
        let cut = head.cut().basis.position();
        let writer_epoch = read.observed.writer_epoch;
        if let Some(resume) = resume
            && (Some(resume.root) != read.roots.fired || resume.cut != cut || resume.writer_epoch != writer_epoch || resume.terminal != read.terminal)
        {
            return Err(PendingRowDuesError::CursorExpired);
        }
        let memory = &reader.storage.options().memory;
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), memory, &reader.pool, Db(database));
        let mut after = resume.map(|resume| resume.after);
        let mut rows = Vec::new();
        while rows.len() <= limit {
            let mut scanned = Vec::new();
            index.visit_fired(read.roots.fired, after, |row| {
                scanned.push(row);
                Ok(scanned.len() < 64)
            }).await?;
            let complete = scanned.len() < 64;
            for row in scanned {
                after = Some(row.position());
                if !row_is_visible(&head, &files, &row.row).await? { continue; }
                if selection.table.is_some_and(|table| *table != row.row.table)
                    || row.row.row_key.as_slice() < selection.start
                    || selection.end.is_some_and(|end| row.row.row_key.as_slice() >= end)
                {
                    continue;
                }
                rows.push(row);
                if rows.len() > limit { break; }
            }
            if complete { break; }
        }
        let resume = if rows.len() > limit {
            rows.pop();
            read.roots.fired.zip(rows.last()).map(|(root, last)| PendingRowPosition {
                root, cut, writer_epoch, terminal: read.terminal, after: last.position(),
            })
        } else { None };
        let seal = if cut == 0 { None } else {
            let exact = read.handle.adapter_exact_seal(cut).await?;
            Some(exact.ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "rtdb.adapter/frame-unavailable", "The pending due cut has no Exact seal"))?)
        };
        read.confirm().await?;
        if read.terminal { self.confirm_sealed_hold(reader, pool, database).await?; }
        Ok(PendingRowDues {
            writer_epoch, cut, time_micros: (cut > 0).then_some(head.cut().system_time.0),
            terminal: read.terminal, seal, rows, resume,
        })
    }
}

impl RowDeadlineRead {
    async fn confirm(&self) -> Result<()> {
        let current = self.log.head().await.map_err(keeper_refusal)?;
        if current == self.observed.head { Ok(()) } else { Err(changed()) }
    }
}

fn changed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.cell/row-deadline-read-moved", "The row deadline head changed during the read")
}
