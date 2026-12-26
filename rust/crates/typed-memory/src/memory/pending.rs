//! Passive enumeration of pending deadline slots at one captured database head.
//! The caller owns clock witnessing and journaling any firing before the read.
use std::collections::BTreeSet;

use bincode::Options;
use rtdb_history::row_deadline::{
    DEFAULT_FIRED_PAGE_SIZE, FiredKey, FiredPending, FiredRow, MAX_FIRED_PAGE_SIZE, MAX_ROW_DEADLINE_KEY_BYTES,
    RowAddress, RowRange,
};
use rtdb_index::read_token::{TokenPayload, TokenSealer};
use rtdb_typed::{model::{MAX_NAME_BYTES, TableName}, pending::PendingScope, request_limit::admitted_limit};
use rtdb_value::{
    coord::{DatabaseId, TimedCut}, error::{Anomaly, IncorrectKind, Kind}, labels::ReaderScope,
    timestamp::Timestamp, unit_digest::UnitDigest,
};
use sha2::{Digest as _, Sha256};

use rtdb_history::basis::RestoreLink;
use super::{MemoryDatabase, Result, erasure_fingerprint};

/// A live watermark advances only past disclosed keys. A later firing behind
/// the frontier is seen on the next pass from the beginning.
#[derive(Debug)]
pub struct PendingPage {
    pub through: Option<TimedCut>,
    pub terminal: bool,
    pub last_restore: Option<RestoreLink>,
    pub inherited_restore: Option<RestoreLink>,
    pub dues: Vec<FiredRow>,
    pub next: Option<Vec<u8>>,
}

#[derive(Debug)]
pub enum PendingOutcome {
    Page(PendingPage),
    /// The original page cut was undone. Restricted readers learn no coordinates.
    Restored(Option<RestoreLink>),
}

struct Watermark {
    context: [u8; 32],
    cut: u64,
    row: RowAddress,
    fired: i64,
    event: uuid::Uuid,
}

impl TokenPayload for Watermark {
    const PURPOSE: &'static str = "rtdb.typed-memory/pending-watermark/v1";
    const MAX_BYTES: usize = 2 * MAX_ROW_DEADLINE_KEY_BYTES + 4 * MAX_NAME_BYTES + 256;
    fn invalid() -> Anomaly {
        Anomaly::from_code(Kind::Incorrect(IncorrectKind::InvalidPredicate).code(), "Invalid pending deadline watermark")
    }
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

fn page_size(limit: u32) -> Result<usize> {
    admitted_limit(limit, DEFAULT_FIRED_PAGE_SIZE, MAX_FIRED_PAGE_SIZE as usize)
        .ok_or_else(|| invalid("Invalid pending deadline page size"))
}

fn binding(id: [u8; 16], scope: PendingScope<'_>, erased: &BTreeSet<UnitDigest>) -> Result<[u8; 32]> {
    let rows = scope.rows;
    let selection = bincode::serialize(&(id, rows.table, rows.start, rows.end, scope.owner, scope.hashes))
        .map_err(|_| invalid("Invalid pending deadline range"))?;
    Ok(Sha256::new_with_prefix(b"rtdb.typed-memory/pending-selection/v1\0")
        .chain_update(selection).chain_update(scope.paging_context(erasure_fingerprint(erased))).finalize().into())
}

/// Validate a resume before the host advances its clock or fires a journaled
/// slot. Recheck the selection and masks when reading the resulting head.
pub struct PendingRead<'a> {
    scope: PendingScope<'a>,
    context: [u8; 32],
    after: Option<Watermark>,
    limit: usize,
    head: u64,
    terminal: Option<TimedCut>,
    undone: Option<RestoreLink>,
}

impl PendingRead<'_> {
    pub fn may_fire(&self) -> bool { self.terminal.is_none() && self.undone.is_none() }

    pub fn page(self, db: &MemoryDatabase) -> Result<PendingOutcome> {
        self.read(db, None)
    }

    /// The caller holds a suspended writer. Include due armed slots at their
    /// scheduled times without writing a firing while the writer is parked.
    pub fn suspended_page(self, db: &MemoryDatabase, lower: Timestamp) -> Result<PendingOutcome> {
        self.read(db, Some(lower))
    }

    fn read(self, db: &MemoryDatabase, suspended: Option<Timestamp>) -> Result<PendingOutcome> {
        db.require_live()?;
        let family = db.erasures.lock().expect("memory erase ledger");
        let erased = family.closed_units(DatabaseId(db.id));
        if self.head != db.head || self.terminal != family.terminal(DatabaseId(db.id))
            || self.context != binding(db.id, self.scope, &erased)?
        {
            return Err(Watermark::invalid());
        }
        let raw = *self.scope.reader == ReaderScope::Unrestricted;
        if let Some(link) = self.undone {
            return Ok(PendingOutcome::Restored(raw.then_some(link)));
        }
        let after = self.after.as_ref().map(|mark| FiredKey::new(&mark.row, mark.fired, mark.event));
        let start = self.after.as_ref().map(|mark| &mark.row);
        let mut dues = db.pending_rows(self.scope, start, after.as_ref(), self.limit + 1, &erased, suspended.filter(|_| self.terminal.is_none()));
        let through = self.terminal.unwrap_or_else(|| db.cut());
        let next = if dues.len() > self.limit {
            dues.pop();
            let last = dues.last().ok_or_else(Watermark::invalid)?;
            let bytes = bincode::serialize(&(
                self.context, through.basis.position(), &last.row, last.slot.fired_at_micros, last.slot.armed.event_id,
            )).map_err(|_| Watermark::invalid())?;
            Some(TokenSealer::new(db.id).seal::<Watermark>(0, &db.key, &bytes)?.into_bytes())
        } else { None };
        Ok(PendingOutcome::Page(PendingPage {
            through: raw.then_some(through), terminal: raw && self.terminal.is_some(),
            last_restore: db.restore_history().next_back().filter(|_| raw),
            inherited_restore: db.inherited_restore().filter(|_| raw), dues, next,
        }))
    }
}

impl MemoryDatabase {
    /// A zero limit selects 64. Values above 128 are refused. A watermark
    /// binds the database, table, range, owner, coordinate window, scope and
    /// erase mask, and permits a different page size on resume.
    pub fn prepare_pending<'a>(
        &self, scope: PendingScope<'a>, after: Option<&[u8]>, limit: u32,
    ) -> Result<PendingRead<'a>> {
        self.require_live()?;
        let limit = page_size(limit)?;
        let rows = scope.rows;
        if rows.end.is_some_and(|end| end <= rows.start)
            || rows.table.is_some_and(|name| TableName::new(&name.schema, &name.table).is_none())
        {
            return Err(invalid("Invalid pending deadline range"));
        }
        let family = self.erasures.lock().expect("memory erase ledger");
        let context = binding(self.id, scope, &family.closed_units(DatabaseId(self.id)))?;
        let after = if let Some(bytes) = after {
            let opened = TokenSealer::new(self.id).open::<Watermark>(0, &self.key, bytes)?;
            let (given, cut, row, fired, event) = bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
                .with_limit(opened.len() as u64).deserialize(opened.as_slice()).map_err(|_| Watermark::invalid())?;
            let mark = Watermark { context: given, cut, row, fired, event };
            if mark.context != context || mark.cut > self.head || !rows.contains(&mark.row) {
                return Err(Watermark::invalid());
            }
            Some(mark)
        } else { None };
        let undone = after.as_ref().and_then(|mark| self.undone_by(mark.cut));
        Ok(PendingRead {
            scope, context, after, limit, head: self.head, terminal: family.terminal(DatabaseId(self.id)), undone,
        })
    }

    /// Read the currently fired slots without advancing time or consuming a due.
    pub fn pending_deadlines(
        &self, scope: PendingScope<'_>, after: Option<&[u8]>, limit: u32,
    ) -> Result<PendingOutcome> {
        self.prepare_pending(scope, after, limit)?.page(self)
    }

    /// Earliest visible armed deadline. A terminal head has no active timers.
    pub fn next_deadline_for(&self, reader: &ReaderScope) -> Result<Option<Timestamp>> {
        self.require_live()?;
        let family = self.erasures.lock().expect("memory erase ledger");
        if family.terminal(DatabaseId(self.id)).is_some() { return Ok(None); }
        let erased = family.closed_units(DatabaseId(self.id));
        let scope = PendingScope {
            reader, ..PendingScope::of_rows(RowRange { table: None, start: &[], end: None })
        };
        Ok(self.state.deadlines.iter().flat_map(|(row, slots)| slots.armed().map(move |(role, armed)| {
            (row, role, Timestamp(armed.at_micros))
        })).filter(|(row, role, _)| self.due_visible(scope, row, role, &erased)).map(|(_, _, at)| at).min())
    }

    pub fn next_deadline(&self) -> Result<Option<Timestamp>> {
        self.next_deadline_for(&ReaderScope::Unrestricted)
    }

    /// Unrestricted in-process inspection of the fired index. Resumable
    /// consumers use [Self::pending_deadlines] for authenticated progress.
    pub fn fired_deadlines(&self, rows: RowRange<'_>, after: Option<&FiredKey>, limit: u32) -> Result<Vec<FiredRow>> {
        self.require_live()?;
        let family = self.erasures.lock().expect("memory erase ledger");
        let erased = family.closed_units(DatabaseId(self.id));
        Ok(self.pending_rows(PendingScope::of_rows(rows), None, after, page_size(limit)?, &erased, None))
    }

    fn pending_rows(
        &self, scope: PendingScope<'_>, start: Option<&RowAddress>, after: Option<&FiredKey>, limit: usize,
        erased: &BTreeSet<UnitDigest>, suspended: Option<Timestamp>,
    ) -> Vec<FiredRow> {
        if !scope.admits_home() { return Vec::new(); }
        let rows = scope.rows;
        let lower = start.cloned().or_else(|| rows.table.map(|table| RowAddress {
            table: table.clone(), row_key: rows.start.to_vec(),
        }));
        let range = (lower.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Included), std::ops::Bound::Unbounded);
        let mut found = Vec::new();
        for (row, slots) in self.state.deadlines.range::<_, RowAddress>(range) {
            if !rows.contains(row) {
                if rows.table.is_some() { break; }
                continue;
            }
            let deferred = slots.armed().filter_map(|(role, armed)| {
                let lower = suspended?;
                (armed.at_micros <= lower.0).then_some((role, FiredPending { armed, fired_at_micros: armed.at_micros }))
            });
            let mut pending = slots.pending().chain(deferred).filter(|(role, _)| self.due_visible(scope, row, role, erased))
                .map(|(role, slot)| FiredRow { row: row.clone(), role: role.to_owned(), slot })
                .filter(|fired| after.is_none_or(|after| fired.key() > *after))
                .collect::<Vec<_>>();
            pending.sort_by_cached_key(FiredRow::key);
            found.extend(pending.into_iter().take(limit - found.len()));
            if found.len() == limit { break; }
        }
        found
    }

    fn due_visible(
        &self, scope: PendingScope<'_>, row: &RowAddress, role: &str, erased: &BTreeSet<UnitDigest>,
    ) -> bool {
        if let Some(admits) = scope.reaction(row, role) {
            return admits && scope.admits_coordinate(0);
        }
        let Some(table) = TableName::new(&row.table.schema, &row.table.table).and_then(|name| self.state.tables.get(&name))
            else { return false };
        let coordinate = if table.def.def.place_by.is_some() { self.row_iids.row_coordinate(&row.table, &row.row_key) } else { 0 };
        if !scope.admits_coordinate(coordinate) { return false; }
        let now = self.cut().system_time;
        let Some(event) = table.rows.get(&row.row_key).and_then(|events| events.at(now.0)) else { return false };
        if event.erased(erased) || self.state.deadline_row_ended(row, erased, self.retention.witnessed_time()) { return false; }
        let Some(image) = event.read_row(&table.def) else { return false };
        let visibility = table.visibility.as_ref();
        if visibility.is_none() && matches!(scope.reader, ReaderScope::Scoped { .. }) { return false; }
        image.live_at(now.0) && scope.reader.for_table(visibility.is_some())
            .admits(visibility.and_then(|label| image.visibility_label(&label.column)))
    }
}
