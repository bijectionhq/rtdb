//! Passive enumeration of pending deadline slots at one captured database head.
//! The caller owns clock witnessing and journaling any firing before the read.
use std::{collections::BTreeSet, ops::Bound};

use bincode::Options;
use rtdb_history::row_deadline::{
    DEFAULT_FIRED_PAGE_SIZE, FiredKey, FiredPending, FiredRow, MAX_FIRED_PAGE_SIZE, MAX_ROW_DEADLINE_KEY_BYTES,
    RowAddress, RowRange, Slots,
};
use rtdb_index::read_token::{TokenPayload, TokenSealer};
use rtdb_typed::{model::{MAX_NAME_BYTES, TableName}, pending::{PendingCut, PendingScope}, request_limit::admitted_limit};
use rtdb_value::{
    coord::{DatabaseId, TimedCut}, error::{Anomaly, IncorrectKind, Kind}, labels::ReaderScope,
    timestamp::Timestamp, unit_digest::UnitDigest,
};
use sha2::{Digest as _, Sha256};

use rtdb_history::basis::RestoreLink;
use super::{MemoryDatabase, Result, Table, erasure_fingerprint};

#[path = "pending_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending_step;
use pending_step as step;

/// A live watermark advances only past disclosed keys. A later firing behind
/// the frontier is seen on the next pass from the beginning.
#[derive(Debug)]
pub struct PendingPage {
    pub cut: PendingCut<TimedCut>,
    pub terminal: bool,
    pub last_restore: Option<RestoreLink>,
    pub inherited_restore: Option<rtdb_history::basis::UndoneSpan>,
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
    pub fn may_fire(&self) -> bool { step::may_fire(self.terminal.is_some(), self.undone.is_some()) }

    pub fn page(self, db: &MemoryDatabase) -> Result<PendingOutcome> {
        self.read(db, None)
    }

    /// The caller holds a suspended writer. Include due armed slots at their
    /// scheduled times without writing a firing while the writer is parked.
    pub fn suspended_page(self, db: &MemoryDatabase, lower: Timestamp) -> Result<PendingOutcome> {
        let projected = step::projected_lower(self.terminal.is_some(), self.undone.is_some(), lower);
        self.read(db, projected)
    }

    /// Whether the head, the end of the database and the erase mask are those that the read was prepared under.
    fn stands(&self, db: &MemoryDatabase, end: Option<TimedCut>, erased: &BTreeSet<UnitDigest>) -> Result<bool> {
        Ok(step::head_stands(self.head, db.head, self.terminal == end) && self.context == binding(db.id, self.scope, erased)?)
    }

    fn read(self, db: &MemoryDatabase, suspended: Option<Timestamp>) -> Result<PendingOutcome> {
        db.require_live()?;
        let family = db.erasures.lock().expect("memory erase ledger");
        let erased = family.closed_units(DatabaseId(db.id));
        if !self.stands(db, family.terminal(DatabaseId(db.id)), &erased)? { return Err(Watermark::invalid()); }
        let raw = *self.scope.reader == ReaderScope::Unrestricted;
        if let Some(link) = self.undone {
            return Ok(PendingOutcome::Restored(step::disclosed(raw, Some(link))));
        }
        let after = self.after.as_ref().map(|mark| FiredKey::new(&mark.row, mark.fired, mark.event));
        let start = self.after.as_ref().map(|mark| &mark.row);
        let mut dues = db.pending_rows(self.scope, start, after.as_ref(), step::probe_rows(self.limit), &erased, suspended);
        let through = self.terminal.unwrap_or_else(|| db.cut());
        let next = next_watermark(db, self.context, self.limit, through, &mut dues)?;
        let last_restore = step::disclosed(raw, db.restore_history().next_back());
        let inherited_restore = step::disclosed(raw, db.inherited_restore()).map(RestoreLink::span);
        let terminal = raw && self.terminal.is_some();
        let position = through.basis.position();
        let cut = PendingCut::classify(
            step::disclosed(raw, Some(through)), |cut| cut.basis.position(),
            raw && position != 0 && position <= db.birth_position(), terminal,
            last_restore.is_some() || inherited_restore.is_some(), !dues.is_empty(),
        ).ok_or_else(|| invalid("Inconsistent pending deadline evidence"))?;
        Ok(PendingOutcome::Page(PendingPage { cut, terminal, last_restore, inherited_restore, dues, next }))
    }
}

/// Takes the due past the page away, and seals where the next page goes on. `None` where the page is the last one.
fn next_watermark(
    db: &MemoryDatabase, context: [u8; 32], limit: usize, through: TimedCut, dues: &mut Vec<FiredRow>,
) -> Result<Option<Vec<u8>>> {
    if !step::has_more(dues.len(), limit) { return Ok(None); }
    dues.pop();
    let last = dues.last().ok_or_else(Watermark::invalid)?;
    let bytes = bincode::serialize(&(
        context, through.basis.position(), &last.row, last.slot.fired_at_micros, last.slot.armed.event_id,
    )).map_err(|_| Watermark::invalid())?;
    Ok(Some(TokenSealer::new(db.id).seal::<Watermark>(0, &db.key, &bytes)?.into_bytes()))
}

fn check_range(rows: &RowRange<'_>) -> Result<()> {
    let ends_early = rows.end.is_some_and(|end| end <= rows.start);
    let misnamed = rows.table.is_some_and(|name| TableName::new(&name.schema, &name.table).is_none());
    if step::range_admitted(ends_early, misnamed) { Ok(()) } else { Err(invalid("Invalid pending deadline range")) }
}

/// The first row that a walk looks at: where the page before ended, or where the range of its table starts.
fn first_row(rows: &RowRange<'_>, start: Option<&RowAddress>) -> Bound<RowAddress> {
    start.cloned().or_else(|| rows.table.map(|table| RowAddress { table: table.clone(), row_key: rows.start.to_vec() }))
        .map_or(Bound::Unbounded, Bound::Included)
}

impl MemoryDatabase {
    /// A zero limit selects 64. Values above 128 are refused. A watermark
    /// binds the database, table, range, owner, coordinate window, scope and
    /// erase mask, and permits a different page size on resume.
    pub fn prepare_pending<'a>(
        &self, scope: PendingScope<'a>, after: Option<&[u8]>, limit: u32, now: Timestamp,
    ) -> Result<PendingRead<'a>> {
        self.require_live()?;
        let limit = page_size(limit)?;
        check_range(&scope.rows)?;
        let mut family = self.erasures.lock().expect("memory erase ledger");
        if family.observe_terminal(DatabaseId(self.id), now).is_some_and(|seal| !seal.readable()) {
            return Err(Anomaly::gone("The terminal hold has ended"));
        }
        let context = binding(self.id, scope, &family.closed_units(DatabaseId(self.id)))?;
        let after = after.map(|bytes| self.resumed(context, &scope.rows, bytes)).transpose()?;
        let undone = after.as_ref().and_then(|mark| self.undone_by(mark.cut));
        Ok(PendingRead {
            scope, context, after, limit, head: self.head, terminal: family.terminal(DatabaseId(self.id)), undone,
        })
    }

    /// The watermark that `bytes` seal, if it goes on in the selection of `context`.
    fn resumed(&self, context: [u8; 32], rows: &RowRange<'_>, bytes: &[u8]) -> Result<Watermark> {
        let opened = TokenSealer::new(self.id).open::<Watermark>(0, &self.key, bytes)?;
        let (given, cut, row, fired, event) = bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
            .with_limit(opened.len() as u64).deserialize(opened.as_slice()).map_err(|_| Watermark::invalid())?;
        let mark = Watermark { context: given, cut, row, fired, event };
        if !step::resume_stands(mark.context == context, mark.cut, self.head, rows.contains(&mark.row)) {
            return Err(Watermark::invalid());
        }
        Ok(mark)
    }

    /// Read the currently fired slots without advancing time or consuming a due.
    pub fn pending_deadlines(
        &self, scope: PendingScope<'_>, after: Option<&[u8]>, limit: u32, now: Timestamp,
    ) -> Result<PendingOutcome> {
        self.prepare_pending(scope, after, limit, now)?.page(self)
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

    /// Unrestricted inspection of the live fired index. Timed terminal
    /// images require [Self::pending_deadlines] and a clock reading.
    pub fn fired_deadlines(&self, rows: RowRange<'_>, after: Option<&FiredKey>, limit: u32) -> Result<Vec<FiredRow>> {
        self.require_live()?;
        let family = self.erasures.lock().expect("memory erase ledger");
        if family.seal_record(DatabaseId(self.id)).is_some_and(|seal| seal.retention().is_some()) {
            return Err(Anomaly::gone("Read the terminal image with a clock witness"));
        }
        let erased = family.closed_units(DatabaseId(self.id));
        Ok(self.pending_rows(PendingScope::of_rows(rows), None, after, page_size(limit)?, &erased, None))
    }

    fn pending_rows(
        &self, scope: PendingScope<'_>, start: Option<&RowAddress>, after: Option<&FiredKey>, limit: usize,
        erased: &BTreeSet<UnitDigest>, suspended: Option<Timestamp>,
    ) -> Vec<FiredRow> {
        let mut found = Vec::new();
        if !scope.admits_home() { return found; }
        let rows = scope.rows;
        let held = self.state.deadlines.range::<_, RowAddress>((first_row(&rows, start), Bound::Unbounded));
        for (row, slots) in held {
            match step::row_step(rows.contains(row), rows.table.is_some()) {
                step::RowStep::Visit => {}
                step::RowStep::Skip => continue,
                step::RowStep::End => break,
            }
            let room = step::room(limit, found.len());
            found.extend(self.row_dues(scope, row, slots, after, erased, suspended).into_iter().take(room));
            if step::is_full(found.len(), limit) { break; }
        }
        found
    }

    /// The visible dues of one row behind `after`, in the order of their keys.
    fn row_dues(
        &self, scope: PendingScope<'_>, row: &RowAddress, slots: &Slots, after: Option<&FiredKey>,
        erased: &BTreeSet<UnitDigest>, suspended: Option<Timestamp>,
    ) -> Vec<FiredRow> {
        let lower = suspended.map(|lower| lower.0);
        let deferred = slots.armed().filter(|(_, armed)| step::deferred_due(armed.at_micros, lower))
            .map(|(role, armed)| (role, FiredPending { armed, fired_at_micros: armed.at_micros }));
        let mut pending = slots.pending().chain(deferred).filter(|(role, _)| self.due_visible(scope, row, role, erased))
            .map(|(role, slot)| FiredRow { row: row.clone(), role: role.to_owned(), slot })
            .filter(|fired| step::follows(after.map(|after| fired.key() > *after)))
            .collect::<Vec<_>>();
        pending.sort_by_cached_key(FiredRow::key);
        pending
    }

    fn due_visible(
        &self, scope: PendingScope<'_>, row: &RowAddress, role: &str, erased: &BTreeSet<UnitDigest>,
    ) -> bool {
        match scope.reaction(row, role) {
            Some(admits) => admits && scope.admits_coordinate(0),
            None => self.row_visible(scope, row, erased),
        }
    }

    /// Whether the scope covers the coordinate of the row, and its reader sees the image that stands now.
    fn row_visible(&self, scope: PendingScope<'_>, row: &RowAddress, erased: &BTreeSet<UnitDigest>) -> bool {
        let Some(table) = TableName::new(&row.table.schema, &row.table.table).and_then(|name| self.state.tables.get(&name))
            else { return false };
        let placed = table.def.def.place_by.is_some().then(|| self.row_iids.row_coordinate(&row.table, &row.row_key));
        scope.admits_coordinate(step::coordinate(placed)) && self.image_visible(scope.reader, table, row, erased)
    }

    fn image_visible(&self, reader: &ReaderScope, table: &Table, row: &RowAddress, erased: &BTreeSet<UnitDigest>) -> bool {
        let now = self.cut().system_time;
        let Some(event) = table.rows.get(&row.row_key).and_then(|events| events.at(now.0)) else { return false };
        if event.erased(erased) || self.state.deadline_row_ended(row, erased, self.retention.witnessed_time()) { return false; }
        let Some(image) = event.read_row(&table.def) else { return false };
        let visibility = table.visibility.as_ref();
        step::label_admitted(visibility.is_some(), matches!(reader, ReaderScope::Scoped { .. })) && image.live_at(now.0)
            && reader.for_table(visibility.is_some()).admits(visibility.and_then(|label| image.visibility_label(&label.column)))
    }
}
