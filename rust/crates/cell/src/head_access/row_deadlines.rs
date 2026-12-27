use std::collections::{BTreeMap, BTreeSet};
use rtdb_fold_persisted::{history::RestoreCoverage, read::WholeHeads};
use rtdb_writer::cut_evidence::{CutOpening, HOME_OWNER};
use rtdb_row_deadlines::{EventTimer, NamedSlot, RowDeadlineIndex, RowDeadlineTimer, TimerId};
use rtdb_history::row_deadline::{FiredKey, FiredRow, RowAddress};
use rtdb_budget::memory::MemoryBudget;
use {
    rtdb_log::{deadline::{RowDeadlineHead, RowDeadlineRoots}, scoped_head::HeadObservation},
    rtdb_history::row_deadline::{Armed, FiredPending, Slot},
};
use rtdb_cell_due::{fired_dues::{FiredBody, FiredDue, FiredDuePosition, FiredSelection, after_error}, listing_step::{AfterRefusal, EntryLeft, EntrySeen, SILENT_DATABASES, entry_left, page_ends}};
use rtdb_cell_records::standing::Standing;
use rtdb_database::read_progress::InflightBasis;
use rtdb_database::read_tokens::ReadTokens;
use rtdb_typed::submit::reaction::{ReactionDebt, ReactionDebtSelection};
use rtdb_value::{coord::{TimedCut, WriterEpoch}, error::{Anomaly, Kind, UnsupportedKind}, scope::ScopeFilter};
#[cfg(test)]
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest, Sha256};

use rtdb_cell_records::restore_points::RestoreMark;
use super::due_page::due_page;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadlines_step;
use row_deadlines_step::{CursorRoot, DeadlineHead};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadlines_w34_step;
use row_deadlines_w34_step as page_step;

/// Where a pending-dues page left off: the fired root, cut and writer epoch it was read at, and the fired key
/// (row, then firing) of its last due.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingRowPosition {
    pub root: [u8; 32],
    pub cut: u64,
    pub writer_epoch: WriterEpoch,
    pub terminal: bool,
    pub after: FiredKey,
}

/// Where a scoped pending-dues pass has settled, independent of the cut it was read at (SHARD-v2 R78): the fired key (row,
/// then firing) of the last due a page listed, and the cut that page was read at. A later read resumes strictly after it at
/// any cut, whichever roots have changed since, so a range's pass is not restarted by commits elsewhere. A due that fires
/// behind it, in an earlier row, is found by the next pass from the range's start.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingWatermark {
    pub cut: u64,
    pub after: FiredKey,
}

/// How a pending-dues read resumes: a continuation, bound to the roots, cut and epoch it was read at and expired by any
/// change of them in its scope, or a watermark, bound to none of them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PendingResume {
    Cursor(PendingRowPosition),
    Watermark(PendingWatermark),
}

impl PendingResume {
    /// The cut that the resumed page was read at.
    fn cut(&self) -> u64 {
        match self {
            Self::Cursor(position) => position.cut,
            Self::Watermark(watermark) => watermark.cut,
        }
    }

    /// The last due that the resumed page listed.
    fn into_after(self) -> FiredKey {
        match self {
            Self::Cursor(position) => position.after,
            Self::Watermark(watermark) => watermark.after,
        }
    }
}

impl From<PendingRowPosition> for PendingResume {
    fn from(position: PendingRowPosition) -> Self { Self::Cursor(position) }
}

impl From<PendingWatermark> for PendingResume {
    fn from(watermark: PendingWatermark) -> Self { Self::Watermark(watermark) }
}

pub use rtdb_typed::pending::PendingScope;

pub struct PendingRowDues {
    pub writer_epoch: WriterEpoch,
    pub lineage: [u8; 16],
    pub cut: u64,
    pub time_micros: Option<i64>,
    pub terminal: bool,
    /// What opens `cut`, for a reader of raw progress above the empty prefix.
    pub opening: Option<CutOpening>,
    pub last_restore: Option<RestoreMark>,
    /// The newest restore of an ancestor before this database was born, in the ancestor's positions.
    pub inherited_restore: Option<rtdb_history::basis::UndoneSpan>,
    pub rows: Vec<FiredRowDue>,
    pub resume: Option<PendingRowPosition>,
    /// The last listed due's position, when the page lists any (SHARD-v2 R78).
    pub watermark: Option<PendingWatermark>,
}

pub struct ReactionDebtRead {
    pub holder: Db,
    pub through: TimedCut,
    pub slots_root: Option<[u8; 32]>,
    pub debt: ReactionDebt,
}

#[derive(Debug)]
pub enum PendingRowDuesError {
    Read(SealedChangesError),
    CursorExpired { last_restore: Option<RestoreMark> },
    /// A resumed cursor or watermark was read inside an in-place restore's undone interval `(cap, marker)`: the mark of
    /// the newest such restore, or `None` for a restricted scope, to which the cap, marker and time are not disclosed.
    Restored(Option<RestoreMark>),
}

impl From<Anomaly> for PendingRowDuesError {
    fn from(error: Anomaly) -> Self { Self::Read(SealedChangesError::Read(error)) }
}

impl From<SealedChangesError> for PendingRowDuesError {
    fn from(error: SealedChangesError) -> Self { Self::Read(error) }
}

impl SealedChangesReader {
    /// The immutable fork-family identity of the database whose dues are being listed.
    pub async fn due_lineage(&self, database: Uuid) -> Result<[u8; 16]> {
        rtdb_lineage::lineage_secrets::lineage_of(self.views.opener().store().as_ref(), database)
            .await.map(|lineage| *lineage.as_bytes())
    }
}




/// A typed row's cell, located by its table's placement in the head: `Home` for a table no placement declares.
fn row_cell_at_head(head: &rtdb_database::read_capture::CapturedHead, table: &rtdb_value::id::TableRef, row_key: &[u8]) -> Result<rtdb_value::cell::Cell> {
    Ok(match rtdb_value::place::split_key(row_key) {
        Some((name, _)) => {
            let locality = rtdb_value::id::EntityId::Binary(name.to_vec());
            head.row_iids(table).cell(&rtdb_value::id::EntityId::Binary(row_key.to_vec()), Some(&locality))
                .unwrap_or(rtdb_value::cell::Cell::Home)
        }
        None => rtdb_value::cell::Cell::Home,
    })
}

/// The placement coordinate of a due's row (SHARD-v2 R78, [`PendingScope`]): its cell's, and 0 for a row at home and for a
/// reaction custody address, which lies at its member place's anchor cell.
fn due_coordinate(head: &rtdb_database::read_capture::CapturedHead, row: &RowAddress) -> Result<u32> {
    if rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_some() {
        return Ok(0);
    }
    Ok(row_deadlines_step::coordinate_or_home(row_cell_at_head(head, &row.table, &row.row_key)?.coordinate()))
}


struct RowDeadlineRead {
    observed: HeadObservation,
    log: DatabaseLog,
    view: CutView,
    terminal: bool,
    roots: RowDeadlineRoots,
}

/// Decides whether a caller may see one fired deadline: the caller's authority over its table and database.
///
/// The paged read applies it to every index entry before the entry is counted, verified or named by a position
/// (SHARD-v2 R30), so a refused entry never shapes a page's order, boundary or token. The walk of databases
/// ([`HeadAccess::fired_databases`]) passes a database at the first entry it refuses.
#[async_trait::async_trait]
pub trait FiredDueGate: Send {
    async fn admits(&mut self, due: &FiredDue) -> Result<bool>;

    /// Whether the caller may hear that a deadline of `db` cannot be told, where the entry itself cannot be read.
    async fn admits_database(&mut self, db: Db) -> Result<bool>;
}

/// The most due-queue index entries one page of armed deadlines examines.
pub const ARMED_DEADLINE_SCAN: usize = 1024;

/// The most fired-index entries one page of fired, unclaimed deadlines examines.
pub const FIRED_DEADLINE_SCAN: usize = 1024;

/// One fired, unclaimed row deadline: the logical database, writer epoch, and owner whose slot the read accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredRowDue {
    pub db: Db,
    /// The name its slot has outside the index.
    pub id: TimerId,
    pub writer_epoch: WriterEpoch,
    pub owner: u32,
    pub row: FiredRow,
}

/// One database's fired, unclaimed row deadlines, read up to a bound.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseFiredDues {
    pub dues: Vec<FiredRowDue>,
    /// The database may hold more than `dues`: its entries go on past the bound, or one of them cannot be judged now.
    pub clipped: bool,
    /// The database gave no answer, and the rest of its entries was not judged.
    pub silent: bool,
}

/// One page of fired, unclaimed row deadlines, and where the next page resumes when this one stopped early.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredDuePage {
    pub dues: Vec<FiredRowDue>,
    /// The databases of which the page passed an entry that cannot be judged now. The caller asks again for their deadlines.
    pub unjudged: BTreeSet<Db>,
    /// How many keys the page passed that name no database. A fired deadline may stand behind each.
    pub unnamed: u64,
    pub resume: Option<FiredDuePosition>,
}

/// What a database's head says of one entry of the pool's fired index.
enum FiredStanding {
    /// Its slot holds the entry's event fired and pending: it is listed.
    Pending { writer_epoch: WriterEpoch, row: FiredRow },
    /// It does not, and this becomes of the entry.
    Unlisted(EntryLeft),
}

/// What a reader makes of one entry.
pub(super) enum JudgedFired {
    Listed(FiredRowDue),
    /// No fired deadline stands behind it.
    Nothing,
    /// One may stand that cannot be told now.
    Unjudged,
}

impl HeadAccess {

    /// One page of `pool`'s armed row deadlines whose due time lies in `window` (inclusive, Store microseconds) and
    /// that `select` admits: read from the due queue's per-shard time index ([`rtdb_cell_due::due_queue::DueRegisters::armed_row_deadlines`]),
    /// never from a database's own log, so a page costs one list per due shard it reaches and one subject read per
    /// listed entry, at most [`ARMED_DEADLINE_SCAN`] entries, whatever the number of databases. The queue names no row and
    /// may still name an ended deadline, so a page leaves only through [`Self::clear_deadlines`], which resolves the rows.
    /// `admits` is the caller's authority: a deadline that it refuses is neither counted nor named by the resume position.
    pub async fn armed_row_deadlines(
        &self, pool: &str, window: (i64, i64), resume: Option<&ArmedDeadlinePosition>, limit: usize,
        admits: impl ArmedDueGate, select: impl Fn(Db, &EventTimer) -> bool,
    ) -> Result<ArmedDeadlinePage> {
        let window = (rtdb_cell_due::pacing::pacing_millis(window.0), window.1.div_euclid(1_000));
        self.registers.timers()
            .armed_row_deadlines(&Pool::new(pool), window, resume, limit, ARMED_DEADLINE_SCAN, admits, select).await
    }

    /// One page of `pool`'s fired, unclaimed row deadlines for one table or a table-name prefix, purpose and row-key prefix.
    /// The fired index orders the results by database and timer, with table name first for a prefix. It names no row, so
    /// the row-key prefix is judged on the slot that the database's head resolves.
    /// Each hit is verified against the head that owns its slot and listed only while that event is fired and pending.
    ///
    /// A page examines at most [`FIRED_DEADLINE_SCAN`] entries and lists at most `limit`; each examined entry costs one
    /// head read and one slot read of its database, and the selection's entries are the only ones listed, so a page
    /// costs what the fired deadlines it reaches cost, never an armed deadline or a database without one. An entry found
    /// spurious is forgotten unless it was recorded again meanwhile, so it costs one page once.
    /// A fork's own slots may still hold a row an ancestor erased, so a page leaves only through [`Self::clear_deadlines`].
    /// An entry that cannot be judged now is passed, and the page names its database. A key that names no database is passed
    /// and counted, and an operator is told of it.
    ///
    /// `admits` is the caller's authority and is applied to each entry first, before it is counted, verified or named
    /// by a position: an entry it refuses is skipped as though the index did not hold it, so it never shapes the order,
    /// a page boundary or the resume position, and a caller's tokens are those of an index without its refused entries.
    pub async fn fired_row_deadlines(
        &self, pool: &str, selection: &FiredSelection<'_>, resume: Option<&FiredDuePosition>, limit: usize,
        mut admits: impl FiredDueGate,
    ) -> Result<FiredDuePage> {
        let pool = Pool::new(pool);
        let fired = self.registers.fired_dues();
        let mut dues = Vec::new();
        let mut unjudged = BTreeSet::new();
        let mut unnamed = 0;
        let mut examined = 0;
        let mut silent = SILENT_DATABASES;
        // `scan` walks the index; `after` is the position of the last entry the caller may see, the only one a token names.
        let mut scan = resume.map(|resume| resume.name().to_owned());
        let mut after = resume.cloned();
        loop {
            let want = (FIRED_DEADLINE_SCAN - examined).min(rtdb_cell_due::fired_dues::LIST_PAGE);
            let page = fired.row_page(&pool, selection, scan.as_deref(), want).await?;
            for entry in page.names {
                let Some(entry) = entry else {
                    unnamed += 1;
                    continue;
                };
                let admitted = match &entry.body {
                    FiredBody::Gone => continue,
                    FiredBody::Read(due) => admits.admits(due).await?,
                    FiredBody::Unread(_) => admits.admits_database(entry.db).await?,
                };
                if !admitted { continue; }
                examined += 1;
                after = Some(entry.at);
                let judged = match entry.body {
                    FiredBody::Gone => JudgedFired::Nothing,
                    FiredBody::Read(due) if !selection.admits(&due) => JudgedFired::Nothing,
                    FiredBody::Read(due) => self.judged_fired(&pool, due, &mut silent).await?,
                    FiredBody::Unread(error) => unread_fired(entry.db, &error),
                };
                match judged {
                    JudgedFired::Listed(due) if selection.admits_row(&due.row.row) => dues.push(due),
                    JudgedFired::Listed(_) | JudgedFired::Nothing => {}
                    JudgedFired::Unjudged => { unjudged.insert(entry.db); }
                }
                if page_ends(dues.len(), limit, examined, FIRED_DEADLINE_SCAN, silent) {
                    return Ok(FiredDuePage { dues, unjudged, unnamed, resume: after });
                }
            }
            scan = page.through;
            if scan.is_none() { return Ok(FiredDuePage { dues, unjudged, unnamed, resume: None }); }
        }
    }

    /// `db`'s fired, unclaimed row deadlines in `pool`, at most `limit`, read from the pool's fired index by database and
    /// verified as [`Self::fired_row_deadlines`] verifies them. The pool watch's row dues are read here. A database that
    /// cannot be read answers as clipped, so that it does not end the watch of every other one.
    pub async fn fired_row_deadlines_of(&self, pool: &str, db: Db, limit: usize) -> Result<DatabaseFiredDues> {
        let pool = Pool::new(pool);
        // The index is counted before its entries are verified: a spurious one takes a place, so fewer than `limit`
        // dues do not mean that the index ended.
        match self.registers.fired_dues().of_database(&pool, db, limit.saturating_add(1)).await {
            Err(error) if matches!(after_error(&error, 0, 0), AfterRefusal::Names { .. }) => {
                unread_fired(db, &error);
                Ok(DatabaseFiredDues { dues: Vec::new(), clipped: true, silent: false })
            }
            listed => self.judge_listed(&pool, listed?, limit).await,
        }
    }

    /// Judges the first `limit` of the entries that the index lists for one database.
    async fn judge_listed(&self, pool: &Pool, mut listed: Vec<FiredDue>, limit: usize) -> Result<DatabaseFiredDues> {
        let (kept, mut clipped) = due_page(listed.len(), limit);
        listed.truncate(kept);
        let mut dues = Vec::new();
        let mut silent = SILENT_DATABASES;
        for due in listed {
            match self.judged_fired(pool, due, &mut silent).await? {
                JudgedFired::Listed(due) => dues.push(due),
                JudgedFired::Nothing => {}
                JudgedFired::Unjudged => clipped = true,
            }
            if row_deadlines_step::gave_no_answer(silent, SILENT_DATABASES) { break; }
        }
        Ok(DatabaseFiredDues { dues, clipped, silent: row_deadlines_step::gave_no_answer(silent, SILENT_DATABASES) })
    }

    /// [`Self::verified_fired`], where a database that cannot be read is not judged and ends no page. `silent` counts how many
    /// more in a row may give no answer.
    pub(super) async fn judged_fired(&self, pool: &Pool, due: FiredDue, silent: &mut usize) -> Result<JudgedFired> {
        let db = due.db;
        let error = match self.verified_fired(pool, due).await {
            Ok(judged) => {
                *silent = SILENT_DATABASES;
                return Ok(judged);
            }
            Err(error) => error,
        };
        let AfterRefusal::Names { silent: left } = after_error(&error, 0, *silent) else { return Err(error) };
        *silent = left;
        Ok(unread_fired(db, &error))
    }

    /// Lists `due` when its database's head holds it fired and pending, and forgets it when no deadline stands behind it. It
    /// lists the entry before it reads the head again, and forgets only what it listed, so it never takes the entry of a
    /// deadline that a restore made pending meanwhile. Such an entry is not judged: it was seen gone, and it stands.
    async fn verified_fired(&self, pool: &Pool, due: FiredDue) -> Result<JudgedFired> {
        match self.fired_standing(pool, &due).await? {
            FiredStanding::Pending { writer_epoch, row } => Ok(JudgedFired::Listed(FiredRowDue {
                db: due.db, id: due.timer.id, writer_epoch, owner: HOME_OWNER, row,
            })),
            FiredStanding::Unlisted(EntryLeft::NotYet) => Ok(JudgedFired::Nothing),
            FiredStanding::Unlisted(EntryLeft::Unjudged) => Ok(JudgedFired::Unjudged),
            FiredStanding::Unlisted(EntryLeft::Forget) => {
                let fired = self.registers.fired_dues();
                let listed = fired.listed(pool, due).await?;
                if let FiredStanding::Unlisted(EntryLeft::Forget) = self.fired_standing(pool, &listed.due).await?
                    && fired.forget_listed(&listed).await?
                {
                    return Ok(JudgedFired::Nothing);
                }
                Ok(JudgedFired::Unjudged)
            }
        }
    }

    async fn fired_standing(&self, pool: &Pool, due: &FiredDue) -> Result<FiredStanding> {
        rtdb_cell_due::due_runner::row_deadlines::require_home_target(due.timer.target)?;
        if self.registers.control_records().holds_incoming_dues(&self.cell, pool, due.db).await? {
            return Ok(FiredStanding::Unlisted(entry_left(EntrySeen::Incoming)));
        }
        let log = self.logs.of(pool).await?.database(due.db.0);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(FiredStanding::Unlisted(entry_left(EntrySeen::NoHead))),
            Err(error) => return Err(keeper_refusal(error)),
        };
        if observed.head.pool != log.db.pool {
            let route = self.registers.control_records().read_route(&self.cell, due.db).await?;
            let routed_away = route.is_some_and(|route| route.value.pool != *pool);
            return Ok(FiredStanding::Unlisted(entry_left(EntrySeen::Elsewhere { routed_away })));
        }
        let read = log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)?;
        let Some((_, roots)) = readable_roots(read, false) else { return Ok(FiredStanding::Unlisted(entry_left(EntrySeen::Ended))) };
        self.slot_standing(&observed, roots, due).await
    }

    /// What the slots of an open head say of `due`.
    async fn slot_standing(&self, observed: &HeadObservation, roots: RowDeadlineRoots, due: &FiredDue) -> Result<FiredStanding> {
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(self.registers.deadlines(), &memory, self.cell.as_str(), due.db);
        Ok(match index.named_slot(roots, due.timer.id).await? {
            Some(NamedSlot { row, role, slot: Slot::FiredPending(slot) }) =>
                FiredStanding::Pending { writer_epoch: observed.writer_epoch, row: FiredRow { row, role, slot } },
            Some(NamedSlot { slot: Slot::Armed(_), .. }) => FiredStanding::Unlisted(entry_left(EntrySeen::Armed)),
            None => FiredStanding::Unlisted(entry_left(EntrySeen::NoSlot)),
        })
    }

    async fn row_deadline_read(
        &self, reader: &SealedChangesReader, pool: &str, admitted: AdmittedDatabase, admit_terminal: bool,
    ) -> std::result::Result<RowDeadlineRead, SealedChangesError> {
        let database = admitted.uuid();
        if reader.views.pool().as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable).into()); }
        self.require_unquarantined(reader.views.pool(), Db(database)).await?;
        let log = self.logs.of(reader.views.pool()).await?.database(database);
        let observed = self.observed_or_gone(&log, database).await?;
        let read = log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)?;
        let Some((terminal, roots)) = readable_roots(read, admit_terminal) else {
            let records = self.registers.control_records();
            return Err(SealedChangesError::Gone(head_evidence::ended(&records, &self.cell, Db(database), &observed.head.value).await?));
        };
        let db_id = rtdb_value::coord::DatabaseId::from(database);
        let selector = if terminal {
            let hold = self.confirm_sealed_hold(reader, pool, admitted).await?;
            if hold.head != observed.head { return Err(changed().into()); }
            HeadSelector::Sealed(hold)
        } else {
            HeadSelector::Observed(observed.head.clone())
        };
        // The writer replaced the segment that this head names. The caller asks again and gets the next one.
        let view = reader.views.open_cut_view(db_id, selector).await
            .map_err(|error| if error.code == rtdb_log::errors::HEAD_MOVED { changed() } else { error })?;
        Ok(RowDeadlineRead { log, observed, view, terminal, roots })
    }

    async fn observed_or_gone(&self, log: &DatabaseLog, database: Uuid) -> std::result::Result<HeadObservation, SealedChangesError> {
        match log.observe_head().await {
            Ok(observed) => Ok(observed),
            Err(Refusal::NotFound) => {
                let records = self.registers.control_records();
                Err(SealedChangesError::Gone(head_evidence::headless(&records, &self.cell, Db(database)).await?))
            }
            Err(error) => Err(keeper_refusal(error).into()),
        }
    }

    pub async fn pending_row_dues(
        &self, reader: &SealedChangesReader, pool: &str, database: AdmittedDatabase,
        scope: PendingScope<'_>, resume: Option<PendingResume>, limit: usize,
    ) -> std::result::Result<PendingRowDues, PendingRowDuesError> {
        self.open_pending_row_dues(reader, pool, database, scope).await?.page(resume, limit).await
    }

    /// Certify the selected reaction's slot debt from exactly one authoritative deadline holder.
    pub async fn reaction_debt(
        &self, reader: &SealedChangesReader, pool: &str, database: AdmittedDatabase, place: &ReactionDebtSelection,
    ) -> std::result::Result<Cleared<ReactionDebtRead>, SealedChangesError> {
        let read = self.row_deadline_read(reader, pool, database, false).await?;
        let head = read.view.handle().applied_head().await?;
        let admission = read.view.handle().admit_replica_read(&head, Some(head.cut().basis.position())).await?;
        let head = admission.mask(&head);
        let holder = Db(database.uuid());
        let tables = std::slice::from_ref(&place.ordinary().table);
        head.check_erasure_pending(head.cut(), tables).await?;
        let roots = read.roots;
        let index = RowDeadlineIndex::new(self.registers.deadlines(), &reader.views.opener().settings().memory, self.cell.as_str(), holder);
        let debt = index.reaction_debt(roots, place).await?;
        read.confirm().await?;
        let debt = ReactionDebtRead { holder, through: head.cut(), slots_root: roots.slots, debt };
        Ok(read.view.handle().clear_family(&InflightBasis::of(&head), None, debt).await?)
    }

    pub async fn open_pending_row_dues<'a>(
        &'a self, reader: &'a SealedChangesReader, pool: &str, database: AdmittedDatabase, scope: PendingScope<'a>,
    ) -> std::result::Result<PendingDuesRead<'a>, PendingRowDuesError> {
        let read = self.row_deadline_read(reader, pool, database, true).await?;
        let head = read.view.handle().applied_head().await?;
        let admission = read.view.handle().admit_replica_read(&head, Some(head.cut().basis.position())).await?;
        let head = admission.mask(&head);
        let suspended = !read.terminal && Standing::read_live(&read.log, &read.observed.head).await?.is_suspended();
        Ok(PendingDuesRead { access: self, reader, database, scope, read, head, suspended, asked: WholeHeads::default() })
    }

}

/// What every step of one page reads of its capture.
#[derive(Clone, Copy)]
struct PageBasis {
    writer_epoch: WriterEpoch,
    lineage: [u8; 16],
    cut: u64,
    /// How far the page has read. A restore goes on past `cut` before the next batch of rows does.
    progress: u64,
    /// Whether the reader may see positions, epochs and restores.
    raw_progress: bool,
    last_restore: Option<RestoreMark>,
    /// The roots of the home owner, for a scope that admits it.
    home_roots: Option<RowDeadlineRoots>,
    /// What a continuation of this page is bound to.
    cursor_root: Option<[u8; 32]>,
}

/// A passive capture of the live or sealed image and the selected owners, used on the caller's task.
pub struct PendingDuesRead<'a> {
    access: &'a HeadAccess,
    reader: &'a SealedChangesReader,
    database: AdmittedDatabase,
    scope: PendingScope<'a>,
    read: RowDeadlineRead,
    head: CapturedHead,
    suspended: bool,
    /// The rows of old erases that this capture read from the ledger, to judge which deadlines ended.
    asked: WholeHeads,
}

impl PendingDuesRead<'_> {
    pub fn read_tokens(&self) -> ReadTokens { self.read.view.handle().read_tokens() }

    /// The stable part of a paging context, independent of data advances at any selected owner.
    pub fn paging_context(&self) -> [u8; 32] {
        self.scope.paging_context(self.head.erasure_fingerprint())
    }

    /// Clears what was rendered from this capture once its family, and then the capture itself, are rechecked.
    pub async fn clear<T>(&self, rendered: T) -> std::result::Result<Cleared<T>, PendingRowDuesError> {
        let rendered = self.read.view.handle().clear_family(&InflightBasis::of(&self.head), None, rendered).await?;
        // The confirmed head includes the annex that supplied suspension standing.
        self.read.confirm().await?;
        if self.read.terminal {
            self.access.confirm_sealed_hold(self.reader, self.reader.views.pool().as_str(), self.database).await?;
        }
        Ok(rendered)
    }

    /// Whether the row of `due` is visible to this reader and its deadline has not ended.
    async fn due_stands(&self, due: &FiredRow) -> Result<bool> {
        if let Some(admits) = self.scope.reaction(&due.row, &due.role) {
            return Ok(admits);
        }
        Ok(self.row_visible(&due.row).await?
            && !deadline_has_ended(
                &self.head, &self.read.view.handle().files(), &due.row, &due.role, due.slot.fired_at_micros,
                &self.asked, &self.reader.views.opener().settings().memory,
            ).await?)
    }

    async fn row_visible(&self, row: &RowAddress) -> Result<bool> {
        let scope = (*self.scope.reader != ScopeFilter::Unrestricted).then_some(self.scope.reader);
        row_is_visible(&self.head, &self.read.view.handle().files(), row, scope).await
    }

    pub async fn page(
        &self, resume: Option<PendingResume>, limit: usize,
    ) -> std::result::Result<PendingRowDues, PendingRowDuesError> {
        if !row_deadlines_step::page_size(limit) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PENDING_ROW_DUES, "Invalid pending row due page size").into());
        }
        let basis = self.page_basis();
        let start_after = self.resumed_after(&basis, resume)?;
        let rows = self.home_dues(&basis, start_after, limit).await?;
        self.told(basis, rows, limit).await
    }

    fn page_basis(&self) -> PageBasis {
        let Self { scope, read, head, suspended, .. } = self;
        let suspended = *suspended;
        let cut = head.cut().basis.position();
        let lineage = head.state().meta.lineage_id().0;
        let last_restore = match head.restore_coverage(head.state().ordering_position()) {
            RestoreCoverage::Last(mark) => Some(RestoreMark {
                cap: rtdb_value::coord::Version(mark.position),
                at: rtdb_value::coord::Version(mark.at),
                cap_time_micros: mark.cap_time_micros(),
            }),
            RestoreCoverage::None => None,
        };
        // A restore marker advances paging before the next row batch advances the exactly sealed data cut.
        let progress = row_deadlines_step::progress(cut, last_restore.map(|mark| mark.at.0));
        let home_roots = scope.admits_home().then_some(read.roots);
        // A continuation is bound to the roots of the owners in its scope alone (SHARD-v2 R78): another owner's commit
        // leaves it valid.
        let cursor_root = home_roots.and_then(|roots| home_cursor_root(roots, suspended));
        PageBasis {
            writer_epoch: read.observed.writer_epoch, lineage, cut, progress,
            raw_progress: *scope.reader == ScopeFilter::Unrestricted, last_restore, home_roots, cursor_root,
        }
    }

    /// The due that the page starts after, once its resume is known to stand.
    fn resumed_after(
        &self, basis: &PageBasis, resume: Option<PendingResume>,
    ) -> std::result::Result<Option<FiredKey>, PendingRowDuesError> {
        let Self { read, head, .. } = self;
        let PageBasis { writer_epoch, progress, raw_progress, last_restore, cursor_root, .. } = *basis;
        let resumed_cut = resume.as_ref().map(PendingResume::cut);
        // A resume read inside a restore's undone interval is refused, for every scope, before any expiry: never a
        // silent restart over rows the consumer may already have settled (pc-d1's bounded undone interval).
        if let Some(resumed_cut) = resumed_cut && let Some(undone) = head.state().meta.undone_restore(resumed_cut) {
            let mark = RestoreMark {
                cap: rtdb_value::coord::Version(undone.position),
                at: rtdb_value::coord::Version(undone.at),
                cap_time_micros: undone.cap_time_micros(),
            };
            return Err(PendingRowDuesError::Restored(raw_progress.then_some(mark)));
        }
        if raw_progress && let Some(PendingResume::Cursor(position)) = &resume
            && !row_deadlines_step::cursor_stands(
                Some(position.root) == cursor_root, position.cut, progress, position.writer_epoch == writer_epoch, position.terminal == read.terminal,
            )
        {
            return Err(PendingRowDuesError::CursorExpired { last_restore });
        }
        Ok(resume.map(PendingResume::into_after))
    }

    /// The dues of the home owner after `start_after`, in the order of their keys: those of a page, and one more where another
    /// page follows.
    async fn home_dues(&self, basis: &PageBasis, start_after: Option<FiredKey>, limit: usize) -> Result<Vec<FiredRowDue>> {
        let Self { access, reader, database, suspended, .. } = self;
        let PageBasis { writer_epoch, home_roots, .. } = *basis;
        let database = database.uuid();
        let memory = &reader.views.opener().settings().memory;
        let mut rows = Vec::new();
        // A database that never set a deadline has no index, and so no names.
        if let Some(roots) = home_roots.filter(|roots| roots.fired.is_some() || roots.slots.is_some()) {
            let index = RowDeadlineIndex::new(access.registers.deadlines(), memory, access.cell.as_str(), Db(database));
            let names = index.names().await?;
            let list = |row: FiredRow| FiredRowDue {
                db: Db(database), id: names.id(&row.row, &row.role, row.slot.armed.event_id), writer_epoch, owner: HOME_OWNER, row,
            };
            rows = self.fired_dues(&index, roots, start_after.clone(), limit, &list).await?;
            if *suspended {
                rows.extend(self.armed_dues(&index, roots, start_after.as_ref(), limit, &list).await?);
                rows.sort_by_key(|due| due.row.key());
                rows.truncate(page_step::with_next(limit));
            }
        }
        Ok(rows)
    }

    /// The fired dues after `fired_after`, read in batches until a page and the row after it are found.
    async fn fired_dues(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, mut fired_after: Option<FiredKey>, limit: usize,
        list: &(impl Fn(FiredRow) -> FiredRowDue + Sync),
    ) -> Result<Vec<FiredRowDue>> {
        let Self { scope, head, .. } = self;
        let selection = scope.rows;
        let mut rows = Vec::new();
        if roots.fired.is_some() {
            let mut last = page_step::batch_size();
            while page_step::scans_on(rows.len(), limit, last) {
                let mut scanned = Vec::new();
                index.visit_fired(roots.fired, selection, fired_after.as_ref(), |row| {
                    scanned.push(row);
                    Ok(page_step::takes_more(scanned.len()))
                }).await?;
                last = scanned.len();
                for row in scanned {
                    fired_after = Some(row.key());
                    if scope.admits_coordinate(due_coordinate(head, &row.row)?) && self.due_stands(&row).await? {
                        rows.push(list(row));
                        if rows.len() > limit { break; }
                    }
                }
            }
        }
        Ok(rows)
    }

    /// The deadlines of a suspended database that would have fired by now. No writer fires them, so each is due as it stands.
    async fn armed_dues(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, start_after: Option<&FiredKey>, limit: usize,
        list: &(impl Fn(FiredRow) -> FiredRowDue + Sync),
    ) -> Result<Vec<FiredRowDue>> {
        match roots.slots {
            None => Ok(Vec::new()),
            Some(_) => {
                let now_micros = KeeperTime::new(&self.read.log).witness().await?.lower().0;
                let mut deferred = self.lapsed(index, roots, start_after, now_micros).await?;
                deferred.sort_by_key(FiredRow::key);
                let mut visible_deferred = Vec::new();
                for row in deferred {
                    if self.due_stands(&row).await? {
                        visible_deferred.push(list(row));
                        if visible_deferred.len() > limit { break; }
                    }
                }
                Ok(visible_deferred)
            }
        }
    }

    /// The armed deadlines in this scope after `start_after` whose time is at or before `now_micros`.
    async fn lapsed(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, start_after: Option<&FiredKey>, now_micros: i64,
    ) -> Result<Vec<FiredRow>> {
        let Self { scope, head, .. } = self;
        let selection = scope.rows;
        let mut deferred = Vec::new();
        index.visit_armed(roots, |timer| {
            if timer.at_micros <= now_micros {
                let row = fired_as_armed(timer);
                if start_after.is_none_or(|after| row.key() > *after) && selection.contains(&row.row) {
                    match due_coordinate(head, &row.row) {
                        Ok(coordinate) if scope.admits_coordinate(coordinate) => deferred.push(row),
                        Ok(_) => {}
                        Err(error) => return std::future::ready(Err(error)),
                    }
                }
            }
            std::future::ready(Ok(()))
        }).await?;
        Ok(deferred)
    }

    /// The page over `rows`, told as far as its reader may know, once the capture is rechecked.
    async fn told(
        &self, basis: PageBasis, mut rows: Vec<FiredRowDue>, limit: usize,
    ) -> std::result::Result<PendingRowDues, PendingRowDuesError> {
        let Self { read, head, .. } = self;
        let PageBasis { writer_epoch, lineage, cut, progress, raw_progress, last_restore, cursor_root, .. } = basis;
        // A restricted page advances only over disclosed entries. Its next page reopens the same projection
        // after that visible key, independent of raw roots and cuts.
        let root = page_step::told_root(raw_progress, cursor_root, [0; 32]);
        let epoch = WriterEpoch(page_step::told_epoch(raw_progress, writer_epoch.0));
        let terminal = page_step::told_end(raw_progress, read.terminal);
        // Every continuation and watermark carries the real read position inside its sealed token, which a restricted
        // page never discloses otherwise, so a later resume is judged against the restore lineage as a raw one is.
        let resume = if row_deadlines_step::goes_on(rows.len(), limit) {
            rows.pop();
            root.zip(rows.last()).map(|(root, last)| PendingRowPosition {
                root, cut: progress, writer_epoch: epoch, terminal, after: last.row.key(),
            })
        } else { None };
        let watermark = rows.last().map(|last| PendingWatermark { cut: progress, after: last.row.key() });
        let opening = if row_deadlines_step::needs_opening(raw_progress, cut) {
            let opening = read.view.handle().read_parked_cut_opening(cut, &read.log).await?;
            Some(opening.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::FRAME_UNAVAILABLE, "The pending due cut has no Exact frame"))?)
        } else { None };
        self.clear(()).await.map(drop)?;
        let sealed_position = row_deadlines_step::told_cut(raw_progress, cut);
        Ok(PendingRowDues {
            writer_epoch, lineage, cut: sealed_position, time_micros: row_deadlines_step::told_time(sealed_position, head.cut().system_time.0),
            terminal, opening, last_restore: last_restore.filter(|_| raw_progress),
            inherited_restore: head.state().meta.inherited_restore().filter(|_| raw_progress), rows, resume, watermark,
        })
    }
}

/// An armed deadline whose time has come, as the due it would be had a writer fired it then.
fn fired_as_armed(timer: RowDeadlineTimer) -> FiredRow {
    FiredRow {
        row: RowAddress { table: timer.table, row_key: timer.row_key },
        role: timer.role,
        slot: FiredPending {
            armed: Armed { at_micros: timer.at_micros, event_id: timer.event_id },
            fired_at_micros: timer.at_micros,
        },
    }
}

impl RowDeadlineRead {
    async fn confirm(&self) -> Result<()> {
        let current = self.log.head().await.map_err(keeper_refusal)?;
        if current == self.observed.head { Ok(()) } else { Err(changed()) }
    }
}


/// The roots that a reader takes from a head, and whether they are those of an ended database. Only a reader that admits a
/// terminal image reads the fired deadlines that a frozen head keeps.
fn readable_roots(read: RowDeadlineHead, admit_terminal: bool) -> Option<(bool, RowDeadlineRoots)> {
    let (open, frozen, roots) = match read {
        RowDeadlineHead::Open(roots) => (true, false, roots),
        RowDeadlineHead::Frozen { fired, .. } => (false, true, RowDeadlineRoots { slots: None, fired }),
        RowDeadlineHead::Gone => (false, false, RowDeadlineRoots::default()),
    };
    match row_deadlines_step::deadline_head(open, frozen, admit_terminal) {
        DeadlineHead::Live => Some((false, roots)),
        DeadlineHead::Terminal => Some((true, roots)),
        DeadlineHead::Ended => None,
    }
}

/// Tells the operator which database cannot be read. Its deadlines are not judged.
pub(super) fn unread_fired(db: Db, error: &Anomaly) -> JudgedFired {
    tracing::warn!(database = %db, code = %error.code.name, "The fired deadlines of a database cannot be read");
    JudgedFired::Unjudged
}

fn home_cursor_root(roots: RowDeadlineRoots, suspended: bool) -> Option<[u8; 32]> {
    match row_deadlines_step::cursor_root(suspended, roots.fired.is_some(), roots.slots.is_some()) {
        CursorRoot::Fired => roots.fired,
        CursorRoot::Nothing => None,
        CursorRoot::Both => Some(suspended_root(roots)),
    }
}

/// Binds the fired and the armed root, each with whether it is there.
fn suspended_root(roots: RowDeadlineRoots) -> [u8; 32] {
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
    digest.finalize().into()
}

fn changed() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::ROW_DEADLINE_READ_MOVED, "The row deadline head changed during the read")
}

const ROW_DEADLINE_VISIBILITY_READ_BYTES: u64 = 64 << 20;

async fn row_is_visible(
    head: &rtdb_database::read_capture::CapturedHead,
    storage: &rtdb_database::read_files::DatabaseFiles,
    row: &RowAddress,
    scope: Option<&ScopeFilter>,
) -> Result<bool> {
    row_event_stands(head, storage, row, |event| {
        scope.is_none_or(|scope| rtdb_database::scope_filter::readable_row_image(head, &row.table, event, scope))
            && puts_typed_row(&event.operation)
    }).await
}

fn puts_typed_row(operation: &rtdb_format::event::StoredOperation) -> bool {
    use rtdb_format::event::StoredOperation;
    use rtdb_value::census::COUNTER_FIELD;
    use rtdb_typed::model::{EXPIRES, PLACE};
    use rtdb_value::value::Value;

    let StoredOperation::Put(cells) = operation else { return false };
    row_deadlines_step::typed_row(
        matches!(cells.get(COUNTER_FIELD), Some(Value::I64(_))),
        matches!(cells.get(PLACE), Some(Value::Binary(_))),
        matches!(cells.get(EXPIRES), Some(Value::Timestamp { .. })),
    )
}

/// Whether the row's current version under this head's masks is one `admits` takes. A row whose version was deleted,
/// expired or erased has none.
pub(super) async fn row_event_stands(
    head: &rtdb_database::read_capture::CapturedHead,
    storage: &rtdb_database::read_files::DatabaseFiles,
    row: &RowAddress,
    admits: impl Fn(&rtdb_format::event::StoredEvent) -> bool,
) -> Result<bool> {
    let current = head.cut();
    head.check_erasure_pending(current, std::slice::from_ref(&row.table)).await?;
    let mut through = row.row_key.clone();
    through.push(0);
    let bounds = [(row.row_key.clone(), Some(through.clone()))];
    let mut budget = rtdb_database::read_files::ReadBudget::new(ROW_DEADLINE_VISIBILITY_READ_BYTES)?;
    let histories = storage.range_histories(head, current, &row.table, &bounds, &mut budget).await?;
    for (key, events) in histories.range(&row.table, &row.row_key, &through)? {
        if key != &row.row_key { continue; }
        return Ok(head.visible_event(&row.table, events, current.system_time).is_some_and(&admits));
    }
    Ok(false)
}

/// Whether the deadline `role` of `row` has ended at `seen_at` or at this head, because the row showed an erased version since
/// the arm ([`has_ended`]). A row can come to show one by the clock alone, so the slot can still stand in the index.
///
/// Only a row of which an erase names a version costs a read: its versions, and its entries of the folded deadline table,
/// which say when the deadline was armed. Where the masks left rows of old erases in the ledger, `asked` reads those of the table
/// first: without them a deadline would end that stands, or stand though it ended.
pub(super) async fn deadline_has_ended(
    head: &rtdb_database::read_capture::CapturedHead,
    storage: &rtdb_database::read_files::DatabaseFiles,
    row: &RowAddress, role: &str, seen_at: i64, asked: &WholeHeads, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    use rtdb_history::row_deadline::ended_slot::has_ended;

    let whole = asked.of(head.state(), &row.table, memory).await?;
    let state = whole.as_deref().unwrap_or(head.state());
    let Some(folded) = state.erased_deadline_row(row)? else { return Ok(false) };
    let current = head.cut();
    let mut budget = rtdb_database::read_files::ReadBudget::new(ROW_DEADLINE_VISIBILITY_READ_BYTES)?;
    let entries = folded_entries(head, storage, &folded, &mut budget).await?;
    // The folded table holds every arm that stands.
    let Some(armed_at) = armed_instant(entries, &folded, role) else { return Ok(true) };
    let mut through = row.row_key.clone();
    through.push(0);
    let histories = storage.range_histories(head, current, &row.table, &[(row.row_key.clone(), Some(through.clone()))], &mut budget).await?;
    let events = histories.range(&row.table, &row.row_key, &through)?.iter().find(|(key, _)| *key == row.row_key)
        .map_or(&[][..], |(_, events)| events.as_slice());
    Ok(has_ended(armed_at, row_deadlines_step::judged_at(seen_at, current.system_time.0), &state.row_slices(&row.table, events, current)))
}

type FoldedEntry = (rtdb_history::row_deadline::armings::SlotWrite, rtdb_history::row_deadline::armings::FoldedRowDeadline);

/// The entries of the folded deadline table that say what became of the slots of `folded`.
async fn folded_entries(
    head: &rtdb_database::read_capture::CapturedHead,
    storage: &rtdb_database::read_files::DatabaseFiles,
    folded: &rtdb_history::row_deadline::armings::FoldedRow, budget: &mut rtdb_database::read_files::ReadBudget,
) -> Result<Vec<FoldedEntry>> {
    let table = rtdb_row_deadlines::row_deadlines_table();
    let ranges = rtdb_row_deadlines::folded_row_ranges(folded);
    let bounds = ranges.clone().map(|(lo, hi)| (lo, Some(hi)));
    let histories = storage.range_histories(head, head.cut(), &table, &bounds, budget).await?;
    let mut entries = Vec::new();
    for (lo, hi) in &ranges {
        for (_, events) in histories.range(&table, lo, hi)? {
            entries.extend(folded_entry(head, &table, events)?);
        }
    }
    Ok(entries)
}

/// What the event of one key says at this head. A key without a visible put says nothing.
fn folded_entry(
    head: &rtdb_database::read_capture::CapturedHead, table: &rtdb_value::id::TableRef, events: &[rtdb_format::event::StoredEvent],
) -> Result<Option<FoldedEntry>> {
    use rtdb_row_deadlines::{ROW_DEADLINE_VALUE_COLUMN, decode_folded_row_deadline};

    let Some(event) = head.visible_event(table, events, head.cut().system_time) else { return Ok(None) };
    let rtdb_format::event::StoredOperation::Put(cells) = &event.operation else { return Ok(None) };
    let Some(rtdb_value::value::Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { return Ok(None) };
    Ok(Some((event.header().into(), decode_folded_row_deadline(bytes)?)))
}

/// When the arm that stands for `role` was made, or `None` where none stands.
fn armed_instant(entries: Vec<FoldedEntry>, folded: &rtdb_history::row_deadline::armings::FoldedRow, role: &str) -> Option<i64> {
    use rtdb_history::row_deadline::armings::{armed_times, live_folded_slots};

    let armed_at = armed_times(&entries);
    let slots = live_folded_slots(entries);
    armed_at.get(&slots.get(folded)?.get(role)?.event_id).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roots(fired: u8) -> RowDeadlineRoots { RowDeadlineRoots { slots: None, fired: Some([fired; 32]) } }

    #[test]
    fn a_pending_cursor_keeps_the_home_fired_root() {
        assert_eq!(home_cursor_root(roots(1), false), Some([1; 32]));
        assert_eq!(home_cursor_root(RowDeadlineRoots::default(), false), None);
    }

    #[tokio::test]
    async fn a_masked_newer_version_never_uncovers_an_earlier_row() {
        use std::sync::Arc;
        use rtdb_database::{read_capture::CapturedHead, read_files::DatabaseFiles};
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_value::{coord::Cut, id::TableRef, ordered::StructFields, place::row_key, position::{TransactionKey, TxId}, time::Interval, value::Value};

        let database = [1; 16];
        let table = TableRef::new("app", "jobs");
        let key = row_key(b"queue", b"a");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let row = RowAddress { table: table.clone(), row_key: key.clone() };
        for deletes in [true, false] {
            let base = CapturedHead::empty_in_memory(database);
            let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let mut head = base.clone();
            let mut newest = None;
            for version in 1..=2 {
                let transaction = TransactionKey { tx_id: TxId(version), system_time: Timestamp(version * 10) };
                let mut batch = TransactionBuffer::new(rows.snapshot(), transaction, Arc::clone(&memory)).unwrap();
                if newest.is_some() && deletes {
                    batch.delete(table.clone(), &rtdb_value::id::EntityId::Binary(key.clone()), Interval::ALL).unwrap();
                } else {
                    batch.put_byte_key(table.clone(), StructFields::from([
                        ("_id".into(), Value::Binary(key.clone())),
                        (rtdb_typed::model::PLACE.into(), Value::Binary(b"queue".to_vec())),
                    ]), Interval::ALL).unwrap();
                }
                newest = Some(batch.last_buffered_event(&table).unwrap());
                rows.apply(&batch.stage().unwrap()).unwrap();
                let through = TimedCut { basis: Cut::new(database, version as u64), system_time: Timestamp(version * 10) };
                head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
                    .with_meta(Arc::new(base.state().meta.advance(through).unwrap())));
                assert_eq!(row_is_visible(&head, &storage, &row, None).await.unwrap(), version == 1 || !deletes);
            }
            let newest = newest.expect("the newer version");
            let mut masks = LineageErasures::default();
            masks.erase_version(&table, newest.iid, EraseMark {
                time: newest.system_from, version: newest.version().transaction_version().0, ordinal: newest.ordinal(),
            }, (Timestamp(30), 3));
            let masked = CapturedHead::from(head.state().with_lineage_erasures(Arc::new(masks)));
            assert!(!row_is_visible(&masked, &storage, &row, None).await.unwrap());
        }
    }

    /// A version that an erase took begins to hold later. From then on the row shows it, and the deadline is not listed.
    #[tokio::test]
    async fn a_deadline_ends_when_its_row_comes_to_show_an_erased_version() {
        use std::sync::Arc;
        use rtdb_database::{read_capture::CapturedHead, read_files::DatabaseFiles};
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_history::row_deadline::armings::FoldedRow;
        use rtdb_row_deadlines::{ROW_DEADLINE_COLUMNS, row_deadline_armed_cells, row_deadlines_table};
        use rtdb_value::{coord::Cut, id::TableRef, ordered::StructFields, place::row_key, position::{TransactionKey, TxId}, time::Interval, value::Value};

        let database = [1; 16];
        let table = TableRef::new("app", "jobs");
        let key = row_key(b"queue", b"a");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let row = RowAddress { table: table.clone(), row_key: key.clone() };
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let transaction = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let mut batch = TransactionBuffer::new(rows.snapshot(), transaction, MemoryBudget::new(1 << 20)).unwrap();
        batch.put_byte_key(table.clone(), StructFields::from([
            ("_id".into(), Value::Binary(key.clone())),
            (rtdb_typed::model::PLACE.into(), Value::Binary(b"queue".to_vec())),
        ]), Interval::new(Timestamp(100), Timestamp(200)).unwrap()).unwrap();
        let version = batch.last_buffered_event(&table).unwrap();
        let folded = FoldedRow { table: table.clone(), iid: version.iid };
        let armed = Armed { at_micros: 50, event_id: uuid::Uuid::from_u128(7) };
        batch.declare_table(row_deadlines_table(), ROW_DEADLINE_COLUMNS.map(str::to_owned)).unwrap();
        batch.put_byte_key(row_deadlines_table(), row_deadline_armed_cells(&folded, "expire", armed).unwrap(),
            Interval::new(Timestamp(10), Timestamp::MAX).unwrap()).unwrap();
        rows.apply(&batch.stage().unwrap()).unwrap();
        let through = TimedCut { basis: Cut::new(database, 1), system_time: Timestamp(10) };
        let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
            .with_meta(Arc::new(base.state().meta.advance(through).unwrap())));
        let budget = MemoryBudget::new(1 << 20);
        assert!(!deadline_has_ended(&head, &storage, &row, "expire", 150, &WholeHeads::default(), &budget).await.unwrap(), "no erase names the row");
        let mut masks = LineageErasures::default();
        masks.erase_version(&table, version.iid, EraseMark {
            time: version.system_from, version: version.version().transaction_version().0, ordinal: version.ordinal(),
        }, (Timestamp(30), 3));
        let masked = CapturedHead::from(head.state().with_lineage_erasures(Arc::new(masks)));
        for (seen_at, ended) in [(50, false), (99, false), (100, true), (500, true)] {
            assert_eq!(deadline_has_ended(&masked, &storage, &row, "expire", seen_at, &WholeHeads::default(), &budget).await.unwrap(), ended, "at {seen_at}");
        }
        assert!(deadline_has_ended(&masked, &storage, &row, "other", 50, &WholeHeads::default(), &budget).await.unwrap(), "no arm of it stands");

        // The erase is settled and its rows stay in the ledger, which this head cannot read. (Unrun.)
        let mut short = LineageErasures::default();
        short.leave_out(database, 3, Timestamp(30), [&table]);
        let short = CapturedHead::from(head.state().with_lineage_erasures(Arc::new(short)));
        let refused = deadline_has_ended(&short, &storage, &row, "expire", 150, &WholeHeads::default(), &budget).await.unwrap_err();
        assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASES_NOT_KNOWN);
    }
}
