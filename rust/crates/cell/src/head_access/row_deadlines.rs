use std::collections::BTreeMap;
use rtdb_fold_persisted::history::RestoreCoverage;
use rtdb_writer::cut_evidence::HOME_OWNER;
use rtdb_fold_persisted::row_deadlines::{RowDeadlineIndex};
use rtdb_history::row_deadline::{FiredKey, FiredRow, RowAddress, RowRange};
use rtdb_budget::memory::MemoryBudget;
use {
    rtdb_log::{deadline::{RowDeadlineHead, RowDeadlineRoots}, scoped_head::HeadObservation},
    rtdb_history::row_deadline::{Armed, FiredPending, Slot},
};
use crate::fired_dues::{FiredDue, FiredDuePosition, FiredSelection};
use crate::records::WriterAdmission;
use rtdb_database::read_progress::InflightBasis;
use rtdb_database::read_tokens::ReadTokens;
use rtdb_typed::submit::reaction::{ReactionDebt, ReactionDebtSelection};
use rtdb_value::{coord::TimedCut, error::{Anomaly, Kind, UnsupportedKind}, labels::ReaderScope, timestamp::Timestamp};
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

impl From<PendingRowPosition> for PendingResume {
    fn from(position: PendingRowPosition) -> Self { Self::Cursor(position) }
}

impl From<PendingWatermark> for PendingResume {
    fn from(watermark: PendingWatermark) -> Self { Self::Watermark(watermark) }
}

/// Selects pending dues by row, optional owner ordinal, and optional coordinate range.
/// The Home owner has ordinal zero.
/// A row uses its cell's coordinate, while Home rows and reaction custody addresses use coordinate zero.
#[derive(Clone, Copy, Debug)]
pub struct PendingScope<'a> {
    pub rows: RowRange<'a>,
    pub owner: Option<u32>,
    pub hashes: Option<rtdb_value::cell::KeyHashRange>,
    pub reader: &'a ReaderScope,
}

impl<'a> PendingScope<'a> {
    /// Every owner and every coordinate of `rows`.
    pub fn of_rows(rows: RowRange<'a>) -> Self { Self { rows, owner: None, hashes: None, reader: &ReaderScope::Unrestricted } }

    fn admits_coordinate(&self, coordinate: u32) -> bool {
        self.hashes.is_none_or(|hashes| hashes.contains(coordinate))
    }

    fn admits_home(&self) -> bool { self.owner.is_none_or(|owner| owner == HOME_OWNER) }
}

pub struct PendingRowDues {
    pub writer_epoch: u64,
    pub lineage: [u8; 16],
    pub cut: u64,
    pub time_micros: Option<i64>,
    pub terminal: bool,
    pub seal: Option<WriterSeal>,
    pub last_restore: Option<RestoreMark>,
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
    /// A continuation cursor predated an in-place restore recorded at `mark.at`.
    Restored(RestoreMark),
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
        rtdb_unit_store::crypt::lineage_secrets::lineage_of(self.opener.store().as_ref(), database)
            .await.map(|lineage| *lineage.as_bytes())
    }
}




/// The owner of a deadline slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlotHolders {
    One(u32, Db),
}

impl SlotHolders {
    pub fn holds(&self, ordinal: u32) -> bool {
        let Self::One(owner, _) = self;
        *owner == ordinal
    }
}

/// Finds the database whose deadline index holds the row.
fn holders_of(head: &rtdb_database::read_capture::CapturedHead, home: Uuid, row: &RowAddress) -> Result<SlotHolders> {
    deadline_holders_at_head(head, home, &row.table, &row.row_key)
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
    Ok(row_cell_at_head(head, &row.table, &row.row_key)?.coordinate().unwrap_or(0))
}


struct RowDeadlineRead {
    observed: HeadObservation,
    log: DatabaseLog,
    handle: DatabaseHandle,
    terminal: bool,
    roots: RowDeadlineRoots,
}

/// Resolves the databases that hold a row's deadline slots now: the database of the shard that owns the row's place at
/// `home`'s head (SHARD-v2 R4, R12), or of each custodian of a split reaction member place (R73), the resolver a fire reads
/// through (`ShardReads::deadline_holders`).
#[async_trait::async_trait]
pub trait DeadlineOwners: Send + Sync {
    /// `None` where the placement cannot yet be resolved; `home` itself where `home` runs one shard.
    async fn deadline_holders(&self, home: Db, table: &rtdb_value::id::TableRef, row_key: &[u8]) -> Result<Option<SlotHolders>>;
}

/// Decides whether a caller may see one fired deadline: the caller's authority over its table and database.
///
/// The paged read applies it to every index entry before the entry is counted, verified or named by a position
/// (SHARD-v2 R30), so a refused entry never shapes a page's order, boundary or token.
#[async_trait::async_trait]
pub trait FiredDueGate: Send {
    async fn admits(&mut self, due: &FiredDue) -> Result<bool>;
}

/// The most due-queue index entries one page of armed deadlines examines.
pub const ARMED_DEADLINE_SCAN: usize = 1024;

/// The most fired-index entries one page of fired, unclaimed deadlines examines.
pub const FIRED_DEADLINE_SCAN: usize = 1024;

/// One fired, unclaimed row deadline: the logical database, writer epoch, and owner whose slot the read accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredRowDue {
    pub db: Db,
    pub writer_epoch: u64,
    pub owner: u32,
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
    Pending { writer_epoch: u64, owner: u32, slot: FiredPending },
    /// The fire or its new placement can still publish the event. Keep the entry hidden until then.
    Undecided,
    /// The head no longer holds the event (claimed, re-armed, cleared, its fire undone or lost) or can never be claimed
    /// here (ended, sealed or published in another pool): the entry is spurious.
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

    /// One page of `pool`'s fired, unclaimed row deadlines for one table or a table-name prefix, purpose and row-key prefix.
    /// The fired index orders the results by row-key head, database and event, with table name first for a prefix.
    /// Each hit is verified against the head that owns its slot and listed only while that event is fired and pending.
    ///
    /// A page examines at most [`FIRED_DEADLINE_SCAN`] entries and lists at most `limit`; each examined entry costs one
    /// head read and one slot read of its database, and the selection's entries are the only ones listed, so a page
    /// costs what the fired deadlines it reaches cost, never an armed deadline or a database without one. An entry found
    /// spurious is forgotten (and recorded again if a head CAS made it pending meanwhile), so it costs one page once.
    ///
    /// The index is one key space for every holder of a sharded database's slots, so one position orders the page across
    /// holders and a split between pages moves no entry's place in that order; each entry is verified at the database
    /// that owns its row's place when it is read ([`DeadlineOwners`]), so a slot is listed from one holder only and a
    /// giver's stale copy is never read (SHARD-v2 R30). At one shard the position and the behaviour are as before.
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
        let mut examined = 0;
        // `scan` walks the index; `after` is the position of the last entry the caller may see, the only one a token names.
        let mut scan = resume.cloned();
        let mut after = resume.cloned();
        loop {
            let want = (FIRED_DEADLINE_SCAN - examined).min(crate::fired_dues::LIST_PAGE);
            let entries = fired.row_page(&pool, selection, scan.as_ref(), want).await?;
            let complete = entries.len() < want;
            for entry in entries {
                scan = FiredDuePosition::from_name(entry.name.clone());
                let Some(due) = entry.due else { continue };
                if !admits.admits(&due).await? { continue; }
                examined += 1;
                after = scan.clone();
                if !selection.admits(&due) { continue; }
                let Some(due) = self.verified_fired(&pool, due).await? else { continue };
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
            FiredStanding::Pending { writer_epoch, owner, slot } => Ok(Some(listed(due, writer_epoch, owner, slot))),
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
        if self.registers.control_records().holds_incoming_dues(&self.cell, pool, due.db).await? {
            return Ok(FiredStanding::Undecided);
        }
        let Some(owners) = self.owners.get() else {
            return self.standing_at(pool, due, HOME_OWNER, due.db).await;
        };
        let Some(holders) = owners.deadline_holders(due.db, &due.timer.table, &due.timer.row_key).await? else {
            return Ok(FiredStanding::Undecided);
        };
        let SlotHolders::One(owner, holder) = holders;
        let standing = self.standing_at(pool, due, owner, holder).await?;
        if owners.deadline_holders(due.db, &due.timer.table, &due.timer.row_key).await?.as_ref() != Some(&holders) {
            return Ok(FiredStanding::Undecided);
        }
        Ok(standing)
    }


    /// What `holder`'s head says of `due`: `holder` is the database whose slots are read.
    async fn standing_at(&self, pool: &Pool, due: &FiredDue, owner: u32, holder: Db) -> Result<FiredStanding> {
        let log = self.logs.of(pool).await?.database(holder.0);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(FiredStanding::Undecided),
            Err(error) => return Err(keeper_refusal(error)),
        };
        if observed.head.pool != log.db.pool {
            let route = self.registers.control_records().read_route(&self.cell, due.db).await?;
            return Ok(if route.is_some_and(|route| route.value.pool != *pool) {
                FiredStanding::Spurious
            } else {
                FiredStanding::Undecided
            });
        }
        let roots = match log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)? {
            RowDeadlineHead::Open(roots) => roots,
            RowDeadlineHead::Frozen { .. } | RowDeadlineHead::Gone => return Ok(FiredStanding::Spurious),
        };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), &memory, pool, holder);
        let row = RowAddress { table: due.timer.table.clone(), row_key: due.timer.row_key.clone() };
        Ok(match index.slots(roots, &row).await?.get(&due.timer.role) {
            Some(Slot::FiredPending(slot)) if slot.armed.event_id == due.timer.event_id =>
                FiredStanding::Pending { writer_epoch: observed.writer_epoch, owner, slot },
            Some(Slot::Armed(armed)) if armed.event_id == due.timer.event_id => FiredStanding::Undecided,
            _ => FiredStanding::Spurious,
        })
    }

    async fn row_deadline_read(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid, admit_terminal: bool,
    ) -> std::result::Result<Option<RowDeadlineRead>, SealedChangesError> {
        if reader.pool.as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable).into()); }
        self.registers.control_records().require_clear_quarantine(&self.cell, Db(database)).await?;
        let log = self.logs.of(&reader.pool).await?.database(database);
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
        Ok(Some(RowDeadlineRead { log, observed, handle: DatabaseHandle::open(std::sync::Arc::new(opened)), terminal, roots }))
    }

    pub async fn snapshot_row_dues(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid, cut: u64,
        selected: impl IntoIterator<Item = RowAddress>,
    ) -> std::result::Result<(u64, BTreeMap<RowAddress, Vec<FiredRow>>), SealedChangesError> {
        let Some(read) = self.row_deadline_read(reader, pool, database, false).await? else {
            return Err(changed().into());
        };
        let writer_epoch = read.observed.writer_epoch;
        let head = read.handle.current_head().await?;
        if head.cut().basis.position() != cut { return Err(changed().into()); }
        let files = read.handle.files();
        let memory = &reader.opener.settings().memory;
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), memory, &reader.pool, Db(database));
        let mut pending = BTreeMap::new();
        if read.roots.fired.is_some() {
            for row in selected {
                let slots = index.slots(read.roots, &row).await?;
                let fired: Vec<_> = slots.pending().map(|(role, slot)| FiredRow { row: row.clone(), role: role.to_owned(), slot }).collect();
                if !fired.is_empty() && row_is_visible(&head, &files, &row, None).await? {
                    pending.insert(row, fired);
                }
            }
        }
        read.confirm().await?;
        Ok((writer_epoch, pending))
    }

    pub async fn pending_row_dues(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid,
        scope: PendingScope<'_>, resume: Option<PendingResume>, limit: usize,
    ) -> std::result::Result<PendingRowDues, PendingRowDuesError> {
        self.open_pending_row_dues(reader, pool, database, scope).await?.page(resume, limit).await
    }

    /// Certify the selected reaction's slot debt from exactly one authoritative deadline holder.
    pub async fn reaction_debt(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid, place: &ReactionDebtSelection,
    ) -> std::result::Result<ReactionDebtRead, SealedChangesError> {
        let Some(read) = self.row_deadline_read(reader, pool, database, false).await? else {
            return Err(SealedChangesError::Gone(NameGone::Unknown));
        };
        let head = read.handle.current_head().await?;
        let admission = read.handle.admit_replica_read(Some(head.cut().basis.position())).await?;
        let head = admission.mask(&head);
        let SlotHolders::One(_, holder) = holders_of(&head, database, place.ordinary())?;
        let tables = std::slice::from_ref(&place.ordinary().table);
        head.check_erasure_pending(head.cut(), tables).await?;
        let roots = read.roots;
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), &reader.opener.settings().memory, &reader.pool, holder);
        let debt = index.reaction_debt(roots, place).await?;
        read.confirm().await?;
        read.handle.require_current_family(&InflightBasis::of(&head)).await?;
        Ok(ReactionDebtRead { holder, through: head.cut(), slots_root: roots.slots, debt })
    }

    pub async fn open_pending_row_dues<'a>(
        &'a self, reader: &'a SealedChangesReader, pool: &str, database: Uuid, scope: PendingScope<'a>,
    ) -> std::result::Result<PendingDuesRead<'a>, PendingRowDuesError> {
        let Some(read) = self.row_deadline_read(reader, pool, database, true).await? else {
            return Err(SealedChangesError::Gone(NameGone::Unknown).into());
        };
        let head = read.handle.current_head().await?;
        let admission = read.handle.admit_replica_read(Some(head.cut().basis.position())).await?;
        let head = admission.mask(&head);
        let suspended = !read.terminal && self.pending_dues_suspended(database).await?;
        Ok(PendingDuesRead { access: self, reader, database, scope, read, head, suspended })
    }

    async fn pending_dues_suspended(&self, database: Uuid) -> Result<bool> {
        Ok(matches!(
            self.registers.control_records().suspension_admission(&self.cell, Db(database)).await?,
            WriterAdmission::Suspended { .. }
        ))
    }
}

/// A passive capture of the live or sealed image and the selected owners, used on the caller's task.
pub struct PendingDuesRead<'a> {
    access: &'a HeadAccess,
    reader: &'a SealedChangesReader,
    database: Uuid,
    scope: PendingScope<'a>,
    read: RowDeadlineRead,
    head: CapturedHead,
    suspended: bool,
}

impl PendingDuesRead<'_> {
    pub fn read_tokens(&self) -> ReadTokens { self.read.handle.read_tokens() }

    /// The stable part of a paging context, independent of data advances at any selected owner.
    pub fn paging_context(&self) -> [u8; 32] {
        let mut digest = Sha256::new_with_prefix(b"rtdb.cell/pending-dues-context/v1\0");
        digest.update(self.scope.reader.read_fingerprint());
        digest.update(self.head.incarnation_at(self.head.cut().basis.position()).to_be_bytes());
        digest.update(self.head.erasure_fingerprint());
        digest.finalize().into()
    }

    pub async fn check_delivery(&self) -> std::result::Result<(), PendingRowDuesError> {
        self.read.confirm().await?;
        self.read.handle.require_current_family(&InflightBasis::of(&self.head)).await?;
        if !self.read.terminal && self.suspended != self.access.pending_dues_suspended(self.database).await? {
            return Err(changed().into());
        }
        if self.read.terminal {
            self.access.confirm_sealed_hold(self.reader, self.reader.pool.as_str(), self.database).await?;
        }
        Ok(())
    }

    async fn row_visible(&self, row: &RowAddress) -> Result<bool> {
        let scope = (*self.scope.reader != ReaderScope::Unrestricted).then_some(self.scope.reader);
        row_is_visible(&self.head, &self.read.handle.files(), row, scope).await
    }

    pub async fn page(
        &self, resume: Option<PendingResume>, limit: usize,
    ) -> std::result::Result<PendingRowDues, PendingRowDuesError> {
        if !(1..=128).contains(&limit) {
            return Err(Anomaly::from_code(crate::errors::PENDING_ROW_DUES, "Invalid pending row due page size").into());
        }
        let Self { access, reader, database, scope, read, head, suspended, .. } = self;
        let (database, suspended) = (*database, *suspended);
        let selection = scope.rows;
        let raw_progress = *scope.reader == ReaderScope::Unrestricted;
        let cut = head.cut().basis.position();
        let lineage = head.state().meta.lineage_id().0;
        let writer_epoch = read.observed.writer_epoch;
        let last_restore = match head.restore_coverage(cut) {
            RestoreCoverage::Last(mark) => Some(RestoreMark {
                cap: rtdb_value::coord::Version(mark.position),
                at: rtdb_value::coord::Version(mark.at),
                cap_time_micros: (mark.position > 0 && mark.cap != Timestamp::MIN).then_some(mark.cap.0),
            }),
            RestoreCoverage::None => None,
        };
        let home_roots = scope.admits_home().then_some(read.roots);
        // A continuation is bound to the roots of the owners in its scope alone (SHARD-v2 R78): another owner's commit
        // leaves it valid.
        let cursor_root = home_roots.and_then(|roots| home_cursor_root(roots, suspended));
        let resumed_cut = match &resume {
            Some(PendingResume::Cursor(position)) => Some(position.cut),
            Some(PendingResume::Watermark(watermark)) => Some(watermark.cut),
            None => None,
        };
        if raw_progress && let Some(resumed_cut) = resumed_cut && let Some(mark) = last_restore && mark.at > rtdb_value::coord::Version(resumed_cut) {
            return Err(PendingRowDuesError::Restored(mark));
        }
        if raw_progress && let Some(PendingResume::Cursor(position)) = &resume
            && (Some(position.root) != cursor_root || position.cut != cut || position.writer_epoch != writer_epoch || position.terminal != read.terminal)
        {
            return Err(PendingRowDuesError::CursorExpired { last_restore });
        }
        let memory = &reader.opener.settings().memory;
        let start_after = resume.map(|resume| match resume {
            PendingResume::Cursor(position) => position.after,
            PendingResume::Watermark(watermark) => watermark.after,
        });
        let list = |row| FiredRowDue { db: Db(database), writer_epoch, owner: HOME_OWNER, row };
        let mut rows = Vec::new();
        if let Some(roots) = home_roots {
            let index = RowDeadlineIndex::new(access.registers.shared().objects(), memory, &reader.pool, Db(database));
            let mut fired_after = start_after.clone();
            while rows.len() <= limit {
                let mut scanned = Vec::new();
                index.visit_fired(roots.fired, selection, fired_after.as_ref(), |row| {
                    scanned.push(row);
                    Ok(scanned.len() < 64)
                }).await?;
                let complete = scanned.len() < 64;
                for row in scanned {
                    fired_after = Some(row.key());
                    if scope.admits_coordinate(due_coordinate(head, &row.row)?) && self.row_visible(&row.row).await? {
                        rows.push(list(row));
                        if rows.len() > limit { break; }
                    }
                }
                if complete { break; }
            }

            if suspended && roots.slots.is_some() {
                let now_micros = KeeperTime::new(&read.log).witness().await?.lower().0;
                let mut deferred = Vec::new();
                index.visit_armed(roots, |timer| {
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
                            match due_coordinate(head, &row.row) {
                                Ok(coordinate) if scope.admits_coordinate(coordinate) => deferred.push(row),
                                Ok(_) => {}
                                Err(error) => return std::future::ready(Err(error)),
                            }
                        }
                    }
                    std::future::ready(Ok(()))
                }).await?;
                deferred.sort_by_key(FiredRow::key);
                let mut visible_deferred = Vec::new();
                for row in deferred {
                    if self.row_visible(&row.row).await? {
                        visible_deferred.push(list(row));
                        if visible_deferred.len() > limit { break; }
                    }
                }
                rows.extend(visible_deferred);
                rows.sort_by_key(|due| due.row.key());
                rows.truncate(limit + 1);
            }
        }
        // A restricted page advances only over disclosed entries. Its next page reopens the same projection
        // after that visible key, independent of raw roots and cuts.
        let (root, position, epoch, terminal) = if raw_progress {
            (cursor_root, cut, writer_epoch, read.terminal)
        } else {
            (Some([0; 32]), 0, 0, false)
        };
        let resume = if rows.len() > limit {
            rows.pop();
            root.zip(rows.last()).map(|(root, last)| PendingRowPosition {
                root, cut: position, writer_epoch: epoch, terminal, after: last.row.key(),
            })
        } else { None };
        let watermark = rows.last().map(|last| PendingWatermark { cut: position, after: last.row.key() });
        let seal = if !raw_progress || cut == 0 { None } else {
            let exact = read.handle.adapter_exact_seal(cut).await?;
            Some(exact.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::FRAME_UNAVAILABLE, "The pending due cut has no Exact seal"))?)
        };
        self.check_delivery().await?;
        Ok(PendingRowDues {
            writer_epoch, lineage, cut: position, time_micros: (position > 0).then_some(head.cut().system_time.0),
            terminal, seal, last_restore: last_restore.filter(|_| raw_progress), rows, resume, watermark,
        })
    }
}

fn listed(due: FiredDue, writer_epoch: u64, owner: u32, slot: FiredPending) -> FiredRowDue {
    let FiredDue { db, timer } = due;
    FiredRowDue {
        db, writer_epoch, owner,
        row: FiredRow { row: RowAddress { table: timer.table, row_key: timer.row_key }, role: timer.role, slot },
    }
}

impl RowDeadlineRead {
    async fn confirm(&self) -> Result<()> {
        let current = self.log.head().await.map_err(keeper_refusal)?;
        if current == self.observed.head { Ok(()) } else { Err(changed()) }
    }
}


fn home_cursor_root(roots: RowDeadlineRoots, suspended: bool) -> Option<[u8; 32]> {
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
    head: &rtdb_database::read_capture::CapturedHead,
    storage: &rtdb_database::read_files::DatabaseFiles,
    row: &RowAddress,
    scope: Option<&ReaderScope>,
) -> Result<bool> {
    use rtdb_database::ordered_reads::SeenRangeErase;
    use rtdb_format::{census::COUNTER_FIELD, event::StoredOperation};
    use rtdb_typed::model::{EXPIRES, PLACE};
    use rtdb_value::value::Value;

    let current = head.cut();
    head.check_erasure_pending(current, std::slice::from_ref(&row.table)).await?;
    let mut through = row.row_key.clone();
    through.push(0);
    let bounds = [(row.row_key.clone(), Some(through.clone()))];
    let mut budget = rtdb_database::read_files::ReadBudget::new(ROW_DEADLINE_VISIBILITY_READ_BYTES)?;
    let histories = storage.range_histories(head, current, &row.table, &bounds, &mut budget).await?;
    for (key, events) in histories.range(&row.table, &row.row_key, &through)? {
        if key != &row.row_key { continue; }
        let mut seen_erase = SeenRangeErase::default();
        let mut unmasked = Vec::new();
        for event in events {
            if matches!(event.operation, StoredOperation::Erase) {
                seen_erase.observe(event);
                continue;
            }
            if head.hides_stored_event(&row.table, event) || seen_erase.covers(event) {
                continue;
            }
            unmasked.push(event);
        }
        return Ok(unmasked.into_iter().filter(|event| event.system_from <= current.system_time)
            .find(|event| event.valid_time.contains(current.system_time))
            .is_some_and(|event| scope.is_none_or(|scope| {
                rtdb_database::visibility::readable_row_image(head, &row.table, event, scope)
            }) && matches!(
                &event.operation,
                StoredOperation::Put(cells)
                    if matches!(cells.get(COUNTER_FIELD), Some(Value::I64(_)))
                        || matches!(cells.get(PLACE), Some(Value::Binary(_)))
                        || matches!(cells.get(EXPIRES), Some(Value::Timestamp { .. }))
            )));
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOME: Uuid = Uuid::from_u128(1);
    const OWN: Uuid = Uuid::from_u128(77);


    fn roots(fired: u8) -> RowDeadlineRoots { RowDeadlineRoots { slots: None, fired: Some([fired; 32]) } }

    #[tokio::test]
    async fn a_never_placed_head_holds_both_row_and_reaction_deadline_slots_at_home() {
        use crate::test_support::hosted_cell::HostedCell;
        use rtdb_typed::submit::reaction::ReactionAddress;
        use rtdb_value::id::TableRef;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(HOME).await;
        let database = DatabaseHandle::open(Arc::new(cell.writer(HOME, 1).await));
        let head = database.current_head().await.unwrap();
        let table = TableRef::new("public", "rows");
        let reaction = ReactionAddress::new(table.clone(), b"member", Uuid::from_u128(2)).unwrap();

        for key in [b"row".as_slice(), reaction.row().row_key.as_slice()] {
            let holders = deadline_holders_at_head(&head, HOME, &table, key).unwrap();
            assert_eq!(holders, SlotHolders::One(HOME_OWNER, Db(HOME)));
        }
    }


    #[test]
    fn a_pending_cursor_keeps_the_home_fired_root() {
        assert_eq!(home_cursor_root(roots(1), false), Some([1; 32]));
        assert_eq!(home_cursor_root(RowDeadlineRoots::default(), false), None);
    }
}

/// Row and reaction deadlines share the database's own slot index.
pub(crate) fn deadline_holders_at_head(
    _head: &CapturedHead, home: Uuid, _table: &rtdb_value::id::TableRef, _row_key: &[u8],
) -> Result<SlotHolders> {
    Ok(SlotHolders::One(HOME_OWNER, Db(home)))
}
