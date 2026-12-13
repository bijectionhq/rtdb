use std::collections::BTreeMap;
use rtdb_fold_persisted::history::RestoreCoverage;
use rtdb_shard::{CapturedPlacement as _, PlacementView};
use rtdb_format::log_record::shard::ShardId;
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

/// The dues a pending read selects (SHARD-v2 R78): the rows of `rows`, at the one owner `owner` names (every owner when
/// absent; a database of one shard has the one owner, [`ShardId::HOME`]), whose placement coordinate lies in `hashes`
/// (every coordinate when absent). A row's coordinate is the coordinate of its cell.
/// A row at home, which names no cell, and a reaction custody address, which names a place and no row, lie at
/// coordinate 0. A scoped read reads only its owner's head, so one owner's pass neither waits for nor expires on another's.
#[derive(Clone, Copy, Debug)]
pub struct PendingScope<'a> {
    pub rows: RowRange<'a>,
    pub owner: Option<ShardId>,
    pub hashes: Option<rtdb_value::cell::KeyHashRange>,
    pub reader: &'a ReaderScope,
}

impl<'a> PendingScope<'a> {
    /// Every owner and every coordinate of `rows`.
    pub fn of_rows(rows: RowRange<'a>) -> Self { Self { rows, owner: None, hashes: None, reader: &ReaderScope::Unrestricted } }

    fn admits_coordinate(&self, coordinate: u32) -> bool {
        self.hashes.is_none_or(|hashes| hashes.contains(coordinate))
    }

    fn admits_owner(&self, shard: ShardId) -> bool { self.owner.is_none_or(|owner| owner == shard) }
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

/// A shard's own database that holds deadline slots of the rows it owns (SHARD-v2 R12): its head as observed, and the
/// roots it names.
struct ShardDeadlines {
    shard: ShardId,
    db: Db,
    observed: HeadObservation,
    log: DatabaseLog,
    roots: RowDeadlineRoots,
}

impl ShardDeadlines {
    async fn confirm(&self) -> Result<()> {
        let current = self.log.head().await.map_err(keeper_refusal)?;
        if current == self.observed.head { Ok(()) } else { Err(changed()) }
    }
}

/// The database of every shard that owns a place at `placement`, other than home: each holds the slots of the rows it
/// owns in its own head, and none of the rows it gave away.
fn shard_databases(placement: &PlacementView) -> Vec<(ShardId, Db)> {
    placement.own_streams()
        .filter(|(shard, _)| !placement.ranges_of(*shard).is_empty())
        .map(|(shard, own)| (shard, Db(own.database())))
        .collect()
}

/// Who holds the deadline slots one address names, and the database of each (SHARD-v2 R4, R12, R73): the one holder of an
/// ordinary row's slots or of a reaction custody address whose member place one shard owns, or each custodian of a reaction
/// custody address whose member place several shards own, each holding its own slot of the cursor under the same address.
/// One firing's event lies in exactly one custodian's slot ([`rtdb_shard::DeadlineHolders`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlotHolders {
    One(ShardId, Db),
    Custodians(Vec<(ShardId, Db)>),
}

impl SlotHolders {
    /// Every holder, the one or each custodian, in shard order.
    pub fn holders(&self) -> Vec<(ShardId, Db)> {
        match self {
            Self::One(shard, db) => vec![(*shard, *db)],
            Self::Custodians(custodians) => custodians.clone(),
        }
    }

    /// Whether `shard` holds slots at the address: the one holder, or one of the custodians.
    pub fn holds(&self, shard: ShardId) -> bool { self.holders().iter().any(|(holder, _)| *holder == shard) }

    /// The holders a shard runtime resolved ([`rtdb_shard::ShardReads::deadline_holders`]).
    pub fn of(holders: &rtdb_shard::DeadlineHolders) -> Self {
        match holders {
            rtdb_shard::DeadlineHolders::One(owner) => Self::One(owner.shard, Db(owner.database)),
            rtdb_shard::DeadlineHolders::Custodians(custodians) =>
                Self::Custodians(custodians.iter().map(|owner| (owner.shard, Db(owner.database))).collect()),
        }
    }
}

/// The holders of `row`'s deadline slots at the head, and the database of each: home's own for home and for a shard whose
/// stream lies in home's log (SHARD-v2 R4, R57 §1). A row's deadline slot lies at its base row's cell, never at the hash of
/// its own key. Answered only once each holder has adopted the `Place` that gave it the cell (SHARD-v2 R63), refused
/// retryably before.
fn holders_of(head: &rtdb_database::read_capture::CapturedHead, home: Uuid, row: &RowAddress) -> Result<SlotHolders> {
    deadline_holders_at_head(head, home, &row.table, &row.row_key)
}

/// A never-placed head holds every row and reaction deadline in home.
/// A placed hot-home replay reads holders from the head's placement alone: the same verdict
/// [`rtdb_shard::ShardReads::deadline_holders`] gives the seat that runs the shards ([`rtdb_shard::deadline_owner_in`]),
/// from the head's placement map and the shard roots its catalog lists, which hold home's durable record of each receiver's
/// `Adopted`. A cell the owner has not adopted is refused `rtdb.shard/deadline-holder-unadopted`, so a caller keeps its
/// invitation and its fired-index record, and a slot missing after adoption is never mistaken for the interval.
pub(crate) fn deadline_holders_at_head(
    head: &rtdb_database::read_capture::CapturedHead, home: Uuid, table: &rtdb_value::id::TableRef, row_key: &[u8],
) -> Result<SlotHolders> {
    if !head.state().meta.placed() {
        return Ok(SlotHolders::One(ShardId::HOME, Db(home)));
    }
    // A synthetic reaction address names no row: it resolves by its member place's custody (SHARD-v2 R73), the same
    // verdict the seat that runs the shards gives ([`rtdb_shard::reaction_holders_in`]): each custodian of a split place.
    let address = if let Some((member, _)) = rtdb_typed::submit::reaction::ReactionAddress::parts(row_key) {
        let place = head.row_iids(table).place(&rtdb_value::id::EntityId::Binary(member.to_vec()));
        rtdb_shard::DeadlineAddress::Reaction(place)
    } else {
        let cell = row_cell_at_head(head, table, row_key)?;
        rtdb_shard::DeadlineAddress::Row(cell)
    };
    address.holders_at(head.state(), home).map(|holders| SlotHolders::of(&holders))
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

#[cfg(test)]
fn owner_at_cell(placement: &PlacementView, home: Uuid, cell: rtdb_value::cell::Cell) -> (ShardId, Db) {
    let shard = placement.owner(cell).shard;
    (shard, Db(placement.stream_of(shard).map_or(home, |own| own.database())))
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
    pub owner: ShardId,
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
    Pending { writer_epoch: u64, owner: ShardId, slot: FiredPending },
    /// The fire or its new placement can still publish the event. Keep the entry hidden until then.
    Undecided,
    /// The head no longer holds the event (claimed, re-armed, cleared, its fire undone or lost) or can never be claimed
    /// here (ended, sealed or published in another pool): the entry is spurious.
    Spurious,
}

impl HeadAccess {
    /// Reads the deadline roots of each owning shard at the captured head, restricted to `owner` when supplied (SHARD-v2 R12).
    /// A never-placed head has only its home roots.
    async fn shard_deadlines(
        &self, reader: &SealedChangesReader, head: &rtdb_database::read_capture::CapturedHead, owner: Option<ShardId>,
    ) -> std::result::Result<Vec<ShardDeadlines>, SealedChangesError> {
        if !head.state().meta.placed() {
            return Ok(Vec::new());
        }
        let mut shards = Vec::new();
        for (shard, db) in shard_databases(head.placement_view()).into_iter().filter(|(shard, _)| owner.is_none_or(|owner| owner == *shard)) {
            self.registers.control_records().require_clear_quarantine(&self.cell, db).await?;
            let log = self.logs.of(&reader.pool).await?.database(db.0);
            let observed = match log.observe_head().await {
                Ok(observed) => observed,
                Err(Refusal::NotFound) => return Err(changed().into()),
                Err(error) => return Err(keeper_refusal(error).into()),
            };
            let roots = match log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)? {
                RowDeadlineHead::Open(roots) => roots,
                RowDeadlineHead::Frozen { .. } | RowDeadlineHead::Gone => return Err(changed().into()),
            };
            shards.push(ShardDeadlines { shard, db, observed, log, roots });
        }
        Ok(shards)
    }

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
            return self.standing_at(pool, due, ShardId::HOME, due.db).await;
        };
        let Some(holders) = owners.deadline_holders(due.db, &due.timer.table, &due.timer.row_key).await? else {
            return Ok(FiredStanding::Undecided);
        };
        let standing = match &holders {
            SlotHolders::One(owner, holder) => self.standing_at(pool, due, *owner, *holder).await?,
            SlotHolders::Custodians(custodians) => self.custodian_standing(pool, due, custodians).await?,
        };
        if owners.deadline_holders(due.db, &due.timer.table, &due.timer.row_key).await?.as_ref() != Some(&holders) {
            return Ok(FiredStanding::Undecided);
        }
        Ok(standing)
    }

    /// What the custodians of a split reaction member place say of `due` (SHARD-v2 R73): its event lies in at most one
    /// custodian's slot, so it is listed from the one whose slot holds it fired and pending, and from no other; it stays
    /// hidden while one still holds it armed or cannot be read, and is spurious only where none holds it.
    async fn custodian_standing(&self, pool: &Pool, due: &FiredDue, custodians: &[(ShardId, Db)]) -> Result<FiredStanding> {
        let mut standing = FiredStanding::Spurious;
        for (owner, custodian) in custodians {
            match self.standing_at(pool, due, *owner, *custodian).await? {
                pending @ FiredStanding::Pending { .. } => return Ok(pending),
                FiredStanding::Undecided => standing = FiredStanding::Undecided,
                FiredStanding::Spurious => {}
            }
        }
        Ok(standing)
    }

    /// What `holder`'s head says of `due`: `holder` is the database whose slots are read.
    async fn standing_at(&self, pool: &Pool, due: &FiredDue, owner: ShardId, holder: Db) -> Result<FiredStanding> {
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
        let shards = self.shard_deadlines(reader, &head, None).await?;
        let index_of = |db: Db| RowDeadlineIndex::new(self.registers.shared().objects(), memory, &reader.pool, db);
        let mut pending = BTreeMap::new();
        for row in selected {
            // The row's slot is where its place's owner holds it now, home's or a shard's own database (SHARD-v2 R12); a split
            // reaction member place's custody slots are each custodian's own (R73), each read where it lies.
            let mut fired = Vec::new();
            for (owner, db) in holders_of(&head, database, &row)?.holders() {
                let roots = match shards.iter().find(|held| held.shard == owner) {
                    Some(held) => held.roots,
                    None => read.roots,
                };
                if roots.fired.is_none() { continue; }
                let slots = index_of(db).slots(roots, &row).await?;
                let held: Vec<FiredRow> = slots.pending().map(|(role, slot)| FiredRow { row: row.clone(), role: role.to_owned(), slot }).collect();
                if !held.is_empty() && (owner != ShardId::HOME || row_is_visible(&head, &files, &row, None).await?) {
                    fired.extend(held);
                }
            }
            if !fired.is_empty() {
                pending.insert(row, fired);
            }
        }
        read.confirm().await?;
        for held in &shards { held.confirm().await?; }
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
        let SlotHolders::One(_, holder) = holders_of(&head, database, place.ordinary())? else {
            return Err(Anomaly::from_code(Kind::Unsupported(UnsupportedKind::Unsupported).code(),
                "The reaction place spans multiple deadline holders")
                .with_context("feature", "single-root-reaction-debt".to_owned().into()).into());
        };
        let tables = std::slice::from_ref(&place.ordinary().table);
        head.check_erasure_pending(head.cut(), tables).await?;
        let owner = if holder == Db(database) {
            None
        } else {
            let held = self.row_deadline_read(reader, pool, holder.0, false).await?.ok_or_else(changed)?;
            let owner = held.handle.current_head().await?;
            let owner_admission = held.handle.admit_replica_read(Some(owner.cut().basis.position())).await?;
            let owner = admission.admit_owner(&owner_admission.mask(&owner));
            owner.check_erasure_pending(owner.cut(), tables).await?;
            Some((held, owner))
        };
        let (holder_read, holder_head) = owner.as_ref().map_or((&read, &head), |(held, owner)| (held, owner));
        let roots = holder_read.roots;
        let through = holder_head.cut();
        let index = RowDeadlineIndex::new(self.registers.shared().objects(), &reader.opener.settings().memory, &reader.pool, holder);
        let debt = index.reaction_debt(roots, place).await?;
        read.confirm().await?;
        read.handle.require_current_family(&InflightBasis::of(&head)).await?;
        if let Some((held, owner)) = owner {
            held.confirm().await?;
            held.handle.require_current_family(&InflightBasis::of(&owner)).await?;
        }
        Ok(ReactionDebtRead { holder, through, slots_root: roots.slots, debt })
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
        let shards = self.shard_deadlines(reader, &head, scope.owner).await?;
        let mut owners = BTreeMap::new();
        for held in &shards {
            let buffers = reader.opener.buffers();
            let opened = reader.opener.reader_at_head(
                held.log.clone(), held.observed.head.clone(), buffers.object_store().as_ref(), None,
            ).await?;
            let handle = DatabaseHandle::open(Arc::new(opened));
            let owner = handle.current_head().await?;
            let owner_admission = handle.admit_replica_read(Some(owner.cut().basis.position())).await?;
            let owner = admission.admit_owner(&owner_admission.mask(&owner));
            owners.insert(held.shard, (handle, owner));
        }
        let suspended = !read.terminal && self.pending_dues_suspended(database).await?;
        Ok(PendingDuesRead { access: self, reader, database, scope, read, head, shards, owners, suspended })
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
    shards: Vec<ShardDeadlines>,
    owners: BTreeMap<ShardId, (DatabaseHandle, CapturedHead)>,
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
        for (handle, owner) in self.owners.values() {
            digest.update(handle.database_id());
            digest.update(owner.incarnation_at(owner.cut().basis.position()).to_be_bytes());
            digest.update(owner.erasure_fingerprint());
        }
        digest.finalize().into()
    }

    pub async fn check_delivery(&self) -> std::result::Result<(), PendingRowDuesError> {
        self.read.confirm().await?;
        self.read.handle.require_current_family(&InflightBasis::of(&self.head)).await?;
        for held in &self.shards { held.confirm().await?; }
        for (handle, owner) in self.owners.values() {
            handle.require_current_family(&InflightBasis::of(owner)).await?;
        }
        if !self.read.terminal && self.suspended != self.access.pending_dues_suspended(self.database).await? {
            return Err(changed().into());
        }
        if self.read.terminal {
            self.access.confirm_sealed_hold(self.reader, self.reader.pool.as_str(), self.database).await?;
        }
        Ok(())
    }

    async fn row_visible(&self, shard: ShardId, row: &RowAddress) -> Result<bool> {
        if *self.scope.reader == ReaderScope::Unrestricted {
            return if shard == ShardId::HOME {
                row_is_visible(&self.head, &self.read.handle.files(), row, None).await
            } else {
                Ok(true)
            };
        }
        let (handle, head) = if shard == ShardId::HOME {
            (&self.read.handle, &self.head)
        } else {
            let (handle, head) = self.owners.get(&shard).ok_or_else(changed)?;
            (handle, head)
        };
        row_is_visible(head, &handle.files(), row, Some(self.scope.reader)).await
    }

    pub async fn page(
        &self, resume: Option<PendingResume>, limit: usize,
    ) -> std::result::Result<PendingRowDues, PendingRowDuesError> {
        if !(1..=128).contains(&limit) {
            return Err(Anomaly::from_code(crate::errors::PENDING_ROW_DUES, "Invalid pending row due page size").into());
        }
        let Self { access, reader, database, scope, read, head, shards, suspended, .. } = self;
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
        let shard_roots: Vec<(Db, RowDeadlineRoots)> = shards.iter().map(|held| (held.db, held.roots)).collect();
        let home_roots = scope.admits_owner(ShardId::HOME).then_some(read.roots);
        // A continuation is bound to the roots of the owners in its scope alone (SHARD-v2 R78): another owner's commit
        // leaves it valid.
        let cursor_root = pending_cursor_root(home_roots, &shard_roots, suspended);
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
        // Home's own database first, then each shard's: a row lies in exactly one of them, the database of the owner of
        // its place now, so the pages merge by fired key with nothing listed twice and none of a giver's stale copy.
        let sources: Vec<(ShardId, Db, RowDeadlineRoots)> = home_roots.map(|roots| (ShardId::HOME, Db(database), roots)).into_iter()
            .chain(shards.iter().map(|held| (held.shard, held.db, held.roots)))
            .collect();
        let list = |owner, row| FiredRowDue { db: Db(database), writer_epoch, owner, row };
        let mut rows = Vec::new();
        for &(shard, db, roots) in &sources {
            let index = RowDeadlineIndex::new(access.registers.shared().objects(), memory, &reader.pool, db);
            let mut fired_after = start_after.clone();
            let mut found = 0;
            // Only the selected rows' part of the fired index is read, in fired-key order, until one visible row past the
            // page.
            while found <= limit {
                let mut scanned = Vec::new();
                index.visit_fired(roots.fired, selection, fired_after.as_ref(), |row| {
                    scanned.push(row);
                    Ok(scanned.len() < 64)
                }).await?;
                let complete = scanned.len() < 64;
                for row in scanned {
                    fired_after = Some(row.key());
                    if !scope.admits_coordinate(due_coordinate(head, &row.row)?) { continue; }
                    if !holders_of(head, database, &row.row)?.holds(shard) { continue; }
                    if !self.row_visible(shard, &row.row).await? { continue; }
                    rows.push(list(shard, row));
                    found += 1;
                    if found > limit { break; }
                }
                if complete { break; }
            }
        }
        rows.sort_by_key(|due| due.row.key());
        rows.truncate(limit + 1);
        if suspended && sources.iter().any(|(_, _, roots)| roots.slots.is_some()) {
            let now_micros = KeeperTime::new(&read.log).witness().await?.lower().0;
            let mut deferred = Vec::new();
            for &(shard, db, roots) in &sources {
                if roots.slots.is_none() { continue; }
                let index = RowDeadlineIndex::new(access.registers.shared().objects(), memory, &reader.pool, db);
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
                            let selected = due_coordinate(head, &row.row).and_then(|coordinate| {
                                if !scope.admits_coordinate(coordinate) { return Ok(false); }
                                Ok(holders_of(head, database, &row.row)?.holds(shard))
                            });
                            match selected {
                                Ok(true) => deferred.push((shard, row)),
                                Ok(false) => {}
                                Err(error) => return std::future::ready(Err(error)),
                            }
                        }
                    }
                    std::future::ready(Ok(()))
                }).await?;
            }
            deferred.sort_by_key(|(_, row)| row.key());
            let mut visible_deferred = Vec::new();
            for (shard, row) in deferred {
                if !self.row_visible(shard, &row.row).await? { continue; }
                visible_deferred.push(list(shard, row));
                if visible_deferred.len() > limit { break; }
            }
            if !visible_deferred.is_empty() {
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

fn listed(due: FiredDue, writer_epoch: u64, owner: ShardId, slot: FiredPending) -> FiredRowDue {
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

/// The identity a pending-dues cursor holds: home's fired root alone for a database of one shard (a page is bound to
/// the bytes it always was), and for a database of shards a digest over every owning database's roots, so a cursor
/// expires when any of them changes (SHARD-v2 R12).
fn pending_cursor_root(home: Option<RowDeadlineRoots>, shards: &[(Db, RowDeadlineRoots)], suspended: bool) -> Option<[u8; 32]> {
    if shards.is_empty() {
        return home.and_then(|home| home_cursor_root(home, suspended));
    }
    let roots: Vec<(Option<Db>, RowDeadlineRoots)> = home.map(|home| (None, home)).into_iter()
        .chain(shards.iter().map(|&(db, roots)| (Some(db), roots))).collect();
    if roots.iter().all(|(_, roots)| roots.fired.is_none() && (!suspended || roots.slots.is_none())) {
        return None;
    }
    let mut digest = Sha256::new();
    digest.update(b"rtdb.cell/pending-row-dues-shards\0");
    digest.update([u8::from(suspended)]);
    for (db, roots) in roots {
        digest.update(db.map_or([0; 16], |db| *db.0.as_bytes()));
        for root in [roots.fired].into_iter().chain(suspended.then_some(roots.slots)) {
            match root {
                Some(root) => {
                    digest.update([1]);
                    digest.update(root);
                }
                None => digest.update([0]),
            }
        }
    }
    Some(digest.finalize().into())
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
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard::record_fixtures::{place, separate_stream};
    use rtdb_value::id::Place;

    use super::*;

    const HOME: Uuid = Uuid::from_u128(1);
    const OWN: Uuid = Uuid::from_u128(77);

    /// Shard 1, whose stream lives in its own database `OWN`, owns the prefixes `[0x40, 0x80)`.
    fn placement() -> PlacementView {
        let registered = separate_stream(&rtdb_shard::record_fixtures::initial(), 1, 2, ShardId(1), OWN, 16);
        place(&registered, 3, ShardId(1), vec![
            PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) },
        ], 1, None).view()
    }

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
            assert_eq!(holders, SlotHolders::One(ShardId::HOME, Db(HOME)));
        }
    }

    #[test]
    fn a_row_s_slots_are_read_at_the_database_of_the_shard_that_owns_its_place_now() {
        let placement = placement();
        assert_eq!(shard_databases(&placement), vec![(ShardId(1), Db(OWN))], "every shard that owns a place, but home, is read");
        assert_eq!(owner_at_cell(&placement, HOME, rtdb_value::cell::Cell::in_place(Place::At([0x50, 0, 0, 0]), 0)), (ShardId(1), Db(OWN)));
        assert_eq!(owner_at_cell(&placement, HOME, rtdb_value::cell::Cell::in_place(Place::At([0x90, 0, 0, 0]), 0)), (ShardId::HOME, Db(HOME)), "a place no shard owns is home's");
        assert_eq!(owner_at_cell(&placement, HOME, rtdb_value::cell::Cell::in_place(Place::Home, 0)), (ShardId::HOME, Db(HOME)));

        // A merge gives the places back: the shard owns none, and its database is read no more (its giver's stale copy is
        // never read as the owner's).
        let merged = place(&placement, 4, ShardId::HOME, vec![
            PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) },
        ], 0, None);
        assert!(shard_databases(&merged).is_empty());
        assert_eq!(owner_at_cell(&merged, HOME, rtdb_value::cell::Cell::in_place(Place::At([0x50, 0, 0, 0]), 0)), (ShardId::HOME, Db(HOME)));
    }

    #[test]
    fn a_pending_cursor_names_home_alone_at_one_shard_and_every_owning_database_otherwise() {
        // A database of one shard keeps the cursor it always had: home's fired root.
        assert_eq!(pending_cursor_root(Some(roots(1)), &[], false), Some([1; 32]));
        assert_eq!(pending_cursor_root(Some(RowDeadlineRoots::default()), &[], false), None);
        assert_eq!(pending_cursor_root(None, &[], false), None);

        // With shards the cursor binds each database's roots: a fire in a shard's database expires a cursor home's
        // roots alone would not.
        let before = pending_cursor_root(Some(roots(1)), &[(Db(OWN), roots(2))], false);
        assert!(before.is_some());
        assert_ne!(before, pending_cursor_root(Some(roots(1)), &[(Db(OWN), roots(3))], false), "a shard's roots change the cursor");
        assert_ne!(before, pending_cursor_root(Some(roots(1)), &[], false));
        assert!(pending_cursor_root(None, &[(Db(OWN), roots(2))], false).is_some());
        assert_eq!(pending_cursor_root(Some(RowDeadlineRoots::default()), &[(Db(OWN), RowDeadlineRoots::default())], false), None);
    }
}
