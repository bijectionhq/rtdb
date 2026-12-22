//! The judgement of row deadlines a pool-wide index listed. The index is no database's log: it still names a row its
//! database erased, and a fork's own slots still hold a row an ancestor erased until the fork commits the mask.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_records::standing::Standing;
use rtdb_database::{delivery::cleared::Judged, read_progress::InflightBasis};
use rtdb_history::row_deadline::{RowAddress, Slot};
use rtdb_log::deadline::RowDeadlineHead;
use rtdb_row_deadlines::RowDeadlineIndex;
use rtdb_value::error::Kind;

use super::*;

/// One deadline a pool index listed: the slot it names in its database.
pub trait ListedDeadline: Send + Sync {
    fn database(&self) -> Db;
    fn row(&self) -> RowAddress;
    fn purpose(&self) -> &str;
    fn event(&self) -> Uuid;
}

impl ListedDeadline for ArmedRowDeadline {
    fn database(&self) -> Db { self.db }
    fn row(&self) -> RowAddress { RowAddress { table: self.timer.table.clone(), row_key: self.timer.row_key.clone() } }
    fn purpose(&self) -> &str { &self.timer.role }
    fn event(&self) -> Uuid { self.timer.event_id }
}

impl ListedDeadline for FiredRowDue {
    fn database(&self) -> Db { self.db }
    fn row(&self) -> RowAddress { self.row.row.clone() }
    fn purpose(&self) -> &str { &self.row.role }
    fn event(&self) -> Uuid { self.row.slot.armed.event_id }
}

/// The listed deadlines whose rows stand, in their listed order, each with its database's fork family.
#[derive(Debug)]
pub struct StandingDeadlines<D> {
    pub deadlines: Vec<(D, [u8; 16])>,
    /// The databases whose deadlines could not be judged now. None of theirs is listed.
    pub unjudged: BTreeSet<Db>,
    /// The fork databases whose deadlines were not judged because the page had already opened [`FORK_OPENS_PER_PAGE`].
    pub beyond: BTreeSet<Db>,
}

impl<D> StandingDeadlines<D> {
    /// The page of a request that cannot name what it leaves out: refused when a fork was past the page's bound.
    pub fn within_bound(self) -> Result<Self> {
        if self.beyond.is_empty() { return Ok(self); }
        Err(Anomaly::from_code(rtdb_cell_records::errors::DEADLINE_PAGE_FORKS,
            "The page would open too many fork databases; retry with a smaller limit")
            .with_context("bound", (FORK_OPENS_PER_PAGE as u64).into()))
    }
}

/// How many fork databases one page may open. Each open replays that database's log from its recorded root, which its
/// unflushed-log quota bounds. A fork this node already follows costs none.
pub const FORK_OPENS_PER_PAGE: usize = 8;

enum Judgement {
    Judged(JudgedDatabase),
    Unjudged,
    Beyond,
}

/// What a fork's rows are read from, held until they are.
enum ForkSource {
    Followed(Arc<rtdb_database::DatabaseHandle>),
    Viewed(CutView),
}

impl ForkSource {
    fn handle(&self) -> &rtdb_database::DatabaseHandle {
        match self {
            Self::Followed(handle) => handle,
            Self::Viewed(view) => view.handle(),
        }
    }
}

/// One database's part of a page: its fork family and the listed deadlines whose rows stand.
struct JudgedDatabase {
    lineage: [u8; 16],
    standing: BTreeSet<usize>,
}

impl HeadAccess {
    /// Keeps the deadlines of `listed` whose rows stand at their databases' current heads, for delivery.
    ///
    /// Each distinct database is judged once for the whole page. Its head is read once and each listed slot looked up in
    /// it: an erase of its own cancels the row's slots in the commit that erases (Lean `RTDB.Erase.StandingSlot`). A member of a fork family other than
    /// its founder also inherits its ancestors' erases, which its slots may not show yet. Its rows are read at that head
    /// or a later one under the family mask in force, and the family is rechecked last. They come from the replica this
    /// node's pool reads follow, which every page shares, or where the process keeps none, from one cut view that is
    /// closed before the next database is judged.
    ///
    /// The page opens at most [`FORK_OPENS_PER_PAGE`] forks. It leaves out the ones past that and names them.
    ///
    /// A database with no open head here or no birth record is left out whole, and so is such a member while it is
    /// quarantined, moving or entering or leaving a suspension, and a database whose head or rows cannot be decoded.
    pub async fn clear_deadlines<D: ListedDeadline>(
        &self, reader: &SealedChangesReader, pool: &str, listed: Vec<D>,
    ) -> Result<Cleared<StandingDeadlines<D>>> {
        let pool = Pool::new(pool);
        if *reader.views.pool() != pool { return Err(keeper_refusal(Refusal::Unreachable)); }
        let mut databases: BTreeMap<Db, Vec<usize>> = BTreeMap::new();
        for (at, deadline) in listed.iter().enumerate() {
            databases.entry(deadline.database()).or_default().push(at);
        }
        let mut judged = BTreeMap::new();
        let mut unjudged = BTreeSet::new();
        let mut beyond = BTreeSet::new();
        let mut opens = FORK_OPENS_PER_PAGE;
        for (db, places) in databases {
            let judgement = match self.judge_database(reader, &pool, db, &listed, &places, &mut opens).await {
                // It answers no read of its rows either, and it must not end the page of every other database.
                Err(error) if matches!(error.kind, Kind::Fault(_)) => {
                    tracing::warn!(database = %db, code = %error.code.name, "The listed deadlines of a database cannot be judged");
                    Judgement::Unjudged
                }
                judgement => judgement?,
            };
            match judgement {
                Judgement::Judged(database) => { judged.insert(db, database); }
                Judgement::Unjudged => { unjudged.insert(db); }
                Judgement::Beyond => { beyond.insert(db); }
            }
        }
        // No mask read precedes the slots of a founder, so the cell's region is asked for here.
        let region = self.logs.of(&pool).await?.require_region()?;
        let deadlines = listed.into_iter().enumerate().filter_map(|(at, deadline)| {
            let database = judged.get(&deadline.database())?;
            database.standing.contains(&at).then_some((deadline, database.lineage))
        }).collect();
        Ok(Cleared::judged(StandingDeadlines { deadlines, unjudged, beyond }, Judged::StandingRows, region))
    }

    async fn judge_database<D: ListedDeadline>(
        &self, reader: &SealedChangesReader, pool: &Pool, db: Db, listed: &[D], places: &[usize],
        opens: &mut usize,
    ) -> Result<Judgement> {
        let log = self.logs.of(pool).await?.database(db.0);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(Judgement::Unjudged),
            Err(error) => return Err(keeper_refusal(error)),
        };
        if observed.head.pool != log.db.pool { return Ok(Judgement::Unjudged); }
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)? else {
            return Ok(Judgement::Unjudged);
        };
        let lineage = match reader.due_lineage(db.0).await {
            Ok(lineage) => lineage,
            Err(error) if error.code == rtdb_lineage::errors::LINEAGE_UNRESOLVED => return Ok(Judgement::Unjudged),
            Err(error) => return Err(error),
        };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(self.registers.directory().shared().objects(), &memory, log.db.cell.as_str(), db);
        let mut standing = BTreeSet::new();
        for &at in places {
            let deadline = &listed[at];
            let slots = index.slots(roots, &deadline.row()).await?;
            let held = match slots.get(deadline.purpose()) {
                Some(Slot::Armed(armed)) => Some(armed.event_id),
                Some(Slot::FiredPending(slot)) => Some(slot.armed.event_id),
                None => None,
            };
            if held == Some(deadline.event()) { standing.insert(at); }
        }
        if standing.is_empty() || lineage == *db.0.as_bytes() {
            return Ok(Judgement::Judged(JudgedDatabase { lineage, standing }));
        }

        if log.move_control(&observed.head).await.map_err(keeper_refusal)?.is_some() { return Ok(Judgement::Unjudged); }
        match Standing::read_live(&log, &observed.head).await {
            Ok(standing) if standing.is_quarantined() => return Ok(Judgement::Unjudged),
            Err(error) if error.code == rtdb_cell_records::standing::errors::STANDING_STATE => return Ok(Judgement::Unjudged),
            standing => { standing?; }
        }
        let followed = self.pool_reads.get().and_then(std::sync::Weak::upgrade);
        if !followed.as_ref().is_some_and(|reads| reads.follows(DatabaseId::from(db.0))) {
            let Some(left) = opens.checked_sub(1) else { return Ok(Judgement::Beyond) };
            *opens = left;
        }
        let (head, source) = match followed {
            Some(reads) => {
                let (handle, head) = reads.fresh_read(DatabaseId::from(db.0), observed.writer_epoch, pool.as_str()).await?;
                (head, ForkSource::Followed(handle))
            }
            None => {
                let view = reader.views.open_cut_view(DatabaseId::from(db.0), HeadSelector::Observed(observed.head)).await?;
                let head = view.admission().mask(&view.handle().applied_head().await?);
                (head, ForkSource::Viewed(view))
            }
        };
        let mut unmasked = BTreeSet::new();
        for at in standing {
            if row_deadlines::row_event_stands(&head, &source.handle().files(), &listed[at].row(), |_| true).await? {
                unmasked.insert(at);
            }
        }
        let judged = JudgedDatabase { lineage, standing: unmasked };
        let (judged, _closure) = source.handle().clear_family(&InflightBasis::of(&head), None, judged).await?.split();
        Ok(Judgement::Judged(judged))
    }
}

#[cfg(test)]
mod tests;
