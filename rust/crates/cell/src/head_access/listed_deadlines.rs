//! The judgement of row deadlines a pool-wide index listed. The index is no database's log: it still names a row its
//! database erased, and a fork's own slots still hold a row an ancestor erased until the fork commits the mask.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_records::standing::Standing;
use rtdb_database::{delivery::cleared::Judged, read_progress::InflightBasis};
use rtdb_history::row_deadline::{RowAddress, Slot};
use rtdb_log::deadline::RowDeadlineHead;
use rtdb_row_deadlines::RowDeadlineIndex;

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
    /// it: an erase of its own cancels the row's slots in the commit that erases. A member of a fork family other than
    /// its founder also inherits its ancestors' erases, which its slots may not show yet. Its rows are read at that head
    /// under the family mask in force, through one cut view that is closed before the next database is judged, and the
    /// family is rechecked last.
    ///
    /// A database with no open head here or no birth record is left out whole, and so is such a member while it is
    /// quarantined, moving or entering or leaving a suspension.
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
        for (db, places) in databases {
            match self.judge_database(reader, &pool, db, &listed, &places).await? {
                Some(database) => { judged.insert(db, database); }
                None => { unjudged.insert(db); }
            }
        }
        let deadlines = listed.into_iter().enumerate().filter_map(|(at, deadline)| {
            let database = judged.get(&deadline.database())?;
            database.standing.contains(&at).then_some((deadline, database.lineage))
        }).collect();
        Ok(Cleared::judged(StandingDeadlines { deadlines, unjudged }, Judged::StandingRows))
    }

    async fn judge_database<D: ListedDeadline>(
        &self, reader: &SealedChangesReader, pool: &Pool, db: Db, listed: &[D], places: &[usize],
    ) -> Result<Option<JudgedDatabase>> {
        let log = self.logs.of(pool).await?.database(db.0);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(keeper_refusal(error)),
        };
        if observed.head.pool != log.db.pool { return Ok(None); }
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)? else {
            return Ok(None);
        };
        let lineage = match reader.due_lineage(db.0).await {
            Ok(lineage) => lineage,
            Err(error) if error.code == rtdb_lineage::errors::LINEAGE_UNRESOLVED => return Ok(None),
            Err(error) => return Err(error),
        };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(self.registers.directory().shared().objects(), &memory, pool, db);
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
            return Ok(Some(JudgedDatabase { lineage, standing }));
        }

        if log.move_control(&observed.head).await.map_err(keeper_refusal)?.is_some() { return Ok(None); }
        match Standing::read_live(&log, &observed.head).await {
            Ok(standing) if standing.is_quarantined() => return Ok(None),
            Err(error) if error.code == rtdb_cell_records::standing::errors::STANDING_STATE => return Ok(None),
            standing => { standing?; }
        }
        let view = reader.views.open_cut_view(DatabaseId::from(db.0), HeadSelector::Observed(observed.head)).await?;
        let head = view.admission().mask(&view.handle().current_head().await?);
        let mut unmasked = BTreeSet::new();
        for at in standing {
            if row_deadlines::row_event_stands(&head, &view.handle().files(), &listed[at].row(), |_| true).await? {
                unmasked.insert(at);
            }
        }
        let judged = JudgedDatabase { lineage, standing: unmasked };
        let (judged, _closure) = view.handle().clear_family(&InflightBasis::of(&head), None, judged).await?.split();
        Ok(Some(judged))
    }
}

#[cfg(test)]
mod tests;
