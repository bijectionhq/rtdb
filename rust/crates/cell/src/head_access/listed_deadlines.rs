//! The judgement of row deadlines a pool-wide index listed. The index is no database's log: it still names a row its
//! database erased, and a fork's own slots still hold a row an ancestor erased until the fork commits the mask.

#[path = "listed_deadlines_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod listed_deadlines_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_registers::standing::Standing;
use rtdb_database::{delivery::cleared::Judged, read_progress::InflightBasis};
use rtdb_history::row_deadline::{RowAddress, Slot};
use rtdb_history::row_deadline::RowDeadlineRoots;
use rtdb_log::deadline::{RowDeadlineHead};
use rtdb_row_deadlines::{NamedSlot, RowDeadlineIndex};
use rtdb_attachment::timer::TimerId;
use rtdb_cell_due::{fired_dues::after_error, listing_step::{AfterRefusal, SILENT_DATABASES}};

use super::{*, judge_step::{opens_left, reads_rows}};

/// One deadline a pool index listed: the name it gives a slot of its database. The database's index resolves the row.
pub trait ListedDeadline: Send + Sync {
    fn database(&self) -> Db;
    fn id(&self) -> TimerId;
}

impl ListedDeadline for ArmedRowDeadline {
    fn database(&self) -> Db { self.db }
    fn id(&self) -> TimerId { self.timer.id }
}

impl ListedDeadline for FiredRowDue {
    fn database(&self) -> Db { self.db }
    fn id(&self) -> TimerId { self.id }
}

/// The listed deadlines whose rows stand, in their listed order, each with its slot and its database's fork family.
#[derive(Debug)]
pub struct StandingDeadlines<D> {
    pub deadlines: Vec<(D, NamedSlot, [u8; 16])>,
    /// The databases whose deadlines could not be judged now. None of theirs is listed.
    pub unjudged: BTreeSet<Db>,
    /// The fork databases whose deadlines were not judged because the page had already opened [`FORK_OPENS_PER_PAGE`].
    pub beyond: BTreeSet<Db>,
}

impl<D> StandingDeadlines<D> {
    /// The page of a request that cannot name what it leaves out: refused when a fork was past the page's bound.
    pub fn within_bound(self) -> Result<Self> {
        if listed_deadlines_step::within_limit(self.beyond.len()) { return Ok(self); }
        Err(Anomaly::from_code(rtdb_cell_registers::errors::DEADLINE_PAGE_FORKS,
            "The page would open too many fork databases; retry with a smaller limit")
            .with_context("bound", (FORK_OPENS_PER_PAGE as u64).into()))
    }
}

/// How many fork databases one page may open. Each open replays that database's log from its recorded root, which its
/// unflushed-log quota bounds. A fork this node already follows costs none.
pub const FORK_OPENS_PER_PAGE: usize = 8;

/// How often a database is read again whose head moved on under its judgement.
const HEAD_READS: u32 = 3;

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
    standing: BTreeMap<usize, NamedSlot>,
}

struct ForkRead<'a> {
    reader: &'a SealedChangesReader,
    pool: &'a Pool,
    log: &'a DatabaseLog,
    observed: HeadObservation,
    opens: &'a mut usize,
}

fn by_database<D: ListedDeadline>(listed: &[D]) -> BTreeMap<Db, Vec<usize>> {
    let mut databases: BTreeMap<Db, Vec<usize>> = BTreeMap::new();
    for (at, deadline) in listed.iter().enumerate() {
        databases.entry(deadline.database()).or_default().push(at);
    }
    databases
}

impl HeadAccess {
    /// Keeps the deadlines of `listed` whose rows stand at their databases' current heads and pass `admits`, for delivery.
    ///
    /// Each distinct database is judged once for the whole page. Its head is read once and each listed slot looked up in
    /// it: an erase of its own cancels the row's slots in the commit that erases (Lean `RTDB.Erase.StandingSlot`). A deadline
    /// that ended by the clock alone, because its row came to show an erased version, can stay listed for a founder, whose
    /// rows are not read here, until the next record that writes to the row ends its slot. The reads of the founder's pending
    /// dues leave it out ([`row_deadlines::deadline_has_ended`]). A member of a fork family other than its founder also inherits its ancestors' erases, which its slots may not show yet. Its rows are read at that head
    /// or a later one under the family mask in force, and the family is rechecked last. They come from the replica this
    /// node's pool reads follow, which every page shares, or where the process keeps none, from one cut view that is
    /// closed before the next database is judged.
    ///
    /// The page opens at most [`FORK_OPENS_PER_PAGE`] forks. It leaves out the ones past that and names them.
    ///
    /// A database with no open head here or no birth record is left out whole, and so is such a member while it is
    /// quarantined, moving or entering or leaving a suspension, and a database whose head or rows cannot be read. Once
    /// [`SILENT_DATABASES`] in a row gave no answer, the rest is left out unread. A database whose writer replaced its segment under the read is read again from its head, [`HEAD_READS`] times at most.
    /// The answer names each database that is left out ([`StandingDeadlines::unjudged`]).
    pub async fn clear_deadlines<D: ListedDeadline>(
        &self, reader: &SealedChangesReader, pool: &str, listed: Vec<D>, admits: impl Fn(&RowAddress) -> bool + Send + Sync,
    ) -> Result<Cleared<StandingDeadlines<D>>> {
        let pool = Pool::new(pool);
        if listed_deadlines_step::wrong_pool(*reader.views.pool() == pool) { return Err(keeper_refusal(Refusal::Unreachable)); }
        let mut judged = BTreeMap::new();
        let mut unjudged = BTreeSet::new();
        let mut beyond = BTreeSet::new();
        let mut opens = FORK_OPENS_PER_PAGE;
        let mut silent = SILENT_DATABASES;
        for (db, places) in by_database(&listed) {
            let (judgement, left) = self.read_judgement(reader, &pool, db, &listed, &places, &admits, &mut opens, silent).await?;
            silent = left;
            match judgement {
                Judgement::Judged(database) => { judged.insert(db, database); }
                Judgement::Unjudged => { unjudged.insert(db); }
                Judgement::Beyond => { beyond.insert(db); }
            }
        }
        // No mask read precedes the slots of a founder, so the cell's region is asked for here.
        let region = self.logs.of(&pool).await?.require_region()?;
        let deadlines = listed.into_iter().enumerate().filter_map(|(at, deadline)| {
            let database = judged.get_mut(&deadline.database())?;
            database.standing.remove(&at).map(|slot| (deadline, slot, database.lineage))
        }).collect();
        Ok(Cleared::judged(StandingDeadlines { deadlines, unjudged, beyond }, Judged::StandingRows, region))
    }

    async fn read_judgement<D: ListedDeadline>(
        &self, reader: &SealedChangesReader, pool: &Pool, db: Db, listed: &[D], places: &[usize],
        admits: &(impl Fn(&RowAddress) -> bool + Send + Sync), opens: &mut usize, mut silent: usize,
    ) -> Result<(Judgement, usize)> {
        let Some(mut tries) = listed_deadlines_step::read_budget(silent, HEAD_READS) else {
            return Ok((Judgement::Unjudged, silent));
        };
        let judgement = loop {
            let error = match self.judge_database(reader, pool, db, listed, places, admits, opens).await {
                Ok(judgement) => {
                    silent = SILENT_DATABASES;
                    break judgement;
                }
                Err(error) => error,
            };
            match after_error(&error, tries, silent) {
                AfterRefusal::ReadAgain { left } => tries = left,
                // It must not end the page of every other database.
                AfterRefusal::Names { silent: left } => {
                    tracing::warn!(database = %db, code = %error.code.name, "The listed deadlines of a database cannot be judged");
                    silent = left;
                    break Judgement::Unjudged;
                }
                AfterRefusal::EndsPage => return Err(error),
            }
        };
        Ok((judgement, silent))
    }

    async fn listed_head(log: &DatabaseLog) -> Result<Option<(HeadObservation, RowDeadlineRoots)>> {
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(keeper_refusal(error)),
        };
        if listed_deadlines_step::wrong_pool(log.holds_pool(&observed.head)) { return Ok(None); }
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(keeper_refusal)? else {
            return Ok(None);
        };
        Ok(Some((observed, roots)))
    }

    async fn judge_database<D: ListedDeadline>(
        &self, reader: &SealedChangesReader, pool: &Pool, db: Db, listed: &[D], places: &[usize],
        admits: &(impl Fn(&RowAddress) -> bool + Send + Sync), opens: &mut usize,
    ) -> Result<Judgement> {
        let log = self.logs.of(pool).await?.database(db.0);
        let Some((observed, roots)) = Self::listed_head(&log).await? else { return Ok(Judgement::Unjudged) };
        let lineage = match reader.due_lineage(db.0).await {
            Ok(lineage) => lineage,
            Err(error) if !listed_deadlines_step::propagate_lineage(error.code == rtdb_lineage::errors::LINEAGE_UNRESOLVED) => return Ok(Judgement::Unjudged),
            Err(error) => return Err(error),
        };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(self.registers.deadlines(), &memory, log.db.cell.as_str(), db);
        let fork = ForkRead { reader, pool, log: &log, observed, opens };
        self.judge_slots(db, listed, places, admits, &index, roots, lineage, fork).await
    }

    async fn judge_slots<D: ListedDeadline>(
        &self, db: Db, listed: &[D], places: &[usize], admits: &(impl Fn(&RowAddress) -> bool + Send + Sync),
        index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, lineage: [u8; 16], fork: ForkRead<'_>,
    ) -> Result<Judgement> {
        let mut standing = BTreeMap::new();
        for &at in places {
            let Some(deadline) = listed.get(at) else { return Ok(Judgement::Unjudged) };
            if let Some(slot) = index.named_slot(roots, deadline.id()).await? && admits(&slot.row) { standing.insert(at, slot); }
        }
        if !reads_rows(!standing.is_empty(), lineage == *db.0.as_bytes()) {
            return Ok(Judgement::Judged(JudgedDatabase { lineage, standing }));
        }
        self.judge_fork(fork, db, lineage, standing).await
    }

    async fn judge_fork(
        &self, fork: ForkRead<'_>, db: Db, lineage: [u8; 16], standing: BTreeMap<usize, NamedSlot>,
    ) -> Result<Judgement> {
        let ForkRead { reader, pool, log, observed, opens } = fork;
        if log.move_control(&observed.head).await.map_err(keeper_refusal)?.is_some() { return Ok(Judgement::Unjudged); }
        let live = Standing::read_live(log, &observed.head).await;
        let status = live.as_ref().map(|state| state.is_quarantined())
            .map_err(|error| error.code == rtdb_cell_registers::standing::errors::STANDING_STATE);
        if listed_deadlines_step::skip_fork(status) { return Ok(Judgement::Unjudged); }
        live?;
        let followed = self.pool_reads.get().and_then(std::sync::Weak::upgrade);
        let follows = listed_deadlines_step::already_followed(followed.as_ref().map(|reads| reads.follows(DatabaseId::from(db.0))));
        let Some(left) = opens_left(follows, *opens) else { return Ok(Judgement::Beyond) };
        *opens = left;
        let (head, source) = match followed {
            Some(reads) => {
                let (handle, head) = reads.fresh_read(DatabaseId::from(db.0), observed.writer_epoch.0, pool.as_str()).await?;
                (head, ForkSource::Followed(handle))
            }
            None => {
                let view = reader.views.open_cut_view(DatabaseId::from(db.0), HeadSelector::Observed(observed.into_head())).await?;
                let head = view.admission().mask(&view.handle().applied_head().await?);
                (head, ForkSource::Viewed(view))
            }
        };
        Self::clear_rows(reader, source, head, standing, lineage).await
    }

    /// Whether the event of `slot` still owes its owner something: its row stands, and no erase ended the deadline. A declared
    /// interest lasts as long as its row, so an erase of older versions ends no event of it.
    async fn slot_stands(
        head: &CapturedHead, files: &rtdb_adapter_feeds::read_files::DatabaseFiles, slot: &NamedSlot,
        asked: &rtdb_fold_persisted::read::WholeHeads, memory: &std::sync::Arc<MemoryBudget>,
    ) -> Result<bool> {
        if !row_deadlines::row_event_stands(head, files, &slot.row, row_deadlines::RowCheck::Visible).await? { return Ok(false) }
        if slot.interest { return Ok(true) }
        let seen_at = listed_deadlines_step::seen_at(match &slot.slot {
            Slot::FiredPending(fired) => Some(fired.fired_at_micros),
            Slot::Armed(_) => None,
        });
        Ok(!row_deadlines::deadline_has_ended(head, files, &slot.row, &slot.role, seen_at, asked, memory).await?)
    }

    async fn clear_rows(
        reader: &SealedChangesReader, source: ForkSource, head: CapturedHead, standing: BTreeMap<usize, NamedSlot>, lineage: [u8; 16],
    ) -> Result<Judgement> {
        let (mut unmasked, asked) = (BTreeMap::new(), rtdb_fold_persisted::read::WholeHeads::default());
        for (at, slot) in standing {
            if Self::slot_stands(&head, &source.handle().files(), &slot, &asked, &reader.views.opener().settings().memory).await? {
                unmasked.insert(at, slot);
            }
        }
        let judged = JudgedDatabase { lineage, standing: unmasked };
        let (judged, _closure) = source.handle().clear_family(&InflightBasis::of(&head), None, judged).await?.split();
        Ok(Judgement::Judged(judged))
    }
}

#[cfg(test)]
mod tests;
