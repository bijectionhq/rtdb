//! The first split's registration scan (SHARD-v2 §5.1 K3, X12, R56): how a database becomes scoped at its first `Place`.
//!
//! A database never placed (N = 1) registers nothing, so its frames stay byte-identical to today's (§9). Its first split is
//! the one moment its rows become placed, and so the one moment their units must be registered:
//!
//! 1. Home appends the receiver's `Prepare`. The first one a database folds turns registration on for good
//!    ([`rtdb_fold_persisted::history::Registration::Scanning`]): from it on every write and stage registers the units it lands
//!    (K3), while an erase by unit is still home's own, since no scoped `Xact` is planned before the first `Place`.
//! 2. Home publishes the rows below the `Prepare` and starts its lane after applying the `Prepare`.
//!    The scan reads a held catalog and submits each batch of registrations for its files and staged parts to that lane
//!    by [`AnchorCommit::FirstSplitScan`].
//! 3. The first `Place` waits for the cells it moves and the staged-parts pass.
//!    Further scans cover the rest of home, while a scoped erase still sends home a copy until the fold covers all cells.
//!    Registration stays enabled when the database merges back to one shard.
//!
//! **Restartable.** Each batch the scan registers is a durable record of home's stream, so its progress is durable: a scan
//! interrupted by a crash leaves the database prepared and unplaced (an erase stays home's own), the repeated split scans
//! again, every pair already marked is left out, and the `Place` appends only after a scan that ran to its end.
//!
//! **What the head covers.** The scan reads every live file of home's head catalog, which holds every version within
//! retention, current and historical (a compaction rewrites every version within retention into its output), and the staged parts of home's staging root. A version older than retention, which only
//! a pinned cut, a read lease, a follower or a cursor may still serve from a superseded file, needs no registration: `Fam`
//! has to name the places a unit's rows can still be written or published into, and a write or stage of the unit into any
//! place attaches first (K3), which a closed unit refuses. Such a version is masked by the erase ledger on every read, and
//! K11's removal pass reads every file by its fingerprint set, whether or not its unit was registered.
//!
//! **Cost.** The first move reads the files that intersect its cells, the held-copy tables, and the staged parts.
//! The remaining cells are scanned in the background.

use crate::HeadPlacement as _;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{catalog::CatalogTrie, history::{PlacedRange, registered_place}};
use rtdb_maintenance::unit_backfill::Locate;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_tx::{anchors::{AnchorCommit, Attach}, transact::HeadState};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{cell::Cell, error::{Anomaly, Result}, id::{Iid, Place, TableRef}, unit_digest::UnitAnchorKey};
use rtdb_writer::publication::StagingGround;
use tokio::sync::{Notify, OnceCell, oneshot, watch};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::{multi::actor::lane::{Job, Routes, Work}, owner::reply::Reply};
use crate::owner::actor::peers::PeerReads;
#[cfg(test)]
use crate::ShardWriter;

/// The pairs one [`AnchorCommit::FirstSplitScan`] registers: its decision reads an anchor path for each.
pub const REGISTRATION_BATCH: usize = 256;

/// The staged parts the scan reads from home's staging directory at a time.
pub const STAGED_PAGE: usize = 64;

/// One of home's files as the first split's scan read it.
#[derive(Clone, Debug, Default)]
pub struct FileScan {
    /// What the file is named by, in the order the ground lists the files: the scan asks for the file after it.
    pub name: String,
    /// Each (anchor key of a unit, writing cell) the file's rows attach.
    pub attaches: BTreeSet<(UnitAnchorKey, Cell)>,
}

/// Where the first split's scan reads home's files (SHARD-v2 §5.1 X12): every live file of the head it scans, in one total order.
#[async_trait]
pub trait FirstSplitFiles: Send + Sync {
    /// The file after `after` (the first for `None`) that `head` lists, with what its rows attach. `None` once there is no later
    /// file.
    async fn next(&self, head: &HeadState, after: Option<&str>) -> Result<Option<FileScan>>;
}

/// What the first split's scan did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FirstSplitScan {
    /// The (unit, place) pairs registered.
    pub registered: usize,
    /// The files covered.
    pub files: usize,
    /// The open staged parts covered.
    pub parts: usize,
}

/// Home's files read through the store their objects lie in: every live file of the scanned head's catalog, by table oid and
/// data object key.
pub struct HomeFiles {
    storage: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    scope: Vec<PlacedRange>,
    files: OnceCell<Vec<ScanFile>>,
}

struct ScanFile {
    name: String,
    table: TableRef,
    trie: CatalogTrie,
}

impl HomeFiles {
    pub fn new(storage: Arc<BufferPool>, memory: Arc<MemoryBudget>, scope: &[PlaceRange]) -> Self {
        Self { storage, memory, scope: scope.iter().map(PlacedRange::from).collect(), files: OnceCell::new() }
    }

    fn contains(&self, cell: Cell) -> bool { self.scope.iter().any(|range| range.holds(cell)) }

    fn intersects(&self, first: Iid, last: Iid) -> bool {
        let (first, last) = (first.cell(), last.cell());
        self.scope.iter().filter_map(PlacedRange::bounds)
            .any(|(start, end)| start <= last && u128::from(first) < end)
    }

    fn may_hold(&self, trie: &CatalogTrie, placed: bool, held: bool) -> bool {
        if held {
            return true;
        }
        if !placed {
            return self.contains(Cell::Home);
        }
        let (first, last) = trie.iids.map_or((Iid([0; 16]), Iid([u8::MAX; 16])), |range| range.bounds());
        self.intersects(first, last)
    }

    async fn select_files(&self, head: &HeadState) -> Result<Vec<ScanFile>> {
        let catalog = head.catalog();
        let registry = catalog.table_catalog();
        let mut files = Vec::new();
        for table in catalog.tables() {
            let Some(entry) = registry.entry(table) else { continue };
            let tries = catalog.tries(table).await?;
            let held = table.is_legal_hold();
            let placed = !head.snapshot().placement(table).is_home();
            for descriptor in tries.files().iter().map(|entry| &entry.descriptor) {
                let trie = CatalogTrie::published(descriptor)?;
                if !self.may_hold(&trie, placed, held) {
                    continue;
                }
                let key = trie.data_key(&entry.slug)?;
                let name = file_name(entry.oid, key.as_str());
                descriptor.require_held_unit_evidence(table)?;
                files.push(ScanFile { name, table: table.clone(), trie });
            }
        }
        files.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(files)
    }
}

/// The name the scan orders and resumes a file by: its table's oid, then its data object's key.
pub(crate) fn file_name(oid: u32, key: &str) -> String { format!("{oid:010}/{key}") }

fn unscanned(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::FIRST_SPLIT_UNSCANNED, message.to_owned()) }

#[async_trait]
impl FirstSplitFiles for HomeFiles {
    async fn next(&self, head: &HeadState, after: Option<&str>) -> Result<Option<FileScan>> {
        let files = self.files.get_or_try_init(|| self.select_files(head)).await?;
        let index = files.partition_point(|file| after.is_some_and(|after| file.name.as_str() <= after));
        let Some(ScanFile { name, table, trie }) = files.get(index) else { return Ok(None) };
        let entry = head.catalog().table_catalog().entry(table).ok_or_else(|| unscanned("A table home's catalog lists has no registry entry"))?;
        // The table names the selector and where its rows lie (R75, R57 §6): a held copy registers its hold's unit and its image's
        // exact generation units at its source row's cell, where a live write of it registers them (K3); a table placed by its
        // keys' place at the cell each row's iid names; any other table at `Home`. Held state that predates its hold's unit is
        // refused `PRE_CUTOVER_HELD`, never backfilled: the file's evidence is checked before the file is read.
        let at_source = |source: &TableRef, key: &[u8]| rtdb_tx::typed::placer::declared_cell(head, source, key);
        let locate = if table.is_legal_hold() {
            Locate::HeldSource(&at_source)
        } else if head.snapshot().placement(table).is_home() {
            Locate::Home
        } else {
            Locate::Iid
        };
        let read = rtdb_maintenance::unit_backfill::scan_file(
            &self.storage, &entry.slug, trie, table, locate, &|cell| self.contains(cell), &|first, last| self.intersects(first, last), &self.memory,
        ).await?;
        Ok(Some(FileScan { name: name.clone(), attaches: read.attaches }))
    }
}

#[async_trait]
trait Registrations: Send {
    async fn register(&mut self, attaches: &BTreeSet<(UnitAnchorKey, Cell)>) -> Result<usize>;
}

async fn scan_snapshot(
    head: &HeadState, files: &dyn FirstSplitFiles, staging: Option<&StagingGround>, scan_staged: bool, registrations: &mut dyn Registrations,
) -> Result<FirstSplitScan> {
    let mut report = FirstSplitScan::default();
    if scan_staged && staging.is_none() && head.meta.staging_root().directory().is_some() {
        return Err(unscanned("A database's first split scans home's staged parts on a staging ground its writer supplies"));
    }
    let mut after = None;
    while let Some(scan) = files.next(head, after.as_deref()).await? {
        report.registered += registrations.register(&scan.attaches).await?;
        report.files += 1;
        after = Some(scan.name);
    }
    if !scan_staged {
        return Ok(report);
    }
    let Some(staging) = staging else { return Ok(report) };
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page = staging.directory()
            .staged_registrations(head.meta.staging_root(), head.snapshot(), after.as_deref(), STAGED_PAGE, staging.pages.as_ref()).await?;
        let Some((last, _)) = page.last() else { break };
        after = Some(last.clone());
        for (_, staged) in page {
            let attaches = staged.into_iter().collect();
            report.registered += registrations.register(&attaches).await?;
            report.parts += 1;
        }
    }
    Ok(report)
}

struct AtHome {
    routes: Arc<Routes>,
    incarnation: u64,
}

fn unregistered(head: &HeadState, attaches: &BTreeSet<(UnitAnchorKey, Cell)>) -> Vec<Attach> {
    let scopes = head.meta.shard_placement().unit_scopes();
    let mut seen: BTreeSet<([u8; 32], Place)> = BTreeSet::new();
    attaches.iter()
        .filter(|(unit, cell)| !scopes.is_marked(&unit.digest().0, registered_place(*cell)))
        .filter(|(unit, cell)| seen.insert((unit.digest().0, registered_place(*cell))))
        .map(|(unit, cell)| Attach { unit: *unit, cell: *cell })
        .collect()
}

#[async_trait]
impl Registrations for AtHome {
    async fn register(&mut self, attaches: &BTreeSet<(UnitAnchorKey, Cell)>) -> Result<usize> {
        let head = self.routes.peer(ShardId::HOME).and_then(|reader| reader.head())
            .ok_or_else(|| unscanned("Home's lane holds no head for the first-split registration"))?;
        if head.meta.incarnation_at(head.cut().basis.position()) != self.incarnation {
            return Err(unscanned("Home restored to a new incarnation during the first-split scan"));
        }
        let attaches = unregistered(&head, attaches);
        let mut owners: BTreeMap<ShardId, Vec<Attach>> = BTreeMap::new();
        for &attach in &attaches {
            let owner = head.meta.shard_placement().owner(attach.unit.cell()).shard;
            owners.entry(owner).or_default().push(attach);
        }
        for group in owners.values() {
            for batch in group.chunks(REGISTRATION_BATCH) {
                loop {
                    let (reply, answer) = oneshot::channel();
                    let commit = AnchorCommit::FirstSplitScan { attaches: batch.to_vec() };
                    self.routes.dispatch(Job {
                        request: Work::Anchors { at: Cell::Home, commit },
                        hops: 0,
                        reply: Reply::Receipt(reply),
                    });
                    match answer.await.map_err(|_| unscanned("Home's lane was replaced before it answered the first-split registration"))? {
                        Err(error) if error.code == rtdb_fold_persisted::errors::UNIT_ERASING => {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        outcome => { outcome?; break; }
                    }
                }
            }
        }
        Ok(attaches.len())
    }
}

/// Completion of a single scan attempt, shared by retries of the split.
#[derive(Clone)]
pub(crate) struct ScanWait(watch::Receiver<Option<Result<()>>>);

impl ScanWait {
    pub(crate) fn result(&self) -> Option<Result<()>> {
        self.0.borrow().clone().or_else(|| {
            self.0.has_changed().err().map(|_| Err(unscanned("The first-split scan was interrupted")))
        })
    }

    pub(crate) async fn finished(mut self) -> Result<()> {
        let result = self.0.wait_for(Option::is_some).await.map_err(|_| unscanned("The first-split scan was interrupted"))?.clone();
        result.expect("waited for the scan's result")
    }
}

/// The immutable home catalog which collection continues to reach until the scan's reads finish.
pub(crate) struct HeldScanRoot {
    pub(crate) database: uuid::Uuid,
    pub(crate) epoch: u64,
    pub(crate) root: rtdb_unit_store::reclaim_ledger::RegisteredRoot,
}

pub(crate) struct ScanWork {
    pub(crate) places: Vec<PlaceRange>,
    pub(crate) staged: bool,
}

pub(crate) struct RunningScan {
    pub(crate) incarnation: u64,
    pub(crate) completion: ScanWait,
    pub(crate) places: Vec<PlaceRange>,
    stop: CancellationToken,
    task: AbortOnDropHandle<()>,
}

impl RunningScan {
    pub(crate) fn spawn(
        head: HeadState, files: impl FirstSplitFiles + 'static, units: UnitStore, staging: Option<StagingGround>, routes: Arc<Routes>,
        held: HeldScanRoot, work: ScanWork, due: Arc<Notify>,
    ) -> Self {
        let incarnation = head.meta.incarnation_at(head.cut().basis.position());
        let (done, completion) = watch::channel(None);
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let places = work.places.clone();
        let scan_staged = work.staged;
        let task = tokio::spawn(async move {
            let mut registrations = AtHome { routes: Arc::clone(&routes), incarnation };
            let scanned = tokio::select! {
                _ = cancelled.cancelled() => Err(unscanned("The first-split scan was cancelled before a lifecycle change")),
                result = scan_snapshot(&head, &files, staging.as_ref(), scan_staged, &mut registrations) => result,
            };
            let scan = match scanned {
                Ok(_) => routes.home().cover_first_split(work.places, &cancelled).await,
                Err(error) => Err(error),
            };
            let records = rtdb_unit_store::reclaim_ledger::CollectionRecords::new(&units);
            let release = records.release_first_split_root(held.database, held.epoch, held.root).await;
            let result = scan.and(release);
            let retry = result.is_err() && !cancelled.is_cancelled() && !scan_staged;
            done.send_replace(Some(result));
            if retry {
                tokio::select! {
                    _ = cancelled.cancelled() => {},
                    () = tokio::time::sleep(Duration::from_millis(100)) => due.notify_one(),
                }
            }
        });
        Self { incarnation, completion: ScanWait(completion), places, stop, task: AbortOnDropHandle::new(task) }
    }

    pub(crate) async fn stop(self) {
        self.stop.cancel();
        let _ = self.task.await;
    }
}

#[cfg(test)]
impl ShardWriter {
    /// The first split's registration scan, at home, between the first `Prepare` and the first `Place` (SHARD-v2 §5.1 K3,
    /// X12): for each file `files` lists of the head as it stands now, every row below the `Prepare` flushed into it, registers
    /// the pairs its rows attach that home has not marked, a batch at a time; then, through `staging`, the same for every open
    /// staged part of home's staging root. A row or part written after the `Prepare` registered itself. Restartable and
    /// idempotent: each batch is a durable record, and what an earlier run registered is marked and left out.
    ///
    /// Refused [`crate::errors::FIRST_SPLIT_UNSCANNED`] on a shard other than home, in a database whose first split has not
    /// prepared, in one placed already, whose rows registered themselves, and with no `staging` where home's staging root holds
    /// a directory of parts to read (one that holds none has none to scan).
    pub async fn register_first_split(&mut self, files: &dyn FirstSplitFiles, staging: Option<&StagingGround>) -> Result<FirstSplitScan> {
        let placement = self.head().meta.shard_placement();
        if self.shard() != ShardId::HOME || !placement.registers_units() || placement.scopes_erasure() {
            return Err(unscanned("Only home scans, between its first split's Prepare and its first Place"));
        }
        let head = self.head().clone();
        scan_snapshot(&head, files, staging, true, self).await
    }

}

#[cfg(test)]
#[async_trait]
impl Registrations for ShardWriter {
    async fn register(&mut self, attaches: &BTreeSet<(UnitAnchorKey, Cell)>) -> Result<usize> {
        let todo = unregistered(self.head(), attaches);
        for batch in todo.chunks(REGISTRATION_BATCH) {
            self.commit_anchors(AnchorCommit::FirstSplitScan { attaches: batch.to_vec() }).await?;
        }
        Ok(todo.len())
    }
}

#[cfg(test)]
mod tests {
    use super::file_name;

    /// SHARD-v2 §5.1 X12 (R56): the scan orders files by table oid, then by data object key, so one head's files are listed once
    /// each in one total order.
    #[test]
    fn files_order_by_table_then_object_key() {
        assert!(file_name(1, "b") < file_name(2, "a"), "a lower table's files come first");
        assert!(file_name(7, "a") < file_name(7, "b"));
        assert!(file_name(9, "z") < file_name(10, "a"), "oids are zero-padded, so their order is numeric");
    }
}
