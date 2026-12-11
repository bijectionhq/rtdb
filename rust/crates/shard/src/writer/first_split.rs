//! The first split's registration scan (SHARD-v2 §5.1 K3, X12, R56): how a database becomes scoped at its first `Place`.
//!
//! A database never placed (N = 1) registers nothing, so its frames stay byte-identical to today's (§9). Its first split is
//! the one moment its rows become placed, and so the one moment their units must be registered:
//!
//! 1. Home appends the receiver's `Prepare`. The first one a database folds turns registration on for good
//!    ([`rtdb_fold_persisted::history::Registration::Scanning`]): from it on every write and stage registers the units it lands
//!    (K3), while an erase by unit is still home's own, since no scoped `Xact` is planned before the first `Place`.
//! 2. Home's writer, at rest, has flushed every row below the `Prepare` into its files, and registers what those files and its
//!    open staged parts attach ([`ShardWriter::register_first_split`]): each (unit, cell) not marked yet, at the unit's anchor
//!    with home's marker, by [`AnchorCommit::FirstSplitScan`].
//! 3. Only once the scan covered every file and staged part does the first `Place` append
//!    ([`rtdb_fold_persisted::history::Registration::Placed`]): from it on an erase by unit is a scoped `Xact` (K1). The state
//!    is one-way: a database merged back to one shard keeps registering and scoping.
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
//! **Cost.** One scan of home's files and staged parts, once, at the database's first split; never again, not at a later
//! split, a merge or a failover.

use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{catalog::CatalogTrie, history::registered_place};
use rtdb_maintenance::unit_backfill::Locate;
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::{anchors::{AnchorCommit, Attach}, transact::HeadState};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{cell::Cell, error::{Anomaly, Result}, id::Place};
use rtdb_writer::publication::StagingGround;

use super::ShardWriter;

/// The pairs one [`AnchorCommit::FirstSplitScan`] registers: its decision reads an anchor path for each.
pub const REGISTRATION_BATCH: usize = 256;

/// The staged parts the scan reads from home's staging directory at a time.
pub const STAGED_PAGE: usize = 64;

/// One of home's files as the first split's scan read it.
#[derive(Clone, Debug, Default)]
pub struct FileScan {
    /// What the file is named by, in the order the ground lists the files: the scan asks for the file after it.
    pub name: String,
    /// Each (digest of a unit, cell) the file's rows attach.
    pub attaches: BTreeSet<([u8; 32], Cell)>,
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
    units: UnitStore,
    memory: Arc<MemoryBudget>,
}

impl HomeFiles {
    pub fn new(units: UnitStore, memory: Arc<MemoryBudget>) -> Self { Self { units, memory } }
}

/// The name the scan orders and resumes a file by: its table's oid, then its data object's key.
pub(crate) fn file_name(oid: u32, key: &str) -> String { format!("{oid:010}/{key}") }

fn unscanned(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::FIRST_SPLIT_UNSCANNED, message.to_owned()) }

#[async_trait]
impl FirstSplitFiles for HomeFiles {
    async fn next(&self, head: &HeadState, after: Option<&str>) -> Result<Option<FileScan>> {
        let catalog = head.catalog();
        let registry = catalog.table_catalog();
        // The least file after `after` in the scan's order: a scan of one head finds every file once.
        let mut least: Option<(String, rtdb_value::id::TableRef, Arc<rtdb_fold_persisted::catalog::proto::publication::File>)> = None;
        for table in catalog.tables() {
            let Some(entry) = registry.entry(table) else { continue };
            let tries = catalog.tries(table).await?;
            for descriptor in tries.files().iter().map(|entry| &entry.descriptor) {
                let key = CatalogTrie::published(descriptor)?.data_key(&entry.slug)?;
                let name = file_name(entry.oid, key.as_str());
                if after.is_some_and(|after| name.as_str() <= after) || least.as_ref().is_some_and(|(least, _, _)| *least <= name) {
                    continue;
                }
                least = Some((name, table.clone(), Arc::clone(descriptor)));
            }
        }
        let Some((name, table, descriptor)) = least else { return Ok(None) };
        let trie = CatalogTrie::published(&descriptor)?;
        let entry = registry.entry(&table).ok_or_else(|| unscanned("A table home's catalog lists has no registry entry"))?;
        // The table names the selector and where its rows lie (R75, R57 §6): a held copy registers its hold's unit and its image's
        // exact generation units at its source row's cell, where a live write of it registers them (K3); a table placed by its
        // keys' place at the cell each row's iid names; any other table at `Home`. Held state that predates its hold's unit is
        // refused `PRE_CUTOVER_HELD`, never backfilled: the file's evidence is checked before the file is read.
        if descriptor.lacks_held_unit_evidence(&table) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::PRE_CUTOVER_HELD,
                "A held file predates the evidence of its holds' units, and the first split backfills no held state"));
        }
        let at_source = |source: &rtdb_value::id::TableRef, key: &[u8]| rtdb_tx::typed::placer::declared_cell(head, source, key);
        let locate = if rtdb_typed::erase::is_held_row(&table) {
            Locate::HeldSource(&at_source)
        } else if head.snapshot().placement(&table).is_home() {
            Locate::Home
        } else {
            Locate::Iid
        };
        let read = rtdb_maintenance::unit_backfill::scan_file(
            &self.units, &trie.data_key(&entry.slug)?, trie.data_object().as_ref(), &table, locate, &self.memory,
        ).await?;
        Ok(Some(FileScan { name, attaches: read.attaches }))
    }
}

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
        if self.shard != ShardId::HOME || !placement.registers_units() || placement.scopes_erasure() {
            return Err(unscanned("Only home scans, between its first split's Prepare and its first Place"));
        }
        let mut report = FirstSplitScan::default();
        // One head is scanned: every file it lists holds the rows below the `Prepare`, and a compaction since moves them into
        // files of a later head only, never out of the objects this one names.
        let head = self.head().clone();
        if staging.is_none() && head.meta.staging_root().directory().is_some() {
            return Err(unscanned("A database's first split scans home's staged parts on a staging ground its writer supplies"));
        }
        let mut after: Option<String> = None;
        while let Some(scan) = files.next(&head, after.as_deref()).await? {
            after = Some(scan.name.clone());
            let attaches = self.unregistered(&scan.attaches);
            self.register_attaches(&attaches, &mut report).await?;
            report.files += 1;
        }
        let Some(staging) = staging else { return Ok(report) };
        let mut after: Option<Vec<u8>> = None;
        loop {
            let page = staging.directory()
                .staged_registrations(head.meta.staging_root(), head.snapshot(), after.as_deref(), STAGED_PAGE).await?;
            let Some((last, _)) = page.last() else { break };
            after = Some(last.clone());
            for (_, registrations) in page {
                let attaches: BTreeSet<([u8; 32], Cell)> = registrations.into_iter().map(|(unit, cell)| (unit.0, cell)).collect();
                let attaches = self.unregistered(&attaches);
                self.register_attaches(&attaches, &mut report).await?;
                report.parts += 1;
            }
        }
        Ok(report)
    }

    /// The pairs of `attaches` home still has to register: each (unit, place) that no marker here names yet, once, at the first
    /// cell of the place.
    pub(crate) fn unregistered(&self, attaches: &BTreeSet<([u8; 32], Cell)>) -> Vec<Attach> {
        let scopes = self.head().meta.shard_placement().unit_scopes();
        let mut seen: BTreeSet<([u8; 32], Place)> = BTreeSet::new();
        attaches.iter()
            .filter(|(unit, cell)| !scopes.is_marked(unit, registered_place(*cell)))
            .filter(|(unit, cell)| seen.insert((*unit, registered_place(*cell))))
            .map(|(unit, cell)| Attach { unit: *unit, cell: *cell })
            .collect()
    }

    /// Registers `attaches`, a batch at a time, each batch one durable record.
    async fn register_attaches(&mut self, attaches: &[Attach], report: &mut FirstSplitScan) -> Result<()> {
        for batch in attaches.chunks(REGISTRATION_BATCH) {
            self.commit_anchors(AnchorCommit::FirstSplitScan { attaches: batch.to_vec() }).await?;
            report.registered += batch.len();
        }
        Ok(())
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
