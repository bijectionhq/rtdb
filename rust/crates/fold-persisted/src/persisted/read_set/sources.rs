//! Every source of one table, with the rows it records and what a rebuild made of each row it read there.

#[path = "sources_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sources_step;

use super::*;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_catalog::rebuild_account::{RebuildAccount, RebuildReason, RebuildScope, RebuildTally};

/// The rows a rebuild takes of one table, and the account of every row that the table's files and live segments hold. The
/// new file has to close the account ([`crate::head::Rewritten::wrote`]).
pub struct AccountedRows {
    pub rows: LiveTable,
    pub account: RebuildAccount,
}

#[derive(Clone)]
struct Source {
    held: u64,
    tally: RebuildTally,
}

/// The live index and each file of a table. The files are those its catalog and its archive list, not those a walk
/// opened, so a file the walk passed over is missed.
#[derive(Clone)]
pub(super) struct Sources {
    /// The live index first, then the files.
    counts: Vec<Source>,
    files: BTreeMap<ObjectKey, usize>,
    /// The file whose row was counted last, by the address of its view, and its place in `counts`.
    last: Option<(usize, usize)>,
}

impl Sources {
    /// `reader` reads `head`, on which `table` is resident, with every archived run in its window.
    pub(super) async fn of(head: &crate::HeadState, reader: &Reader<'_>, table: &TableRef) -> Result<Self> {
        let rows = reader.snapshot.iter_segments(table).fold(0u64, |rows, segment| sources_step::segment_total(rows, u64::from(segment.row_count())));
        // A live batch is in no segment.
        let batches = sources_step::live_batches(*table == batches_table(), reader.snapshot.live().batches().len());
        let live = Source { held: rows.saturating_add(batches), tally: RebuildTally::default() };
        let mut sources = Self { counts: vec![live], files: BTreeMap::new(), last: None };
        for file in head.catalog().tries(table).await?.files() { sources.add(&CatalogTrie::published(&file.descriptor)?)?; }
        for run in reader.resolve_cold_files(table, None).await? { sources.add(&run)?; }
        Ok(sources)
    }

    /// A file that records no count records no row, so a rebuild that finds one there is refused.
    fn add(&mut self, file: &CatalogTrie) -> Result<()> {
        let held = sources_step::recorded(file.metadata.as_ref().and_then(|metadata| metadata.row_count));
        if !sources_step::first_listing(self.files.insert(file.data_key(), self.counts.len())) {
            return Err(unaccounted("One file is listed twice for a table"));
        }
        self.counts.push(Source { held: held.unwrap_or(0), tally: RebuildTally::default() });
        Ok(())
    }

    fn tally(&mut self, file: Option<&CatalogTrie>) -> Result<&mut RebuildTally> {
        let addressed = file.map(|file| (std::ptr::from_ref(file).addr(), file));
        let place = match sources_step::known_place(self.last, addressed.map(|(address, _)| address)) {
            Some(place) => place,
            None => {
                let found = addressed.and_then(|(address, file)| {
                    sources_step::resolved_file(address, self.files.get(&file.data_key()).copied())
                }).ok_or_else(|| unaccounted("A row was read from a file that its table does not list"))?;
                self.last = Some(found);
                found.1
            }
        };
        Ok(&mut self.counts.get_mut(place).ok_or_else(|| unaccounted("A file of the table has no count"))?.tally)
    }

    pub(super) fn keep(&mut self, file: Option<&CatalogTrie>) -> Result<()> {
        let tally = self.tally(file)?;
        *tally = tally.keeping();
        Ok(())
    }

    pub(super) fn leave(&mut self, file: Option<&CatalogTrie>, why: &RebuildReason) -> Result<()> {
        let tally = self.tally(file)?;
        *tally = tally.leaving(why);
        Ok(())
    }

    pub(super) fn settle(&self, scope: &RebuildScope) -> Result<RebuildAccount> {
        self.counts.iter().try_fold(RebuildAccount::over(self.counts.len()), |account, source| {
            account.settle(&source.tally, scope, source.held).ok_or_else(|| Anomaly::from_code(
                crate::errors::REBUILT_UNACCOUNTED,
                format!("A source records {} rows, and the rebuild found {:?}", source.held, source.tally),
            ))
        })
    }
}

fn unaccounted(what: &'static str) -> Anomaly { Anomaly::from_code(crate::errors::REBUILT_UNACCOUNTED, what) }
