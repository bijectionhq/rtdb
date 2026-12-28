//! What a root rebuilt from a whole state holds of the rows its head still has live.
//!
//! Such a root is written from rows a reader returned. A reader that dropped one would leave it in no file, and the log
//! that still has it is trimmed once the root is published. So the rows are not taken on the word of the walk that read
//! them: each version live at or below the cut is looked for among the rows of the new file of its table. For the rows in
//! files, whose versions are not in memory, the walk's account is closed instead: every file records how many rows it holds.
#![allow(clippy::disallowed_types, reason = "The written versions are a membership test and are never walked.")]

#[path = "rewritten_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rewritten_step;

use rewritten_step::{Shortfall, asks_file, has_no_row, holds_every_row, missing_time, oldest_lacking, set_bytes};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::rebuild_account::RebuildAccount;
use rtdb_fold_core::{erasure::EventMask, temporal::time_map::{batch_pos, batches_table}};
use rtdb_storage_encoding::{coord::Version, time::RowVersion};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::TableRef};

use super::HeadState;
use crate::erasure::page_event_mask;
use crate::live::{LiveTable, coverage::{Covered, Extent, oldest_lost, rebuild_count, rebuild_gap, rebuild_row, rebuilt}};

/// The live versions and batch times of one head that its rebuilt files lack through a cut. It starts with all of them
/// missing, and only [`Self::wrote`] finds some.
pub struct Rewritten<'a> {
    head: &'a HeadState,
    cut: Version,
    /// The oldest missing version of each table that was written again, `None` where its file has them all.
    missing: BTreeMap<TableRef, Option<u64>>,
    times: BTreeSet<u64>,
}

impl<'a> Rewritten<'a> {
    pub fn new(head: &'a HeadState, cut: Version) -> Self {
        Self { head, cut, missing: BTreeMap::new(), times: BTreeSet::new() }
    }

    /// The rebuilt file of `rows`' table holds `held` rows, and they are `rows`. A table with no row has no file. `account`
    /// says what became of every row that the table's files and live segments record, and these rows have to close it.
    pub fn wrote(&mut self, rows: &LiveTable, held: i64, account: RebuildAccount, memory: &Arc<MemoryBudget>) -> Result<()> {
        let matches_count = rebuild_count(held, rows.row_count());
        let closed = account.closes(u64::from(rows.row_count()));
        if let Err(shortfall) = holds_every_row(matches_count, closed) {
            return Err(match shortfall {
                Shortfall::File => Anomaly::from_code(crate::errors::REBUILT_SHORT,
                    format!("The rebuilt file of {} holds {held} of {} rows", rows.table(), rows.row_count())),
                Shortfall::Sources => Anomaly::from_code(crate::errors::REBUILT_UNACCOUNTED,
                    format!("The rebuilt file of {} does not hold what was kept of its sources", rows.table())),
            });
        }
        if *rows.table() == batches_table() {
            self.times.extend(rows.batches().flat_map(|batch| batch.headers()).filter_map(|row| batch_pos(row.iid)));
        }
        let missing = self.oldest_missing(rows, memory)?;
        self.missing.insert(rows.table().clone(), missing);
        Ok(())
    }

    /// The oldest version live at or below the cut that no erase hides and `rows` lacks. A version without a position
    /// counts as below every cut.
    fn oldest_missing(&self, rows: &LiveTable, memory: &Arc<MemoryBudget>) -> Result<Option<u64>> {
        let table = rows.table();
        if self.head.live().table_segments(table).all(|segment| has_no_row(segment.row_count())) { return Ok(None); }
        // A set entry takes at most twice its key and its control byte.
        let _held = memory.reserve(set_bytes(rows.row_count() as usize, 2 * (size_of::<RowVersion>() + 1)))?;
        let written: HashSet<RowVersion> = rows.batches().flat_map(|batch| batch.headers()).map(|row| row.version()).collect();
        let masks = self.head.snapshot().lineage_erasures();
        let mut oldest: Option<u64> = None;
        for batch in self.head.live().table_segments(table).flat_map(|segment| segment.batches()) {
            let headers = batch.headers();
            oldest = oldest_lost(headers.len(), oldest, self.cut.0, |row| -> Result<(u64, bool)> {
                let header = headers.get(row)
                    .ok_or_else(|| Anomaly::from_code(crate::errors::REBUILT_SHORT, "A live batch ends before its rows do"))?;
                let (at, owed) = rebuild_row(header.position.map(|position| position.transaction.0), self.cut.0);
                // The mask is asked only for a row that is not in the file, and by its header and units. A row with a cell that no
                // reader decodes is live like any other, so the file has to hold it.
                let file = asks_file(owed, || written.contains(&header.version()));
                oldest_lacking(at, file, || Ok(matches!(
                    page_event_mask(masks, table, &batch.view().event_ref(row, batch.put_field_types())?, memory)?, EventMask::Erase,
                )))
            })?;
        }
        Ok(oldest)
    }

    /// Whether the rebuilt files may stand for the head through the cut: `None` while a live row or batch time is in none
    /// of them ([`crate::live::coverage::rebuilt`]). A live table that was not written again lacks every row it has.
    pub fn covered(&self) -> Option<Covered> {
        let live = self.head.live();
        let times = Extent { oldest: live.batch_times().keys().find_map(|at| missing_time(*at, self.times.contains(at))), flushed: None };
        let tables: Vec<Extent> = live.oldest_rows().iter()
            .map(|(table, oldest)| Extent { oldest: rebuild_gap(oldest.0, self.missing.get(table).copied()), flushed: None })
            .collect();
        rebuilt(self.head.cut().basis.database, times, &tables, self.cut.0)
    }
}
