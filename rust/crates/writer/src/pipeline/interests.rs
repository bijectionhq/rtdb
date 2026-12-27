//! Which change interests go on at an earlier cut, for a restore to it and for a child that continues from it.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{head::HeadState, persisted::{ReadKey, prefetch, replay_admission}};
use rtdb_history::row_deadline::{RowAddress, armings::FoldedRow, ended_slot::has_ended};
use rtdb_typed_model::submit::interest::InterestRegistry;
use rtdb_value::{coord::TimedCut, error::Result, id::TableRef};

use super::WriterCore;

impl WriterCore {
    /// The interests of `held`, which stood at `cut`, whose rows are still there under the masks of `head`. An erase can come
    /// after the cut and take a row at it, and then every interest of the row ends with it. Only a row of which an erase names
    /// a version costs a read.
    pub(super) async fn standing_interests(
        &self, head: &HeadState, cut: TimedCut, held: InterestRegistry,
    ) -> Result<InterestRegistry> {
        let tables: BTreeSet<TableRef> = held.declared().map(|entry| entry.interest.deadline.row().table).collect();
        if tables.is_empty() { return Ok(held); }
        let (whole, _left) = head.whole(&tables, &self.options.memory).await?;
        let named = masked_interests(&whole, &held)?;
        if named.is_empty() { return Ok(held); }
        let keys: BTreeSet<_> = named.values().map(|row| ReadKey::Point { table: row.table.clone(), iid: row.iid }).collect();
        let rows = prefetch(&*whole, &self.buffers, &keys, cut, &mut replay_admission()?).await?;
        let gone = ended_interests(&whole, cut, named, &rows)?;
        InterestRegistry::new(held.declared().filter(|entry| !gone.contains(&entry.interest.deadline.row())).cloned())
    }
}

fn masked_interests(whole: &HeadState, held: &InterestRegistry) -> Result<BTreeMap<RowAddress, FoldedRow>> {
    let mut named = BTreeMap::new();
    for entry in held.declared() {
        let row = entry.interest.deadline.row();
        if let Some(erased) = whole.erased_deadline_row(&row)? { named.insert(row, erased); }
    }
    Ok(named)
}

fn ended_interests(
    whole: &HeadState, cut: TimedCut, named: BTreeMap<RowAddress, FoldedRow>,
    rows: &rtdb_fold_persisted::persisted::ReadSet,
) -> Result<BTreeSet<RowAddress>> {
    let mut gone = BTreeSet::new();
    for (row, erased) in named {
        let slices = whole.row_slices(&erased.table, rows.retained(&erased.table, erased.iid)?, cut);
        let at = cut.system_time.0;
        let all_taken = slices.iter().all(|slice| slice.taken.is_some());
        let ended = !all_taken && has_ended(at, at, &slices);
        if super::pipeline_step::interest_ended(all_taken, ended) {
            gone.insert(row);
        }
    }
    Ok(gone)
}
