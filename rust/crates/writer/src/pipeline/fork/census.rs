use std::sync::Arc;

use rtdb_budget::{credit::Credit, memory::MemoryBudget};
use rtdb_fold_persisted::{
    census::{self, CensusFold, FilteredBirthCensus},
    live::LiveTable,
    history::DbHead,
};
use rtdb_format::event::written_basis;
use rtdb_keys::lineage::LineageKeys;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::{error::Result, time::EventOp, timestamp::Timestamp};

#[path = "census_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_step;

pub(super) struct MaterializedCensus {
    cut: Cut,
    fold: CensusFold,
}

impl MaterializedCensus {
    pub(super) fn new(meta: &DbHead, cut: Cut) -> Self {
        Self { cut, fold: CensusFold::empty(meta.census_register().clone()) }
    }

    pub(super) fn add(&mut self, meta: &DbHead, keys: &LineageKeys, rows: &LiveTable, memory: &Arc<MemoryBudget>) -> Result<()> {
        let table = rows.table();
        if !census::includes(table) { return Ok(()); }
        let definition = meta.definition_at_version(table, self.cut.basis.version());
        let Some(generation) = census_step::counted_generation(definition.map(|held| (held.dropped, held.generation))) else {
            return Ok(());
        };
        let table_id = census::table_id(keys, table);
        let credit = Credit::new(memory);
        let mut events = rows.ordered_events_in(&credit)?;
        events.sort_unstable_by_key(|row| (row.header.iid, row.header.precedence()));
        for row in events {
            let event = rtdb_fold_persisted::unread_cell::whole_row(table, &row.source)?;
            // The projection selected these rows at the cut, so none was committed after it.
            let counted = census::CensusEvent {
                erase: row.header.op == EventOp::Erase, put: row.header.op == EventOp::Put, after_cut: false,
                written: written_basis(&event).map(|basis| basis.position()),
            };
            if !census::census_counts(counted, generation) { continue; }
            self.fold.apply_event(table, definition, table_id, self.cut.system_time, event)?;
        }
        Ok(())
    }

    pub(super) fn finish(mut self, birth_time: Timestamp) -> Result<(CensusFold, FilteredBirthCensus)> {
        self.fold.advance(self.cut.system_time)?;
        self.fold.start_moments(birth_time);
        let birth = FilteredBirthCensus {
            position: self.cut.basis.position(), time: self.cut.system_time, aggregate: self.fold.aggregate().clone(),
        };
        Ok((self.fold, birth))
    }
}
