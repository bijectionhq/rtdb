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
        let basis = rtdb_value::coord::Cut::new(meta.head().basis.database_id(), self.cut.basis.position());
        let definition = meta.index().definition(table, basis);
        let generation = match definition {
            Some(definition) if definition.dropped => return Ok(()),
            Some(definition) => definition.generation,
            None => 0,
        };
        let table_id = census::table_id(keys, table);
        let credit = Credit::new(memory);
        let mut events = rows.ordered_events_in(&credit)?;
        events.sort_unstable_by_key(|row| (row.header.iid, row.header.precedence()));
        for row in events {
            let event = row.source.event()?;
            if row.header.op == EventOp::Put && generation > 0
                && written_basis(&event).is_none_or(|basis| basis.position() < generation)
            {
                continue;
            }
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
