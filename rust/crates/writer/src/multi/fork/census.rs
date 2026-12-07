use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::temporal::time_map;
use rtdb_fold_persisted::{
    census::{Aggregate, FilteredBirthCensus, RowSize},
    live::LiveTable,
    meta::{FoldMeta, FoldMetaView, group_counts_table, store_rows::{store_keys_table, store_table}},
    store::sizes::store_sizes_table,
};
use rtdb_format::{
    CUSTODY_GROUP_COLUMN, custody_group,
    data::StoredOperation,
    protected_row::{CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN, WRITTEN_BASIS_COLUMN, custody_payload, written_basis},
    transit::encode_msgpack, transit_cell::document_to_transit,
};
use rtdb_log::applied_cut::Cut;
use rtdb_unit_store::crypt::CustodyVault;
use rtdb_value::{error::{Anomaly, Result}, ordered::StructFields, time::EventOp, value::Value};

pub(super) struct MaterializedCensus {
    cut: Cut,
    aggregate: Aggregate,
    vault: CustodyVault,
}

impl MaterializedCensus {
    pub(super) fn new(meta: &FoldMeta, cut: Cut, vault: CustodyVault) -> Self {
        Self { cut, aggregate: Aggregate::empty(meta.census_register().clone()), vault: vault.with_origins(meta.custody_origins()) }
    }

    pub(super) async fn add(&mut self, meta: &FoldMeta, rows: &LiveTable, memory: &Arc<MemoryBudget>) -> Result<()> {
        let table = rows.table();
        let store = *table == store_table();
        if table.schema == time_map::SCHEMA || *table == store_keys_table()
            || *table == store_sizes_table() || *table == group_counts_table()
        {
            return Ok(());
        }
        let generation = match meta.definition_at(table, self.cut.system_time) {
            Some(definition) if definition.dropped => return Ok(()),
            Some(definition) => definition.generation,
            None => 0,
        };
        let _scratch = memory.reserve((rows.row_count() as usize).saturating_mul(128))?;
        let events = rows.ordered_events()?;
        for history in events.chunk_by(|a, b| a.header.iid == b.header.iid) {
            let erased = history.iter().filter(|row| row.header.op == EventOp::Erase)
                .map(|row| row.header.precedence()).max();
            let visible = history.iter().filter(|row| {
                row.header.op != EventOp::Erase && row.header.valid_time.contains(self.cut.system_time)
                    && Some(row.header.precedence()) > erased
            }).max_by_key(|row| row.header.precedence());
            let Some(visible) = visible.filter(|row| row.header.op == EventOp::Put) else { continue };
            let event = visible.source.event()?;
            if generation > 0 && written_basis(&event).is_none_or(|basis| basis.position() < generation) { continue; }
            let payload = custody_payload(&event);
            let group = custody_group(&event);
            let StoredOperation::Put(mut cells) = event.operation else { return Err(invalid_row()); };
            let key = match cells.remove("_id") {
                Some(Value::Binary(key) | Value::FixedSizeBinary(key)) => key,
                _ => return Err(invalid_row()),
            };
            let key_bytes = if store {
                key.len() as u64
            } else {
                event.entity_key.as_ref().map_or_else(|| key.len() as u64 + 1, |identity| identity.len() as u64)
            };
            let value_bytes = if store {
                match cells.get("v") {
                    Some(Value::Binary(value)) => value.len() as u64,
                    _ => return Err(invalid_row()),
                }
            } else {
                if cells.remove(CUSTODY_PAYLOAD_COLUMN).is_some() {
                    let (Some(group), Some(payload)) = (group, payload) else { return Err(invalid_row()); };
                    let opened = self.vault.open(group, payload.binding, &payload.envelope).await?;
                    let fields = serde_json::from_slice::<StructFields<Value>>(&opened.bytes).map_err(|_| invalid_row())?;
                    cells.extend(fields);
                }
                for column in [WRITTEN_BASIS_COLUMN, CUSTODY_GROUP_COLUMN, CUSTODY_BINDING_COLUMN] {
                    cells.remove(column);
                }
                cells.retain(|_, value| !matches!(value, Value::Undefined));
                encode_msgpack(&document_to_transit(&cells)?)?.len() as u64
            };
            self.aggregate.replace(&key, None, Some(RowSize { key_bytes, value_bytes, index_bytes: 0 }))?;
        }
        Ok(())
    }

    pub(super) fn finish(self) -> FilteredBirthCensus {
        FilteredBirthCensus { position: self.cut.basis.position(), time: self.cut.system_time, aggregate: self.aggregate }
    }
}

fn invalid_row() -> Anomaly {
    Anomaly::fault("rtdb.census/invalid-birth-row", "A visible filtered birth row cannot be measured")
}
