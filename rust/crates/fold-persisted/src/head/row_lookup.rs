//! A payload-free row lookup by row id on a head (SHARD-v2 R44).
//!
//! An inherited family mask ends rows the owner holds. The kept totals those rows count are settled from the identity of each
//! counted event and its expiry evidence, which only the owner's head holds and which the mask makes unreachable. This reads
//! that evidence off the head **before** the mask applies, and returns no content: the row's version ordinal, its cell and
//! place, its admitted deadline and the kept-total sections counting it. The row's cells are read inside the lookup to find
//! its place and deadline and never leave it.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::event::StoredOperation;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    cell::Cell, error::Result, id::{EntityId, Iid, TableRef}, logical::TimeUnit, value::Value,
};

use crate::{history::MaskedRow, persisted::{ReadKey, read_with_limit}};

use super::HeadState;

/// What a head holds of one row, without its content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowLookup {
    /// The visible version: its system time in microseconds and its event ordinal.
    pub version: (i64, u64),
    /// The row's cell.
    pub cell: Cell,
    /// The row's logical place.
    pub place: Vec<u8>,
    /// The row's admitted expiry deadline in microseconds, `None` where its table does not expire or the row has none.
    pub deadline: Option<i64>,
    /// The kept-total sections counting the row, by projection identity.
    pub projections: Vec<[u8; 32]>,
}

impl HeadState {
    /// The row `iid` of `table` as this head holds it: `None` where this head holds no visible version of it, or its table is
    /// no typed table. The read is made under no lineage mask, so a row a mask will end is still found, and returns no content.
    pub async fn row_lookup(&self, storage: &Arc<BufferPool>, table: &TableRef, iid: Iid) -> Result<Option<RowLookup>> {
        use rtdb_index::{kept_total::{ErasedColumns, KeptTotal}, projection::{Kind, Ordered}};
        use rtdb_typed::{index_projection::section_keys, model::{Defined, EXPIRES, TableName}};

        let registry = TableRef::new("sys", "_tables");
        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(None) };
        if !self.snapshot().contains_table(&registry) || !self.snapshot().contains_table(table) {
            return Ok(None);
        }
        let table_id = crate::census::table_id(self.snapshot().lineage_keys(), table);
        let Some(version) = self.meta.census_fold().visible_version(table_id, iid) else { return Ok(None) };
        let definition_iid = self.snapshot().row_iid(&registry, &EntityId::Binary(name.to_string().into_bytes()), None)?;
        let unmasked = Arc::new(rtdb_fold_core::erasure::LineageErasures::default());
        let open = self.clone().with_snapshot(self.snapshot().clone().with_lineage_erasures(unmasked));
        let keys: BTreeSet<ReadKey> = [
            ReadKey::Point { table: registry.clone(), iid: definition_iid },
            ReadKey::Point { table: table.clone(), iid },
        ].into();
        let rows = read_with_limit(&open, storage, &keys, open.cut(), 64 << 20).await?;

        let invalid = || rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_ROW, "A typed row or its definition does not decode");
        let Some(Value::Utf8(json)) = rows.point(&registry, definition_iid)?.iter()
            .find_map(|event| match &event.operation { StoredOperation::Put(cells) => cells.get("def"), _ => None })
            else { return Ok(None) };
        let defined: Defined = serde_json::from_str(json).map_err(|_| invalid())?;
        let projections: Vec<[u8; 32]> = section_keys(&defined.def, 0).filter(|(_, projection, _)| {
            matches!(projection.kind, Kind::Ordered(Ordered::KeptTotal { .. } | Ordered::ExpiryFoldedTotal { keeps_erased: true, .. }))
                && KeptTotal::admit(projection, ErasedColumns::WholeRow).is_ok()
        }).map(|(_, _, key)| key.identity).collect();

        let (from, ordinal) = version;
        let Some(cells) = rows.point(table, iid)?.iter()
            .filter(|event| event.system_from == from && event.header().ordinal() == ordinal)
            .find_map(|event| match &event.operation { StoredOperation::Put(cells) => Some(cells), _ => None })
            else { return Ok(None) };
        let Some(Value::Binary(key) | Value::FixedSizeBinary(key)) = cells.get("_id") else { return Ok(None) };
        let Some((place, _)) = rtdb_value::place::split_key(key) else { return Ok(None) };
        let deadline = if defined.def.expires {
            match cells.get(EXPIRES) {
                Some(Value::Timestamp { value, unit, .. }) => Some(unit.rescale_ticks(*value, TimeUnit::Microsecond).map_err(|_| invalid())?),
                Some(_) => return Err(invalid()),
                None => None,
            }
        } else {
            None
        };
        let cell = if self.snapshot().placement(table).is_home() { Cell::Home } else { Cell::At(iid.cell()) };
        Ok(Some(RowLookup { version: (from.0, ordinal), cell, place: place.to_vec(), deadline, projections }))
    }

    /// The evidence of every row the inherited `masks` end on this head, captured before they apply: for each row a mask erases
    /// whose visible version the census counts, its [`MaskedRow`] where a kept-total section counts it. No content.
    pub async fn capture_masked_rows(
        &self, storage: &Arc<BufferPool>, masks: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<Vec<MaskedRow>> {
        let mut captured = Vec::new();
        for entry in self.snapshot().table_catalog().entries() {
            let table = &entry.table;
            if !masks.inherits_erase_of(table) { continue; }
            let (Some(erased), Some(definition)) = (masks.table(table), self.meta.table(table)) else { continue };
            let table_id = crate::census::table_id(self.snapshot().lineage_keys(), table);
            let subjects: BTreeSet<_> = erased.marks().map(|(iid, _)| iid)
                .chain(erased.exact().map(|(iid, _, _)| iid)).collect();
            for iid in subjects {
                let Some((from, ordinal)) = self.meta.census_fold().visible_version(table_id, iid) else { continue };
                if !erased.erases(iid, from, ordinal) { continue; }
                let Some(row) = self.row_lookup(storage, table, iid).await? else { continue };
                if row.projections.is_empty() { continue; }
                captured.push(MaskedRow {
                    table: table.clone(), generation: definition.generation, place: row.place, cell: row.cell, row: iid.0,
                    version: row.version, deadline: row.deadline, projections: row.projections,
                });
            }
        }
        Ok(captured)
    }
}
