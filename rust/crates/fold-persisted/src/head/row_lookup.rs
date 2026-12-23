//! A payload-free row lookup by row id on a head (SHARD-v2 R44).
//!
//! An inherited family mask ends rows the owner holds. The kept totals those rows count are settled from the identity of each
//! counted event and its expiry evidence, which only the owner's head holds and which the mask makes unreachable. This reads
//! that evidence off the head **before** the mask applies, and returns no content: the row's version and ordinal, its cell and
//! place, its admitted deadline and the kept-total sections counting it, with the payload-free group of each grouped one. The
//! row's cells are read inside the lookup to find its place, deadline and groups and never leave it.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::event::StoredOperation;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{ error::Result, id::{EntityId, Iid, TableRef}, logical::TimeUnit, value::Value,
};
use rtdb_value::cell::{Cell};

use crate::{history::{MaskedGroup, MaskedRow}, persisted::{ReadKey, read_with_limit}};

use super::HeadState;

/// The typed decoding of a stored row version into a grouped kept total's payload-free group (SHARD-v2 R44): what the row
/// contributes to `projection`'s ordered place, group and sums, read only from the fields its table's birth declaration
/// leaves uncovered. A staged projection can read the columns that its stage `added`. A count-only projection answers `None`.
/// The stored typed row encoding lives above this crate, so the caller that captures the evidence supplies it.
pub trait StoredKeptGroups: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    fn group(
        &self, defined: &rtdb_typed::model::Defined, projection: &rtdb_index::projection::Projection,
        added: &[rtdb_typed::model::ColumnDef], key: &[u8],
        valid: rtdb_value::time::Interval, version: rtdb_index::projection::VersionId,
        cells: &rtdb_value::ordered::StructFields<Value>,
    ) -> Result<Option<rtdb_index::kept_total::KeptGroup>>;
}

/// What a head holds of one row, without its content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowLookup {
    /// The visible version: its system time, transaction version and event ordinal.
    pub version: (i64, u64, u64),
    /// The row's cell.
    pub cell: Cell,
    /// The row's logical place.
    pub place: Vec<u8>,
    /// The row's admitted expiry deadline in microseconds, `None` where its table does not expire or the row has none.
    pub deadline: Option<i64>,
    /// The kept-total sections counting the row, by projection identity.
    pub projections: Vec<[u8; 32]>,
    /// The payload-free group of each grouped projection among `projections`.
    pub groups: Vec<MaskedGroup>,
}

impl HeadState {
    /// The row `iid` of `table` as this head holds it: `None` where this head holds no visible version of it, or its table is
    /// no typed table. The read is made under no lineage mask, so a row a mask will end is still found, and returns no content:
    /// `groups` derives each grouped projection's payload-free group from the fields the table leaves uncovered.
    pub async fn row_lookup(
        &self, storage: &Arc<BufferPool>, table: &TableRef, iid: Iid, groups: &dyn StoredKeptGroups,
    ) -> Result<Option<RowLookup>> {
        use rtdb_index::{kept_total::{AdmittedKeptTotal, ErasedColumns}, projection::{Kind, Ordered, VersionId}};
        use rtdb_typed::{index_projection::{keeps_on_erase, maintained_keys}, model::{EXPIRES, TableName}};

        use crate::typed_definition::{decode_definition, definition_id, definitions};

        let registry = definitions();
        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(None) };
        if !self.snapshot().contains_table(&registry) || !self.snapshot().contains_table(table) {
            return Ok(None);
        }
        let table_id = crate::census::table_id(self.snapshot().lineage_keys(), table);
        let Some(version) = self.meta.census_fold().visible_version(table_id, iid) else { return Ok(None) };
        let definition_iid = self.snapshot().row_iid(&registry, &EntityId::Binary(definition_id(&name)), None)?;
        let unmasked = Arc::new(rtdb_fold_core::erasure::LineageErasures::default());
        let open = self.clone().with_snapshot(self.snapshot().clone().with_lineage_erasures(unmasked));
        let keys: BTreeSet<ReadKey> = [
            ReadKey::Point { table: registry.clone(), iid: definition_iid },
            ReadKey::Point { table: table.clone(), iid },
        ].into();
        let rows = read_with_limit(&open, storage, &keys, open.cut(), 64 << 20).await?;

        let invalid = || rtdb_value::error::Anomaly::from_code(rtdb_catalog::errors::INVALID_ROW, "A typed row or its definition does not decode");
        let Some(StoredOperation::Put(definition)) = rows.point(&registry, definition_iid)?.iter()
            .max_by_key(|event| event.header().precedence()).map(|event| &event.operation)
            else { return Ok(None) };
        let defined = decode_definition(definition)?;
        if defined.def.table != name { return Err(invalid()); }
        // SHARD-v2 R44: every total kept on erase that the table's birth declaration admits, grouped and staged ones included.
        let kept: Vec<_> = maintained_keys(&defined, 0, self.cut().system_time.0).filter(|(_, projection, ..)| {
            keeps_on_erase(projection) && AdmittedKeptTotal::admit(projection, ErasedColumns::Except(&defined.uncovered_fields)).is_ok()
        }).collect();
        let projections: Vec<[u8; 32]> = kept.iter().map(|(.., key)| key.identity).collect();

        let (from, version, ordinal) = version;
        let Some((cells, valid)) = rows.point(table, iid)?.iter()
            .filter(|event| event.system_from == from && event.header().version().transaction_version().0 == version
                && event.header().ordinal() == ordinal)
            .find_map(|event| match &event.operation { StoredOperation::Put(cells) => Some((cells, event.valid_time)), _ => None })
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
        let stored = VersionId { iid: iid.0, system_from: from.0, version, ordinal };
        let mut grouped = Vec::new();
        for (_, projection, added, section) in &kept {
            if let Some(group) = groups.group(&defined, projection, added, key, valid, stored, cells)? {
                let expiry_folded = matches!(projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. }));
                grouped.push(MaskedGroup { projection: section.identity, expiry_folded, group });
            }
        }
        let cell = if self.snapshot().placement(table).is_home() { Cell::Home } else { Cell::At(iid.cell()) };
        Ok(Some(RowLookup {
            version: (from.0, version, ordinal), cell, place: place.to_vec(), deadline, projections, groups: grouped,
        }))
    }

    /// The evidence of every row the inherited `masks` end on this head, captured before they apply: for each row a mask erases
    /// whose visible version the census counts, its [`MaskedRow`] where a kept-total section counts it. No content.
    pub async fn capture_masked_rows(
        &self, storage: &Arc<BufferPool>, masks: &rtdb_fold_core::erasure::LineageErasures, groups: &dyn StoredKeptGroups,
    ) -> Result<Vec<MaskedRow>> {
        let masks = self.meta.source_erasures(masks);
        let mut captured = Vec::new();
        for entry in self.snapshot().table_catalog().entries() {
            let table = &entry.table;
            if !masks.inherits_erase_of(table) { continue; }
            let (Some(erased), Some(definition)) = (masks.table(table), self.meta.table(table)) else { continue };
            let table_id = crate::census::table_id(self.snapshot().lineage_keys(), table);
            let subjects: BTreeSet<_> = erased.marks().map(|(iid, _)| iid)
                .chain(erased.exact().map(|(iid, _, _)| iid)).collect();
            for iid in subjects {
                let Some((from, version, ordinal)) = self.meta.census_fold().visible_version(table_id, iid) else { continue };
                if !erased.erases(iid, from, version, ordinal) { continue; }
                let Some(row) = self.row_lookup(storage, table, iid, groups).await? else { continue };
                if row.projections.is_empty() { continue; }
                captured.push(MaskedRow {
                    table: table.clone(), generation: definition.generation, place: row.place, cell: row.cell, row: iid.0,
                    version: row.version, deadline: row.deadline, projections: row.projections, groups: row.groups,
                });
            }
        }
        Ok(captured)
    }

    /// The rows of `tables` that the inherited `masks` take a version from, read before the masks apply. A reaction that
    /// consumed such a version can keep a copy of it, also where the row has changed since, so the visible version decides
    /// nothing here. A subject that this history never held names no row.
    pub async fn rows_under_masks(
        &self, storage: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
        masks: &rtdb_fold_core::erasure::LineageErasures, tables: &BTreeSet<TableRef>,
    ) -> Result<Vec<ErasedRow>> {
        let masks = self.meta.source_erasures(masks);
        let mut rows = Vec::new();
        for table in tables {
            if !masks.inherits_erase_of(table) || !self.snapshot().contains_table(table) { continue; }
            let Some(erased) = masks.table(table) else { continue };
            let subjects: BTreeSet<_> = erased.marks().map(|(iid, _)| iid).chain(erased.exact().map(|(iid, _, _)| iid)).collect();
            let keys = crate::persisted::unmasked_row_keys(self, storage, memory, table, &subjects).await?;
            rows.extend(keys.into_iter().map(|key| ErasedRow { table: table.clone(), key }));
        }
        Ok(rows)
    }
}

/// The address of one row an erase ends at its owner without a row effect naming it (SHARD-v2 R73): its table and typed storage
/// key, which locate the reaction interests whose selection holds it. No content.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ErasedRow {
    pub table: TableRef,
    pub key: Vec<u8>,
}
