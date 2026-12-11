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
use rtdb_value::{
    cell::Cell, error::Result, id::{EntityId, Iid, TableRef}, logical::TimeUnit, value::Value,
};

use crate::{history::{MaskedGroup, MaskedRow}, persisted::{ReadKey, read_with_limit}};

use super::HeadState;

/// The typed decoding of a stored row version into a grouped kept total's payload-free group (SHARD-v2 R44): what the row
/// contributes to `projection`'s ordered place, group and sums, read only from the fields its table's birth declaration
/// leaves uncovered. A count-only projection answers `None`. The stored typed row encoding lives above this crate, so the
/// caller that captures the evidence supplies it.
pub trait StoredKeptGroups: Send + Sync {
    fn group(
        &self, defined: &rtdb_typed::model::Defined, projection: &rtdb_index::projection::Projection, key: &[u8],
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
    /// The row's typed storage key: what a reaction interest whose selection holds the row matches (SHARD-v2 R73).
    pub key: Vec<u8>,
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
        use rtdb_index::{kept_total::{ErasedColumns, KeptTotal}, projection::{Kind, Ordered, VersionId}};
        use rtdb_typed::{index_projection::{keeps_on_erase, section_keys}, model::{EXPIRES, TableName}};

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

        let invalid = || rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_ROW, "A typed row or its definition does not decode");
        let Some(StoredOperation::Put(definition)) = rows.point(&registry, definition_iid)?.iter()
            .max_by_key(|event| event.header().precedence()).map(|event| &event.operation)
            else { return Ok(None) };
        let defined = decode_definition(definition)?;
        if defined.def.table != name { return Err(invalid()); }
        // SHARD-v2 R44: every total kept on erase that the table's birth declaration admits, grouped ones included.
        let kept: Vec<_> = section_keys(&defined.def, 0).filter(|(_, projection, _)| {
            keeps_on_erase(projection) && KeptTotal::admit(projection, ErasedColumns::Except(&defined.uncovered_fields)).is_ok()
        }).collect();
        let projections: Vec<[u8; 32]> = kept.iter().map(|(_, _, key)| key.identity).collect();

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
        for (_, projection, section) in &kept {
            if let Some(group) = groups.group(&defined, projection, key, valid, stored, cells)? {
                let expiry_folded = matches!(projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. }));
                grouped.push(MaskedGroup { projection: section.identity, expiry_folded, group });
            }
        }
        let cell = if self.snapshot().placement(table).is_home() { Cell::Home } else { Cell::At(iid.cell()) };
        Ok(Some(RowLookup {
            version: (from.0, version, ordinal), cell, place: place.to_vec(), key: key.clone(), deadline, projections, groups: grouped,
        }))
    }

    /// The evidence of every row the inherited `masks` end on this head, captured before they apply: for each row a mask erases
    /// whose visible version the census counts, its [`MaskedRow`] where a kept-total section counts it. No content.
    pub async fn capture_masked_rows(
        &self, storage: &Arc<BufferPool>, masks: &rtdb_fold_core::erasure::LineageErasures, groups: &dyn StoredKeptGroups,
    ) -> Result<Vec<MaskedRow>> {
        Ok(self.capture_mask(storage, masks, groups).await?.counted)
    }

    /// What the inherited `masks` end on this head, captured before they apply, in one read of each row: the counted rows'
    /// [`MaskedRow`] evidence (SHARD-v2 R44) and the address of every visible row they end, counted or not, which the reaction
    /// interests whose selection holds it observe at the mask's version (SHARD-v2 R73). No content.
    pub async fn capture_mask(
        &self, storage: &Arc<BufferPool>, masks: &rtdb_fold_core::erasure::LineageErasures, groups: &dyn StoredKeptGroups,
    ) -> Result<CapturedMask> {
        let masks = self.meta.source_erasures(masks);
        let mut captured = CapturedMask::default();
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
                captured.erased.push(ErasedRow { table: table.clone(), key: row.key.clone() });
                if row.projections.is_empty() { continue; }
                captured.counted.push(MaskedRow {
                    table: table.clone(), generation: definition.generation, place: row.place, cell: row.cell, row: iid.0,
                    version: row.version, deadline: row.deadline, projections: row.projections, groups: row.groups,
                });
            }
        }
        Ok(captured)
    }

    /// The visible rows of this head that carry a unit whose digest is one of `units`, over each typed table's `units` index,
    /// read before a scoped erase's closure of them folds (SHARD-v2 §5.1 K6, R73): the rows the closure ends at this owner,
    /// whether or not its share names them. The reaction interests whose selection holds one observe the closure at its
    /// version. No content: an index entry names its row's key.
    pub async fn closed_unit_rows(&self, storage: &Arc<BufferPool>, units: &BTreeSet<[u8; 32]>) -> Result<Vec<ErasedRow>> {
        if units.is_empty() { return Ok(Vec::new()); }
        let ranges: Vec<(Vec<u8>, Vec<u8>)> = units.iter().map(rtdb_typed::seek::digest_entries).collect();
        let mut indexes = Vec::new();
        let mut keys = BTreeSet::new();
        for entry in self.snapshot().table_catalog().entries() {
            let Some(name) = rtdb_typed::model::TableName::new(&entry.table.schema, &entry.table.table) else { continue };
            let index = rtdb_typed::seek::Index::Units.of(&name);
            if !self.snapshot().contains_table(&index) { continue; }
            for (lo, hi) in &ranges {
                keys.insert(ReadKey::Seek { table: index.clone(), lo: lo.clone(), hi: hi.clone() });
            }
            indexes.push((entry.table.clone(), index));
        }
        if keys.is_empty() { return Ok(Vec::new()); }
        let read = read_with_limit(self, storage, &keys, self.cut(), 64 << 20).await?;
        let mut rows = BTreeSet::new();
        for (table, index) in indexes {
            for (lo, hi) in &ranges {
                for (entry, _) in read.seek(&index, lo, hi)? {
                    if let Some(key) = rtdb_typed::seek::unit_row(entry) {
                        rows.insert(ErasedRow { table: table.clone(), key });
                    }
                }
            }
        }
        Ok(rows.into_iter().collect())
    }
}

/// The address of one row an erase ends at its owner without a row effect naming it (SHARD-v2 R73): its table and typed storage
/// key, which locate the reaction interests whose selection holds it. No content.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ErasedRow {
    pub table: TableRef,
    pub key: Vec<u8>,
}

/// What [`HeadState::capture_mask`] reads before an inherited mask applies.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CapturedMask {
    /// The counted rows' evidence, which the mask's record carries (SHARD-v2 R44).
    pub counted: Vec<MaskedRow>,
    /// Every visible row the mask ends, which never leaves its owner's process (SHARD-v2 R73).
    pub erased: Vec<ErasedRow>,
}
