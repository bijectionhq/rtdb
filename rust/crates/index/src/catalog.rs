use rtdb_types::StructFields;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::{catalog::{TableEntry, FIRST_TABLE_OID, sort_relation_names}, keys::TableSlug};
use rtdb_types::{Anomaly, LogicalType, Result, TableRef};
use serde::{Deserialize, Serialize};

pub mod pages;
pub mod pressure;
pub mod publish;
mod publish_step;
mod taint;

pub use pages::{BoundedCatalog, CatalogDelta, FoldImage, PageCache, TableTries, page_key, root_name};
pub use pressure::{Admission, Limits, OverloadCause, UnannouncedBudget, admit_bytes};
pub use publish::{CatalogEvent, CatalogRefusal, Decision, DerivedPublisher, Leaf, Life, LiveFile, TableCat, TableRetirement};
pub use taint::{OwedNotice, Taint};

pub fn absent_type(types: &StructFields<LogicalType>) -> LogicalType {
    LogicalType::absent_contribution(types.values().any(|ty| *ty != LogicalType::Nothing))
}

pub fn merge_column_types(left: &StructFields<LogicalType>, right: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    let left_absent = absent_type(left);
    let right_absent = absent_type(right);
    left.keys().chain(right.keys()).map(|name| {
        (name.clone(), left.get(name).unwrap_or(&left_absent).join(right.get(name).unwrap_or(&right_absent)))
    }).collect()
}

/// Joins declared column types into row-derived types; a declaration is not a row, so it adds no absence.
pub fn declare_column_types(rows: &StructFields<LogicalType>, declared: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    let absent = absent_type(rows);
    let mut types = rows.clone();
    for (name, ty) in declared {
        let joined = types.get(name).unwrap_or(&absent).join(ty);
        types.insert(name.clone(), joined);
    }
    types
}

pub(crate) fn add_declarations(
    into: &mut StructFields<LogicalType>, declarations: &StructFields<LogicalType>,
) {
    for (name, ty) in declarations {
        let merged = into.get(name).map_or_else(|| ty.clone(), |old| old.join(ty));
        into.insert(name.clone(), merged);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableMeta {
    pub column_types: StructFields<LogicalType>,
    pub declared_columns: StructFields<LogicalType>,
    pub row_count: i64,
    pub hlls: BTreeMap<String, Vec<u8>>,
}

impl TableMeta {
    pub fn fold(&self, delta: &Self) -> Result<Self> {
        if delta.row_count < 0 { return Err(invalid("Negative block row delta")); }
        let mut hlls = self.hlls.clone();
        for (name, bytes) in &delta.hlls {
            hlls.insert(name.clone(), match hlls.get(name) {
                Some(previous) => rtdb_format::hll::combine(previous, bytes)?, None => bytes.clone(),
            });
        }
        let mut declared_columns = self.declared_columns.clone();
        add_declarations(&mut declared_columns, &delta.declared_columns);
        Ok(Self { column_types: merge_column_types(&self.column_types, &delta.column_types), declared_columns,
            row_count: self.row_count.checked_add(delta.row_count).ok_or_else(|| invalid("Table row count overflow"))?, hlls })
    }
    pub fn contributed_type(&self, name: &str) -> LogicalType {
        self.column_types.get(name).cloned().unwrap_or_else(|| absent_type(&self.column_types))
    }
}

/// The table registry and per-table statistics, restored from the catalog's schema and stats pages.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableCatalog {
    tables: BTreeMap<TableRef, TableMeta>,
    entries: BTreeMap<TableRef, TableEntry>,
}

impl TableCatalog {
    pub fn from_schema(entries: impl IntoIterator<Item = TableEntry>, tables: BTreeMap<TableRef, TableMeta>) -> Result<Self> {
        let entries: BTreeMap<_, _> = entries.into_iter().map(|entry| (entry.table.clone(), entry)).collect();
        if entries.keys().any(|table| TableRef::owned_schema(&table.schema) && !table.supported_owned_name()) {
            return Err(invalid("Unknown owned relation policy or invalid owned relation name in the catalog schema"));
        }
        if tables.keys().any(|table| !entries.contains_key(table)) {
            return Err(invalid("Table statistics name a table the registry does not hold"));
        }
        Ok(Self { tables, entries })
    }
    pub fn tables(&self) -> &BTreeMap<TableRef, TableMeta> { &self.tables }
    pub fn entries(&self) -> impl Iterator<Item = &TableEntry> { self.entries.values() }
    pub fn entry(&self, table: &TableRef) -> Option<&TableEntry> { self.entries.get(table) }
    pub fn table_of(&self, oid: u32) -> Option<&TableRef> {
        self.entries.values().find(|entry| entry.oid == oid).map(|entry| &entry.table)
    }
    pub fn metadata(&self, table: &TableRef) -> Option<&TableMeta> { self.tables.get(table) }
    pub fn contributed_type(&self, table: &TableRef, name: &str) -> LogicalType {
        self.tables.get(table).map_or(LogicalType::Nothing, |meta| meta.contributed_type(name))
    }
    pub fn with_entries_for(&self, tables: impl IntoIterator<Item = TableRef>) -> Result<Self> {
        let mut fresh: Vec<_> = tables.into_iter().filter(|table| !self.entries.contains_key(table))
            .collect::<BTreeSet<_>>().into_iter().map(|table| (table.schema_and_table(), table)).collect();
        if fresh.is_empty() { return Ok(self.clone()); }
        sort_relation_names(&mut fresh);
        let mut next = self.clone();
        let mut oid = self.entries.values().map(|entry| entry.oid).max().map_or(Ok(FIRST_TABLE_OID), |oid| oid.checked_add(1).ok_or_else(|| invalid("Table OID space exhausted")))?;
        let mut used_slugs: BTreeSet<_> = self.entries.values().map(|entry| entry.slug.clone()).collect();
        for (index, (_, table)) in fresh.iter().enumerate() {
            let mut entry = TableEntry::new(oid, table.clone())?;
            if !used_slugs.insert(entry.slug.clone()) {
                let base = entry.slug.as_str();
                for suffix in 1_u64.. {
                    let candidate = TableSlug::recorded(format!("{base}~{suffix}"))?;
                    if used_slugs.insert(candidate.clone()) {
                        entry.slug = candidate;
                        break;
                    }
                }
            }
            next.entries.insert(table.clone(), entry);
            if index + 1 < fresh.len() { oid = oid.checked_add(1).ok_or_else(|| invalid("Table OID space exhausted"))?; }
        }
        Ok(next)
    }
    pub fn with_seeded_table(&self, table: TableRef, columns: impl IntoIterator<Item = String>) -> Result<Self> {
        let mut next = self.with_entries_for([table.clone()])?;
        next.tables.entry(table).or_insert_with(|| {
            let declared_columns: StructFields<_> = columns.into_iter().map(|name| (name, LogicalType::Nothing)).collect();
            TableMeta { column_types: declared_columns.clone(), declared_columns, ..TableMeta::default() }
        });
        Ok(next)
    }
    pub fn with_system_tables(&self) -> Result<Self> {
        self.with_seeded_table(TableRef::new("xt", "txs"), ["_id", "system_time", "committed", "user_metadata", "error"].map(str::to_owned))?
            .with_seeded_table(TableRef::new("xt", "role_membership"), ["user", "role"].map(str::to_owned))?
            .with_seeded_table(TableRef::new("rtdb", "batches"), ["_id", "pos", "t", "labels"].map(str::to_owned))?
            .with_seeded_table(TableRef::new("rtdb", "receipts"), ["_id"].map(str::to_owned))
    }
    pub fn fold(&self, delta: &BTreeMap<TableRef, TableMeta>) -> Result<Self> {
        let mut next = self.with_entries_for(delta.keys().cloned())?;
        for (table, metadata) in delta {
            let merged = match next.tables.get(table) { Some(previous) => previous.fold(metadata)?, None => metadata.clone() };
            next.tables.insert(table.clone(), merged);
        }
        Ok(next)
    }
}

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::incorrect("rtdb.index/invalid-table-catalog", message.to_string()) }
