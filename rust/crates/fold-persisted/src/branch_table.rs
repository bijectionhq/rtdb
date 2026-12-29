//! A table declaration and the identity of its grouped counts.

use std::collections::BTreeMap;
use rtdb_domain::scope::ScopeTagColumn;
use rtdb_storage_encoding::id::TableRef;
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};

use crate::table_schema::TableSchema;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDefinition {
    pub name: String,
    pub column: String,
    pub additional_columns: Vec<String>,
}

impl IndexDefinition {
    pub fn columns(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.column.as_str()).chain(self.additional_columns.iter().map(String::as_str))
    }

    pub fn is_compound(&self) -> bool { crate::sql_step::compound_key(self.additional_columns.len()) }

    /// Native byte ranges cannot delimit tuples or a declared non-byte ordered family.
    pub fn uses_byte_keys(&self, schema: &TableSchema) -> bool {
        use rtdb_format_keys::ordered_index_key::{Family, family};

        crate::sql_step::byte_range(self.is_compound(), || {
            let TableSchema::Declared(declared) = schema else { return true; };
            matches!(declared.parts().1.get(&self.column).and_then(family), None | Some(Family::Binary | Family::Text))
        })
    }

    pub fn declaration(&self, table: &TableRef, generation: u64) -> rtdb_schema_vocab::index_declaration::IndexDeclaration {
        rtdb_schema_vocab::index_declaration::IndexDeclaration {
            table: table.clone(),
            name: self.name.clone(),
            kind: rtdb_format_keys::ordered_index_key::ORDERED_KIND,
            columns: self.columns().map(str::to_owned).collect(),
            partition_columns: Vec::new(),
            generation,
            spec: vec![1],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountRange {
    pub table: TableRef,
    pub index: String,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub valid_at: Option<Timestamp>,
    pub n: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupedCount {
    pub column: String,
    pub prefix_bytes: Option<u32>,
    pub equals: BTreeMap<String, Vec<u8>>,
    pub valid_at: Option<Timestamp>,
    pub n: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchTable {
    pub primary_key: Vec<String>,
    pub schema: TableSchema,
    pub indexes: BTreeMap<String, IndexDefinition>,
    pub side_indexes: BTreeMap<String, rtdb_schema_vocab::index_declaration::IndexDeclaration>,
    pub ttl_micros: Option<u64>,
    pub constraints: BTreeMap<String, CountRange>,
    pub grouped_constraints: BTreeMap<String, GroupedCount>,
    pub generation: u64,
    pub dropped: bool,
    pub visibility: Option<ScopeTagColumn>,
    pub single_scope_per_tx: bool,
    /// Declared erasable: the adapter's erase action may name the table.
    pub erasable: bool,
    /// Declared history readability of the table; defaults to [`HistoryAccess::Current`].
    pub history: HistoryAccess,
}

impl BranchTable {
    /// SQL declarations the writer and backfill maintain, from the declaration cut.
    pub fn maintained_sql_indexes(&self, _time: i64) -> impl Iterator<Item = &rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        self.side_indexes.values()
    }
}

/// The declared history readability of a table (Pass A §2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum HistoryAccess {
    #[default]
    Current,
    Archive,
}

pub fn group_counts_table() -> TableRef { TableRef::new("store", "group_counts") }
