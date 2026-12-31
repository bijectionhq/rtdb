use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, OnceLock}};

use rtdb_schema_vocab::relation_types::Backfill;
use rtdb_storage_encoding::{
    coord::Version,
    id::TableRef,
    logical::LogicalType,
    ordered::StructFields,
    value::Value,
};
use rtdb_value::timestamp::Timestamp;

/// What one definition says of its table's stored columns. A table without a definition has none.
#[derive(Debug, Default)]
pub struct DefinedColumns {
    /// The type of the stored cells of each column, nullable where a version may hold none.
    pub types: StructFields<LogicalType>,
    /// The version of the newest drop of a table of this name before the definition, zero without one. A row written below
    /// it is of an earlier table.
    pub generation: u64,
    /// By the generation of each earlier table of the name, its columns that this definition gives another type.
    pub retyped: BTreeMap<u64, BTreeSet<String>>,
    pub backfills: BTreeMap<String, Backfill>,
}

#[derive(Debug)]
pub(crate) struct DefinedVersion {
    pub(crate) version: Version,
    pub(crate) system_from: Timestamp,
    /// Absent where this version ends the definition.
    pub(crate) definition: Option<StructFields<Value>>,
    pub(crate) generation: u64,
    pub(crate) columns: OnceLock<Arc<DefinedColumns>>,
}

/// Each typed table's definitions through one version, newest first.
#[derive(Debug)]
pub(crate) struct DefinitionHistory {
    pub(crate) through: Version,
    pub(crate) tables: BTreeMap<TableRef, Vec<DefinedVersion>>,
}

/// The definition history read last under one line of definitions, together with the
/// cached encoded [`rtdb_history::Section`] for those definitions. Reset whenever
/// `Definitions` is mutated, restored or forked.
#[derive(Clone, Debug, Default)]
pub(crate) struct DefinitionMemo(
    pub(crate) Arc<parking_lot::Mutex<Option<Arc<DefinitionHistory>>>>,
    pub(crate) Arc<OnceLock<rtdb_history::Section>>,
);
