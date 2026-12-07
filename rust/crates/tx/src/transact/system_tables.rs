//! The `xt` catalog tables a decision writes as ordinary rows, in the same staged write as the
//! change they describe. Queries read them like any table; nothing synthesises them at a cut.

use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_fold_persisted::snapshot::Snapshot;
use std::collections::BTreeSet;

use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_value::{id::{EntityId, TableRef}, time::Interval, logical::{LogicalType, ScalarType}, error::Result, ordered::StructFields, timestamp::Timestamp, value::Value, coord::Cut as Basis};

use rtdb_value::coord::TimedCut as Cut;
use super::db_writer::{FoldMeta, FoldMetaEffect};
use super::{BranchTable, CountRange, CustodyGroupId, GroupedCount, RankedIndexKind};

pub fn ordered_indexes() -> TableRef { TableRef::new("xt", "ordered_indexes") }
pub fn ranked_indexes() -> TableRef { TableRef::new("xt", "ranked_indexes") }
pub fn search_indexes() -> TableRef { TableRef::new("xt", "search_indexes") }
pub fn vector_indexes() -> TableRef { TableRef::new("xt", "vector_indexes") }
pub fn count_constraints() -> TableRef { TableRef::new("xt", "count_constraints") }
pub fn custody_groups() -> TableRef { TableRef::new("xt", "custody_groups") }
pub fn custody_placements() -> TableRef { TableRef::new("xt", "custody_placements") }

/// What one record changed in the catalog tables, collected while its metadata effects apply.
#[derive(Default)]
pub(super) struct Changes {
    declared: Vec<(TableRef, BranchTable)>,
    groups: BTreeSet<CustodyGroupId>,
}

impl Changes {
    pub(super) fn observe(&mut self, effect: &FoldMetaEffect) {
        match effect {
            FoldMetaEffect::Define { table, definition } => self.declared.push((table.clone(), definition.clone())),
            FoldMetaEffect::CreateCustodyGroup { group } | FoldMetaEffect::RevokeCustodyGroup { group }
            | FoldMetaEffect::ReserveCustodyPlacement { group, .. }
            | FoldMetaEffect::ActivateCustodyOccurrence { group, .. }
            | FoldMetaEffect::ActivateDerivedCustodyOccurrence { group, .. } => { self.groups.insert(*group); }
            _ => {}
        }
    }

    /// `before` is the metadata the record started from: a declaration rewrites only the rows of
    /// the names it added, changed or removed.
    pub(super) fn write(self, before: &FoldMeta, after: &FoldMeta, cut: Cut, buffer: &mut TransactionBuffer<Snapshot>) -> Result<()> {
        if !self.declared.is_empty() {
            declare_catalogs(buffer)?;
        }
        for (table, definition) in &self.declared {
            let previous = before.definition(table, before.head().basis).cloned().unwrap_or_default();
            write_definition(buffer, cut, table, &previous, definition)?;
        }
        if !self.groups.is_empty() {
            declare_custody_catalogs(buffer)?;
            for group in &self.groups {
                write_custody(buffer, after, *group)?;
            }
        }
        Ok(())
    }
}

fn text() -> LogicalType { LogicalType::Scalar(ScalarType::Utf8) }
fn binary() -> LogicalType { LogicalType::Scalar(ScalarType::Binary) }

fn declare(buffer: &mut TransactionBuffer<Snapshot>, table: TableRef, columns: StructFields<LogicalType>) -> Result<()> {
    buffer.declare_table(table.clone(), columns.keys().cloned())?;
    buffer.declare_document_types(&table, &columns)
}

fn declare_catalogs(buffer: &mut TransactionBuffer<Snapshot>) -> Result<()> {
    let integer = LogicalType::Scalar(ScalarType::I64);
    let boolean = LogicalType::Scalar(ScalarType::Bool);
    let shared = StructFields::from([
        ("_id".into(), text()),
        ("schema_name".into(), text()),
        ("table_name".into(), text()),
        ("columns".into(), LogicalType::list(text())),
        ("version".into(), integer.clone()),
    ]);
    declare(buffer, ordered_indexes(), shared.clone())?;
    let mut search = shared;
    search.insert("analyzer".into(), text());
    search.insert("history".into(), boolean.clone());
    declare(buffer, search_indexes(), search.clone())?;
    let mut ranked = search;
    for field in ["kind", "geometry_encoding", "method", "serving_mode"] {
        ranked.insert(field.into(), text());
    }
    ranked.insert("dimensions".into(), integer);
    ranked.insert("recall".into(), LogicalType::Scalar(ScalarType::F64));
    ranked.insert("artefacts_ready".into(), boolean.clone());
    ranked.insert("approximate".into(), boolean);
    declare(buffer, ranked_indexes(), ranked)?;
    declare(buffer, vector_indexes(), StructFields::from([
        ("_id".into(), text()),
        ("schema_name".into(), text()),
        ("table_name".into(), text()),
        ("column_name".into(), text()),
        ("partition_columns".into(), LogicalType::list(text())),
        ("dimensions".into(), LogicalType::Scalar(ScalarType::I64)),
        ("method".into(), text()),
        ("recall".into(), LogicalType::Scalar(ScalarType::F64)),
        ("version".into(), LogicalType::Scalar(ScalarType::I64)),
    ]))?;
    declare(buffer, count_constraints(), StructFields::from([
        ("_id".into(), text()),
        ("schema_name".into(), text()),
        ("table_name".into(), text()),
        ("constraint_name".into(), text()),
        ("index_name".into(), text()),
        ("group_column".into(), text()),
        ("predicate_columns".into(), LogicalType::list(text())),
        ("predicate_values".into(), LogicalType::list(binary())),
        ("prefix_bytes".into(), LogicalType::Scalar(ScalarType::U64)),
        ("lower_key".into(), binary()),
        ("upper_key".into(), binary()),
        ("valid_at_micros".into(), LogicalType::Scalar(ScalarType::I64)),
        ("maximum".into(), LogicalType::Scalar(ScalarType::U64)),
    ]))
}

fn version(cut: Cut) -> Value { Value::I64(i64::try_from(cut.basis.position()).unwrap_or(i64::MAX)) }

fn remove(buffer: &mut TransactionBuffer<Snapshot>, table: TableRef, id: String) -> Result<()> {
    buffer.delete(table, &EntityId::String(id), Interval::ALL)
}

fn write_definition(
    buffer: &mut TransactionBuffer<Snapshot>, cut: Cut, table: &TableRef, previous: &BranchTable, definition: &BranchTable,
) -> Result<()> {
    for (name, index) in &definition.indexes {
        if previous.indexes.get(name) == Some(index) { continue; }
        buffer.put(ordered_indexes(), StructFields::from([
            ("_id".into(), Value::Utf8(name.clone())),
            ("schema_name".into(), Value::Utf8(table.schema.clone())),
            ("table_name".into(), Value::Utf8(table.table.clone())),
            ("columns".into(), Value::list(index.columns().map(|name| Value::Utf8(name.into())).collect())),
            ("version".into(), version(cut)),
        ]), Interval::ALL)?;
    }
    for name in previous.indexes.keys().filter(|name| !definition.indexes.contains_key(*name)) {
        remove(buffer, ordered_indexes(), name.clone())?;
    }

    for (name, declaration) in &definition.ranked_indexes {
        if previous.ranked_indexes.get(name) == Some(declaration) { continue; }
        let ranked = &declaration.definition;
        let mut row = StructFields::from([
            ("_id".into(), Value::Utf8(name.clone())),
            ("schema_name".into(), Value::Utf8(table.schema.clone())),
            ("table_name".into(), Value::Utf8(table.table.clone())),
            ("columns".into(), Value::list(ranked.columns.iter().cloned().map(Value::Utf8).collect())),
            ("version".into(), Value::I64(i64::try_from(declaration.position).unwrap_or(i64::MAX))),
        ]);
        let kind = match &ranked.kind {
            RankedIndexKind::Search { analyzer, history } => {
                row.insert("analyzer".into(), Value::Utf8(analyzer.clone()));
                row.insert("history".into(), Value::Bool(*history));
                buffer.put(search_indexes(), row.clone(), Interval::ALL)?;
                "search"
            }
            RankedIndexKind::Spatial { geometry_encoding } => {
                row.insert("geometry_encoding".into(), Value::Utf8(geometry_encoding.clone()));
                "spatial"
            }
            RankedIndexKind::Ivf { dimensions, recall_bits } => {
                row.insert("method".into(), Value::Utf8("ivf".into()));
                row.insert("dimensions".into(), Value::I64(i64::from(*dimensions)));
                row.insert("recall".into(), Value::F64(f64::from_bits(*recall_bits)));
                buffer.put(vector_indexes(), vector_row(table, name, &ranked.columns, *dimensions, *recall_bits, declaration.position), Interval::ALL)?;
                "vector"
            }
        };
        row.insert("kind".into(), Value::Utf8(kind.into()));
        row.insert("serving_mode".into(), Value::Utf8("exact-sql".into()));
        // Search artefacts are built after the declaration lands; serving reports readiness.
        row.insert("artefacts_ready".into(), Value::Bool(false));
        row.insert("approximate".into(), Value::Bool(false));
        buffer.put(ranked_indexes(), row, Interval::ALL)?;
    }
    for (name, declaration) in &previous.ranked_indexes {
        if definition.ranked_indexes.contains_key(name) { continue; }
        remove(buffer, ranked_indexes(), name.clone())?;
        match declaration.definition.kind {
            RankedIndexKind::Search { .. } => remove(buffer, search_indexes(), name.clone())?,
            RankedIndexKind::Ivf { .. } => remove(buffer, vector_indexes(), name.clone())?,
            RankedIndexKind::Spatial { .. } => {}
        }
    }

    for (name, range) in &definition.constraints {
        if previous.constraints.get(name) == Some(range) { continue; }
        buffer.put(count_constraints(), range_row(table, name, range), Interval::ALL)?;
    }
    for (name, rule) in &definition.grouped_constraints {
        if previous.grouped_constraints.get(name) == Some(rule) { continue; }
        buffer.put(count_constraints(), grouped_row(table, name, rule), Interval::ALL)?;
    }
    for name in previous.constraints.keys().chain(previous.grouped_constraints.keys()) {
        if !definition.constraints.contains_key(name) && !definition.grouped_constraints.contains_key(name) {
            remove(buffer, count_constraints(), constraint_id(table, name))?;
        }
    }
    Ok(())
}

/// A vector index's row as the SQL catalog shows it; a writer's vector index has no partition columns.
fn vector_row(table: &TableRef, name: &str, columns: &[String], dimensions: u32, recall_bits: u64, position: u64) -> StructFields<Value> {
    StructFields::from([
        ("_id".into(), Value::Utf8(name.into())),
        ("schema_name".into(), Value::Utf8(table.schema.clone())),
        ("table_name".into(), Value::Utf8(table.table.clone())),
        ("column_name".into(), Value::Utf8(columns.first().cloned().unwrap_or_default())),
        ("partition_columns".into(), Value::list(Vec::new())),
        ("dimensions".into(), Value::I64(i64::from(dimensions))),
        ("method".into(), Value::Utf8("ivf".into())),
        ("recall".into(), Value::F64(f64::from_bits(recall_bits))),
        ("version".into(), Value::I64(i64::try_from(position).unwrap_or(i64::MAX))),
    ])
}

fn constraint_id(table: &TableRef, name: &str) -> String {
    format!("{}:{}{}:{}{name}", table.schema.len(), table.schema, table.table.len(), table.table)
}

fn constraint_row(table: &TableRef, name: &str, valid_at: Option<Timestamp>, maximum: u64) -> StructFields<Value> {
    StructFields::from([
        ("_id".into(), Value::Utf8(constraint_id(table, name))),
        ("schema_name".into(), Value::Utf8(table.schema.clone())),
        ("table_name".into(), Value::Utf8(table.table.clone())),
        ("constraint_name".into(), Value::Utf8(name.into())),
        ("valid_at_micros".into(), valid_at.map_or(Value::Null, |at| Value::I64(at.0))),
        ("maximum".into(), Value::U64(maximum)),
    ])
}

fn range_row(table: &TableRef, name: &str, range: &CountRange) -> StructFields<Value> {
    let mut cells = constraint_row(table, name, range.valid_at, range.n);
    cells.insert("index_name".into(), Value::Utf8(range.index.clone()));
    cells.insert("lower_key".into(), range.lower.clone().map_or(Value::Null, Value::Binary));
    cells.insert("upper_key".into(), range.upper.clone().map_or(Value::Null, Value::Binary));
    cells
}

fn grouped_row(table: &TableRef, name: &str, rule: &GroupedCount) -> StructFields<Value> {
    let mut cells = constraint_row(table, name, rule.valid_at, rule.n);
    cells.insert("group_column".into(), Value::Utf8(rule.column.clone()));
    cells.insert("prefix_bytes".into(), rule.prefix_bytes.map_or(Value::Null, |width| Value::U64(width.into())));
    cells.insert("predicate_columns".into(), Value::list(rule.equals.keys().cloned().map(Value::Utf8).collect()));
    cells.insert("predicate_values".into(), Value::list(rule.equals.values().cloned().map(Value::Binary).collect()));
    cells
}

fn declare_custody_catalogs(buffer: &mut TransactionBuffer<Snapshot>) -> Result<()> {
    declare(buffer, custody_groups(), StructFields::from([
        ("_id".into(), text()),
        ("inventory_sha256".into(), binary()),
        ("placements".into(), LogicalType::Scalar(ScalarType::U64)),
        ("revoked_at".into(), binary()),
    ]))?;
    let mut placements = StructFields::from([
        ("_id".into(), text()),
        ("ordinal".into(), LogicalType::Scalar(ScalarType::U64)),
    ]);
    for column in ["group_id", "enrolled_basis", "reservation_sha256", "occurrence_sha256", "carrier_sha256", "written_basis"] {
        placements.insert(column.into(), binary());
    }
    declare(buffer, custody_placements(), placements)
}

fn basis_value(basis: Basis) -> Value { Value::Binary(basis.to_bytes().to_vec()) }

fn write_custody(buffer: &mut TransactionBuffer<Snapshot>, meta: &FoldMeta, group: CustodyGroupId) -> Result<()> {
    if let Some(entry) = meta.custody_inventory(group) {
        buffer.put(custody_groups(), StructFields::from([
            ("_id".into(), Value::Utf8(format!("{:032x}", u128::from_be_bytes(entry.group)))),
            ("inventory_sha256".into(), Value::Binary(entry.sha256.to_vec())),
            ("placements".into(), Value::U64(entry.placements)),
            ("revoked_at".into(), entry.revoked_at.map_or(Value::Null, basis_value)),
        ]), Interval::ALL)?;
    }
    let digest = |bytes: [u8; 32]| Value::Binary(bytes.to_vec());
    for entry in meta.custody_placements(meta.head().basis).filter(|entry| entry.group == group) {
        let cells = StructFields::from([
            ("_id".into(), Value::Utf8(format!("{:032x}", u128::from_be_bytes(entry.placement_id)))),
            ("group_id".into(), Value::Binary(entry.group.to_vec())),
            ("enrolled_basis".into(), basis_value(entry.enrolled)),
            ("reservation_sha256".into(), entry.reservation.map_or(Value::Null, digest)),
            ("occurrence_sha256".into(), entry.occurrence.map_or(Value::Null, |occurrence| digest(occurrence.commitment(entry.group)))),
            ("carrier_sha256".into(), entry.occurrence.map_or(Value::Null, |occurrence| digest(occurrence.carrier_sha256))),
            ("written_basis".into(), entry.occurrence.map_or(Value::Null, |occurrence| basis_value(occurrence.written))),
            ("ordinal".into(), entry.occurrence.map_or(Value::Null, |occurrence| Value::U64(occurrence.ordinal))),
        ]);
        buffer.put(custody_placements(), cells, Interval::ALL)?;
    }
    Ok(())
}
