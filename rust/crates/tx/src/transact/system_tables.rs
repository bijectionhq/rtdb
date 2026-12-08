//! The `xt` catalog tables and side-index declarations a decision writes in the same staged write
//! as the change they describe. Side-index declarations live on the captured table catalog
//! (`IndexDeclaration`, introspected via `xt.indexes`); count constraints live in `xt.count_constraints`.

use std::collections::BTreeMap;

use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_format::derived::{IndexDeclaration, KindId};
use rtdb_value::{
    coord::TimedCut as Cut,
    error::Result,
    id::{EntityId, TableRef},
    logical::{LogicalType, ScalarType},
    ordered::StructFields,
    time::Interval,
    timestamp::Timestamp,
    value::Value,
};

use super::db_writer::{FoldMeta, FoldMetaEffect};
use super::{BranchTable, CountRange, GroupedCount, IndexDefinition};

const ORDERED_KIND: KindId = KindId::literal("ordered-index");

pub fn count_constraints() -> TableRef { TableRef::new("xt", "count_constraints") }

/// What one record changed in the catalog tables and side-index declarations, collected while its
/// metadata effects apply.
#[derive(Default)]
pub(super) struct Changes {
    declared: Vec<(TableRef, BranchTable)>,
}

impl Changes {
    pub(super) fn observe(&mut self, effect: &FoldMetaEffect) {
        if let FoldMetaEffect::Define { table, definition } = effect {
            self.declared.push((table.clone(), definition.clone()));
        }
    }

    /// `before` is the metadata the record started from: a declaration updates only the
    /// declarations and count-constraint rows it added, changed or removed.
    pub(super) fn write(
        self,
        before: &FoldMeta,
        _after: &FoldMeta,
        cut: Cut,
        buffer: &mut TransactionBuffer<Snapshot>,
    ) -> Result<()> {
        let mut constraints_declared = false;
        for (table, definition) in &self.declared {
            let previous = before.definition(table, before.head().basis).cloned().unwrap_or_default();
            for ((target, name), change) in index_declaration_changes(table, &previous, definition, cut.basis.position()) {
                match change {
                    Some(declaration) => buffer.declare_index(declaration)?,
                    None => buffer.drop_index(target, name),
                }
            }
            write_constraints(buffer, &mut constraints_declared, table, &previous, definition)?;
        }
        Ok(())
    }
}

/// The side-index declaration additions/updates (`Some`) and drops (`None`) implied by moving from
/// `before` to `after` at transaction position `position`.
pub(super) fn meta_index_declaration_changes(
    before: &FoldMeta,
    after: &FoldMeta,
    position: u64,
) -> BTreeMap<(TableRef, String), Option<IndexDeclaration>> {
    let empty = BranchTable::default();
    let mut changes = BTreeMap::new();
    let before_basis = before.head().basis;
    let after_basis = after.head().basis;
    for (table, definition) in after.tables(after_basis) {
        let previous = before.definition(table, before_basis).unwrap_or(&empty);
        changes.extend(index_declaration_changes(table, previous, definition, position));
    }
    for (table, previous) in before.tables(before_basis) {
        if after.definition(table, after_basis).is_none() {
            changes.extend(index_declaration_changes(table, previous, &empty, position));
        }
    }
    changes
}

/// The side-index declaration additions/updates (`Some`) and drops (`None`) implied by moving
/// `table` from `previous` to `definition` at transaction position `position`.
pub(super) fn index_declaration_changes(
    table: &TableRef,
    previous: &BranchTable,
    definition: &BranchTable,
    position: u64,
) -> BTreeMap<(TableRef, String), Option<IndexDeclaration>> {
    let mut changes = BTreeMap::new();
    for (name, index) in &definition.indexes {
        if previous.indexes.get(name) == Some(index) {
            continue;
        }
        changes.insert(
            (table.clone(), name.clone()),
            Some(ordered_index_declaration(table, index, position)),
        );
    }
    for name in previous.indexes.keys().filter(|name| !definition.indexes.contains_key(*name)) {
        changes.insert((table.clone(), name.clone()), None);
    }
    for (name, declaration) in &definition.side_indexes {
        if previous.side_indexes.get(name) == Some(declaration) {
            continue;
        }
        changes.insert((table.clone(), name.clone()), Some(declaration.clone()));
    }
    for name in previous.side_indexes.keys().filter(|name| !definition.side_indexes.contains_key(*name)) {
        changes.insert((table.clone(), name.clone()), None);
    }
    changes
}

fn ordered_index_declaration(table: &TableRef, index: &IndexDefinition, generation: u64) -> IndexDeclaration {
    IndexDeclaration {
        table: table.clone(),
        name: index.name.clone(),
        kind: ORDERED_KIND,
        columns: index.columns().map(str::to_owned).collect(),
        partition_columns: Vec::new(),
        generation,
        spec: vec![1],
    }
}

fn text() -> LogicalType { LogicalType::Scalar(ScalarType::Utf8) }
fn binary() -> LogicalType { LogicalType::Scalar(ScalarType::Binary) }

fn declare_count_constraints(buffer: &mut TransactionBuffer<Snapshot>) -> Result<()> {
    let columns = StructFields::from([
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
    ]);
    buffer.declare_table(count_constraints(), columns.keys().cloned())?;
    buffer.declare_document_types(&count_constraints(), &columns)
}

fn remove(buffer: &mut TransactionBuffer<Snapshot>, table: TableRef, id: String) -> Result<()> {
    buffer.delete(table, &EntityId::String(id), Interval::ALL)
}

fn write_constraints(
    buffer: &mut TransactionBuffer<Snapshot>,
    declared: &mut bool,
    table: &TableRef,
    previous: &BranchTable,
    definition: &BranchTable,
) -> Result<()> {
    let mut ensure_declared = |buffer: &mut TransactionBuffer<Snapshot>| -> Result<()> {
        if !*declared {
            declare_count_constraints(buffer)?;
            *declared = true;
        }
        Ok(())
    };
    for (name, range) in &definition.constraints {
        if previous.constraints.get(name) == Some(range) { continue; }
        ensure_declared(buffer)?;
        buffer.put(count_constraints(), range_row(table, name, range), Interval::ALL)?;
    }
    for (name, rule) in &definition.grouped_constraints {
        if previous.grouped_constraints.get(name) == Some(rule) { continue; }
        ensure_declared(buffer)?;
        buffer.put(count_constraints(), grouped_row(table, name, rule), Interval::ALL)?;
    }
    for name in previous.constraints.keys().chain(previous.grouped_constraints.keys()) {
        if !definition.constraints.contains_key(name) && !definition.grouped_constraints.contains_key(name) {
            ensure_declared(buffer)?;
            remove(buffer, count_constraints(), constraint_id(table, name))?;
        }
    }
    Ok(())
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
