//! The `xt` catalog tables and side-index declarations a decision writes in the same staged write
//! as the change they describe. Side-index declarations live on the captured table catalog
//! (`IndexDeclaration`, introspected via `xt.indexes`); count constraints live in `xt.count_constraints`.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::live::{PutDocument, TransactionBuffer};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_schema_vocab::index_declaration::IndexDeclaration;
use rtdb_storage_encoding::coord::TimedCut as Cut;
use {rtdb_value::{
    error::Result,
    time::Interval,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::{EntityId, TableRef},
    logical::{LogicalType, ScalarType},
    ordered::StructFields,
    value::Value,
}};

use super::db_writer::DbHead;
use super::index_change::{self, Change};
use super::{BranchTable, CountRange, GroupedCount};

#[path = "system_tables_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod system_tables_step;

pub fn count_constraints() -> TableRef { TableRef::new("xt", "count_constraints") }

/// Writes what one record's definitions `declared` change in the catalog tables and side-index declarations.
/// `before` is the metadata the record started from: a definition updates only the declarations and count-constraint
/// rows that it added, changed or removed since the one before it, which can be of the same record.
pub(super) fn write_declarations<P: PutDocument>(
    declared: &[(TableRef, BranchTable)],
    before: &DbHead,
    cut: Cut,
    buffer: &mut TransactionBuffer<Snapshot, P>,
) -> Result<()> {
    let mut constraints_declared = false;
    let undefined = BranchTable::default();
    let mut latest = BTreeMap::new();
    for (table, definition) in declared {
        let known = latest.insert(table, definition)
            .or_else(|| before.definition(table, before.head().basis));
        let previous = system_tables_step::previous(known, &undefined);
        write_index_changes(buffer, index_declaration_changes(table, previous, definition, cut.basis.position()))?;
        write_constraints(buffer, &mut constraints_declared, table, previous, definition)?;
    }
    Ok(())
}

fn write_index_changes<P: PutDocument>(
    buffer: &mut TransactionBuffer<Snapshot, P>, changes: BTreeMap<(TableRef, String), Option<IndexDeclaration>>,
) -> Result<()> {
    for ((target, name), change) in changes {
        match change {
            Some(declaration) => buffer.declare_index(declaration)?,
            None => buffer.drop_index(target, name)?,
        }
    }
    Ok(())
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
    let names: BTreeSet<_> = [previous, definition].into_iter()
        .flat_map(|table| table.indexes.keys().chain(table.side_indexes.keys())).collect();
    for name in names {
        let was = system_tables_step::was_indexed(previous.indexes.contains_key(name), previous.side_indexes.contains_key(name));
        let next = next_declaration(table, previous, definition, name, position);
        let change = match index_change::change(was, next.as_ref().map(|(same, _)| *same)) {
            Change::Keep => continue,
            Change::Install => system_tables_step::install(next),
            Change::Drop => None,
        };
        changes.insert((table.clone(), name.clone()), change);
    }
    changes
}

/// What `definition` declares under `name`, and whether `previous` declared the same. A side index comes before an ordered one.
fn next_declaration(
    table: &TableRef, previous: &BranchTable, definition: &BranchTable, name: &str, position: u64,
) -> Option<(bool, IndexDeclaration)> {
    match (definition.side_indexes.get(name), definition.indexes.get(name)) {
        (Some(side), _) => Some((previous.side_indexes.get(name) == Some(side), side.clone())),
        (None, Some(index)) => Some((previous.indexes.get(name) == Some(index), index.declaration(table, position))),
        (None, None) => None,
    }
}

fn text() -> LogicalType { LogicalType::Scalar(ScalarType::Utf8) }
fn binary() -> LogicalType { LogicalType::Scalar(ScalarType::Binary) }

fn declare_count_constraints<P: PutDocument>(buffer: &mut TransactionBuffer<Snapshot, P>) -> Result<()> {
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

fn remove<P: PutDocument>(buffer: &mut TransactionBuffer<Snapshot, P>, table: TableRef, id: String) -> Result<()> {
    buffer.delete(table, &EntityId::String(id), Interval::ALL)
}

fn ensure_constraints_declared<P: PutDocument>(buffer: &mut TransactionBuffer<Snapshot, P>, declared: &mut bool) -> Result<()> {
    if system_tables_step::needs_table(*declared) {
        declare_count_constraints(buffer)?;
        *declared = true;
    }
    Ok(())
}

fn write_constraints<P: PutDocument>(
    buffer: &mut TransactionBuffer<Snapshot, P>,
    declared: &mut bool,
    table: &TableRef,
    previous: &BranchTable,
    definition: &BranchTable,
) -> Result<()> {
    write_ranges(buffer, declared, table, previous, definition)?;
    write_groups(buffer, declared, table, previous, definition)?;
    for name in previous.constraints.keys().chain(previous.grouped_constraints.keys()) {
        if system_tables_step::removed(definition.constraints.contains_key(name), definition.grouped_constraints.contains_key(name)) {
            ensure_constraints_declared(buffer, declared)?;
            remove(buffer, count_constraints(), constraint_id(table, name))?;
        }
    }
    Ok(())
}

/// Writes the row of each range constraint that `definition` adds or changes.
fn write_ranges<P: PutDocument>(
    buffer: &mut TransactionBuffer<Snapshot, P>, declared: &mut bool, table: &TableRef, previous: &BranchTable, definition: &BranchTable,
) -> Result<()> {
    for (name, range) in &definition.constraints {
        if system_tables_step::same_definition(previous.constraints.get(name).map(|old| old == range)) { continue; }
        ensure_constraints_declared(buffer, declared)?;
        buffer.put(count_constraints(), range_row(table, name, range), Interval::ALL)?;
    }
    Ok(())
}

/// Writes the row of each grouped constraint that `definition` adds or changes.
fn write_groups<P: PutDocument>(
    buffer: &mut TransactionBuffer<Snapshot, P>, declared: &mut bool, table: &TableRef, previous: &BranchTable, definition: &BranchTable,
) -> Result<()> {
    for (name, rule) in &definition.grouped_constraints {
        if system_tables_step::same_definition(previous.grouped_constraints.get(name).map(|old| old == rule)) { continue; }
        ensure_constraints_declared(buffer, declared)?;
        buffer.put(count_constraints(), grouped_row(table, name, rule), Interval::ALL)?;
    }
    Ok(())
}

fn constraint_id(table: &TableRef, name: &str) -> String {
    let (schema_len, table_len) = system_tables_step::key_lengths(table.schema.as_bytes(), table.table.as_bytes());
    format!("{schema_len}:{}{table_len}:{}{name}", table.schema, table.table)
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
    cells.insert("prefix_bytes".into(), system_tables_step::prefix_width(rule.prefix_bytes).map_or(Value::Null, Value::U64));
    cells.insert("predicate_columns".into(), Value::list(rule.equals.keys().cloned().map(Value::Utf8).collect()));
    cells.insert("predicate_values".into(), Value::list(rule.equals.values().cloned().map(Value::Binary).collect()));
    cells
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::meta::IndexDefinition;

    #[test]
    fn each_definition_of_a_record_changes_the_index_declarations_from_the_one_before_it() {
        let table = TableRef::new("public", "docs");
        let ordered = |column: &str| IndexDefinition { name: "x".into(), column: column.into(), additional_columns: Vec::new() };
        let indexed = |index: IndexDefinition| BranchTable { indexes: BTreeMap::from([("x".into(), index)]), ..Default::default() };
        let side = |generation| IndexDeclaration {
            kind: rtdb_schema_vocab::index_declaration::KindId::literal("search"), ..ordered("body").declaration(&table, generation)
        };
        let searched = |declaration| BranchTable { side_indexes: BTreeMap::from([("x".into(), declaration)]), ..Default::default() };
        let key = (table.clone(), "x".to_owned());
        let changes = |from: &BranchTable, to: &BranchTable| index_declaration_changes(&table, from, to, 9);
        let none = BranchTable::default();

        assert_eq!(changes(&indexed(ordered("a")), &none), BTreeMap::from([(key.clone(), None)]));
        assert_eq!(changes(&none, &indexed(ordered("a"))), BTreeMap::from([(key.clone(), Some(ordered("a").declaration(&table, 9)))]));
        assert_eq!(changes(&indexed(ordered("a")), &indexed(ordered("a"))), BTreeMap::new());
        assert_eq!(changes(&indexed(ordered("a")), &searched(side(9))), BTreeMap::from([(key.clone(), Some(side(9)))]));
        assert_eq!(changes(&searched(side(3)), &indexed(ordered("a"))), BTreeMap::from([(key, Some(ordered("a").declaration(&table, 9)))]));
    }
}
