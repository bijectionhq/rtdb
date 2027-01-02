use rtdb_storage_encoding::ordered::{FastHasher, StructFields};
use rtdb_schema_vocab::relation_types::{absent_type, add_declarations, declare_column_types, merge_column_types};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::BuildHasherDefault;
use std::sync::{Arc, OnceLock};

use rtdb_format::catalog::entry::{TableEntry, FIRST_TABLE_OID, sort_relation_names};
use rtdb_schema_vocab::index_declaration::IndexDeclaration;
use {
    rtdb_schema_vocab::built_in_schema::BuiltInSchema,
    rtdb_storage_encoding::{id::{PlacementClass, survives_restore}, key_id::UNITS},
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::{logical::LogicalType, id::TableRef},
};
use rtdb_domain::typed_tables::{is_parent_table, is_units, untyped_may_write};
use serde::{Deserialize, Serialize};
use id_rule::Adoption;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod id_rule;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sketch_drop;

use registry_step::{DefLacksStep, HoldPlacementAction, PlacementRecordGate, RecordedIdGate, RowDeltaOutcome};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableMeta {
    pub column_types: StructFields<LogicalType>,
    pub declared_columns: StructFields<LogicalType>,
    pub row_count: i64,
    pub hlls: BTreeMap<String, Vec<u8>>,
    /// The latest `SketchesDropped` folded for the table, which no block's statistics carry.
    pub sketches_dropped: Option<SketchDrop>,
    /// How often the table's column sketches changed, which names its sketch page; no block's statistics carry it.
    pub sketched: SketchGeneration,
}

/// The count of a table's sketch changes, and the count at its latest clear: an event that may change the sketches
/// counts one whether or not it changed a register, so every replica names the table's sketch page at the same changes,
/// one that cannot read the sketches included.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SketchGeneration {
    pub changes: u64,
    pub cleared: u64,
}

impl SketchGeneration {
    fn changed(self) -> Self {
        let next = registry_step::sketch_changed(self.changes, self.cleared);
        Self { changes: next.changes, cleared: next.cleared }
    }
    fn cleared(self) -> Self {
        let next = registry_step::sketch_cleared(self.changes);
        Self { changes: next.changes, cleared: next.cleared }
    }
    /// Whether the sketches were cleared since `before`: every sketch held now was taken after that clear.
    pub fn cleared_since(self, before: Self) -> bool { registry_step::sketch_cleared_since(self.cleared, before.changes) }
}

/// Where a table's column sketches were last dropped for erases another database of its lineage issued: the position
/// of the `SketchesDropped`, and the latest admission time of an inherited erase it covers.
/// Every sketch the table holds after it was taken from rows applied after `at`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SketchDrop {
    pub at: rtdb_storage_encoding::coord::Version,
    pub through: rtdb_value::timestamp::Timestamp,
}

impl TableMeta {
    /// Whether the table's sketches may still hold values of an inherited erase admitted at `t_e`: its last drop, if it
    /// had one, does not cover that erase.
    pub fn sketches_predate(&self, t_e: rtdb_value::timestamp::Timestamp) -> bool {
        sketch_drop::must_drop(self.sketches_dropped.map(|last| last.through.0), t_e.0)
    }

    /// Whether the table's sketches may still hold a version that the restore marked at `undone` undid.
    pub fn sketches_hold_undone(&self, undone: Option<rtdb_storage_encoding::coord::Version>) -> bool {
        sketch_drop::holds_undone(self.sketches_dropped.map(|last| last.at.0), undone.map(|marker| marker.0))
    }

    pub fn fold(&self, delta: &Self) -> Result<Self> {
        let row_count = match registry_step::fold_row_delta(self.row_count, delta.row_count) {
            RowDeltaOutcome::NegativeDelta => return Err(invalid("Negative block row delta")),
            RowDeltaOutcome::Overflow => return Err(invalid("Table row count overflow")),
            RowDeltaOutcome::Total(total) => total,
        };
        let mut hlls = self.hlls.clone();
        for (name, bytes) in &delta.hlls {
            hlls.insert(name.clone(), match hlls.get(name) {
                Some(previous) => rtdb_storage_encoding::hll::combine_hll_registers(previous, bytes)?, None => bytes.clone(),
            });
        }
        let mut declared_columns = self.declared_columns.clone();
        add_declarations(&mut declared_columns, &delta.declared_columns);
        Ok(Self { column_types: merge_column_types(&self.column_types, &delta.column_types), declared_columns,
            row_count, hlls, sketches_dropped: self.sketches_dropped, sketched: self.sketched })
    }
    pub fn contributed_type(&self, name: &str) -> LogicalType {
        self.column_types.get(name).cloned().unwrap_or_else(|| absent_type(&self.column_types))
    }
}

/// Derived O(1) lookup index over [`TableCatalog::placements`].
/// Never iterated or serialized; cleared whenever `placements` changes.
#[derive(Clone, Default)]
struct PlacementIndex(Arc<OnceLock<HashMap<TableRef, PlacementClass, BuildHasherDefault<FastHasher>>>>);

impl PlacementIndex {
    fn get<'a>(&'a self, placements: &BTreeMap<TableRef, PlacementClass>, table: &TableRef) -> Option<&'a PlacementClass> {
        let map = self.0.get_or_init(|| {
            let mut index = HashMap::with_capacity_and_hasher(placements.len(), BuildHasherDefault::<FastHasher>::default());
            for (k, v) in placements {
                index.insert(k.clone(), v.clone());
            }
            index
        });
        map.get(table)
    }
}

impl std::fmt::Debug for PlacementIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlacementIndex").finish_non_exhaustive()
    }
}

impl PartialEq for PlacementIndex {
    fn eq(&self, _: &Self) -> bool { true }
}

impl Eq for PlacementIndex {}

/// The table registry and per-table statistics, restored from the catalog's schema and stats pages.
///
/// The registry is the database's one oid allocator. A table takes its oid when the first transaction that writes it
/// is staged, writer and follower alike, so oids follow transaction order; the catalog adopts them before it folds
/// the table's first `Publish`, and install restores them unchanged.
/// `next_oid` only rises, so an oid is never given to a second table: not after a drop, whose redeclared table takes
/// a fresh one, and not after a restore, which keeps the registry. A fork starts from a copy of the registry, its
/// `next_oid` included.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableCatalog {
    tables: BTreeMap<TableRef, TableMeta>,
    entries: BTreeMap<TableRef, TableEntry>,
    /// The one holder of each id given and not taken back: a table's oid, a schema's id or a definition's ordinal.
    ids: imbl::OrdMap<u32, IdHolder>,
    /// The id of each schema that is not built in, taken from the oid allocator with the schema's first table. The schema
    /// keeps it for good, as its tables keep their entries, so the id is never another schema's.
    schemas: BTreeMap<String, u32>,
    next_oid: u32,
    /// The ordinal each definition version was given from the oid allocator when the write putting its row was
    /// applied, in commit order; artefacts name the definition by it, and a system view shows the name it maps back to.
    /// A version a later event on its row ended at or below the catalog's history floor is pruned
    /// ([`TableCatalog::without_definitions_ended_before`]); its ordinal is never given again.
    definitions: BTreeMap<DefinitionKey, HeldDefinition>,
    /// The placement class of each table declared placed (SHARD-v1 §7); every other table is at `Home`.
    /// A class never changes once the table holds one, so neither a drop nor a fork takes it away.
    placements: BTreeMap<TableRef, PlacementClass>,
    placement_index: PlacementIndex,
    /// Generic side-index declarations in force in this catalog, unique per `(table, name)`.
    index_declarations: BTreeMap<(TableRef, String), IndexDeclaration>,
}

/// What an id of the allocator was given to.
#[derive(Clone, Debug, PartialEq, Eq)]
enum IdHolder {
    Table(TableRef),
    Schema(String),
    Definition(DefinitionKey),
}

/// What another registry allocated and this one lacks.
#[derive(Default)]
struct Allocated<'a> {
    entries: Vec<&'a TableEntry>,
    schemas: Vec<(&'a str, u32)>,
    definitions: Vec<(&'a DefinitionKey, &'a HeldDefinition)>,
    ended: Vec<(&'a DefinitionKey, rtdb_value::timestamp::Timestamp)>,
    placements: Vec<(&'a TableRef, &'a PlacementClass)>,
    /// The other allocator's mark, where it is above this one's.
    next_oid: Option<u32>,
}

impl Allocated<'_> {
    fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.schemas.is_empty() && self.definitions.is_empty() && self.ended.is_empty()
            && self.placements.is_empty() && self.next_oid.is_none()
    }
}

/// A definition version as its catalog row names it: the scope of its catalog (its schema, `xt` or an owner's), the
/// row's `_id` and its `version`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DefinitionKey {
    pub scope: String,
    pub id: String,
    pub version: i64,
}

/// The catalog row a definition version was put by: its relation within the version's scope, and the row's IID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DefinitionRow {
    pub relation: String,
    pub iid: rtdb_storage_encoding::id::Iid,
}

/// A definition version the registry holds: its ordinal, the row that put it, and the system time a later event on
/// that row ended it at, from which no read resolves it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldDefinition {
    pub ordinal: u32,
    pub row: DefinitionRow,
    pub ended: Option<rtdb_value::timestamp::Timestamp>,
}

/// An event a staged write applies to a definition catalog's row, in the order the write holds them.
/// `onward` is whether its valid time runs from `at` or earlier to the end of time, so no read at a system time from
/// `at`, resolving definitions at a valid time no earlier than that system time, sees a version the row held before.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DefinitionEvent {
    /// A put of the definition version `key`.
    Put { key: DefinitionKey, row: DefinitionRow, at: rtdb_value::timestamp::Timestamp, onward: bool },
    /// A delete or erase of the row, in the definition catalog of `scope`.
    End { scope: String, row: DefinitionRow, at: rtdb_value::timestamp::Timestamp, onward: bool },
}

impl TableCatalog {
    pub fn without_row_statistics(&self) -> Self {
        let mut next = self.clone();
        for stats in next.tables.values_mut() {
            stats.hlls.clear();
            stats.row_count = 0;
        }
        next
    }

    pub fn with_rebuilt_row_count(&self, table: &TableRef, row_count: i64) -> Self {
        let mut next = self.clone();
        next.tables.entry(table.clone()).or_default().row_count = row_count;
        next
    }

    pub fn from_schema(entries: impl IntoIterator<Item = TableEntry>, tables: BTreeMap<TableRef, TableMeta>) -> Result<Self> {
        let mut registry = Self { tables, ..Self::default() };
        for entry in entries {
            if TableRef::retired_owned_schema(&entry.table.schema) {
                return Err(invalid("Retired owned relations cannot be installed in the catalog schema"));
            }
            if registry.entries.contains_key(&entry.table) {
                return Err(invalid("A schema page records one table twice"));
            }
            registry.hold_entry(entry)?;
        }
        if registry.tables.keys().any(|table| !registry.entries.contains_key(table)) {
            return Err(invalid("Table statistics name a table the registry does not hold"));
        }
        Ok(registry)
    }

    /// Whether `holder`, which has the id `mine`, takes `id` now: `false` where it has it already. Refuses an id that
    /// another holds, and a second id for one that never changes it.
    fn takes(&self, holder: std::fmt::Arguments<'_>, mine: Option<u32>, id: u32, renews: bool, is_holder: impl Fn(&IdHolder) -> bool) -> Result<bool> {
        match id_rule::adoption(mine, id, self.ids.get(&id).map(is_holder), renews) {
            Adoption::Same => Ok(false),
            Adoption::Take => Ok(true),
            Adoption::Refuse => Err(invalid(format!("{holder} cannot take the id {id}"))),
        }
    }
    fn table_takes(&self, entry: &TableEntry) -> Result<bool> {
        let table = &entry.table;
        let mine = self.entries.get(table).map(|held| held.oid);
        self.takes(format_args!("Table {table}"), mine, entry.oid, true, |held| matches!(held, IdHolder::Table(held) if held == table))
    }
    fn schema_takes(&self, schema: &str, oid: u32) -> Result<bool> {
        if !registry_step::schema_id_allowed(built_in_schema(schema).is_some(), oid, FIRST_TABLE_OID) {
            return Err(invalid(format!("Schema {schema} would take or replace the id of a built-in schema")));
        }
        let mine = self.schemas.get(schema).copied();
        self.takes(format_args!("Schema {schema}"), mine, oid, false, |held| matches!(held, IdHolder::Schema(held) if held == schema))
    }
    fn definition_takes(&self, key: &DefinitionKey, ordinal: u32) -> Result<bool> {
        let mine = self.definition_ordinal(key);
        self.takes(format_args!("Definition {key:?}"), mine, ordinal, false, |held| matches!(held, IdHolder::Definition(held) if held == key))
    }
    fn hold_entry(&mut self, entry: TableEntry) -> Result<()> {
        if !self.table_takes(&entry)? { return Ok(()); }
        let (table, oid) = (entry.table.clone(), entry.oid);
        if let Some(previous) = self.entries.insert(table.clone(), entry) { self.ids.remove(&previous.oid); }
        self.ids.insert(oid, IdHolder::Table(table));
        Ok(())
    }
    fn hold_schema(&mut self, schema: &str, oid: u32) -> Result<()> {
        if !self.schema_takes(schema, oid)? { return Ok(()); }
        self.schemas.insert(schema.to_owned(), oid);
        self.ids.insert(oid, IdHolder::Schema(schema.to_owned()));
        Ok(())
    }
    /// The id of `schema`: a built-in schema's own, or the one that its first table brought.
    pub fn schema_oid(&self, schema: &str) -> Option<u32> {
        built_in_schema(schema).map(BuiltInSchema::oid).or_else(|| self.schemas.get(schema).copied())
    }
    /// Each schema that is not built in, with its id, as a schema page records them.
    pub fn allocated_schemas(&self) -> impl Iterator<Item = (&String, u32)> { self.schemas.iter().map(|(schema, oid)| (schema, *oid)) }
    /// This registry holding the schema ids that a schema page recorded. Refuses a page that leaves out the schema of one
    /// of its tables, and an id that the allocator could still give.
    pub fn with_recorded_schemas(mut self, schemas: impl IntoIterator<Item = (String, u32)>) -> Result<Self> {
        let next = self.next_oid()?;
        for (schema, oid) in schemas {
            match registry_step::recorded_id_gate(oid, next, self.schemas.contains_key(&schema)) {
                RecordedIdGate::NotBelowHighWater => return Err(invalid("A schema id is not below the oid allocator's high-water mark")),
                RecordedIdGate::Duplicate => return Err(invalid("A schema page records one schema twice")),
                RecordedIdGate::Accept => self.hold_schema(&schema, oid)?,
            }
        }
        if let Some(table) = self.entries.keys().find(|table| self.schema_oid(&table.schema).is_none()) {
            return Err(invalid(format!("A schema page gives no id to the schema of table {table}")));
        }
        Ok(self)
    }
    /// This registry holding the placement classes a schema page recorded, by table oid.
    pub fn with_recorded_placements(mut self, placements: impl IntoIterator<Item = (u32, PlacementClass)>) -> Result<Self> {
        for (oid, class) in placements {
            let table = self.table_of(oid).cloned();
            let already = table.as_ref().is_some_and(|t| self.placements.contains_key(t));
            match registry_step::recorded_placement_gate(table.is_some(), class.is_home(), already) {
                PlacementRecordGate::UnknownTable => return Err(invalid(format!("A placement names table oid {oid}, which the registry does not hold"))),
                PlacementRecordGate::HomeRecorded => return Err(invalid("A schema page records a home placement")),
                PlacementRecordGate::Duplicate => return Err(invalid("A schema page places one table twice")),
                PlacementRecordGate::Accept => {
                    if let Some(table) = table {
                        self.placements.insert(table, class);
                        self.placement_index = PlacementIndex::default();
                    }
                }
            }
        }
        Ok(self)
    }

    /// `table`'s placement class: `Home` unless it was declared placed.
    pub fn placement(&self, table: &TableRef) -> &PlacementClass {
        static HOME: PlacementClass = PlacementClass::Home;
        static BOUND_PARENT: std::sync::LazyLock<PlacementClass> = std::sync::LazyLock::new(|| {
            PlacementClass::PartitionBy { column: rtdb_storage_encoding::id::KEY_PREFIX_COLUMN.into() }
        });
        if is_parent_table(table) {
            return &BOUND_PARENT;
        }
        if self.placements.is_empty() {
            return &HOME;
        }
        self.placement_index.get(&self.placements, table).unwrap_or(&HOME)
    }

    /// Every placed table's class, by its oid, as a schema page records them.
    pub fn placements_by_oid(&self) -> Vec<(u32, PlacementClass)> {
        self.placements.iter().filter_map(|(table, class)| Some((self.entries.get(table)?.oid, class.clone()))).collect()
    }

    /// Records `table`'s placement class in place. Refuses [`rtdb_storage_encoding::id::PLACEMENT_IMMUTABLE`] where the table already holds another class.
    pub fn hold_placement(&mut self, table: &TableRef, class: &PlacementClass) -> Result<()> {
        match registry_step::hold_placement_action(
            class.is_home(), self.placements.get(table) == Some(class), self.placements.contains_key(table),
        ) {
            HoldPlacementAction::Noop => Ok(()),
            HoldPlacementAction::ImmutableConflict => Err(Anomaly::from_code(
                crate::errors::PLACEMENT_IMMUTABLE, format!("Table {table} is already placed by another class"),
            )),
            HoldPlacementAction::Insert => {
                self.placements.insert(table.clone(), class.clone());
                self.placement_index = PlacementIndex::default();
                Ok(())
            }
        }
    }

    /// This registry with `table` placed by `class`. Refuses [`rtdb_storage_encoding::id::PLACEMENT_IMMUTABLE`] where the table holds another class;
    /// the writer refused that change before it staged the write, so a fold meeting it is reading another history.
    pub fn with_placement(&self, table: &TableRef, class: &PlacementClass) -> Result<Self> {
        let mut next = self.clone();
        next.hold_placement(table, class)?;
        Ok(next)
    }

    /// Every side-index declaration currently in force in this captured table catalog.
    pub fn index_declarations(&self) -> impl Iterator<Item = &IndexDeclaration> {
        self.index_declarations.values()
    }

    /// The side-index declarations currently in force for `table`.
    pub fn table_index_declarations<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a IndexDeclaration> {
        self.index_declarations.iter()
            .filter(move |((held, _), _)| held == table)
            .map(|(_, declaration)| declaration)
    }

    /// The declaration named `(table, name)`, if in force in this catalog.
    pub fn index_declaration(&self, table: &TableRef, name: &str) -> Option<&IndexDeclaration> {
        self.index_declarations.get(&(table.clone(), name.to_owned()))
    }

    /// This registry with `declaration` recorded under `(declaration.table, declaration.name)`.
    pub fn with_index_declaration(&self, declaration: IndexDeclaration) -> Result<Self> {
        IndexDeclaration::validate_name(&declaration.name)?;
        let mut next = self.clone();
        next.index_declarations.insert((declaration.table.clone(), declaration.name.clone()), declaration);
        Ok(next)
    }

    /// This registry without the declaration named `(table, name)`.
    pub fn without_index_declaration(&self, table: &TableRef, name: &str) -> Self {
        let mut next = self.clone();
        next.index_declarations.remove(&(table.clone(), name.to_owned()));
        next
    }

    /// This registry populated with `declarations` recorded on a schema page.
    pub fn with_recorded_index_declarations(mut self, declarations: impl IntoIterator<Item = IndexDeclaration>) -> Result<Self> {
        for declaration in declarations {
            IndexDeclaration::validate_name(&declaration.name)?;
            let key = (declaration.table.clone(), declaration.name.clone());
            if self.index_declarations.insert(key, declaration).is_some() {
                return Err(invalid("A schema page declares one index name twice on the same table"));
            }
        }
        Ok(self)
    }
    /// This registry with its allocator at least at `next_oid`, the high-water mark a schema page recorded.
    pub fn with_next_oid(mut self, next_oid: u32) -> Self {
        self.next_oid = self.next_oid.max(next_oid);
        self
    }
    /// This registry holding the definitions a schema page recorded.
    pub fn with_definitions(mut self, definitions: impl IntoIterator<Item = (DefinitionKey, HeldDefinition)>) -> Result<Self> {
        for (key, held) in definitions {
            match registry_step::recorded_id_gate(held.ordinal, self.next_oid()?, self.definitions.contains_key(&key)) {
                RecordedIdGate::NotBelowHighWater => return Err(invalid("A definition ordinal is not below the oid allocator's high-water mark")),
                RecordedIdGate::Duplicate => return Err(invalid("A definition is recorded twice")),
                RecordedIdGate::Accept => self.hold_definition(key, held)?,
            }
        }
        Ok(self)
    }

    pub fn definitions(&self) -> impl Iterator<Item = (&DefinitionKey, &HeldDefinition)> { self.definitions.iter() }

    /// The ordinal the definition version `key` was given, if a write putting its row was applied and it is not pruned.
    pub fn definition_ordinal(&self, key: &DefinitionKey) -> Option<u32> { self.definitions.get(key).map(|held| held.ordinal) }

    /// The definition an ordinal was given to, for display.
    #[cfg(any(test, feature = "test-support"))]
    pub fn definition_of(&self, ordinal: u32) -> Option<&DefinitionKey> {
        match self.ids.get(&ordinal) { Some(IdHolder::Definition(key)) => Some(key), _ => None }
    }

    fn hold_definition(&mut self, key: DefinitionKey, held: HeldDefinition) -> Result<()> {
        if !self.definition_takes(&key, held.ordinal)? { return Ok(()); }
        self.ids.insert(held.ordinal, IdHolder::Definition(key.clone()));
        self.definitions.insert(key, held);
        Ok(())
    }

    /// This registry after `events`, in the order given, the order a staged write holds its rows, so every node
    /// applying the write in commit order folds the same registry.
    /// A put of a version it holds no ordinal for gives one from the oid allocator.
    /// An onward event on a row ends, at its system time, every version that row put before, other than the one it puts.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_definition_events<'a>(&self, events: impl IntoIterator<Item = &'a DefinitionEvent>) -> Result<Self> {
        let mut next = self.clone();
        for event in events {
            next.apply_definition_event(event)?;
        }
        Ok(next)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn apply_definition_event(&mut self, event: &DefinitionEvent) -> Result<()> {
        let (scope, row, at, onward, put) = match event {
            DefinitionEvent::Put { key, row, at, onward } => (&key.scope, row, *at, *onward, Some(key)),
            DefinitionEvent::End { scope, row, at, onward } => (scope, row, *at, *onward, None),
        };
        for (key, held) in self.definitions.iter_mut() {
            if registry_step::definition_end_applies(onward, key.scope == *scope, held.row == *row, held.ended.is_some(), put == Some(key)) {
                held.ended = Some(at);
            }
        }
        if let Some(key) = put && !self.definitions.contains_key(key) {
            let ordinal = self.next_oid()?;
            self.next_oid = oid_after(ordinal)?;
            self.hold_definition(key.clone(), HeldDefinition { ordinal, row: row.clone(), ended: None })?;
        }
        Ok(())
    }

    /// This registry without the definition versions ended strictly before `floor`, the history floor, or `None` where it
    /// holds none: no read is served below the floor, so none resolves them, and every replica folding the same log
    /// to the same floor prunes the same ones.
    /// Their ordinals stay below the allocator's high-water mark, so none is given again.
    pub fn without_definitions_ended_before(&self, floor: rtdb_value::timestamp::Timestamp) -> Option<Self> {
        let ended: Vec<DefinitionKey> = self.definitions.iter()
            .filter(|(_, held)| held.ended.is_some_and(|ended| ended < floor)).map(|(key, _)| key.clone()).collect();
        if ended.is_empty() { return None; }
        let mut next = self.clone();
        for key in ended {
            if let Some(held) = next.definitions.remove(&key) { next.ids.remove(&held.ordinal); }
        }
        Some(next)
    }

    /// The id that the allocator gives next: above every id this registry ever gave, held or renewed away.
    pub fn next_oid(&self) -> Result<u32> {
        id_rule::next_id(FIRST_TABLE_OID, self.next_oid, self.ids.get_max().map(|(id, _)| *id)).ok_or_else(ids_exhausted)
    }
    /// This registry with each of `tables` it holds given a fresh oid, as a table redeclared after its drop takes:
    /// what named the dropped table by its oid then names no table, so it fails closed rather than reach the new one.
    pub fn with_renewed_oids<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Result<Self> {
        let mut renewed: Vec<_> = tables.into_iter().filter(|table| self.entries.contains_key(*table))
            .collect::<BTreeSet<_>>().into_iter().map(|table| (table.schema_and_table(), table.clone())).collect();
        if renewed.is_empty() { return Ok(self.clone()); }
        sort_relation_names(&mut renewed);
        let mut next = self.clone();
        for (_, table) in renewed {
            let oid = next.next_oid()?;
            let mut entry = next.require_entry(&table)?.clone();
            entry.oid = oid;
            next.hold_entry(entry)?;
            next.next_oid = oid_after(oid)?;
        }
        Ok(next)
    }
    /// What `allocated` gave that this registry lacks. Refuses an id that another holds here, an older oid of a table, a
    /// second id of a schema or a definition, and a definition that another row put.
    fn lacks_of<'a>(&self, allocated: &'a TableCatalog) -> Result<Allocated<'a>> {
        let mut lacks = Allocated { next_oid: registry_step::next_oid_advance(self.next_oid, allocated.next_oid), ..Allocated::default() };
        for entry in allocated.entries.values() {
            if self.table_takes(entry)? { lacks.entries.push(entry); }
        }
        for (schema, oid) in &allocated.schemas {
            if self.schema_takes(schema, *oid)? { lacks.schemas.push((schema.as_str(), *oid)); }
        }
        self.collect_lacked_definitions(allocated, &mut lacks)?;
        lacks.placements.extend(allocated.placements.iter()
            .filter(|(table, class)| registry_step::placement_lacks(class.is_home(), self.placements.get(*table) == Some(*class))));
        Ok(lacks)
    }

    fn collect_lacked_definitions<'a>(&self, allocated: &'a TableCatalog, lacks: &mut Allocated<'a>) -> Result<()> {
        for (key, held) in &allocated.definitions {
            let takes = self.definition_takes(key, held.ordinal)?;
            let mine = self.definitions.get(key);
            match registry_step::definition_lacks_step(
                takes, mine.is_some(), mine.is_some_and(|m| m.row == held.row),
                mine.is_some_and(|m| m.ended.is_some()), held.ended.is_some(),
            ) {
                DefLacksStep::TakeDefinition => lacks.definitions.push((key, held)),
                DefLacksStep::RowConflict => return Err(invalid("A definition version would be put by a second row")),
                DefLacksStep::RecordEnd => { if let Some(ended) = held.ended { lacks.ended.push((key, ended)); } }
                DefLacksStep::Skip => {}
            }
        }
        Ok(())
    }

    fn taking(&self, lacks: Allocated<'_>) -> Result<Self> {
        let mut next = self.clone();
        for entry in lacks.entries { next.hold_entry(entry.clone())?; }
        for (schema, oid) in lacks.schemas { next.hold_schema(schema, oid)?; }
        for (key, held) in lacks.definitions { next.hold_definition(key.clone(), held.clone())?; }
        for (key, ended) in lacks.ended {
            if let Some(mine) = next.definitions.get_mut(key) { mine.ended = Some(ended); }
        }
        for (table, class) in lacks.placements { next.hold_placement(table, class)?; }
        if let Some(next_oid) = lacks.next_oid { next.next_oid = next_oid; }
        Ok(next)
    }

    /// This registry with every entry of `allocated` it lacks, or holds under an older oid, taken from it: the oids
    /// the transactions staged since this registry's catalog was folded allocated, which the catalog adopts before
    /// it folds a `Publish`.
    /// `allocated` descends from this registry, so an id it holds was never given to another holder here.
    pub fn with_allocations_of(&self, allocated: &TableCatalog) -> Result<Self> {
        self.taking(self.lacks_of(allocated)?)
    }

    /// This registry with what [`Self::with_allocations_of`] takes from `allocated` and with its staged index declarations,
    /// or `None` where neither changes it.
    pub fn adopt_allocations_and_indexes_if_changed(&self, allocated: &TableCatalog) -> Result<Option<Self>> {
        let lacks = self.lacks_of(allocated)?;
        if !registry_step::allocations_changed(lacks.is_empty(), self.index_declarations == allocated.index_declarations) { return Ok(None); }
        Ok(Some(self.taking(lacks)?.with_index_declarations_at_staged_cut(allocated)))
    }

    /// Installs the declaration set folded at the staged cut, including drops.
    pub fn with_index_declarations_at_staged_cut(mut self, staged: &TableCatalog) -> Self {
        self.index_declarations.clone_from(&staged.index_declarations);
        self
    }

    /// This registry with the statistics `folded` holds for its tables: the registry a cut froze, carrying what the
    /// cut's own publications folded since, and no table registered after the cut.
    pub fn with_statistics_of(&self, folded: &TableCatalog) -> Self {
        let mut next = self.clone();
        next.tables = folded.tables.iter().filter(|(table, _)| self.entries.contains_key(*table))
            .map(|(table, meta)| (table.clone(), meta.clone())).collect();
        next
    }
    pub fn tables(&self) -> &BTreeMap<TableRef, TableMeta> { &self.tables }
    pub fn entries(&self) -> impl Iterator<Item = &TableEntry> { self.entries.values() }
    pub fn entry(&self, table: &TableRef) -> Option<&TableEntry> { self.entries.get(table) }
    /// `table`'s entry, which a record naming the table by its oid needs.
    pub fn require_entry(&self, table: &TableRef) -> Result<&TableEntry> {
        self.entries.get(table).ok_or_else(|| invalid(format!("Table {table} has no oid")))
    }
    pub fn table_of(&self, oid: u32) -> Option<&TableRef> {
        match self.ids.get(&oid) { Some(IdHolder::Table(table)) => Some(table), _ => None }
    }
    pub fn metadata(&self, table: &TableRef) -> Option<&TableMeta> { self.tables.get(table) }
    pub fn contributed_type(&self, table: &TableRef, name: &str) -> LogicalType {
        self.tables.get(table).map_or(LogicalType::Nothing, |meta| meta.contributed_type(name))
    }
    pub fn with_entries_for(&self, tables: impl IntoIterator<Item = TableRef>) -> Result<Self> {
        let mut fresh: Vec<_> = tables.into_iter().filter(|table| !self.entries.contains_key(table))
            .collect::<BTreeSet<_>>().into_iter().map(|table| (table.schema_and_table(), table)).collect();
        if fresh.is_empty() { return Ok(self.clone()); }
        // `from_schema` refuses these at install, so the registry never gives one an oid.
        if let Some((_, unsupported)) = fresh.iter().find(|(_, table)| TableRef::retired_owned_schema(&table.schema)) {
            return Err(invalid(format!("Retired owned relation {unsupported} cannot be registered")));
        }
        sort_relation_names(&mut fresh);
        let mut next = self.clone();
        let mut oid = self.next_oid()?;
        for (_, table) in &fresh {
            if next.schema_oid(&table.schema).is_none() {
                next.hold_schema(&table.schema, oid)?;
                oid = oid_after(oid)?;
            }
            next.hold_entry(TableEntry::new(oid, table.clone())?)?;
            oid = oid_after(oid)?;
        }
        next.next_oid = oid;
        Ok(next)
    }
    /// This registry with `table`'s column sketches dropped, as an erase leaves it: a register may hold an erased
    /// value's hash, and a sketch cannot take one out. Its row count and column types, which no value derives, stay.
    pub fn without_sketches(&self, table: &TableRef) -> Self {
        let mut next = self.clone();
        if let Some(meta) = next.tables.get_mut(table) {
            meta.hlls.clear();
            meta.sketched = meta.sketched.cleared();
        }
        next
    }
    /// Sets `table`'s column sketches to `hlls`, counting no change: what a replica reads from a sketch page it
    /// installs or adopts, or the none it holds of a page it cannot read.
    pub fn set_hlls(&mut self, table: &TableRef, hlls: BTreeMap<String, Vec<u8>>) {
        if let Some(meta) = self.tables.get_mut(table) { meta.hlls = hlls; }
    }
    /// This registry counting a change of `table`'s column sketches: a flush tail whose rows the table's sketches took in.
    pub fn with_sketches_changed(&self, table: &TableRef) -> Self {
        let mut next = self.clone();
        if let Some(meta) = next.tables.get_mut(table) { meta.sketched = meta.sketched.changed(); }
        next
    }
    /// This registry after a `SketchesDropped` at `at` that names `table` through `through`: its column sketches
    /// dropped, and the drop recorded. A table the registry holds no statistics for has no sketch to drop.
    pub fn with_sketches_dropped(&self, table: &TableRef, at: rtdb_storage_encoding::coord::Version, through: rtdb_value::timestamp::Timestamp) -> Self {
        let mut next = self.clone();
        if let Some(meta) = next.tables.get_mut(table) {
            meta.hlls.clear();
            meta.sketched = meta.sketched.cleared();
            let covered = sketch_drop::covered_through(meta.sketches_dropped.map(|last| last.through.0), through.0);
            meta.sketches_dropped = Some(SketchDrop { at, through: rtdb_value::timestamp::Timestamp(covered) });
        }
        next
    }
    /// The tables whose sketches a writer drops before it publishes a root: each holding statistics that an erase in
    /// another database of the lineage issued names after the table's last drop, with that erase's time.
    /// A table's sketches go whether or not this registry still holds any, since another replica may hold them.
    pub fn sketch_drops(&self, inherited_erase: impl Fn(&TableRef) -> Option<rtdb_value::timestamp::Timestamp>) -> Vec<rtdb_format::catalog::entry::DroppedSketches> {
        self.entries.values().filter_map(|entry| {
            let meta = self.tables.get(&entry.table)?;
            let t_e = inherited_erase(&entry.table)?;
            meta.sketches_predate(t_e)
                .then_some(rtdb_format::catalog::entry::DroppedSketches { oid: entry.oid, through: t_e.0 })
        }).collect()
    }
    /// The tables whose sketches may hold a value of a row with a unit that no ledger entry names, for an erase admitted at
    /// `t_e`. A table outside the unit index has such rows from an earlier build. Any other table with units has them where the
    /// restore marked at `undone` undid a version, since an erase names only the versions that stand, and where an `earlier`
    /// table of its name left rows, since an erase before this one may have taken their postings and not named them.
    pub fn unnamed_sketches<'a>(
        &'a self, t_e: rtdb_value::timestamp::Timestamp, undone: Option<rtdb_storage_encoding::coord::Version>, earlier: impl Fn(&TableRef) -> bool + 'a,
    ) -> impl Iterator<Item = &'a TableEntry> + 'a {
        self.entries.values().filter(move |entry| self.tables.get(&entry.table).is_some_and(|meta| {
            registry_step::unnamed_sketch_needs_drop(
                untyped_may_write(&entry.table),
                meta.column_types.contains_key(UNITS),
                is_units(&entry.table),
                survives_restore(&entry.table),
                meta.sketches_predate(t_e),
                meta.sketches_hold_undone(undone),
                earlier(&entry.table),
            )
        }))
    }
    /// This registry with `sketches` joined into `table`'s column sketches: what a rewrite that absorbed an erase restores
    /// of those the erase dropped, from files that no longer hold the erased rows.
    pub fn with_sketches_joined(&self, table: &TableRef, sketches: &BTreeMap<String, Vec<u8>>) -> Result<Self> {
        let mut next = self.clone();
        if let Some(meta) = next.tables.get_mut(table) && !sketches.is_empty() {
            meta.sketched = meta.sketched.changed();
            for (name, sketch) in sketches {
                let joined = match meta.hlls.get(name) {
                    Some(previous) => rtdb_storage_encoding::hll::combine_hll_registers(previous, sketch)?,
                    None => sketch.clone(),
                };
                meta.hlls.insert(name.clone(), joined);
            }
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
            .with_seeded_table(TableRef::new("rtdb", "batches"), ["_id", "pos", "t", "labels"].map(str::to_owned))?
            .with_seeded_table(TableRef::new("rtdb", "receipts"), ["_id"].map(str::to_owned))
    }
    /// Fold schema-only writes whose flush has no table file to publish.
    pub fn with_declarations<'a>(
        &self, declarations: impl IntoIterator<Item = (&'a TableRef, &'a StructFields<LogicalType>)>,
    ) -> Result<Self> {
        let mut next = self.clone();
        for (table, declarations) in declarations {
            if !next.entries.contains_key(table) {
                return Err(invalid(format!("A flushed declaration names an unregistered table {table}")));
            }
            let metadata = next.tables.entry(table.clone()).or_default();
            add_declarations(&mut metadata.declared_columns, declarations);
            metadata.column_types = declare_column_types(&metadata.column_types, declarations);
        }
        Ok(next)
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

/// The schemas that every database has, by name.
pub fn built_in_schema(name: &str) -> Option<BuiltInSchema> {
    match name {
        "pg_catalog" => Some(BuiltInSchema::PgCatalog),
        "public" => Some(BuiltInSchema::Public),
        "information_schema" => Some(BuiltInSchema::InformationSchema),
        "xt" => Some(BuiltInSchema::Xt),
        "rtdb" => Some(BuiltInSchema::Rtdb),
        _ => None,
    }
}

fn oid_after(oid: u32) -> Result<u32> { rtdb_storage_encoding::counter::next_u32(oid, ids_exhausted) }

fn ids_exhausted() -> Anomaly { invalid("Table OID space exhausted") }

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_TABLE_CATALOG, message.to_string()) }

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_storage_encoding::{id::Iid, coord::Version};
    use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};

    use super::*;
    use rtdb_fold_core::erasure::{LineageErasures, ErasedSubjects};

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    fn inherited(t_e: i64) -> LineageErasures {
        let mut ledger = LineageErasures::default();
        ledger.add(&ErasedSubjects { t_e: Timestamp(t_e), version: 0, tables: BTreeMap::from([(docs(), BTreeMap::from([(Iid([1; 16]), u64::MAX)]))]), versions: BTreeMap::new() });
        let mut erased = LineageErasures::default();
        erased.extend_inherited(&ledger);
        erased
    }

    fn key(id: &str, version: i64) -> DefinitionKey { DefinitionKey { scope: "xt".into(), id: id.into(), version } }
    fn row(id: &str) -> DefinitionRow {
        let mut iid = [0; 16];
        iid[..id.len()].copy_from_slice(id.as_bytes());
        DefinitionRow { relation: "search_indexes".into(), iid: Iid(iid) }
    }
    fn put(id: &str, version: i64, at: i64) -> DefinitionEvent {
        DefinitionEvent::Put { key: key(id, version), row: row(id), at: Timestamp(at), onward: true }
    }
    fn ended(registry: &TableCatalog, id: &str, version: i64) -> Option<Timestamp> {
        registry.definitions().find(|(held, _)| **held == key(id, version)).unwrap().1.ended
    }

    #[test]
    fn definition_of_answers_through_its_ordinal_index_as_a_scan_of_the_definitions_would() {
        let registry = TableCatalog::default().with_entries_for([docs()]).unwrap()
            .with_definition_events(&[put("body", 1, 1), put("title", 2, 2), put("body", 3, 3)]).unwrap()
            .with_entries_for([TableRef::new("public", "later")]).unwrap()
            .with_definition_events(&[put("tags", 5, 5)]).unwrap()
            .without_definitions_ended_before(Timestamp(4)).unwrap();
        let restored = TableCatalog::from_schema(registry.entries().cloned(), BTreeMap::new()).unwrap()
            .with_next_oid(registry.next_oid().unwrap())
            .with_definitions(registry.definitions().map(|(key, held)| (key.clone(), held.clone()))).unwrap();
        let scan = |ordinal: u32| registry.definitions().find(|(_, held)| held.ordinal == ordinal).map(|(key, _)| key.clone());
        for ordinal in 0..registry.next_oid().unwrap() + 2 {
            assert_eq!(registry.definition_of(ordinal).cloned(), scan(ordinal), "ordinal {ordinal}");
            assert_eq!(restored.definition_of(ordinal).cloned(), scan(ordinal), "ordinal {ordinal} after a schema page restore");
        }
        assert_eq!(registry.definitions().count(), 3, "the superseded version is pruned, and the index with it");
    }

    #[test]
    fn a_definition_ending_at_the_time_floor_stays_until_the_floor_passes_it() {
        let registry = TableCatalog::default()
            .with_definition_events(&[put("body", 1, 10), put("title", 2, 20)]).unwrap()
            .with_definition_events(&[put("body", 3, 30)]).unwrap();
        let first = registry.definition_ordinal(&key("body", 1)).unwrap();
        assert_eq!(ended(&registry, "body", 1), Some(Timestamp(30)),
            "a later onward put on the row ends the version it held");
        assert!(registry.without_definitions_ended_before(Timestamp(29)).is_none(), "a read at 29 still resolves it");
        assert!(registry.without_definitions_ended_before(Timestamp(30)).is_none());
        let pruned = registry.without_definitions_ended_before(Timestamp(31)).unwrap();
        assert_eq!(pruned.definition_ordinal(&key("body", 1)), None);
        assert_eq!(pruned.definition_of(first), None);
        assert!(pruned.definition_ordinal(&key("title", 2)).is_some() && pruned.definition_ordinal(&key("body", 3)).is_some());
        let later = pruned.with_definition_events(&[put("other", 4, 40)]).unwrap();
        assert!(later.definition_ordinal(&key("other", 4)).unwrap() > registry.definition_ordinal(&key("body", 3)).unwrap(),
            "the pruned ordinal is not given again");

        let deleted = pruned.with_definition_events(&[DefinitionEvent::End { scope: "xt".into(), row: row("title"), at: Timestamp(50), onward: true }])
            .unwrap();
        assert!(deleted.without_definitions_ended_before(Timestamp(49)).is_none());
        assert!(deleted.without_definitions_ended_before(Timestamp(50)).is_none());
        assert_eq!(deleted.without_definitions_ended_before(Timestamp(51)).unwrap().definition_ordinal(&key("title", 2)), None,
            "a deleted definition is pruned once the floor passes its delete");
        let bounded = pruned.with_definition_events(&[DefinitionEvent::End { scope: "xt".into(), row: row("title"), at: Timestamp(50), onward: false }])
            .unwrap();
        assert!(bounded.without_definitions_ended_before(Timestamp(i64::MAX - 1)).is_none(), "an event leaving earlier valid time ends nothing");
    }

    #[test]
    fn adopting_allocations_keeps_an_end_either_registry_folded() {
        let base = TableCatalog::default().with_definition_events(&[put("body", 1, 10)]).unwrap();
        let superseded = base.with_definition_events(&[put("body", 2, 20)]).unwrap();
        let adopted = superseded.with_allocations_of(&base).unwrap();
        assert_eq!(ended(&adopted, "body", 1), Some(Timestamp(20)),
            "an older registry does not reopen an ended version");
        assert_eq!(base.with_allocations_of(&superseded).unwrap(), superseded);
    }

    #[test]
    fn a_schema_takes_its_id_with_its_first_table_and_no_other_object_ever_has_it() {
        let table = |schema: &str, name: &str| TableRef::new(schema, name);
        let base = TableCatalog::default().with_system_tables().unwrap();
        assert_eq!(base.allocated_schemas().count(), 0, "a built-in schema takes nothing from the allocator");
        let first = base.with_entries_for([table("app", "a"), table("app", "b"), table("public", "c")]).unwrap();
        let app = first.schema_oid("app").unwrap();
        let second = first.with_renewed_oids([&table("app", "a")]).unwrap().with_entries_for([table("app", "d"), table("shop", "a")]).unwrap();
        assert_eq!(second.schema_oid("app"), Some(app), "a drop of its table leaves the schema its id");
        let shop = second.schema_oid("shop").unwrap();
        assert!(shop > app && shop < second.next_oid().unwrap());
        assert!(second.entries().all(|entry| entry.oid != app && entry.oid != shop));
        assert_eq!(second.without_row_statistics().schema_oid("app"), Some(app));
        assert_eq!(first.with_allocations_of(&second).unwrap().schema_oid("shop"), Some(shop));

        let page = |schemas: Vec<(String, u32)>| TableCatalog::from_schema(second.entries().cloned(), BTreeMap::new()).unwrap()
            .with_next_oid(second.next_oid().unwrap()).with_recorded_schemas(schemas);
        let recorded: Vec<_> = second.allocated_schemas().map(|(schema, oid)| (schema.clone(), oid)).collect();
        assert_eq!(page(recorded).unwrap().schema_oid("shop"), Some(shop));
        for refused in [
            vec![("app".to_owned(), app)],
            vec![("app".to_owned(), app), ("shop".to_owned(), app)],
            vec![("app".to_owned(), app), ("shop".to_owned(), second.next_oid().unwrap())],
            vec![("app".to_owned(), app), ("shop".to_owned(), 2_200)],
        ] {
            assert!(page(refused).is_err());
        }
    }

    #[test]
    fn no_id_goes_to_a_second_holder_of_another_kind_and_a_schema_keeps_its_own() {
        let table = TableRef::new("app", "a");
        let held = TableCatalog::default().with_entries_for([table.clone()]).unwrap().with_definition_events(&[put("body", 1, 1)]).unwrap();
        let (app, ordinal) = (held.schema_oid("app").unwrap(), held.definition_ordinal(&key("body", 1)).unwrap());
        let definition = held.definitions().next().map(|(key, held)| (key.clone(), held.clone())).unwrap();
        for taken in [app, ordinal] {
            let mut other = held.clone();
            assert!(other.hold_entry(TableEntry::new(taken, docs()).unwrap()).is_err());
        }
        let mut second = TableCatalog::default().with_next_oid(ordinal + 1);
        second.hold_entry(TableEntry::new(ordinal, docs()).unwrap()).unwrap();
        assert!(second.with_definitions([definition]).is_err(), "a table holds the ordinal");

        // Another history of the same schema: the ids differ, and neither adoption passes over it.
        let elsewhere = TableCatalog::default().with_entries_for([docs(), table]).unwrap();
        let mut schema_only = TableCatalog::default().with_next_oid(held.next_oid().unwrap());
        schema_only.hold_schema("app", elsewhere.schema_oid("app").unwrap() + 40).unwrap();
        assert!(held.with_allocations_of(&schema_only).is_err());
        assert!(held.adopt_allocations_and_indexes_if_changed(&schema_only).is_err());
        assert!(held.adopt_allocations_and_indexes_if_changed(&held).unwrap().is_none(), "nothing is lacking");
    }

    #[test]
    fn the_oid_index_tracks_renewals_allocations_and_schema_install() {
        let table = docs();
        let initial = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let old = initial.entry(&table).unwrap().oid;
        let renewed = initial.with_renewed_oids([&table]).unwrap();
        let new = renewed.entry(&table).unwrap().oid;
        let adopted = initial.with_allocations_of(&renewed).unwrap();
        let installed = TableCatalog::from_schema(adopted.entries().cloned(), BTreeMap::new()).unwrap();

        assert_eq!(initial.table_of(old), Some(&table));
        for registry in [&renewed, &adopted, &installed] {
            assert_eq!(registry.table_of(old), None);
            assert_eq!(registry.table_of(new), Some(&table));
        }
        let duplicate = TableEntry::new(new, TableRef::new("public", "other")).unwrap();
        assert!(TableCatalog::from_schema(adopted.entries().cloned().chain([duplicate]), BTreeMap::new()).is_err());
    }

    #[test]
    fn a_table_is_dropped_once_for_each_newer_inherited_erase_whatever_sketches_it_still_holds() {
        let counted = TableMeta { row_count: 2, hlls: BTreeMap::from([("text".to_owned(), vec![1, 2])]), ..TableMeta::default() };
        let registry = TableCatalog::default().fold(&BTreeMap::from([(docs(), counted)])).unwrap();
        let oid = registry.entry(&docs()).unwrap().oid;
        let drops = |registry: &TableCatalog, t_e| {
            let erased = inherited(t_e);
            registry.sketch_drops(|table| erased.inherited_t_e(table))
        };
        assert_eq!(drops(&registry, 10), vec![rtdb_format::catalog::entry::DroppedSketches { oid, through: 10 }]);

        let dropped = registry.with_sketches_dropped(&docs(), Version(7), Timestamp(10));
        let meta = dropped.metadata(&docs()).unwrap();
        assert!(meta.hlls.is_empty());
        assert_eq!(meta.row_count, 2, "no value derives a row count");
        assert_eq!(meta.sketches_dropped, Some(SketchDrop { at: Version(7), through: Timestamp(10) }));
        assert!(drops(&dropped, 10).is_empty(), "a drop covers the erase it names");
        assert_eq!(drops(&dropped, 11).len(), 1, "a newer erase is dropped again");
    }

    #[test]
    fn the_sketches_of_rows_that_no_entry_names_go_once_for_each_erase_or_restore() {
        let counted = |unit: bool| TableMeta {
            row_count: 2, hlls: BTreeMap::from([("text".to_owned(), vec![1, 2])]),
            column_types: if unit { StructFields::from([(UNITS.to_owned(), LogicalType::Null)]) } else { StructFields::default() },
            ..TableMeta::default()
        };
        let (plain, typed, posted) = (TableRef::new("public", "plain"), TableRef::new("app", "docs"), TableRef::new("app", "docs$units"));
        let registry = TableCatalog::default().fold(&BTreeMap::from([
            (docs(), counted(true)), (plain, counted(false)), (typed.clone(), counted(true)), (posted.clone(), counted(false)),
        ])).unwrap();
        let named = |registry: &TableCatalog, t_e, undone: Option<u64>| -> BTreeSet<TableRef> {
            registry.unnamed_sketches(Timestamp(t_e), undone.map(Version), |_| false).map(|entry| entry.table.clone()).collect()
        };
        assert_eq!(named(&registry, 10, None), [docs()].into());
        assert_eq!(named(&registry, 10, Some(5)), [docs(), typed.clone(), posted.clone()].into());

        let dropped = [docs(), typed.clone(), posted.clone()].iter()
            .fold(registry, |registry, table| registry.with_sketches_dropped(table, Version(7), Timestamp(10)));
        assert!(named(&dropped, 10, Some(5)).is_empty());
        assert_eq!(named(&dropped, 11, Some(5)), [docs()].into(), "the next erase can be of a unit that the last one left");
        assert_eq!(named(&dropped, 10, Some(8)), [typed.clone(), posted].into(), "a later restore can undo a version sketched since");
        let redefined = |t_e| -> BTreeSet<TableRef> {
            dropped.unnamed_sketches(Timestamp(t_e), None, |table| *table == typed).map(|entry| entry.table.clone()).collect()
        };
        assert!(redefined(10).is_empty());
        assert_eq!(redefined(11), [docs(), typed.clone()].into(), "the last drop covers no unit that a later erase closes");
    }

    #[test]
    fn every_event_that_may_change_a_sketch_counts_one_change_and_a_clear_is_seen_from_any_earlier_generation() {
        let counted = TableMeta { row_count: 2, hlls: BTreeMap::from([("text".to_owned(), vec![1, 2])]), ..TableMeta::default() };
        let registry = TableCatalog::default().fold(&BTreeMap::from([(docs(), counted)])).unwrap();
        let generation = |registry: &TableCatalog| registry.metadata(&docs()).unwrap().sketched;
        let before = generation(&registry);

        let changed = registry.with_sketches_changed(&docs());
        assert_eq!(generation(&changed).changes, before.changes + 1);
        assert!(!generation(&changed).cleared_since(before));
        assert_eq!(generation(&registry.with_sketches_joined(&docs(), &BTreeMap::new()).unwrap()), before,
            "joining no sketch changes none");

        let cleared = changed.without_sketches(&docs()).with_sketches_changed(&docs());
        assert!(generation(&cleared).cleared_since(before), "a clear followed by a change is still seen as a clear");
        assert!(generation(&cleared).cleared_since(generation(&changed)));
        assert!(!generation(&cleared).cleared_since(generation(&cleared)));
    }

    #[test]
    fn adopting_allocations_keeps_declarations_until_an_explicit_staged_cut() {
        let initial = IndexDeclaration {
            table: docs(),
            name: "docs_body".into(),
            kind: rtdb_schema_vocab::index_declaration::KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 5,
            spec: vec![],
        };
        let latest = IndexDeclaration { generation: 9, spec: vec![1], ..initial.clone() };
        let old = TableCatalog::default().with_index_declaration(initial).unwrap();
        let current = old.with_index_declaration(latest.clone()).unwrap();
        let dropped = current.without_index_declaration(&docs(), "docs_body");

        let allocated = current.with_allocations_of(&old).unwrap();
        assert_eq!(allocated.index_declaration(&docs(), "docs_body"), Some(&latest));
        assert_eq!(allocated.with_index_declarations_at_staged_cut(&dropped), dropped);
        assert_eq!(dropped.with_allocations_of(&old).unwrap(), dropped);
    }

    #[test]
    fn table_catalog_holds_one_index_declaration_per_table_and_name() {
        let first = IndexDeclaration {
            table: docs(),
            name: "docs_body".into(),
            kind: rtdb_schema_vocab::index_declaration::KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 5,
            spec: vec![1, 2],
        };
        let replacement = IndexDeclaration { generation: 9, spec: vec![3, 4], ..first.clone() };
        let registry = TableCatalog::default()
            .with_index_declaration(first).unwrap()
            .with_index_declaration(replacement.clone()).unwrap();
        assert_eq!(registry.index_declaration(&docs(), "docs_body"), Some(&replacement));
        assert_eq!(registry.table_index_declarations(&docs()).count(), 1);
        let dropped = registry.without_index_declaration(&docs(), "docs_body");
        assert!(dropped.index_declaration(&docs(), "docs_body").is_none());
    }
}

/// The table registry lookup used to address folded rows.
pub trait TableOids {
    fn oid(&self, table: &rtdb_storage_encoding::id::TableRef) -> Option<u32>;
    fn table_of(&self, oid: u32) -> Option<&rtdb_storage_encoding::id::TableRef>;
}

impl TableOids for TableCatalog {
    fn oid(&self, table: &TableRef) -> Option<u32> { self.entry(table).map(|entry| entry.oid) }

    fn table_of(&self, oid: u32) -> Option<&TableRef> { self.table_of(oid) }
}
