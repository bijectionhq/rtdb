//! The columns and the backfills of the typed tables, as a SQL or XTQL read of one cut shows them.
//!
//! A definition is a row of [`crate::typed_definition::definitions`], so the definition in force at a cut is the newest
//! version of its row at that cut. The decoded history stays with the head's definition lines: each new definition starts
//! another one, and a commit that defines no table keeps it.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod visibility;

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, OnceLock}};

use rtdb_format::event::{StoredEvent, StoredOperation, written_basis};
use rtdb_schema_vocab::{SystemColumn, relation_types::Backfill};
use rtdb_typed_model::client_write::{gate::Owner, owner};
use rtdb_schema::model::{ColumnType, Defined, EXPIRES, KEY_PREFIX, TableName, UNITS};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::coord::{TimedCut, Version};
use {rtdb_value::{
    error::Result,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::TableRef,
    logical::LogicalType,
    ordered::StructFields,
    value::Value,
}};

use crate::{
    HeadState, erasure::masked_stored_event, meta::{Defined as AppliedDefinition, Map}, persisted::{ReadKey, read_with_limit}, read::{AdmittedCut, Read},
    snapshot::Snapshot, typed_cell::{stored, stored_type}, typed_definition::{decode_definition, definitions},
};

/// The memory that one read of the definitions may hold.
const DEFINITION_BYTES: u64 = 64 << 20;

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

/// Whether a definition of `table` may be stored in `snapshot`.
pub fn may_define(snapshot: &Snapshot, table: &TableRef) -> bool {
    visibility::can_define(TableName::new(&table.schema, &table.table).is_some(), snapshot.contains_table(&definitions()))
}

#[derive(Debug)]
struct DefinedVersion {
    version: Version,
    system_from: Timestamp,
    /// Absent where this version ends the definition.
    definition: Option<StructFields<Value>>,
    generation: u64,
    columns: OnceLock<Arc<DefinedColumns>>,
}

/// Each typed table's definitions through one version, newest first.
#[derive(Debug)]
struct DefinitionHistory {
    through: Version,
    tables: BTreeMap<TableRef, Vec<DefinedVersion>>,
}

/// The definition history read last under one line of definitions.
#[derive(Clone, Debug, Default)]
pub(crate) struct DefinitionMemo(Arc<parking_lot::Mutex<Option<Arc<DefinitionHistory>>>>);

impl DefinitionMemo {
    fn reaching(&self, version: Version) -> Option<Arc<DefinitionHistory>> {
        self.0.lock().as_ref().filter(|held| visibility::covers(held.through.0, version.0)).cloned()
    }

    fn keep(&self, read: &Arc<DefinitionHistory>) {
        let mut held = self.0.lock();
        if visibility::replace_history(held.as_ref().map(|held| held.through.0), read.through.0) {
            *held = Some(Arc::clone(read));
        }
    }
}

/// The definitions at one read's cut.
#[derive(Clone, Debug)]
pub struct ReadDefinitions {
    history: Arc<DefinitionHistory>,
    through: Version,
    /// Every definition of each table that the head has applied, oldest first.
    applied: Map<TableRef, Arc<Vec<AppliedDefinition>>>,
}

impl ReadDefinitions {
    fn over(head: &HeadState, history: Arc<DefinitionHistory>, through: Version) -> Self {
        Self { history, through, applied: head.meta.definitions().tables.clone() }
    }

    /// Every definition that `head` has applied.
    pub async fn through_head(head: &HeadState, storage: &Arc<BufferPool>) -> Result<Self> {
        Ok(Self::over(head, definition_history(head, storage, head.cut()).await?, head.cut().basis.version()))
    }

    /// These definitions as of an earlier version.
    pub fn at(&self, version: Version) -> Self {
        Self { through: Version(visibility::bounded(self.through.0, Some(version.0))), ..self.clone() }
    }

    /// Whether the typed table `table` has its first definition by the cut that is set by `cap`. No row of it is older than
    /// that definition. `None` for a table without a definition and for one that anybody can write.
    pub fn reaches_definition(&self, table: &TableRef, cap: Option<Timestamp>) -> Option<bool> {
        if owner(&table.schema, &table.table) != Owner::Typed { return None; }
        let first = self.applied.get(table)?.first()?.line();
        Some(visibility::reached(first.position, first.set, self.through.0, cap.map(|time| time.0)))
    }

    /// The columns of `table` under the newest definition at the cut that is set by `cap`, the time a statement lowers
    /// its read to. A table that is dropped then has the columns of its last definition, whose rows an earlier system time
    /// still shows. A rewrite takes a definition only once its successor lies below the history floor, and that floor
    /// refuses every read that would show a row by it, so what is missing here decides no value.
    pub fn of(&self, table: &TableRef, cap: Option<Timestamp>) -> Result<Arc<DefinedColumns>> {
        let mut versions = self.history.tables.get(table).into_iter().flatten()
            .filter(|defined| visibility::reached(defined.version.0, Some(defined.system_from.0), self.through.0, cap.map(|time| time.0)))
            .filter_map(|defined| Some((defined, defined.definition.as_ref()?)));
        let Some((shown, definition)) = versions.next() else { return Ok(Arc::default()) };
        if let Some(held) = shown.columns.get() { return Ok(Arc::clone(held)); }
        let mut decoded = columns(&decode_definition(definition)?, shown.generation)?;
        for (earlier, definition) in versions.filter(|(earlier, _)| visibility::prior_generation(earlier.generation, shown.generation)) {
            let retyped = retyped(&decoded.types, &decode_definition(definition)?);
            if !retyped.is_empty() { decoded.retyped.entry(earlier.generation).or_default().extend(retyped); }
        }
        Ok(Arc::clone(shown.columns.get_or_init(|| Arc::new(decoded))))
    }
}

/// A column that a definition after the table's first one added has no cell in the versions before it, and its backfill
/// stands for that cell.
fn columns(defined: &Defined, generation: u64) -> Result<DefinedColumns> {
    let units = ColumnType::List(Box::new(ColumnType::Binary));
    let mut types = StructFields::from([
        (SystemColumn::Id.name().to_owned(), stored_type(&ColumnType::Binary)),
        (KEY_PREFIX.to_owned(), stored_type(&ColumnType::Binary)), (UNITS.to_owned(), stored_type(&units)),
    ]);
    if defined.def.expires { types.insert(EXPIRES.to_owned(), stored_type(&ColumnType::Timestamp).maybe()); }
    let mut backfills = BTreeMap::new();
    for column in &defined.def.columns {
        let ty = stored_type(&column.ty);
        let supplied = column.backfill.as_ref().map(|value| (value, value.is_null()));
        let field = visibility::column(column.nullable, defined.added.get(&column.name).copied(), supplied);
        types.insert(column.name.clone(), if field.may_be_absent { ty.maybe() } else { ty });
        if let Some((added, value, required)) = field.backfill {
            backfills.insert(column.name.clone(), Backfill { value: stored(value)?, added, required });
        }
    }
    Ok(DefinedColumns { types, generation, retyped: BTreeMap::new(), backfills })
}

/// The columns of `earlier` whose stored cells have another type than `types` gives.
fn retyped(types: &StructFields<LogicalType>, earlier: &Defined) -> BTreeSet<String> {
    earlier.def.columns.iter()
        .filter(|column| history_step::retypes(types.get(&column.name).map(|ty| ty.clone().maybe() == stored_type(&column.ty).maybe())))
        .map(|column| column.name.clone()).collect()
}

async fn definition_history(head: &HeadState, storage: &Arc<BufferPool>, at: TimedCut) -> Result<Arc<DefinitionHistory>> {
    let lines = head.meta.definitions();
    let newest = Version(visibility::bounded(at.basis.version().0, lines.newest_change().map(|change| change.0)));
    if let Some(held) = lines.typed.reaching(newest) { return Ok(held); }
    let read = Arc::new(DefinitionHistory { through: at.basis.version(), tables: defined_tables(head, storage, at).await? });
    lines.typed.keep(&read);
    Ok(read)
}

/// The definitions of each typed table that a read at `at` finds in the registry.
async fn defined_tables(head: &HeadState, storage: &Arc<BufferPool>, at: TimedCut) -> Result<BTreeMap<TableRef, Vec<DefinedVersion>>> {
    let registry = definitions();
    let mut tables = BTreeMap::new();
    if head.snapshot().contains_table(&registry) {
        let keys = BTreeSet::from([ReadKey::Range { table: registry.clone(), lo: Vec::new(), hi: Vec::new() }]);
        let rows = read_with_limit(head, storage, &keys, at, DEFINITION_BYTES).await?;
        let masks = head.snapshot().lineage_erasures();
        let drops = head.meta.definitions().drops(at.basis);
        for (_, events) in rows.range(&registry, &[], &[])? {
            let mut versions: Vec<_> = events.iter()
                .filter_map(|event| masked_stored_event(masks, &registry, event.clone())).map(defined_version).collect();
            let Some(named) = versions.iter().find_map(|version| version.definition.as_ref()) else { continue };
            let table = decode_definition(named)?.def.table.table_ref();
            for version in &mut versions {
                let line = drops.get(&table).into_iter().flatten().rfind(|line| line.reached_by(version.version.0));
                version.generation = history_step::generation_after(line.map(|line| line.generation));
            }
            tables.insert(table, versions);
        }
    }
    Ok(tables)
}

/// One version of a row of the registry. Its table's drops give it a generation later.
fn defined_version(event: StoredEvent) -> DefinedVersion {
    let stamped = written_basis(&event).map(|basis| basis.version().0);
    DefinedVersion {
        version: Version(history_step::written_at(stamped, event.header().version().transaction_version().0)),
        system_from: event.system_from,
        definition: match event.operation { StoredOperation::Put(cells) => Some(cells), _ => None },
        generation: 0, columns: OnceLock::new(),
    }
}

impl AdmittedCut {
    /// The typed definitions at the admitted cut. The head's whole history is read, so that it serves every other cut too.
    pub async fn typed_definitions(&self, storage: &Arc<BufferPool>) -> Result<ReadDefinitions> {
        Ok(ReadDefinitions::through_head(self.head(), storage).await?.at(self.cut().basis.version()))
    }
}

impl Read {
    /// The typed definitions at this read's cut, or at the top of the suffix that it reads over.
    pub async fn typed_definitions(&self, storage: &Arc<BufferPool>) -> Result<ReadDefinitions> {
        let untimed = TimedCut { basis: self.cut().basis, system_time: Timestamp::MIN };
        let at = history_step::read_cut(self.snapshot().reads_past_root(), self.head().cut(), self.cut().timed(), untimed);
        let history = definition_history(self.head(), storage, at).await?;
        Ok(ReadDefinitions::over(self.head(), history, at.basis.version()))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, Value as Typed};

    use super::*;
    use crate::typed_definition::{DEFINITION_CELL, encode_definition};

    fn defined(added: u64, nullable: bool) -> Defined {
        let column = |name: &str, nullable, backfill| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable, backfill };
        let mut defined = Defined::fresh(TableDef {
            table: TableName::new("app", "t").unwrap(),
            columns: vec![column("born", true, Some(Typed::Int64(1))), column("late", nullable, Some(Typed::Int64(7))), column("bare", true, None)],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        });
        defined.added = [("late".to_owned(), added), ("bare".to_owned(), added)].into();
        defined
    }

    fn version(at: u64, defined: Option<Defined>) -> DefinedVersion {
        DefinedVersion {
            version: Version(at), system_from: Timestamp(at as i64 * 10), generation: 0, columns: OnceLock::new(),
            definition: defined.map(|defined| StructFields::from([(DEFINITION_CELL.to_owned(), encode_definition(&defined).unwrap())])),
        }
    }

    #[test]
    fn a_read_shows_the_backfills_of_the_definition_at_its_cut_and_none_before_it() {
        let table = TableRef::new("app", "t");
        let mut first = defined(0, false);
        first.added.clear();
        let history = Arc::new(DefinitionHistory { through: Version(9), tables: [(table.clone(), vec![
            version(8, None), version(6, Some(defined(5, true))), version(5, Some(defined(5, false))), version(2, Some(first)),
        ])].into() });
        let shown = |through, cap: Option<i64>| {
            let read = ReadDefinitions { history: Arc::clone(&history), through: Version(through), applied: Map::new() };
            read.of(&table, cap.map(Timestamp)).unwrap().backfills.iter()
                .map(|(name, backfill)| (name.clone(), backfill.added, backfill.required)).collect::<Vec<_>>()
        };
        let late = |required| vec![("late".to_owned(), 5, required)];
        assert_eq!(shown(1, None), []);
        assert_eq!(shown(4, None), [], "the column has no backfill before its definition");
        assert_eq!(shown(5, None), late(true));
        assert_eq!(shown(7, None), late(false));
        assert_eq!(shown(7, Some(50)), late(true), "a lowered time takes the definition of that time");
        assert_eq!(shown(7, Some(49)), []);
        assert_eq!(shown(9, None), late(false), "a dropped table has the columns of its last definition");
    }

    #[test]
    fn a_definition_names_the_columns_that_each_earlier_table_stored_with_another_type() {
        let table = TableRef::new("app", "t");
        let of_type = |ty: ColumnType| {
            let mut defined = defined(0, true);
            defined.def.columns[0].ty = ty;
            defined
        };
        let at = |at, generation, defined| DefinedVersion { generation, ..version(at, defined) };
        let history = Arc::new(DefinitionHistory { through: Version(9), tables: [(table.clone(), vec![
            at(7, 6, Some(of_type(ColumnType::Int64))), at(6, 6, None), at(5, 4, Some(of_type(ColumnType::Int64))), at(4, 4, None),
            at(2, 0, Some(of_type(ColumnType::Utf8))),
        ])].into() });
        let retyped = |through| {
            ReadDefinitions { history: Arc::clone(&history), through: Version(through), applied: Map::new() }.of(&table, None).unwrap().retyped.clone()
        };
        let born = BTreeMap::from([(0, BTreeSet::from(["born".to_owned()]))]);
        assert_eq!(retyped(7), born, "the table between them stored the same type");
        assert_eq!(retyped(5), born);
        assert_eq!(retyped(2), BTreeMap::new());
    }

    #[test]
    fn a_read_that_the_floor_admits_finds_each_definition_that_it_shows_a_row_by() {
        let table = TableRef::new("app", "t");
        let of_type = |ty: ColumnType| {
            let mut defined = defined(0, true);
            defined.def.columns[0].ty = ty;
            defined
        };
        let at = |at, generation, defined| DefinedVersion { generation, ..version(at, defined) };
        let line = || vec![
            at(8, 8, None), at(6, 5, Some(of_type(ColumnType::Int64))), at(5, 5, None),
            at(3, 0, Some(of_type(ColumnType::Utf8))), at(2, 0, Some(of_type(ColumnType::Utf8))),
        ];
        // A rewrite keeps a version while a read at the floor or later can resolve to it.
        let kept = |floor: i64| {
            let mut later = None;
            line().into_iter().filter(|version| later.replace(version.system_from).is_none_or(|ended| ended.0 >= floor)).collect::<Vec<_>>()
        };
        let read = |versions| ReadDefinitions {
            history: Arc::new(DefinitionHistory { through: Version(9), tables: [(table.clone(), versions)].into() }),
            through: Version(9), applied: Map::new(),
        };
        let (whole, dropped) = (read(line()), Timestamp(50));
        for floor in 0..=100 {
            let rewritten = read(kept(floor));
            for cap in floor.max(20)..=100 {
                let (all, left) = (whole.of(&table, Some(Timestamp(cap))).unwrap(), rewritten.of(&table, Some(Timestamp(cap))).unwrap());
                let shows_rows = cap < 50 || (60..80).contains(&cap);
                if shows_rows { assert_eq!((&left.types, left.generation), (&all.types, all.generation), "{floor} {cap}"); }
                // A read at the cut can name an earlier time from the floor on, and so a row of the first table.
                if Timestamp(floor) < dropped && (60..80).contains(&cap) { assert_eq!(left.retyped, all.retyped, "{floor} {cap}"); }
            }
        }
        assert!(read(kept(81)).of(&table, None).unwrap().types.is_empty(), "the dropped table has no definition left, and no row");
    }

    #[test]
    fn a_cut_reaches_a_typed_table_from_its_first_definition_on() {
        use crate::meta::BranchTable;
        use rtdb_storage_encoding::coord::Cut;

        let (typed, untyped) = (TableRef::new("app", "t"), TableRef::new("public", "t"));
        let defined = |at: u64, dropped| AppliedDefinition {
            basis: Cut::new([7; 16], at), system_time: Some(Timestamp(at as i64 * 10)), carried: Default::default(),
            definition: BranchTable { dropped, ..Default::default() },
        };
        let lines = Arc::new(vec![defined(3, false), defined(5, true), defined(8, false)]);
        let read = |through| ReadDefinitions {
            history: Arc::new(DefinitionHistory { through: Version(9), tables: BTreeMap::new() }), through: Version(through),
            applied: [(typed.clone(), Arc::clone(&lines)), (untyped.clone(), Arc::clone(&lines))].into_iter().collect(),
        };
        assert_eq!([2, 3, 6].map(|through| read(through).reaches_definition(&typed, None)), [Some(false), Some(true), Some(true)]);
        assert_eq!([29, 30].map(|cap| read(9).reaches_definition(&typed, Some(Timestamp(cap)))), [Some(false), Some(true)]);
        assert_eq!(read(2).reaches_definition(&untyped, None), None, "rows can be older than the first definition");
        assert_eq!(read(2).reaches_definition(&TableRef::new("app", "other"), None), None);
    }

    #[test]
    fn a_definition_gives_its_columns_and_their_stored_types_alone() {
        let mut narrow = defined(5, true);
        narrow.def.columns.pop();
        let types = columns(&narrow, 0).unwrap().types;
        assert_eq!(types.keys().collect::<Vec<_>>(), ["_id", KEY_PREFIX, UNITS, "born", "late"]);
        assert!(!types["_id"].nullable());
        assert!(columns(&defined(5, false), 0).unwrap().types["late"].nullable(), "a version before the definition has no cell");
        narrow.def.expires = true;
        assert!(columns(&narrow, 0).unwrap().types.contains_key(EXPIRES));
    }

    #[test]
    fn a_kept_history_serves_only_the_versions_that_it_reaches() {
        let memo = DefinitionMemo::default();
        let read = |through| Arc::new(DefinitionHistory { through: Version(through), tables: BTreeMap::new() });
        assert!(memo.reaching(Version(0)).is_none());
        memo.keep(&read(5));
        memo.keep(&read(3));
        assert_eq!(memo.reaching(Version(5)).unwrap().through, Version(5));
        assert!(memo.reaching(Version(6)).is_none());
    }
}
