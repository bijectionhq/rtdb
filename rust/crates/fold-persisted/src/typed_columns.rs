//! The columns and the backfills of the typed tables, as a SQL or XTQL read of one cut shows them.
//!
//! A definition is a row of [`crate::typed_definition::definitions`], so the definition in force at a cut is the newest
//! version of its row at that cut. The decoded history stays with the head's definition lines: each new definition starts
//! another one, and a commit that defines no table keeps it.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, OnceLock}};

use rtdb_format::{SystemColumn, event::{StoredOperation, written_basis}, relation_types::Backfill};
use rtdb_typed::model::{ColumnType, Defined, EXPIRES, PLACE, TableName, UNITS};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    coord::{TimedCut, Version}, error::Result, id::TableRef, logical::LogicalType, ordered::StructFields, timestamp::Timestamp, value::Value,
};

use crate::{
    HeadState, erasure::masked_stored_event, persisted::{ReadKey, read_with_limit}, read::{AdmittedCut, Read},
    snapshot::Snapshot, typed_cell::{stored, stored_type}, typed_definition::{decode_definition, definitions},
};

/// The memory that one read of the definitions may hold.
const DEFINITION_BYTES: u64 = 64 << 20;

/// What one definition says of its table's stored columns. A table without a definition has none.
#[derive(Debug, Default)]
pub struct DefinedColumns {
    /// The type of the stored cells of each column, nullable where a version may hold none.
    pub types: StructFields<LogicalType>,
    /// Whether an earlier table of the name was dropped. A read of a system time before the drop shows its rows, which can
    /// lack a cell that this definition requires.
    pub follows_drop: bool,
    pub backfills: BTreeMap<String, Backfill>,
}

/// Whether a definition of `table` may be stored in `snapshot`.
pub fn may_define(snapshot: &Snapshot, table: &TableRef) -> bool {
    TableName::new(&table.schema, &table.table).is_some() && snapshot.contains_table(&definitions())
}

#[derive(Debug)]
struct DefinedVersion {
    version: Version,
    system_from: Timestamp,
    /// Absent where this version ends the definition.
    definition: Option<StructFields<Value>>,
    follows_drop: bool,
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
        self.0.lock().as_ref().filter(|held| held.through >= version).cloned()
    }

    fn keep(&self, read: &Arc<DefinitionHistory>) {
        let mut held = self.0.lock();
        if held.as_ref().is_none_or(|held| held.through < read.through) { *held = Some(Arc::clone(read)); }
    }
}

/// The definitions at one read's cut.
#[derive(Clone, Debug)]
pub struct ReadDefinitions {
    history: Arc<DefinitionHistory>,
    through: Version,
}

impl ReadDefinitions {
    /// Every definition that `head` has applied.
    pub async fn through_head(head: &HeadState, storage: &Arc<BufferPool>) -> Result<Self> {
        Ok(Self { history: definition_history(head, storage, head.cut()).await?, through: head.cut().basis.version() })
    }

    /// These definitions as of an earlier version.
    pub fn at(&self, version: Version) -> Self { Self { history: Arc::clone(&self.history), through: version.min(self.through) } }

    /// The columns of `table` under the newest definition at the cut that is set by `cap`, the time a statement lowers
    /// its read to.
    pub fn of(&self, table: &TableRef, cap: Option<Timestamp>) -> Result<Arc<DefinedColumns>> {
        let shown = self.history.tables.get(table).into_iter().flatten()
            .find(|defined| defined.version <= self.through && cap.is_none_or(|cap| defined.system_from <= cap));
        let Some((shown, definition)) = shown.and_then(|shown| Some((shown, shown.definition.as_ref()?))) else {
            return Ok(Arc::default());
        };
        if let Some(held) = shown.columns.get() { return Ok(Arc::clone(held)); }
        let decoded = Arc::new(columns(&decode_definition(definition)?, shown.follows_drop)?);
        Ok(Arc::clone(shown.columns.get_or_init(|| decoded)))
    }
}

/// A column that a definition after the table's first one added has no cell in the versions before it, and its backfill
/// stands for that cell.
fn columns(defined: &Defined, follows_drop: bool) -> Result<DefinedColumns> {
    let units = ColumnType::List(Box::new(ColumnType::Binary));
    let mut types = StructFields::from([
        (SystemColumn::Id.name().to_owned(), stored_type(&ColumnType::Binary)),
        (PLACE.to_owned(), stored_type(&ColumnType::Binary)), (UNITS.to_owned(), stored_type(&units)),
    ]);
    if defined.def.expires { types.insert(EXPIRES.to_owned(), stored_type(&ColumnType::Timestamp).maybe()); }
    for column in &defined.def.columns {
        let ty = stored_type(&column.ty);
        let absent = column.nullable || defined.added.contains_key(&column.name);
        types.insert(column.name.clone(), if absent { ty.maybe() } else { ty });
    }
    Ok(DefinedColumns { types, follows_drop, backfills: backfills(defined)? })
}

fn backfills(defined: &Defined) -> Result<BTreeMap<String, Backfill>> {
    defined.def.columns.iter().filter_map(|column| {
        let added = *defined.added.get(&column.name)?;
        let value = column.backfill.as_ref().filter(|value| !value.is_null())?;
        Some(stored(value).map(|value| (column.name.clone(), Backfill { value, added, required: !column.nullable })))
    }).collect()
}

async fn definition_history(head: &HeadState, storage: &Arc<BufferPool>, at: TimedCut) -> Result<Arc<DefinitionHistory>> {
    let lines = head.meta.definitions();
    let newest = lines.newest_change().map_or(at.basis.version(), |newest| newest.min(at.basis.version()));
    if let Some(held) = lines.typed.reaching(newest) { return Ok(held); }
    let registry = definitions();
    let mut tables = BTreeMap::new();
    if head.snapshot().contains_table(&registry) {
        let keys = BTreeSet::from([ReadKey::Range { table: registry.clone(), lo: Vec::new(), hi: Vec::new() }]);
        let rows = read_with_limit(head, storage, &keys, at, DEFINITION_BYTES).await?;
        let masks = head.snapshot().lineage_erasures();
        let drops = lines.drops(at.basis);
        for (_, events) in rows.range(&registry, &[], &[])? {
            let mut versions: Vec<_> = events.iter().filter_map(|event| {
                let event = masked_stored_event(masks, &registry, event.clone())?;
                Some(DefinedVersion {
                    version: written_basis(&event).map_or_else(|| event.header().version().transaction_version(), |basis| basis.version()),
                    system_from: event.system_from,
                    definition: match event.operation { StoredOperation::Put(cells) => Some(cells), _ => None },
                    follows_drop: false, columns: OnceLock::new(),
                })
            }).collect();
            let Some(named) = versions.iter().find_map(|version| version.definition.as_ref()) else { continue };
            let table = decode_definition(named)?.def.table.table_ref();
            for version in &mut versions {
                version.follows_drop = drops.get(&table).into_iter().flatten()
                    .rfind(|line| line.position <= version.version.0).is_some_and(|line| line.generation > 0);
            }
            tables.insert(table, versions);
        }
    }
    let read = Arc::new(DefinitionHistory { through: at.basis.version(), tables });
    lines.typed.keep(&read);
    Ok(read)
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
        let at = if self.snapshot().reads_past_root() { Some(self.head().cut()) } else { self.cut().timed() };
        let at = at.unwrap_or_else(|| TimedCut { basis: self.cut().basis, system_time: Timestamp::MIN });
        let history = definition_history(self.head(), storage, at).await?;
        Ok(ReadDefinitions { history, through: at.basis.version() })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, Value as Typed};

    use super::*;
    use crate::typed_definition::{DEFINITION_CELL, encode_definition};

    fn defined(added: u64, nullable: bool) -> Defined {
        let column = |name: &str, nullable, backfill| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable, backfill };
        let mut defined = Defined::fresh(TableDef {
            table: TableName::new("app", "t").unwrap(),
            columns: vec![column("born", true, Some(Typed::Int64(1))), column("late", nullable, Some(Typed::Int64(7))), column("bare", true, None)],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None,
        });
        defined.added = [("late".to_owned(), added), ("bare".to_owned(), added)].into();
        defined
    }

    fn version(at: u64, defined: Option<Defined>) -> DefinedVersion {
        DefinedVersion {
            version: Version(at), system_from: Timestamp(at as i64 * 10), follows_drop: false, columns: OnceLock::new(),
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
            let read = ReadDefinitions { history: Arc::clone(&history), through: Version(through) };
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
        assert_eq!(shown(9, None), [], "a dropped table has none");
    }

    #[test]
    fn a_definition_gives_its_columns_and_their_stored_types_alone() {
        let mut narrow = defined(5, true);
        narrow.def.columns.pop();
        let types = columns(&narrow, false).unwrap().types;
        assert_eq!(types.keys().collect::<Vec<_>>(), ["_id", PLACE, UNITS, "born", "late"]);
        assert!(!types["_id"].nullable());
        assert!(columns(&defined(5, false), false).unwrap().types["late"].nullable(), "a version before the definition has no cell");
        narrow.def.expires = true;
        assert!(columns(&narrow, false).unwrap().types.contains_key(EXPIRES));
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
