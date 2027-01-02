//! The table definitions a database has folded: each table's history of them, and the basis of the newest change.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod line;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod definition_step;

use std::{collections::{BTreeMap, HashMap}, hash::BuildHasherDefault, sync::{Arc, atomic::{AtomicU32, Ordering}}};

use rtdb_storage_encoding::{coord::{Cut as Basis, Version}, ordered::FastHasher};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use rtdb_storage_encoding::coord::TimedCut as Cut;

use rtdb_storage_encoding::keyed::change_one;
use definition_step::Since;
use line::Asked;
use crate::branch_table::{BranchTable, CountRange, GroupedCount, IndexDefinition};
use super::{Carried, Defined, Map};

/// Immutable views of one set of definition histories. They move with that
/// set across data commits and are discarded together when a line changes.
#[derive(Debug, Default)]
pub(crate) struct DefinitionViews {
    encoded: std::sync::OnceLock<rtdb_storage_encoding::schema::Framed>,
    latest: std::sync::OnceLock<(Basis, ReadVisibility)>,
    lookups: AtomicU32,
    table_index: std::sync::OnceLock<HashMap<TableRef, Arc<Vec<Defined>>, BuildHasherDefault<FastHasher>>>,
}

#[derive(Clone, Debug)]
pub(crate) struct ReadVisibility {
    pub(crate) labels: Arc<BTreeMap<TableRef, String>>,
    pub(crate) drops: Arc<BTreeMap<TableRef, Vec<line::Line>>>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Definitions {
    pub(crate) tables: Map<TableRef, Arc<Vec<Defined>>>,
    /// Set by a definition or a restore; a fork child starts without one.
    pub(crate) changed: Option<Basis>,
    /// What a read decoded of the typed definitions on these lines. A changed line starts an empty one.
    pub(crate) typed: crate::definition_memo::DefinitionMemo,
    pub(crate) views: Arc<DefinitionViews>,
    /// Passive cross-commit memo slot for decoded `sys.definitions` rows (verified against `TableIdentity`).
    pub(crate) registry_memo: Arc<parking_lot::Mutex<Option<Box<dyn std::any::Any + Send + Sync>>>>,
}

impl Definitions {
    /// Returns the cached framed section for this definitions state, encoding it at most once while unchanged.
    pub(crate) fn framed_section(&self) -> Result<&rtdb_storage_encoding::schema::Framed> {
        if let Some(cached) = self.views.encoded.get() {
            return Ok(cached);
        }
        let encoded = rtdb_storage_encoding::schema::Framed::encode(self)?;
        Ok(self.views.encoded.get_or_init(|| encoded))
    }

    /// At and after the last definition, every table resolves to the same
    /// label and the same drop history. Earlier cuts select their own lines.
    pub(crate) fn read_visibility(&self, basis: Basis) -> ReadVisibility {
        let (from, latest) = match self.views.latest.get() {
            Some(view) => view,
            None => {
                let position = self.newest_definition().map_or(0, |newest| newest.position());
                if basis.position() < position { return self.visibility_at(basis); }
                let from = Basis::new(basis.database_id(), position);
                self.views.latest.get_or_init(|| (from, self.visibility_at(from)))
            }
        };
        if from.order(basis).is_some_and(|order| order.is_le()) {
            latest.clone()
        } else {
            self.visibility_at(basis)
        }
    }

    fn visibility_at(&self, basis: Basis) -> ReadVisibility {
        let labels = self.tables(basis).filter_map(|(table, definition)| {
            definition.visibility.as_ref().map(|visibility| (table.clone(), visibility.column.clone()))
        }).collect();
        ReadVisibility { labels: Arc::new(labels), drops: Arc::new(self.drops(basis)) }
    }

    pub fn changed_catalog(&self) -> Option<Basis> { self.changed }

    /// The version of the newest definition or restore. `None` where no table was ever defined.
    pub(crate) fn newest_change(&self) -> Option<Version> {
        self.changed.or_else(|| self.newest_definition()).map(Basis::version)
    }

    fn newest_definition(&self) -> Option<Basis> {
        let mut newest: Option<Basis> = None;
        for defined in self.tables.values().filter_map(|history| history.last()) {
            if definition_step::is_newest(newest.map(|basis| basis.position()), defined.basis.position()) { newest = Some(defined.basis); }
        }
        newest
    }

    pub fn definition(&self, table: &TableRef, basis: Basis) -> Option<&BranchTable> {
        self.defined(table, basis).map(|defined| &defined.definition)
    }

    /// The entry of [`Definitions::definition`]. None for a basis of another database: every entry names this one.
    pub(crate) fn defined(&self, table: &TableRef, basis: Basis) -> Option<&Defined> {
        line::newest(self.history(table, basis)?, Asked::Position(basis.position()), Defined::line)
    }

    /// The first version whose rows a read of `table` at `basis` shows ([`line::shown_from`]).
    pub(crate) fn shown_from(&self, table: &TableRef, basis: Basis) -> u64 {
        definition_step::shown_since(self.history(table, basis).map(|history| line::shown_from(history, basis.position(), Defined::line)))
    }

    /// Point lookup of `table`'s definition history. Uses `imbl::OrdMap` directly for transient
    /// views (e.g. intermediate states during multi-table `Define` batches, avoiding O(N^2) hash
    /// map rebuilds) and lazily promotes to an O(1) hash index once a view becomes read-hot.
    pub(crate) fn table_history(&self, table: &TableRef) -> Option<&[Defined]> {
        if self.tables.is_empty() {
            return None;
        }
        if let Some(index) = self.views.table_index.get() {
            return index.get(table).map(|history| history.as_slice());
        }
        if self.views.lookups.fetch_add(1, Ordering::Relaxed) < 16 {
            return self.tables.get(table).map(|history| history.as_slice());
        }
        let index = self.views.table_index.get_or_init(|| {
            let mut map = HashMap::with_capacity_and_hasher(self.tables.len(), BuildHasherDefault::<FastHasher>::default());
            for (k, v) in &self.tables {
                map.insert(k.clone(), Arc::clone(v));
            }
            map
        });
        index.get(table).map(|history| history.as_slice())
    }

    /// The definitions of `table` in the database that `basis` names.
    fn history(&self, table: &TableRef, basis: Basis) -> Option<&[Defined]> {
        Self::answering(self.table_history(table)?, basis)
    }

    /// `history`, if it is of the database that `basis` names.
    fn answering(history: &[Defined], basis: Basis) -> Option<&[Defined]> {
        let same = history.last().map(|newest| newest.basis.database_id() == basis.database_id());
        definition_step::answers(same).then_some(history)
    }

    /// The definition of `table` current at system time `time`: the newest set by a transaction at or before it.
    /// An as-of read resolves its tables' definitions here at its cut's system time.
    pub fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> {
        line::newest(self.table_history(table)?, Asked::Time(time.0), Defined::line).map(|defined| &defined.definition)
    }

    /// The basis since which `index` has been declared unchanged on `table`, as of `at`.
    pub fn index_version(&self, table: &TableRef, index: &IndexDefinition, at: Basis) -> Option<Basis> {
        let mut since = None;
        for (offset, defined) in self.table_history(table)?.iter().enumerate().rev().filter(|(_, defined)| defined.reached_by(at)) {
            let same = defined.definition.indexes.get(&index.name).map(|declared| declared == index);
            if !definition_step::extends_run(defined.definition.dropped, same) { break; }
            let carried = defined.carried.index_since.get(&index.name).copied();
            since = Some(match (definition_step::since(offset, carried.is_some()), carried) {
                (Since::Carried, Some(basis)) => basis,
                (Since::Carried | Since::Entry, _) => defined.basis,
            });
        }
        since
    }

    /// The tables whose newest definition is a drop. A drop deletes no stored row of its table.
    pub fn dropped_tables(&self) -> impl Iterator<Item = &TableRef> {
        self.tables.iter().filter(|(_, history)| definition_step::is_dropped(history.last().map(|newest| newest.definition.dropped))).map(|(table, _)| table)
    }

    /// The version below which no read at or after `horizon` shows a row of `table`: a drop hides every row written before
    /// it from each definition that follows, and the reads that resolve to an earlier definition are over. With a later
    /// `horizon` the bound only rises. A dropped table that was not defined again shows no row at all. `None` where no such
    /// drop is known.
    pub fn dead_below(&self, table: &TableRef, horizon: Timestamp) -> Option<Version> {
        line::dead_below(&lines(self.table_history(table)?), horizon.0).map(Version)
    }

    /// The definitions set by `basis` of each table that was ever dropped, oldest first.
    pub(crate) fn drops(&self, basis: Basis) -> std::collections::BTreeMap<TableRef, Vec<line::Line>> {
        self.tables.iter()
            .filter(|(_, history)| history.iter().any(|defined| definition_step::knows_drop(defined.definition.dropped, defined.definition.generation)))
            .map(|(table, history)| {
                let set = history.iter().filter(|defined| defined.reached_by(basis));
                (table.clone(), set.map(Defined::line).collect())
            })
            .collect()
    }

    /// The tables that one commit dropped and defined again, each with the position of the newest such commit. A definition
    /// holds the position of the newest drop before it, so only the commit of the drop sets one at that very position.
    pub(crate) fn redefined_as_dropped(&self) -> impl Iterator<Item = (&TableRef, u64)> {
        self.tables.iter().filter_map(|(table, history)| {
            let redefined = history.iter().rev().map(Defined::line)
                .find(|line| definition_step::is_redefined(line.dropped, line.generation, line.position))?;
            Some((table, redefined.generation))
        })
    }

    /// The basis of the newest definition of `table`, if any.
    pub fn defined_at(&self, table: &TableRef) -> Option<Basis> {
        self.table_history(table)?.last().map(|defined| defined.basis)
    }

    pub fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.tables.iter().filter_map(move |(table, history)| {
            let definition = Self::answering(history, basis)
                .and_then(|history| line::newest(history, Asked::Position(basis.position()), Defined::line))
                .map(|defined| &defined.definition);
            if definition_step::stands(definition.map(|definition| definition.dropped)) { Some((table, definition?)) } else { None }
        })
    }

    /// The catalog entries of the ordered and active side indexes at this basis.
    pub(crate) fn index_declarations(&self, basis: Basis) -> Vec<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        self.tables(basis).flat_map(|(table, definition)| self.declarations_of(table, definition, basis)).collect()
    }

    pub(crate) fn table_index_declarations<'a>(
        &'a self, table: &'a TableRef, basis: Basis,
    ) -> impl Iterator<Item = rtdb_schema_vocab::index_declaration::IndexDeclaration> + 'a {
        self.definition(table, basis).filter(|definition| definition_step::stands(Some(definition.dropped))).into_iter()
            .flat_map(move |definition| self.declarations_of(table, definition, basis))
    }

    fn declarations_of<'a>(
        &'a self, table: &'a TableRef, definition: &'a BranchTable, basis: Basis,
    ) -> impl Iterator<Item = rtdb_schema_vocab::index_declaration::IndexDeclaration> + 'a {
        definition.indexes.values()
            .filter_map(move |index| self.ordered_declaration(table, index, basis))
            .chain(definition.side_indexes.values().cloned())
    }

    pub(crate) fn index_declaration(&self, table: &TableRef, name: &str, basis: Basis) -> Option<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        let definition = self.definition(table, basis).filter(|definition| !definition.dropped)?;
        if let Some(index) = definition.indexes.get(name) {
            self.ordered_declaration(table, index, basis)
        } else {
            definition.side_indexes.get(name).cloned()
        }
    }

    fn ordered_declaration(&self, table: &TableRef, index: &IndexDefinition, basis: Basis) -> Option<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        let generation = self.index_version(table, index, basis)?.position();
        Some(index.declaration(table, generation))
    }

    pub fn count_constraints(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &str, &CountRange)> {
        self.tables(basis).flat_map(|(table, definition)| {
            definition.constraints.iter().map(move |(name, range)| (table, name.as_str(), range))
        })
    }

    pub fn grouped_constraints(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &str, &GroupedCount)> {
        self.tables(basis).flat_map(|(table, definition)| {
            definition.grouped_constraints.iter().map(move |(name, rule)| (table, name.as_str(), rule))
        })
    }

    /// Retained definitions also carry visibility rules for historical reads.
    pub fn has_visibility_history(&self) -> bool {
        self.tables.values().any(|history| history.iter().any(|defined| defined.definition.visibility.is_some()))
    }

    /// Appends `definition` to `table`'s history at `head`, first evicting what no read at or after `floor` resolves
    /// to once the history holds `limit`. The history of every other table stays as it is ([`change_one`]).
    pub(crate) fn define(&mut self, table: TableRef, definition: BranchTable, head: Cut, floor: Timestamp, limit: usize) -> Result<()> {
        change_one(&mut self.tables, &table, |held: Option<&Arc<Vec<Defined>>>| {
            let mut history = held.map_or_else(Vec::new, |held| held.to_vec());
            if !rtdb_storage_encoding::budget::count_admits_one(history.len(), limit) {
                evict_superseded(&mut history, floor);
            }
            if !rtdb_storage_encoding::budget::count_admits_one(history.len(), limit) {
                return Err(Anomaly::from_code(crate::errors::DEFINITION_HISTORY_FULL,
                    "Every definition the table's history holds can still be read at or after its history floor")
                    .with_context("table", table.to_string().into()));
            }
            history.push(Defined {
                basis: head.basis, system_time: Some(head.system_time), definition, carried: Carried::default(),
            });
            Ok(Arc::new(history))
        })?;
        self.changed = Some(head.basis);
        self.typed = Default::default();
        self.views = Default::default();
        self.registry_memo = Default::default();
        Ok(())
    }
}

fn lines(history: &[Defined]) -> Vec<line::Line> { history.iter().map(Defined::line).collect() }

/// Evicts the oldest definitions of `history` that no read at or after `floor` resolves to: those whose successor was
/// set strictly before it. The definition in force at the first retained version of a tie stays.
fn evict_superseded(history: &mut Vec<Defined>, floor: Timestamp) {
    let evicted = line::unread(&lines(history), floor.0);
    if evicted == 0 { return; }
    for place in 0..definition_step::carries(evicted, history.len()) {
        if let Some([older, successor]) = history.get_mut(place..place + 2) { older.carry_into(successor); }
    }
    history.drain(..evicted);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_visibility_follows_the_selected_database_version_and_definition_history() -> Result<()> {
        let docs = TableRef::new("public", "docs");
        let at = |position| Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(10) };
        let labeled = |column: &str, generation| BranchTable {
            visibility: Some(rtdb_domain::scope::ScopeTagColumn { column: column.into() }),
            generation, ..Default::default()
        };
        let mut definitions = Definitions::default();
        definitions.define(docs.clone(), labeled("original", 0), at(1), Timestamp::MIN, 8)?;
        let shared = definitions.clone();
        let initial = shared.read_visibility(at(1).basis);
        assert!(Arc::ptr_eq(&initial.labels, &definitions.read_visibility(at(2).basis).labels));
        assert!(initial.drops.is_empty());

        let dropped = BranchTable { dropped: true, generation: 3, ..Default::default() };
        definitions.define(docs.clone(), dropped, at(3), Timestamp::MIN, 8)?;
        assert!(definitions.read_visibility(at(3).basis).labels.is_empty());
        definitions.define(docs.clone(), labeled("renewed", 3), at(4), Timestamp::MIN, 8)?;
        let past = definitions.read_visibility(at(2).basis);
        assert_eq!(past.labels.get(&docs).map(String::as_str), Some("original"));
        assert_eq!(past.drops.get(&docs).unwrap().len(), 1);
        assert!(definitions.read_visibility(at(3).basis).labels.is_empty());
        let present = definitions.read_visibility(at(4).basis);
        assert_eq!(present.labels.get(&docs).map(String::as_str), Some("renewed"));
        assert_eq!(present.drops.get(&docs).unwrap().len(), 3);
        assert!(Arc::ptr_eq(&present.drops, &definitions.read_visibility(at(5).basis).drops));
        assert!(definitions.read_visibility(Basis::new([2; 16], 5)).labels.is_empty());

        definitions.restore(2, at(6).basis);
        let restored = definitions.read_visibility(at(6).basis);
        assert_eq!(restored.labels, initial.labels);
        assert!(restored.drops.is_empty());
        assert!(Arc::ptr_eq(&initial.labels, &shared.read_visibility(at(6).basis).labels));
        Ok(())
    }

    #[test]
    fn scan_declarations_match_the_selected_table_and_its_generation_in_the_catalog() -> Result<()> {
        let docs = TableRef::new("public", "docs");
        let other = TableRef::new("other", "docs");
        let index = IndexDefinition { name: "by_owner".into(), column: "owner".into(), additional_columns: vec!["date".into()] };
        let table = |name: &TableRef, generation| {
            let search = rtdb_schema_vocab::index_declaration::IndexDeclaration {
                table: name.clone(), kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND, name: "body".into(),
                columns: vec!["body".into()], partition_columns: vec![], generation, spec: b"simple".to_vec(),
            };
            BranchTable {
                indexes: [(index.name.clone(), index.clone())].into(), side_indexes: [(search.name.clone(), search)].into(),
                ..BranchTable::default()
            }
        };
        let cut = |at: u64| Cut { basis: Basis::new([1; 16], at), system_time: Timestamp(at as i64 * 10) };
        let mut definitions = Definitions::default();
        definitions.define(other.clone(), table(&other, 1), cut(1), Timestamp::MIN, 8)?;
        definitions.define(docs.clone(), table(&docs, 2), cut(2), Timestamp::MIN, 8)?;
        definitions.define(docs.clone(), BranchTable { dropped: true, generation: 3, ..Default::default() }, cut(3), Timestamp::MIN, 8)?;
        definitions.define(docs.clone(), BranchTable { generation: 3, ..table(&docs, 4) }, cut(4), Timestamp::MIN, 8)?;
        for at in 1..=4 {
            let basis = cut(at).basis;
            let scoped = definitions.table_index_declarations(&docs, basis).collect::<Vec<_>>();
            let catalog = definitions.index_declarations(basis).into_iter().filter(|entry| entry.table == docs).collect::<Vec<_>>();
            assert_eq!(scoped, catalog);
            if at == 2 || at == 4 {
                assert_eq!(scoped.len(), 2);
                assert_eq!(scoped[0], index.declaration(&docs, at));
                assert_eq!((scoped[1].name.as_str(), scoped[1].generation), ("body", at));
            } else {
                assert!(scoped.is_empty());
            }
        }
        assert_eq!(definitions.table_index_declarations(&docs, Basis::new([2; 16], 4)).count(), 0);
        Ok(())
    }

    #[test]
    fn an_index_declared_again_after_a_drop_in_the_same_record_starts_a_new_run() {
        let docs = TableRef::new("public", "docs");
        let index = IndexDefinition { name: "by_owner".into(), column: "owner".into(), additional_columns: Vec::new() };
        let cut = |at: u64| Cut { basis: Basis::new([1; 16], at), system_time: Timestamp(at as i64 * 10) };
        let table = |generation| BranchTable {
            generation, indexes: [(index.name.clone(), index.clone())].into(), ..BranchTable::default()
        };
        let mut definitions = Definitions::default();
        let mut define = |definition, at, floor, limit| definitions.define(docs.clone(), definition, cut(at), Timestamp(floor), limit).unwrap();
        define(table(0), 1, i64::MIN, 8);
        define(BranchTable { generation: 2, dropped: true, ..BranchTable::default() }, 2, i64::MIN, 8);
        define(table(2), 2, i64::MIN, 8);
        define(table(2), 3, i64::MIN, 8);
        assert_eq!(definitions.index_version(&docs, &index, cut(3).basis), Some(cut(2).basis));
        definitions.define(docs.clone(), table(2), cut(4), Timestamp(40), 4).unwrap();
        assert_eq!(definitions.index_version(&docs, &index, cut(4).basis), Some(cut(2).basis), "the evicted drop is not crossed");
    }

    #[test]
    fn only_a_definition_in_the_commit_of_the_drop_is_redefined_as_dropped_and_a_later_drop_does_not_hide_it() {
        let mut definitions = Definitions::default();
        let (same, later) = (TableRef::new("public", "same"), TableRef::new("public", "later"));
        for (table, at, generation, dropped) in [
            (&same, 1, 0, false), (&later, 1, 0, false),
            (&same, 4, 4, true), (&same, 4, 4, false), (&later, 4, 4, true), (&later, 5, 4, false),
            (&same, 6, 4, false), (&same, 7, 7, true),
        ] {
            let cut = Cut { basis: Basis::new([1; 16], at), system_time: Timestamp(at as i64 * 10) };
            let definition = BranchTable { generation, dropped, ..BranchTable::default() };
            definitions.define(table.clone(), definition, cut, Timestamp::MIN, 16).unwrap();
        }
        assert_eq!(definitions.redefined_as_dropped().collect::<Vec<_>>(), [(&same, 4)]);
    }

    #[test]
    fn a_history_that_lost_the_commit_of_a_drop_names_no_redefined_table() {
        let docs = TableRef::new("public", "docs");
        let mut definitions = Definitions::default();
        let mut define = |at: u64, generation, dropped, floor, limit| {
            let cut = Cut { basis: Basis::new([1; 16], at), system_time: Timestamp(at as i64 * 10) };
            definitions.define(docs.clone(), BranchTable { generation, dropped, ..BranchTable::default() }, cut, Timestamp(floor), limit).unwrap();
            definitions.redefined_as_dropped().count()
        };
        assert_eq!(define(1, 0, false, i64::MIN, 8), 0);
        define(4, 4, true, i64::MIN, 8);
        assert_eq!(define(4, 4, false, i64::MIN, 8), 1);
        assert_eq!(define(5, 4, false, i64::MIN, 8), 1);
        assert_eq!(define(6, 4, false, 51, 4), 0, "the read floor passed the commit of the drop and the history was full");
    }

    #[test]
    fn a_definition_or_a_drop_reshapes_only_the_table_that_it_names() {
        let (docs, other) = (TableRef::new("public", "docs"), TableRef::new("public", "other"));
        let mut definitions = Definitions::default();
        let mut define = |table: &TableRef, at: u64, dropped: bool| {
            let cut = Cut { basis: Basis::new([1; 16], at), system_time: Timestamp(at as i64 * 10) };
            let definition = BranchTable { generation: at, dropped, ..BranchTable::default() };
            definitions.define(table.clone(), definition, cut, Timestamp::MIN, 16).unwrap();
            definitions.tables.get(&other).cloned()
        };
        let before = define(&other, 2, false);
        assert!(before.is_some());
        assert_eq!(define(&docs, 3, false), before);
        assert_eq!(define(&docs, 4, true), before);
    }

    #[test]
    fn a_drop_hides_older_rows_once_no_read_resolves_to_a_definition_before_it() {
        let table = TableRef::new("public", "docs");
        let mut definitions = Definitions::default();
        let define = |at: u64, generation: u64, dropped: bool, definitions: &mut Definitions| {
            let cut = Cut { basis: Basis::new([1; 16], at), system_time: Timestamp(at as i64 * 10) };
            let definition = BranchTable { generation, dropped, ..BranchTable::default() };
            definitions.define(table.clone(), definition, cut, Timestamp::MIN, 16).unwrap();
        };
        define(2, 0, false, &mut definitions);
        assert_eq!(definitions.dead_below(&table, Timestamp(1_000)), None, "no drop");
        define(5, 5, true, &mut definitions);
        assert_eq!(definitions.dead_below(&table, Timestamp(50)), None, "a read at the time of the drop is still possible");
        assert_eq!(definitions.dead_below(&table, Timestamp(51)), Some(Version(u64::MAX)));
        define(8, 5, false, &mut definitions);
        assert_eq!(definitions.dead_below(&table, Timestamp(50)), None);
        assert_eq!(definitions.dead_below(&table, Timestamp(51)), Some(Version(5)), "a new row can follow the drop");
        assert_eq!(definitions.dead_below(&table, Timestamp(81)), Some(Version(5)));
        define(9, 9, true, &mut definitions);
        assert_eq!(definitions.dead_below(&table, Timestamp(90)), Some(Version(5)), "the second drop is still in the window");
        assert_eq!(definitions.dead_below(&table, Timestamp(91)), Some(Version(u64::MAX)));
        assert_eq!(definitions.dead_below(&TableRef::new("public", "other"), Timestamp::MAX), None);
    }
}
