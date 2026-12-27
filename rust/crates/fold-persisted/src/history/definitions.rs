//! The table definitions a database has folded: each table's history of them, and the basis of the newest change.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod line;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod definition_step;

use std::sync::Arc;

use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::{Cut as Basis, Version}};

use rtdb_value::coord::TimedCut as Cut;

use rtdb_value::keyed::change_one;
use definition_step::Since;
use line::Asked;
use crate::meta::{BranchTable, Carried, CountRange, Defined, GroupedCount, IndexDefinition, Map};

#[derive(Clone, Debug, Default)]
pub(crate) struct Definitions {
    pub(crate) tables: Map<TableRef, Arc<Vec<Defined>>>,
    /// Set by a definition or a restore; a fork child starts without one.
    pub(crate) changed: Option<Basis>,
    /// What a read decoded of the typed definitions on these lines. A changed line starts an empty one.
    pub(crate) typed: crate::typed_columns::DefinitionMemo,
}

impl Definitions {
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

    /// The definitions of `table` in the database that `basis` names.
    fn history(&self, table: &TableRef, basis: Basis) -> Option<&[Defined]> {
        let history = self.tables.get(table)?;
        let same = history.last().map(|newest| newest.basis.database_id() == basis.database_id());
        definition_step::answers(same).then_some(history.as_slice())
    }

    /// The definition of `table` current at system time `time`: the newest set by a transaction at or before it.
    /// An as-of read resolves its tables' definitions here at its cut's system time.
    pub fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> {
        line::newest(self.tables.get(table)?.as_slice(), Asked::Time(time.0), Defined::line).map(|defined| &defined.definition)
    }

    /// The basis since which `index` has been declared unchanged on `table`, as of `at`.
    pub fn index_version(&self, table: &TableRef, index: &IndexDefinition, at: Basis) -> Option<Basis> {
        let mut since = None;
        for (offset, defined) in self.tables.get(table)?.iter().enumerate().rev().filter(|(_, defined)| defined.reached_by(at)) {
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

    /// Whether `table` was declared exempt from restores. Every definition of a name says the same.
    pub(crate) fn rewind_exempt(&self, table: &TableRef) -> bool {
        self.tables.get(table).and_then(|history| history.last()).is_some_and(|newest| newest.definition.rewind_exempt)
    }

    /// The tables declared exempt from restores, dropped ones and index tables included.
    pub(crate) fn rewind_exempt_tables(&self) -> impl Iterator<Item = &TableRef> {
        self.tables.keys().filter(|table| self.rewind_exempt(table))
    }

    /// Refuses a restore to `cap` that would leave rows of an exempt table under a definition older than they are. The
    /// registry rewinds as one table, so it can keep no single definition above the cap.
    pub(crate) fn require_exempt_defined_by(&self, cap: u64) -> Result<()> {
        let later = self.tables.iter().filter(|(table, _)| self.rewind_exempt(table))
            .find(|(_, history)| history.last().is_some_and(|newest| !newest.line().reached_by(cap)));
        let Some((table, history)) = later else { return Ok(()) };
        let mut refused = Anomaly::from_code(rtdb_history::errors::RESTORE_EXEMPT_DEFINITION,
            "The cut lies below the newest definition of a table whose rows a restore keeps")
            .with_context("table", table.to_string().into())
            .with_context("cap-position", cap.into());
        if let Some(newest) = history.last() { refused = refused.with_context("defined-at", newest.basis.position().into()); }
        Err(refused)
    }

    /// Starts each exempt table without a row, for a branch whose first own version is `first`: each of its definitions shows
    /// rows from there on, as one after a drop does. The schema stays, at every inherited version.
    pub(crate) fn empty_exempt_tables(&mut self, first: Version) {
        let exempt: Vec<_> = self.rewind_exempt_tables().cloned().collect();
        for table in exempt {
            let Some(history) = self.tables.get(&table) else { continue };
            let emptied = history.iter().map(|defined| {
                let mut defined = defined.clone();
                defined.definition.generation = first.0;
                defined
            }).collect();
            self.tables.insert(table, Arc::new(emptied));
        }
        self.typed = Default::default();
    }

    /// The version below which no read at or after `horizon` shows a row of `table`: a drop hides every row written before
    /// it from each definition that follows, and the reads that resolve to an earlier definition are over. With a later
    /// `horizon` the bound only rises. A dropped table that was not defined again shows no row at all. `None` where no such
    /// drop is known.
    pub fn dead_below(&self, table: &TableRef, horizon: Timestamp) -> Option<Version> {
        line::dead_below(&lines(self.tables.get(table)?), horizon.0).map(Version)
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
        self.tables.get(table)?.last().map(|defined| defined.basis)
    }

    pub fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.tables.keys().filter_map(move |table| {
            let definition = self.definition(table, basis);
            if definition_step::stands(definition.map(|definition| definition.dropped)) { Some((table, definition?)) } else { None }
        })
    }

    /// The catalog entries of the ordered and active side indexes at this basis.
    pub(crate) fn index_declarations(&self, basis: Basis) -> Vec<rtdb_format::derived::IndexDeclaration> {
        let mut declarations = Vec::new();
        for (table, definition) in self.tables(basis) {
            declarations.extend(definition.indexes.values().filter_map(|index| self.ordered_declaration(table, index, basis)));
            declarations.extend(definition.side_indexes.values().cloned());
        }
        declarations
    }

    pub(crate) fn index_declaration(&self, table: &TableRef, name: &str, basis: Basis) -> Option<rtdb_format::derived::IndexDeclaration> {
        let definition = self.definition(table, basis).filter(|definition| !definition.dropped)?;
        if let Some(index) = definition.indexes.get(name) {
            self.ordered_declaration(table, index, basis)
        } else {
            definition.side_indexes.get(name).cloned()
        }
    }

    fn ordered_declaration(&self, table: &TableRef, index: &IndexDefinition, basis: Basis) -> Option<rtdb_format::derived::IndexDeclaration> {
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
            if !rtdb_value::budget::count_admits_one(history.len(), limit) {
                evict_superseded(&mut history, floor);
            }
            if !rtdb_value::budget::count_admits_one(history.len(), limit) {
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
    fn a_cap_below_the_newest_definition_of_an_exempt_table_is_refused_and_a_branch_shows_none_of_its_rows() {
        let (docs, ledger) = (TableRef::new("public", "docs"), TableRef::new("public", "ledger"));
        let mut definitions = Definitions::default();
        for (table, at, dropped, rewind_exempt) in [(&ledger, 2, false, true), (&docs, 6, false, false), (&ledger, 4, true, true)] {
            let cut = Cut { basis: Basis::new([1; 16], at), system_time: Timestamp(at as i64 * 10) };
            let definition = BranchTable { generation: at, dropped, rewind_exempt, ..BranchTable::default() };
            definitions.define(table.clone(), definition, cut, Timestamp::MIN, 16).unwrap();
        }
        assert_eq!(definitions.rewind_exempt_tables().collect::<Vec<_>>(), [&ledger]);
        definitions.require_exempt_defined_by(4).unwrap();
        assert_eq!(definitions.require_exempt_defined_by(3).unwrap_err().code, rtdb_history::errors::RESTORE_EXEMPT_DEFINITION);
        definitions.empty_exempt_tables(Version(9));
        let generations = |table: &TableRef| definitions.tables.get(table).unwrap().iter().map(|defined| defined.definition.generation).collect::<Vec<_>>();
        assert_eq!((generations(&ledger), generations(&docs)), (vec![9, 9], vec![6]));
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
