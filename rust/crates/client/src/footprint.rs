//! What a submission depends on and changes, as far as its place in the queue is concerned.
use std::collections::{BTreeMap, BTreeSet};

use rtdb_typed::{filter::Predicate, submit::{Condition, Guard, Mutation, Submit}};
use rtdb_value::{id::TableRef, place::row_key, retry_identity::RetryIdentity};

use crate::submission_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_step;
use reach_step::Reach;

/// Two submissions whose footprints meet are decided in the order in which they were made.
///
/// The footprint may be wider than the truth and never narrower. A guard counts like a write, so two submissions that only
/// guard the same row also wait for each other.
#[derive(Debug, PartialEq, Eq)]
pub struct Footprint {
    retry: RetryIdentity,
    /// None means the request does not say which rows it reaches.
    tables: Option<BTreeMap<TableRef, Rows>>,
}

#[derive(Debug, PartialEq, Eq)]
enum Rows {
    /// By storage key.
    These(BTreeSet<Vec<u8>>),
    All,
}

impl Rows {
    fn meets(&self, other: &Self) -> bool {
        let shared = match (self, other) {
            (Self::These(these), Self::These(those)) => !these.is_disjoint(those),
            (Self::All, _) | (_, Self::All) => false,
        };
        reach_step::rows_meet(matches!(self, Self::All), matches!(other, Self::All), shared)
    }
}

impl Footprint {
    /// Start a projection before lowering the payload. Adapters must include both
    /// branches, all guards and edits, and use a barrier for unknown reach.
    pub fn new(retry: RetryIdentity) -> Self { Self { retry, tables: Some(BTreeMap::new()) } }

    /// Take a database-wide turn, including against unrelated tables.
    pub fn barrier(&mut self) { self.tables = None; }

    /// Include a logical row at its storage key.
    pub fn write(&mut self, table: TableRef, place: &[u8], id: &[u8]) {
        self.row(table, row_key(place, id));
    }

    pub fn of(request: &Submit) -> Self {
        let mut footprint = Self::new(request.retry_key.clone());
        if request.fence_lineage.is_some() {
            footprint.barrier();
            return footprint;
        }
        for guard in &request.guards { footprint.guard(guard); }
        for op in request.all_ops() { footprint.op(op); }
        if let Some(alternative) = &request.alternative { footprint.condition(request, &alternative.condition); }
        footprint
    }

    /// What selects the alternative of `request`.
    fn condition(&mut self, request: &Submit, condition: &Condition) {
        match condition {
            Condition::Guards(group) => for guard in group.guards() { self.guard(guard); },
            Condition::Adds(group) => for add in group.adds() { self.row(add.table.table_ref(), row_key(&add.place, &add.id)); },
            Condition::AdmittedBoundFit(_) => self.barrier(),
            // They look for other holders of a value, or at a total, anywhere in the tables that they name.
            Condition::RequireUnique(_) | Condition::RequireUniqueAll(_) | Condition::ScopedUnique(_) => {
                for table in request.tables() { self.table(table.table_ref()); }
            }
        }
    }

    pub fn meets(&self, other: &Self) -> bool {
        submission_step::serial(self.retry == other.retry, self.tables.is_none(), other.tables.is_none()) || self.shares_rows(other)
    }

    /// Whether both take a row of one table. A footprint that does not say what it reaches shares rows with every other.
    fn shares_rows(&self, other: &Self) -> bool {
        let (Some(these), Some(those)) = (&self.tables, &other.tables) else { return true };
        these.iter().any(|(table, rows)| those.get(table).is_some_and(|others| rows.meets(others)))
    }

    fn row(&mut self, table: TableRef, key: Vec<u8>) {
        let Some(tables) = &mut self.tables else { return };
        if let Rows::These(keys) = tables.entry(table).or_insert_with(|| Rows::These(BTreeSet::new())) { keys.insert(key); }
    }

    pub fn table(&mut self, table: TableRef) {
        if let Some(tables) = &mut self.tables { tables.insert(table, Rows::All); }
    }

    fn guard(&mut self, guard: &Guard) {
        let Some(predicate) = guard.predicate() else {
            self.barrier();
            return;
        };
        self.read(predicate);
    }

    /// Evidence over a selection covers the full set of dependency tables.
    pub fn observe(&mut self, predicate: &Predicate) {
        for table in predicate.selected_tables() { self.table(table.table_ref()); }
    }

    /// A plain predicate can narrow its reach only on one exact place.
    pub fn read(&mut self, predicate: &Predicate) {
        let single = submission_step::single_place(predicate.places.len(), !predicate.families.is_empty(), predicate.has_membership());
        let id = predicate.point_id();
        match (reach_step::read_reach(single, id.is_some()), id, predicate.places.first()) {
            (Reach::Selection, ..) => self.observe(predicate),
            (Reach::Row, Some(id), Some(place)) => self.write(predicate.table.table_ref(), place, id),
            (Reach::Row | Reach::Table, ..) => self.table(predicate.table.table_ref()),
        }
    }

    fn op(&mut self, op: &Mutation) {
        match op {
            Mutation::Put { table, row } | Mutation::PutBound { table, row, .. } => self.row(table.table_ref(), row_key(&row.place, &row.id)),
            Mutation::Delete { table, place, id, .. } | Mutation::Retract { table, place, id, .. } => {
                self.row(table.table_ref(), row_key(place, id));
            }
            Mutation::Add(add) => self.row(add.table.table_ref(), row_key(&add.place, &add.id)),
            Mutation::Delta(delta) => self.row(delta.table.table_ref(), row_key(&delta.place, &delta.id)),
            Mutation::InstantSeries(edit) => self.row(edit.table.table_ref(), row_key(&edit.place, &edit.series_id)),
            Mutation::RowDeadline(edit) => self.row(edit.address.key.table.clone(), edit.address.key.bytes.to_vec()),
            Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::PrepareIndex { .. }
            | Mutation::DropTable { .. } | Mutation::RequireUnique(_) | Mutation::Observe(_) | Mutation::Erase(_) | Mutation::Wakeup(_)
            | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) | Mutation::ExpireIndexStage(_)
            | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) => self.wide_op(op),
        }
    }

    /// An operation that names no single row. One that also names no table takes a database-wide turn.
    fn wide_op(&mut self, op: &Mutation) {
        match op {
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. }
            | Mutation::PrepareIndex { def, .. } => self.table(def.table.table_ref()),
            Mutation::DropTable { table, .. } => self.table(table.table_ref()),
            Mutation::RequireUnique(condition) => self.table(condition.table.table_ref()),
            Mutation::Observe(guard) => self.guard(guard),
            _ => self.barrier(),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use rtdb_typed::{
        filter::{Column, Compare, Filter, Predicate, ValidSelect},
        model::{TableName, Value},
        submit::EraseUnits,
    };

    use super::*;

    pub(crate) fn delete(table: &str, id: u8) -> Mutation {
        Mutation::Delete { table: TableName::new("app", table).unwrap(), place: b"one".to_vec(), id: vec![id], units: BTreeSet::new() }
    }

    pub(crate) fn request(guards: Vec<Guard>, ops: Vec<Mutation>) -> Submit {
        Submit {
            database_id: [1; 32], retry_key: RetryIdentity::perpetual([1; 16]).unwrap(), guards, ops, alternative: None, within: None,
            fence_lineage: None, blinding: None,
        }
    }

    fn absent(table: &str, id: Option<u8>) -> Guard {
        Guard::Absent { predicate: Predicate {
            table: TableName::new("app", table).unwrap(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All,
            filter: id.map(|id| Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![id]) }),
        } }
    }

    fn meet(left: Submit, mut right: Submit) -> bool {
        right.retry_key = RetryIdentity::perpetual([2; 16]).unwrap();
        let (left, right) = (Footprint::of(&left), Footprint::of(&right));
        assert_eq!(left.meets(&right), right.meets(&left));
        left.meets(&right)
    }

    #[test]
    fn retries_meet_even_on_distinct_tables() {
        let left = Footprint::of(&request(vec![], vec![delete("a", 1)]));
        let right = Footprint::of(&request(vec![], vec![delete("b", 2)]));
        assert!(left.meets(&right));
    }

    #[test]
    fn one_exact_place_plus_a_family_cannot_narrow_to_a_point() {
        let mut guard = absent("a", Some(1));
        if let Guard::Absent { predicate } = &mut guard { predicate.families.insert(b"members".to_vec()); }
        assert!(meet(request(vec![guard], vec![]), request(vec![], vec![delete("a", 2)])));
    }

    #[test]
    fn only_the_same_row_of_the_same_table_meets() {
        let ops = |table, id| request(vec![], vec![delete(table, id)]);
        assert!(meet(ops("a", 1), ops("a", 1)));
        assert!(!meet(ops("a", 1), ops("a", 2)));
        assert!(!meet(ops("a", 1), ops("b", 1)));
    }

    #[test]
    fn a_guard_meets_the_writes_of_what_it_reads() {
        let write = || request(vec![], vec![delete("a", 1)]);
        assert!(meet(request(vec![absent("a", Some(1))], vec![]), write()));
        assert!(!meet(request(vec![absent("a", Some(2))], vec![]), write()));
        assert!(meet(request(vec![absent("a", None)], vec![]), write()));
        assert!(!meet(request(vec![absent("b", None)], vec![]), write()));
    }

    #[test]
    fn a_fence_lineage_orders_unrelated_rows() {
        let mut fenced = request(vec![], vec![delete("a", 1)]);
        fenced.fence_lineage = Some(rtdb_typed::fence::FenceLineageName::new("term").unwrap());
        assert!(meet(fenced, request(vec![], vec![delete("b", 2)])));
    }

    #[test]
    fn an_erase_meets_everything() {
        let erase = Mutation::Erase(EraseUnits { units: [vec![1; 16]].into(), permit: [1; 32], hold: None, requested_at: None });
        assert!(meet(request(vec![], vec![erase]), request(vec![], vec![delete("a", 1)])));
    }
}
