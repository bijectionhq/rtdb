//! What a submission depends on and changes, as far as its place in the queue is concerned.
use std::collections::{BTreeMap, BTreeSet};

use rtdb_typed::submit::{Condition, Guard, Mutation, Submit};
use rtdb_value::{id::TableRef, place::row_key};

/// Two submissions whose footprints meet are decided in the order in which they were made.
///
/// The footprint may be wider than the truth and never narrower. A guard counts like a write, so two submissions that only
/// guard the same row also wait for each other.
#[derive(Debug)]
pub(crate) enum Footprint {
    Tables(BTreeMap<TableRef, Rows>),
    /// The request does not say which rows it reaches.
    Database,
}

#[derive(Debug)]
pub(crate) enum Rows {
    /// By storage key.
    These(BTreeSet<Vec<u8>>),
    All,
}

impl Footprint {
    pub(crate) fn of(request: &Submit) -> Self {
        let mut footprint = Self::Tables(BTreeMap::new());
        for guard in &request.guards { footprint.guard(guard); }
        for op in request.all_ops() { footprint.op(op); }
        match request.alternative.as_ref().map(|alternative| &alternative.condition) {
            None => {}
            Some(Condition::Guards(group)) => for guard in group.guards() { footprint.guard(guard); },
            Some(Condition::Adds(group)) => for add in group.adds() { footprint.row(add.table.table_ref(), row_key(&add.place, &add.id)); },
            // They look for other holders of a value, or at a total, anywhere in the tables that they name.
            Some(Condition::RequireUnique(_) | Condition::RequireUniqueAll(_) | Condition::ScopedUnique(_) | Condition::AdmittedBoundFit(_)) => {
                for table in request.tables() { footprint.table(table.table_ref()); }
            }
        }
        footprint
    }

    pub(crate) fn meets(&self, other: &Self) -> bool {
        let (Self::Tables(these), Self::Tables(those)) = (self, other) else { return true };
        these.iter().any(|(table, rows)| those.get(table).is_some_and(|others| match (rows, others) {
            (Rows::These(these), Rows::These(those)) => !these.is_disjoint(those),
            (Rows::All, _) | (_, Rows::All) => true,
        }))
    }

    fn row(&mut self, table: TableRef, key: Vec<u8>) {
        let Self::Tables(tables) = self else { return };
        if let Rows::These(keys) = tables.entry(table).or_insert_with(|| Rows::These(BTreeSet::new())) { keys.insert(key); }
    }

    fn table(&mut self, table: TableRef) {
        if let Self::Tables(tables) = self { tables.insert(table, Rows::All); }
    }

    fn guard(&mut self, guard: &Guard) {
        let Some(predicate) = guard.predicate() else {
            *self = Self::Database;
            return;
        };
        let table = predicate.table.table_ref();
        match (predicate.point_id(), predicate.places.len(), predicate.places.first()) {
            (Some(id), 1, Some(place)) => self.row(table, row_key(place, id)),
            _ => self.table(table),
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
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. }
            | Mutation::PrepareIndex { def, .. } => self.table(def.table.table_ref()),
            Mutation::DropTable { table, .. } => self.table(table.table_ref()),
            Mutation::RequireUnique(condition) => self.table(condition.table.table_ref()),
            Mutation::Observe(guard) => self.guard(guard),
            Mutation::Erase(_) | Mutation::Reaction(_) | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_)
            | Mutation::ExpireIndexStage(_) | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_)
            | Mutation::SettleOwnerCounter(_) => *self = Self::Database,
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
    use rtdb_value::retry_identity::RetryIdentity;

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

    fn meet(left: Submit, right: Submit) -> bool {
        let (left, right) = (Footprint::of(&left), Footprint::of(&right));
        assert_eq!(left.meets(&right), right.meets(&left));
        left.meets(&right)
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
    fn an_erase_meets_everything() {
        let erase = Mutation::Erase(EraseUnits { units: [vec![1; 16]].into(), permit: [1; 32], hold: None, requested_at: None });
        assert!(meet(request(vec![], vec![erase]), request(vec![], vec![delete("a", 1)])));
    }
}
