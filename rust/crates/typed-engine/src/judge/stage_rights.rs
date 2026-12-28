//! Whether the caller of a Stage may write the rows whose units its part names.
//!
//! A Stage refuses a part that names a closed unit, long before the publication is decided. The refusal tells of an erase. So the
//! rights to the row are judged first, as the judge does before it looks at a unit: with the same gate, on the rows that stand
//! now. The caller judges them whether or not a unit is closed, so that the refusal of a right says nothing of an erase.

#[path = "stage_rights_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stage_rights_step;
use rtdb_typed_model::{
    model::{KEY_PREFIX, Row, TableDef, TableName},
    submit::{edit_time::{or_always, written}, DeleteValidTime, Instant, Mutation, PutRow},
};
use stage_rights_step as step;

use {rtdb_domain::scope::DecisionScope, rtdb_storage_encoding::row_key::row_key, rtdb_value::timestamp::Timestamp};

use super::{replaced::{label, may_edit, Edit, Standing}, write_gate::{may_change, Written}};

/// A staged write that names units, and the row that they go with.
pub struct UnitWrite<'a> {
    pub table: &'a TableName,
    place: &'a [u8],
    id: &'a [u8],
    change: Change<'a>,
}

enum Change<'a> {
    Put(&'a PutRow),
    Delete,
    Retract(Option<Instant>, Option<Instant>),
}

impl<'a> UnitWrite<'a> {
    /// `None` for a mutation that names no unit.
    pub fn of(op: &'a Mutation) -> Option<Self> {
        match op {
            Mutation::Put { table, row } =>
                step::unit_write(!row.units.is_empty(),
                    Self { table, place: &row.place, id: &row.id, change: Change::Put(row) }),
            Mutation::Delete { table, place, id, units } =>
                step::unit_write(step::names_units(units.len()), Self { table, place, id, change: Change::Delete }),
            Mutation::Retract { table, place, id, from, to, units } =>
                step::unit_write(step::names_units(units.len()), Self { table, place, id, change: Change::Retract(*from, *to) }),
            _ => None,
        }
    }

    pub fn key(&self) -> Vec<u8> { row_key(self.place, self.id) }

    /// Whether the caller may make this write over the versions `stored` at its key. `column` labels the table.
    pub fn is_admitted(
        &self, def: &TableDef, column: Option<&str>, stored: &[Row], visibility: &DecisionScope, time: Timestamp,
    ) -> bool {
        let Some(column) = column else { return true };
        let may = |label: Option<&[u8]>| {
            may_change(Written::Row(label), visibility.writes_every_label(), |label| visibility.admits_write_label(label))
        };
        if !step::place_allowed(column == KEY_PREFIX, || may(Some(self.place))) { return false; }
        let allows = |edit: Edit, writable: &dyn Fn(Option<&[u8]>) -> bool| {
            let held: Vec<Standing> = stored.iter().map(|row| Standing {
                valid: row.valid, live: row.live_at(time.0), writable: writable(row.scope_label(column)),
            }).collect();
            may_edit(edit, &held)
        };
        let standing = || standing_row(stored, time);
        match self.change {
            Change::Put(put) => {
                let label = label(column == KEY_PREFIX, self.place, super::stated_label(put, column));
                let valid = or_always(written(def.valid_time(), put.valid_from, put.valid_to, time));
                step::put_allowed(may(label), || allows(Edit::OverLive(valid), &may))
            }
            Change::Delete => {
                let ended = DeleteValidTime::of(def.valid_time()).at(time.0);
                step::delete_allowed(standing().is_some(), || allows(Edit::OverEvery(ended), &may))
            }
            Change::Retract(from, to) => {
                let ended = or_always(Instant::retract_interval(from, to, time));
                allows(Edit::OverLive(ended), &|label| step::retract_allowed(visibility.require(true, label).is_ok(), || may(label)))
            }
        }
    }
}

fn standing_row(stored: &[Row], time: Timestamp) -> Option<&Row> {
    stored.iter().find(|row| step::standing(row.valid.contains(time.0), || row.live_at(time.0)))
}

#[cfg(test)]
mod tests {
    use rtdb_typed_model::{model::{ValidTime, Value}, submit::Term};
    use std::collections::{BTreeMap, BTreeSet};

    use rtdb_domain::scope::{ScopeGrant, ScopeFilter};

    use super::*;

    const NOW: Timestamp = Timestamp(10);

    fn team() -> DecisionScope {
        let team = BTreeSet::from([b"team".to_vec()]);
        ScopeFilter::Scoped { labels: ScopeGrant { read: team.clone(), write: team } }.for_decision()
    }

    fn def() -> TableDef {
        TableDef {
            table: TableName::new("app", "rows").unwrap(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(),
            expires: false, primary_key: vec!["_id".into()], partition_by: None,
        }
    }

    fn put(label: &[u8], place: &[u8]) -> Mutation {
        Mutation::Put { table: def().table, row: PutRow {
            id: b"row".to_vec(), place: place.to_vec(), units: [b"unit".to_vec()].into(), valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::from([("label".to_owned(), Term::Value(Value::Binary(label.to_vec())))]),
        } }
    }

    fn delete(place: &[u8]) -> Mutation {
        Mutation::Delete { table: def().table, place: place.to_vec(), id: b"row".to_vec(), units: [b"unit".to_vec()].into() }
    }

    fn stored(label: &[u8]) -> Row {
        Row {
            id: b"row".to_vec(), place: b"home".to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("label".to_owned(), Value::Binary(label.to_vec()))]),
        }
    }

    fn admitted(op: &Mutation, column: Option<&str>, stored: &[Row], visibility: &DecisionScope) -> bool {
        UnitWrite::of(op).unwrap().is_admitted(&def(), column, stored, visibility, NOW)
    }

    /// Unrun.
    #[test]
    fn a_staged_write_needs_the_label_that_it_states_and_the_one_that_it_replaces() {
        let (own, other) = (stored(b"team"), stored(b"other"));
        let label = Some("label");
        assert!(admitted(&put(b"team", b"home"), label, &[], &team()) && admitted(&put(b"team", b"home"), label, &[own.clone()], &team()));
        assert!(!admitted(&put(b"other", b"home"), label, &[], &team()));
        assert!(!admitted(&put(b"team", b"home"), label, &[other.clone()], &team()));
        assert!(admitted(&delete(b"home"), label, &[own], &team()) && admitted(&delete(b"home"), label, &[], &team()));
        assert!(!admitted(&delete(b"home"), label, &[other.clone()], &team()));
        assert!(admitted(&delete(b"home"), label, &[other.clone()], &DecisionScope::unrestricted()));
        assert!(admitted(&delete(b"home"), None, &[other], &team()), "a table without labels is open");
        assert!(admitted(&delete(b"team"), Some(KEY_PREFIX), &[], &team()) && !admitted(&delete(b"home"), Some(KEY_PREFIX), &[], &team()));
    }

    /// Unrun.
    #[test]
    fn a_write_without_units_is_left_to_its_publication() {
        let op = Mutation::Delete { table: def().table, place: b"home".to_vec(), id: b"row".to_vec(), units: BTreeSet::new() };
        assert!(UnitWrite::of(&op).is_none());
    }
}
