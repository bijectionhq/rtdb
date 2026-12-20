//! A durable duty stored as two ordinary rows of one placed custody table.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::row_deadline::{Edit, valid_time};
use rtdb_value::place::{row_key, split_key};
use uuid::Uuid;

use crate::{
    filter::{Column, Filter, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, MAX_KEY_BYTES, MAX_ROW_UNITS, PlaceBy, Row, TableDef, TableName, ValidTime, Value},
    query::{Projection, Query, Shape},
    submit::{Guard, Key, RowDeadlineAddress, RowDeadlineEdit},
};

pub const PURPOSE: &str = "duty";
pub const PAYLOAD: &str = "payload";
const WAKE_ID: u8 = 0;
const PAYLOAD_ID: u8 = 1;

/// A dedicated duty table at the custody member, declared before any duty is enrolled.
pub fn definition(table: TableName) -> TableDef {
    TableDef {
        table,
        columns: vec![ColumnDef { name: PAYLOAD.into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: vec![],
        instant_series: false,
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
        domain: None,
    }
}

/// The place and independently allocated opaque identity are both properties of custody.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DutyAddress {
    table: TableName,
    place: Vec<u8>,
    id: Uuid,
}

pub struct Enrollment {
    pub guard: Guard,
    pub rows: [Row; 2],
    pub deadline: RowDeadlineEdit,
}

impl DutyAddress {
    pub fn new(table: TableName, place: Vec<u8>, id: Uuid) -> Option<Self> {
        (!place.is_empty() && place.len() <= MAX_KEY_BYTES && !id.is_nil()).then_some(Self { table, place, id })
    }

    /// Recover the duty's address from an R7 fired wake within the caller's custody member.
    pub fn from_deadline(table: TableName, key: &[u8], purpose: &str) -> Option<Self> {
        if purpose != PURPOSE { return None; }
        let (place, id) = split_key(key)?;
        let (&WAKE_ID, id) = id.split_first()? else { return None; };
        Self::new(table, place.to_vec(), Uuid::from_slice(id).ok()?)
    }

    pub fn table(&self) -> &TableName { &self.table }
    pub fn place(&self) -> &[u8] { &self.place }

    /// Wake first, protected payload second.
    pub fn row_ids(&self) -> [Vec<u8>; 2] {
        [WAKE_ID, PAYLOAD_ID].map(|kind| {
            let mut id = vec![kind];
            id.extend_from_slice(self.id.as_bytes());
            id
        })
    }

    fn predicate(&self, ids: impl IntoIterator<Item = Vec<u8>>) -> Predicate {
        Predicate {
            table: self.table.clone(),
            places: BTreeSet::from([self.place.clone()]),
            families: BTreeSet::new(),
            valid: ValidSelect::All,
            filter: Some(Filter::In { column: Column::Id, values: ids.into_iter().map(Value::Id).collect() }),
        }
    }

    /// Apply both puts and the arm in one guarded submit at custody.
    pub fn enrollment(&self, payload: Vec<u8>, units: BTreeSet<Vec<u8>>, at_micros: i64) -> Option<Enrollment> {
        if units.is_empty() || units.len() > MAX_ROW_UNITS
            || units.iter().any(|unit| unit.is_empty() || unit.len() > MAX_KEY_BYTES) || !valid_time(at_micros)
        {
            return None;
        }
        let [wake, body] = self.row_ids();
        let row = |id, units, columns| Row {
            id, place: self.place.clone(), units, valid: ValidTime::ALWAYS, expires: None, columns,
        };
        Some(Enrollment {
            guard: Guard::Absent { predicate: self.predicate([wake.clone()]) },
            deadline: RowDeadlineEdit {
                address: RowDeadlineAddress {
                    key: Key { table: self.table.table_ref(), bytes: row_key(&self.place, &wake).into() },
                    role: PURPOSE.into(),
                },
                edit: Edit::Set { at_micros },
            },
            rows: [
                row(wake, BTreeSet::new(), BTreeMap::new()),
                row(body, units, BTreeMap::from([(PAYLOAD.into(), Value::Binary(payload))])),
            ],
        })
    }

    /// Read both rows at one admitted cut after finding the wake in the fired index.
    pub fn query(&self) -> Query {
        Query {
            predicate: self.predicate(self.row_ids()),
            shape: Shape::Rows { project: Projection::All, order: vec![], limit: 2, after: None },
            staged: Default::default(),
            section_after: None,
        }
    }

    /// Guard the completion at the cut that returned `wake`, then delete both rows in the selected arm.
    /// The wake's deletion consumes the event and invalidates a concurrent completion from that cut.
    pub fn completion_guard(&self, wake: &Row, since: u64) -> Option<Guard> {
        let [id, _] = self.row_ids();
        (wake.place == self.place && wake.id == id && wake.units.is_empty()
            && matches!(wake.columns.get(PAYLOAD), None | Some(Value::Null)))
            .then(|| Guard::Unchanged { predicate: self.predicate([id]), since })
    }
}
