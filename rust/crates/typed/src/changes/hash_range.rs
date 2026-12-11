use std::collections::BTreeSet;

use rtdb_value::{
    cell::KeyHashRange,
    error::{Anomaly, IncorrectKind, Kind, Result},
};

use crate::{interest::Selection, model::{MAX_KEY_BYTES, TableName}};

/// One keyed feed over a table and an exact logical place.
pub struct KeyedSelection {
    rows: Selection,
    range: KeyHashRange,
}

impl KeyedSelection {
    pub fn row_id(table: TableName, place: Vec<u8>, range: KeyHashRange, ids_only: bool) -> Result<Self> {
        if place.is_empty() || place.len() > MAX_KEY_BYTES {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A keyed feed requires an exact typed place"));
        }
        let rows = Selection { table, places: BTreeSet::from([place]), families: BTreeSet::new(), filter: None, ids_only };
        Ok(Self { rows, range })
    }

    pub fn rows(&self) -> &Selection { &self.rows }

    pub fn place(&self) -> &[u8] { self.rows.places.first().expect("a keyed feed names one place") }

    pub fn range(&self) -> KeyHashRange { self.range }
}
