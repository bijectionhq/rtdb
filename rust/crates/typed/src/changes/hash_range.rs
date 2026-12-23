use std::collections::BTreeSet;

use rtdb_value::{
    error::{Anomaly, IncorrectKind, Kind, Result},
};
use rtdb_domain::{
    cell::KeyHashRange,
};

use crate::{interest::{ChangeProjection, Selection}, model::{MAX_KEY_BYTES, TableName, declared_identifier}};
use super::KeySelector;

/// One keyed feed over a table and an exact logical place.
pub struct KeyedSelection {
    rows: Selection,
    range: KeyHashRange,
    key: KeySelector,
}

impl KeyedSelection {
    pub fn row_id(table: TableName, place: Vec<u8>, range: KeyHashRange, ids_only: bool) -> Result<Self> {
        Self::new(table, place, range, KeySelector::RowId, ids_only)
    }

    pub fn new(table: TableName, place: Vec<u8>, range: KeyHashRange, key: KeySelector, ids_only: bool) -> Result<Self> {
        if place.is_empty() || place.len() > MAX_KEY_BYTES {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A keyed feed requires an exact typed place"));
        }
        if matches!(&key, KeySelector::DeclaredColumn(column) if !declared_identifier(column)) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A keyed feed requires a valid declared column name"));
        }
        let rows = Selection { table, places: BTreeSet::from([place]), families: BTreeSet::new(), filter: None, projection: if ids_only { ChangeProjection::Ids } else { ChangeProjection::Full } };
        Ok(Self { rows, range, key })
    }

    pub fn rows(&self) -> &Selection { &self.rows }

    #[allow(clippy::expect_used, reason = "Only `new` makes a keyed selection, with exactly one place.")]
    pub fn place(&self) -> &[u8] { self.rows.places.first().expect("a keyed feed names one place") }

    pub fn range(&self) -> KeyHashRange { self.range }

    pub fn key(&self) -> &KeySelector { &self.key }
}
