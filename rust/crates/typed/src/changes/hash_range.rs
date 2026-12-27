use std::collections::BTreeSet;

use rtdb_value::{
    error::{Anomaly, IncorrectKind, Kind, Result},
};
use rtdb_domain::{
    cell::KeyHashRange,
};

use crate::{interest::{ChangeProjection, Selection}, model::{MAX_KEY_BYTES, TableName, declared_identifier}};
use super::KeySelector;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyed_step;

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
        if !super::changes_step::keyed_place_valid(place.len(), MAX_KEY_BYTES) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A keyed feed requires an exact typed place"));
        }
        let declared = match &key {
            KeySelector::RowId => None,
            KeySelector::DeclaredColumn(column) => Some(declared_identifier(column)),
        };
        if !keyed_step::key_admitted(declared) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_feed_place_uses_the_inclusive_key_budget() {
        let table = TableName::new("app", "jobs").unwrap();
        let range = KeyHashRange::new(0, 1).unwrap();
        let feed = |size| KeyedSelection::row_id(table.clone(), vec![0; size], range, true);
        assert!(feed(0).is_err());
        assert_eq!(feed(1).unwrap().place(), &[0]);
        assert_eq!(feed(MAX_KEY_BYTES).unwrap().place().len(), MAX_KEY_BYTES);
        assert!(feed(MAX_KEY_BYTES + 1).is_err());
    }
}
