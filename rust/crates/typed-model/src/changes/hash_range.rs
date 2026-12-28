use std::collections::BTreeSet;

use rtdb_value::{
    error::{Anomaly, IncorrectKind, Kind, Result},
};
use rtdb_domain::{
    cell::KeyHashRange,
};

use crate::interest::{ChangeProjection, Selection};
use rtdb_schema::model::{MAX_KEY_BYTES, TableName};

/// One feed over the rows of a table at an exact place whose ids hash into a range.
pub struct KeyedSelection {
    rows: Selection,
    range: KeyHashRange,
}

impl KeyedSelection {
    pub fn new(table: TableName, place: Vec<u8>, range: KeyHashRange, ids_only: bool) -> Result<Self> {
        if !super::changes_step::keyed_place_valid(place.len(), MAX_KEY_BYTES) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A keyed feed requires an exact typed place"));
        }
        let rows = Selection { table, partition_in: BTreeSet::from([place]), partition_prefixes: BTreeSet::new(), filter: None, projection: if ids_only { ChangeProjection::Ids } else { ChangeProjection::Full } };
        Ok(Self { rows, range })
    }

    pub fn rows(&self) -> &Selection { &self.rows }

    #[allow(clippy::expect_used, reason = "Only `new` makes a keyed selection, with exactly one place.")]
    pub fn place(&self) -> &[u8] { self.rows.partition_in.first().expect("a keyed feed names one place") }

    pub fn range(&self) -> KeyHashRange { self.range }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_feed_place_uses_the_inclusive_key_budget() {
        let table = TableName::new("app", "jobs").unwrap();
        let range = KeyHashRange::new(0, 1).unwrap();
        let feed = |size| KeyedSelection::new(table.clone(), vec![0; size], range, true);
        assert!(feed(0).is_err());
        assert_eq!(feed(1).unwrap().place(), &[0]);
        assert_eq!(feed(MAX_KEY_BYTES).unwrap().place().len(), MAX_KEY_BYTES);
        assert!(feed(MAX_KEY_BYTES + 1).is_err());
    }
}
