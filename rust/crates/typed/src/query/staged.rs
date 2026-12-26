use std::{collections::BTreeMap, sync::Arc};

use rtdb_value::place::{row_key, split_key};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};

use crate::{filter::Predicate, model::{MAX_KEY_BYTES, Row, TableDef, ValidTime}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;

pub const MAX_STAGED_EDITS: usize = 1024;
pub const MAX_STAGED_BYTES: usize = 1 << 20;

/// The replacement timeline for each edited key of the query's table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Staged {
    #[serde(deserialize_with = "split_rows")]
    rows: BTreeMap<Vec<u8>, Option<Arc<Row>>>,
    pub instant_series: Vec<crate::instant::Edit>,
}

/// Refuses a key that has no place and id, which [`Staged::keys`] could not name.
fn split_rows<'de, D: Deserializer<'de>>(from: D) -> Result<BTreeMap<Vec<u8>, Option<Arc<Row>>>, D::Error> {
    let rows = BTreeMap::<Vec<u8>, Option<Arc<Row>>>::deserialize(from)?;
    if rows.keys().any(|key| split_key(key).is_none()) { return Err(D::Error::custom("Malformed staged key")); }
    Ok(rows)
}

impl Staged {
    pub fn new(additions: Vec<Row>, retractions: Vec<(Vec<u8>, Vec<u8>)>) -> Result<Self, String> {
        if !admission::edits_fit(additions.len(), retractions.len(), MAX_STAGED_EDITS) {
            return Err("A staged overlay has at most 1024 edits".into());
        }
        let mut edits: BTreeMap<Vec<u8>, Option<Arc<Row>>> = BTreeMap::new();
        let mut bytes = Some(0);
        for (place, id) in retractions {
            bytes = admission::charge_bytes(bytes, place.len(), MAX_STAGED_BYTES);
            bytes = admission::charge_bytes(bytes, id.len(), MAX_STAGED_BYTES);
            if !admission::valid_address(place.len(), id.len(), MAX_KEY_BYTES)
                || !admission::accepts_edit(edits.insert(row_key(&place, &id), None).map(|prior| prior.is_some()), false)
            {
                return Err("A staged retraction must name a distinct, valid row key".into());
            }
        }
        for row in additions {
            bytes = admission::charge_bytes(bytes, row.charged_bytes(), MAX_STAGED_BYTES);
            if !admission::valid_address(row.place.len(), row.id.len(), MAX_KEY_BYTES)
                || !admission::accepts_edit(edits.insert(row.key(), Some(Arc::new(row))).map(|prior| prior.is_some()), true)
            {
                return Err("A staged addition must name a distinct, valid row key".into());
            }
        }
        if bytes.is_none() {
            return Err("A staged overlay exceeds 1 MiB".into());
        }
        Ok(Self { rows: edits, instant_series: Vec::new() })
    }

    pub(super) fn check(&self, predicate: &Predicate, def: &TableDef) -> Result<(), String> {
        if !admission::storage_fits(def.instant_series(), self.rows.len(), self.instant_series.len(), MAX_STAGED_EDITS) {
            return Err("Staged edits must match the table storage and edit limit".into());
        }
        let charge = |prior, more| admission::charge_bytes(prior, more, MAX_STAGED_BYTES);
        let mut bytes = Some(0);
        for edit in &self.instant_series {
            if !edit.valid() || edit.table != predicate.table || !predicate.admits_place(&edit.place) {
                return Err("Invalid staged series address or operation".into());
            }
            bytes = [
                edit.place.len(), edit.series_id.len(), edit.label.len(), edit.key_payload.len(),
                edit.table.schema.len(), edit.table.name.len(), 16,
            ].into_iter().fold(bytes, charge);
            if let crate::instant::Op::Put(sample) = &edit.op {
                if !admission::sample_fits(
                    def.expires, sample.accepted_micros.is_some(),
                    sample.expires_micros.is_some(), sample.expires_after_micros.is_some(),
                ) {
                    return Err("Staged expiry requires a lifetime".into());
                }
                bytes = [sample.label.len(), sample.value.len()].into_iter()
                    .chain(sample.units.iter().map(Vec::len)).fold(bytes, charge);
            }
            if bytes.is_none() { return Err("A staged overlay exceeds 1 MiB".into()); }
        }
        for (key, replacement) in &self.rows {
            let (place, id) = split_key(key).ok_or("Malformed staged key")?;
            if !admission::valid_address(place.len(), id.len(), MAX_KEY_BYTES) || !predicate.admits_place(place) {
                return Err("A staged key must belong to a selected place of the query's table".into());
            }
            if let Some(row) = replacement {
                if row.place.as_slice() != place || row.id.as_slice() != id || ValidTime::new(row.valid.from, row.valid.to).is_none() {
                    return Err("A staged row must have a valid key and valid-time range".into());
                }
                row.conforms(def)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::expect_used, reason = "`new` writes each key from a place and an id, and `split_rows` refuses any other key.")]
    pub fn keys(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.rows.keys().map(|key| split_key(key).expect("a checked staged key has a place and an id"))
    }

    /// Every edit in key order, including additions that will have expired at a particular read cut.
    pub fn changes(&self) -> impl Iterator<Item = ((&[u8], &[u8]), Option<&Row>)> {
        self.keys().zip(self.rows.values().map(Option::as_deref))
    }

    pub fn edits(&self, key: &[u8]) -> bool { self.rows.contains_key(key) }

    pub fn additions(&self, now: i64) -> impl Iterator<Item = &Row> {
        self.rows.values().filter_map(Option::as_deref).filter(move |row| row.live_at(now))
    }

    pub fn is_empty(&self) -> bool { admission::empty(self.rows.len(), self.instant_series.len()) }
}

#[test]
fn a_decoded_overlay_refuses_a_key_without_a_place_and_an_id() {
    let staged = |key: Vec<u8>| bincode::serialize(&Staged { rows: [(key, None)].into(), instant_series: Vec::new() }).unwrap();
    assert!(bincode::deserialize::<Staged>(&staged(row_key(b"place", b"id"))).is_ok());
    assert!(split_key(&[]).is_none());
    assert!(bincode::deserialize::<Staged>(&staged(Vec::new())).is_err());
}

#[test]
fn series_staging_checks_table_and_place_before_selection() {
    use crate::{filter::ValidSelect, instant::{Edit, Op}, model::{ColumnDef, ColumnType, TableName}};
    let table = TableName::new("app", "samples").unwrap();
    let def = TableDef {
        table: table.clone(), valid_mode: crate::model::ValidMode::Instant, expires: false,
        indexes: vec![], domain: None, place_by: None,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(),
    };
    let predicate = Predicate {
        table: table.clone(), places: [vec![1]].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    };
    let mut staged = Staged::default();
    staged.instant_series.push(Edit {
        table, place: vec![1], series_id: vec![2], key_payload: vec![], label: vec![1], op: Op::Point(0),
    });
    assert!(staged.check(&predicate, &def).is_ok());
    let fixed = 16 + 3 + predicate.table.schema.len() + predicate.table.name.len();
    staged.instant_series[0].key_payload.resize(MAX_STAGED_BYTES - fixed, 0);
    assert!(staged.check(&predicate, &def).is_ok());
    staged.instant_series[0].key_payload.push(0);
    assert_eq!(staged.check(&predicate, &def).unwrap_err(), "A staged overlay exceeds 1 MiB");
    staged.instant_series[0].key_payload.clear();
    staged.instant_series[0].place = vec![3];
    assert!(staged.check(&predicate, &def).is_err());
    staged.instant_series[0].place = vec![1];
    staged.instant_series[0].table = TableName::new("app", "other").unwrap();
    assert!(staged.check(&predicate, &def).is_err());
}
