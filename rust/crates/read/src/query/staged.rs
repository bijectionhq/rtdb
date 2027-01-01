use std::{collections::BTreeMap, sync::Arc};

use rtdb_storage_encoding::row_key::{row_key, split_key};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};

use crate::filter::Predicate;
use rtdb_schema::model::{MAX_KEY_BYTES, Row, TableDef, ValidTime};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;
use admission::EditIssue;

pub const MAX_STAGED_EDITS: usize = 1024;
pub const MAX_STAGED_BYTES: usize = 1 << 20;

/// The replacement timeline for each edited key of the query's table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Staged {
    #[serde(deserialize_with = "split_rows")]
    rows: BTreeMap<Vec<u8>, Option<Arc<Row>>>,
    pub instant_series: Vec<rtdb_series::instant::Edit>,
}

/// Refuses a key that has no place and id, which [`Staged::keys`] could not name.
fn split_rows<'de, D: Deserializer<'de>>(from: D) -> Result<BTreeMap<Vec<u8>, Option<Arc<Row>>>, D::Error> {
    let rows = BTreeMap::<Vec<u8>, Option<Arc<Row>>>::deserialize(from)?;
    if rows.keys().any(|key| split_key(key).is_none()) { return Err(D::Error::custom("Malformed staged key")); }
    Ok(rows)
}

fn checked_row_key(place: &[u8], id: &[u8]) -> Option<Vec<u8>> {
    admission::valid_address(place.len(), id.len(), MAX_KEY_BYTES).then(|| row_key(place, id))
}

fn check_row(key: &[u8], replacement: Option<&Row>, predicate: &Predicate, def: &TableDef) -> Result<(), String> {
    let (place, id) = split_key(key).ok_or("Malformed staged key")?;
    let address = admission::valid_address(place.len(), id.len(), MAX_KEY_BYTES);
    let payload = replacement.map(|row| admission::replacement_fits(
        row.key.prefix.as_slice() == place, row.key.suffix.as_slice() == id, ValidTime::new(row.valid.from, row.valid.to).is_some(),
    ));
    match admission::edit_issue(address, predicate.admits_place(&place), payload) {
        Some(EditIssue::Address) => Err("A staged key must belong to a selected place of the query's table".into()),
        Some(EditIssue::Payload) => Err("A staged row must have a valid key and valid-time range".into()),
        None => match replacement { Some(row) => row.conforms(def), None => Ok(()) },
    }
}

fn check_series_edit(
    edit: &rtdb_series::instant::Edit, predicate: &Predicate, def: &TableDef, prior: usize,
) -> Result<usize, String> {
    let sample = match &edit.op {
        rtdb_series::instant::Op::Put(sample) => Some(sample),
        rtdb_series::instant::Op::Point(_) | rtdb_series::instant::Op::Span { .. } => None,
    };
    let payload = sample.map(|row| admission::sample_fits(
        def.expires, row.accepted_micros.is_some(), row.expires_micros.is_some(), row.expires_after_micros.is_some(),
    ));
    let address = admission::series_address(edit.valid(), edit.table == predicate.table);
    match admission::edit_issue(address, predicate.admits_place(&edit.place), payload) {
        Some(EditIssue::Address) => return Err("Invalid staged series address or operation".into()),
        Some(EditIssue::Payload) => return Err("Staged expiry requires a lifetime".into()),
        None => {}
    }
    series_bytes(edit, sample, prior).ok_or_else(|| "A staged overlay exceeds 1 MiB".to_owned())
}

fn series_bytes(
    edit: &rtdb_series::instant::Edit, sample: Option<&rtdb_series::instant::Sample>, prior: usize,
) -> Option<usize> {
    let charge = |prior, more| admission::charge_bytes(prior, more, MAX_STAGED_BYTES);
    let mut bytes = [
        edit.place.len(), edit.series_id.len(), edit.label.len(), edit.key_payload.len(),
        edit.table.schema.len(), edit.table.name.len(), 16,
    ].into_iter().fold(Some(prior), charge);
    if let Some(sample) = sample {
        bytes = [sample.label.len(), sample.value.len()].into_iter()
            .chain(sample.units.iter().map(Vec::len)).fold(bytes, charge);
    }
    bytes
}

impl Staged {
    pub fn new(additions: Vec<Row>, retractions: Vec<(Vec<u8>, Vec<u8>)>) -> Result<Self, String> {
        const BAD_RETRACTION: &str = "A staged retraction must name a distinct, valid row key";
        if !admission::edits_fit(additions.len(), retractions.len(), MAX_STAGED_EDITS) {
            return Err("A staged overlay has at most 1024 edits".into());
        }
        let mut edits: BTreeMap<Vec<u8>, Option<Arc<Row>>> = BTreeMap::new();
        let mut bytes = Some(0);
        for (place, id) in retractions {
            bytes = admission::charge_key(bytes, place.len(), id.len(), MAX_STAGED_BYTES);
            let key = checked_row_key(&place, &id).ok_or(BAD_RETRACTION)?;
            let prior = edits.insert(key, None).map(|prior| prior.is_some());
            if !admission::accepts_edit(prior, false) { return Err(BAD_RETRACTION.into()); }
        }
        Self::add_rows(edits, bytes, additions)
    }

    fn add_rows(
        mut edits: BTreeMap<Vec<u8>, Option<Arc<Row>>>, mut bytes: Option<usize>, additions: Vec<Row>,
    ) -> Result<Self, String> {
        const BAD_ADDITION: &str = "A staged addition must name a distinct, valid row key";
        for row in additions {
            bytes = admission::charge_bytes(bytes, row.charged_bytes(), MAX_STAGED_BYTES);
            let key = checked_row_key(&row.key.prefix, &row.key.suffix).ok_or(BAD_ADDITION)?;
            let prior = edits.insert(key, Some(Arc::new(row))).map(|prior| prior.is_some());
            if !admission::accepts_edit(prior, true) { return Err(BAD_ADDITION.into()); }
        }
        if bytes.is_none() {
            return Err("A staged overlay exceeds 1 MiB".into());
        }
        Ok(Self { rows: edits, instant_series: Vec::new() })
    }

    pub fn check(&self, predicate: &Predicate, def: &TableDef) -> Result<(), String> {
        if !admission::storage_fits(def.instant_series(), self.rows.len(), self.instant_series.len(), MAX_STAGED_EDITS) {
            return Err("Staged edits must match the table storage and edit limit".into());
        }
        self.instant_series.iter().try_fold(0, |bytes, edit| check_series_edit(edit, predicate, def, bytes))?;
        for (key, replacement) in &self.rows {
            check_row(key, replacement.as_deref(), predicate, def)?;
        }
        Ok(())
    }

    #[allow(clippy::expect_used, reason = "`new` writes each key from a place and an id, and `split_rows` refuses any other key.")]
    pub fn keys(&self) -> impl Iterator<Item = (Vec<u8>, &[u8])> {
        self.rows.keys().map(|key| split_key(key).expect("a checked staged key has a place and an id"))
    }

    /// Every edit in key order, including additions that will have expired at a particular read cut.
    pub fn changes(&self) -> impl Iterator<Item = ((Vec<u8>, &[u8]), Option<&Row>)> {
        self.keys().zip(self.rows.values().map(Option::as_deref))
    }

    pub fn edits(&self, key: &[u8]) -> bool { self.rows.contains_key(key) }

    pub fn additions(&self, now: i64) -> impl Iterator<Item = &Row> {
        self.rows.values().filter_map(Option::as_deref).filter(move |row| row.live_at(now))
    }

    pub fn is_empty(&self) -> bool { admission::empty(self.rows.len(), self.instant_series.len()) }
}

#[test]
fn a_replacement_keeps_its_own_key_and_a_second_addition_refuses() {
    let row = Row {
        key: rtdb_schema::model::PrimaryKey { prefix: b"one".to_vec(), suffix: b"id".to_vec() }, valid: ValidTime::ALWAYS, expires: None,
        units: Default::default(), columns: Default::default(),
    };
    let key = (row.key.prefix.clone(), row.key.suffix.clone());
    let staged = Staged::new(vec![row.clone()], vec![key.clone()]).unwrap();
    assert!(staged.edits(&row.key()));
    assert_eq!(staged.changes().next(), Some(((row.key.prefix.clone(), row.key.suffix.as_slice()), Some(&row))));
    assert!(Staged::new(vec![row.clone(), row], vec![key.clone()]).is_err());
    assert!(Staged::new(vec![], vec![key.clone(), key]).is_err());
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
    use crate::filter::ValidSelect;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_schema::model::{ColumnDef, ColumnType, TableName};
    let table = TableName::new("app", "samples").unwrap();
    let def = TableDef {
        table: table.clone(), valid_mode: rtdb_schema::model::ValidMode::Instant, expires: false,
        indexes: vec![], primary_key: vec!["_id".into()], partition_by: None,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(),
    };
    let predicate = Predicate {
        table: table.clone(), partition_in: [vec![1]].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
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
