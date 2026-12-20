//! Selection-local evidence on a single complete point edit.
//! Only a retained-history owner can decide whether to issue it.
//! The digest detects a misrouted delivery inside an authenticated feed.
//! It does not authenticate a peer or replace the feed's coverage and authority checks.

use std::{borrow::Borrow, io::Write};

use rtdb_value::coord::Cut;
use sha2::{Digest, Sha256};

use super::{ChangeAction, RowChange};
use crate::{filter::ValidSelect, interest::{ChangeProjection, Selection}, model::{Row, TableDef, ValidTime, Value}};

/// Zero certifies no matching predecessor, one binds the delivered predecessor.
/// Absence of the entire value leaves history unknown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChangeTransition {
    pub binding: [u8; 32],
    pub matched: u32,
}

struct Sink(Sha256);

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

impl Sink {
    fn append(&mut self, value: impl serde::Serialize) {
        bincode::serialize_into(self, &value).expect("typed transition fields serialize into a digest");
    }
}

/// Hash the address and ordered cells of an admitted clear, atemporal image without copying them.
/// Callers independently check the row's valid time, expiry and units.
pub fn transition_columns<'a>(
    place: &[u8], id: &[u8], columns: impl ExactSizeIterator<Item = (&'a str, &'a Value)>,
) -> [u8; 32] {
    let mut sink = Sink(Sha256::new_with_prefix(b"rtdb.changes.image/v1\0"));
    sink.append((place, id, columns.len() as u64));
    for cell in columns { sink.append(cell); }
    sink.0.finalize().into()
}

/// Selected nulls remain distinct from omitted columns.
pub fn transition_image(row: &Row) -> [u8; 32] {
    transition_columns(&row.place, &row.id, row.columns.iter().map(|(key, value)| (key.as_str(), value)))
}

/// Embedded events use interest zero and the big-endian ordinal as their key.
pub fn transition_binding(
    selection: &Selection, valid: ValidSelect, commit: Cut, interest: u64, event_key: &[u8],
    place: &[u8], id: &[u8], prior: Option<[u8; 32]>, put: Option<[u8; 32]>,
) -> [u8; 32] {
    let normalized = selection.filter.as_ref().filter(|filter| filter.contains_place_set())
        .and_then(|_| selection.literal_union());
    let mut sink = Sink(Sha256::new_with_prefix(b"rtdb.changes.transition/v1\0"));
    sink.append((
        normalized.as_ref().unwrap_or(selection), valid, commit, interest, event_key, place, id, prior, put,
    ));
    sink.0.finalize().into()
}

// Arrow represents an absent struct member and a null member identically.
// Image sharing also equates all NaN payloads, while the digest observes their exact bits.
// Never bind a representation that the selected stream would change on decode.
fn stable_cell(value: &Value) -> bool {
    match value {
        Value::Float64(value) => !value.0.is_nan(),
        Value::Vector(items) => items.iter().all(|value| !value.0.is_nan()),
        Value::Point { lon, lat } => !lon.0.is_nan() && !lat.0.is_nan(),
        Value::Struct(fields) => fields.values().all(|cell| !cell.is_null() && stable_cell(cell)),
        Value::List(items) => items.iter().all(stable_cell),
        _ => true,
    }
}

impl<Image: Borrow<Row>> RowChange<Image> {
    /// Inspect the source *before* filtering, expiry or removal of unit memberships.
    /// The caller must separately establish complete history, visibility and writer identity.
    pub fn clear_point(&self, def: &TableDef, projection: &ChangeProjection) -> bool {
        let clear = |image: &Image| {
            let row = image.borrow();
            row.place == self.place && row.id == self.id && row.units.is_empty()
                && row.expires.is_none() && row.valid == ValidTime::ALWAYS
                && (*projection != ChangeProjection::Full || row.conforms(def).is_ok())
        };
        def.table == self.table && !def.valid_time() && !def.reads_written() && self.before.len() <= 1
            && self.before.iter().all(clear) && match &self.action {
                ChangeAction::Put(after) => clear(after),
                ChangeAction::Delete => true,
                _ => false,
            }
    }

    /// Bind the selected payload after matching. A bare delete carries no positive evidence.
    pub fn transition(
        &self, selection: &Selection, valid: ValidSelect, commit: Cut, interest: u64, event_key: &[u8],
    ) -> Option<ChangeTransition> {
        if selection.table != self.table || !selection.admits_place(&self.place)
            || selection.projection == ChangeProjection::Ids || valid != ValidSelect::All
            || self.before.len() > 1
        {
            return None;
        }
        let digest = |image: &Image| {
            let row = image.borrow();
            let shape = match &selection.projection {
                ChangeProjection::Full => row.columns.values().all(|cell| !cell.is_null()),
                ChangeProjection::Columns(names) => row.columns.keys().eq(names),
                ChangeProjection::Ids => false,
            };
            (shape && row.place == self.place && row.id == self.id && row.units.is_empty()
                && row.expires.is_none() && row.valid == ValidTime::ALWAYS
                && row.columns.values().all(stable_cell)).then(|| transition_image(row))
        };
        let prior = match self.before.first() {
            Some(row) => Some(digest(row)?),
            None => None,
        };
        let put = match &self.action {
            ChangeAction::Put(after) => Some(digest(after)?),
            ChangeAction::Delete if prior.is_some() => None,
            _ => return None,
        };
        Some(ChangeTransition {
            binding: transition_binding(selection, valid, commit, interest, event_key, &self.place, &self.id, prior, put),
            matched: u32::from(prior.is_some()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Value, stable_cell, transition_columns};
    use crate::model::{F32, F64};

    #[test]
    fn shared_images_must_preserve_float_bits() {
        let left = Value::Float64(F64(f64::NAN));
        let right = Value::Float64(F64(f64::from_bits(f64::NAN.to_bits() ^ 1)));
        assert_eq!(left, right);
        assert!(!stable_cell(&left));
        assert!(!stable_cell(&Value::List(vec![Value::Struct([("x".into(), right)].into())])));
        assert!(!stable_cell(&Value::Vector(vec![F32(f32::NAN)])));
        assert!(!stable_cell(&Value::Point { lon: F64(0.0), lat: F64(f64::NAN) }));
        let digest = |x| {
            let cell = Value::Float64(F64(x));
            assert!(stable_cell(&cell));
            transition_columns(b"p", b"id", [("x", &cell)].into_iter())
        };
        assert_ne!(digest(0.0), digest(-0.0));
    }
}
