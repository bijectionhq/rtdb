//! Selection-local evidence on a single complete point edit.
//! Only a retained-history owner can decide whether to issue it.
//! The digest detects a misrouted delivery inside an authenticated feed.
//! It does not authenticate a peer or replace the feed's coverage and authority checks.

use std::borrow::Borrow;

use rtdb_storage_encoding::coord::Cut;

use super::{ChangeAction, RowChange, changes_step};
use rtdb_read::filter::ValidSelect;
use rtdb_storage_encoding::digest::Sha256Writer;
use crate::interest::{ChangeProjection, Selection};
use rtdb_schema::model::{Row, TableDef, ValidTime, Value};

#[path = "transition_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_step;
use transition_step as step;
use step::Edit;

/// Zero certifies no matching predecessor, one binds the delivered predecessor.
/// Absence of the entire value leaves history unknown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChangeTransition {
    pub binding: [u8; 32],
    pub matched: u32,
}

fn append_digest(sink: &mut Sha256Writer, value: impl serde::Serialize) {
    sink.value(&value);
}

/// Hash the address and ordered cells of an admitted clear, atemporal image without copying them.
/// Callers independently check the row's valid time, expiry and units.
pub fn transition_columns<'a>(
    place: &[u8], id: &[u8], columns: impl ExactSizeIterator<Item = (&'a str, &'a Value)>,
) -> [u8; 32] {
    let mut sink = Sha256Writer::with_prefix(b"rtdb.changes.image/v1\0");
    append_digest(&mut sink, (place, id, columns.len() as u64));
    for cell in columns { append_digest(&mut sink, cell); }
    sink.finalize()
}

/// Selected nulls remain distinct from omitted columns.
pub fn transition_image(row: &Row) -> [u8; 32] {
    let Row { key: rtdb_schema::model::PrimaryKey { prefix: place, suffix: id }, units: _, valid: _, expires: _, columns } = row;
    transition_columns(place, id, columns.iter().map(|(key, value)| (key.as_str(), value)))
}

/// Embedded events use interest zero and the big-endian ordinal as their key.
pub fn transition_binding(
    selection: &Selection, valid: ValidSelect, commit: Cut, interest: u64, event_key: &[u8],
    place: &[u8], id: &[u8], prior: Option<[u8; 32]>, put: Option<[u8; 32]>,
) -> [u8; 32] {
    let normalized = selection.filter.as_ref().filter(|filter| filter.contains_key_in())
        .and_then(|_| selection.literal_union());
    let mut sink = Sha256Writer::with_prefix(b"rtdb.changes.transition/v1\0");
    append_digest(&mut sink, (
        normalized.as_ref().unwrap_or(selection), valid, commit, interest, event_key, place, id, prior, put,
    ));
    sink.finalize()
}

// Arrow represents an absent struct member and a null member identically.
// Image sharing also equates all NaN payloads, while the digest observes their exact bits.
// Never bind a representation that the selected stream would change on decode.
fn stable_cell(value: &Value) -> bool {
    match value {
        Value::Struct(fields) => fields.values().all(stable_field),
        Value::List(items) => items.iter().all(stable_cell),
        Value::Float64(_) | Value::Vector(_) | Value::Point { .. } | Value::Null | Value::Bool(_)
        | Value::Int64(_) | Value::Utf8(_) | Value::Binary(_) | Value::Timestamp(_) | Value::Id(_)
        | Value::Decimal { .. } | Value::Geometry(_) => stable_numeric(value),
    }
}

fn stable_field(cell: &Value) -> bool {
    step::stable_member(cell.is_null(), stable_cell(cell))
}

fn stable_numeric(value: &Value) -> bool {
    match value {
        Value::Float64(value) => step::stable_number(value.0.is_nan()),
        Value::Vector(items) => items.iter().all(|value| step::stable_number(value.0.is_nan())),
        Value::Point { lon, lat } => step::stable_point(lon.0.is_nan(), lat.0.is_nan()),
        Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Utf8(_) | Value::Binary(_)
        | Value::Timestamp(_) | Value::Id(_) | Value::Decimal { .. } | Value::Geometry(_)
        | Value::Struct(_) | Value::List(_) => true,
    }
}

fn projected_shape(row: &Row, projection: &ChangeProjection) -> bool {
    match projection {
        ChangeProjection::Full => row.columns.values().all(|cell| !cell.is_null()),
        ChangeProjection::Columns(names) => row.columns.keys().eq(names),
        ChangeProjection::Ids => false,
    }
}

impl<Image: Borrow<Row>> RowChange<Image> {
    fn clear_image(&self, row: &Row) -> bool {
        changes_step::image_is_clear(
            step::same_address(row.key.prefix == self.place, row.key.suffix == self.id),
            row.units.len(), row.expires.is_some(), row.valid == ValidTime::ALWAYS,
        )
    }

    /// Inspect the source *before* filtering, expiry or removal of unit memberships.
    /// The caller must separately establish complete history, visibility and writer identity.
    pub fn clear_point(&self, def: &TableDef, projection: &ChangeProjection) -> bool {
        let clear = |image: &Image| self.source_image(image.borrow(), def, projection);
        let source = changes_step::transition_source(def.valid_time(), self.before.len());
        let allowed = step::source_allowed(def.table == self.table, source);
        let prior = self.before.iter().all(clear);
        step::clear_edit(allowed, prior, match &self.action {
            ChangeAction::Put(after) => Edit::Put(clear(after)),
            ChangeAction::Delete => Edit::Delete,
            ChangeAction::InstantSeries(_) | ChangeAction::Touched | ChangeAction::Erased
            | ChangeAction::ErasedAddress | ChangeAction::Schema => Edit::Other,
        })
    }

    fn source_image(&self, row: &Row, def: &TableDef, projection: &ChangeProjection) -> bool {
        let clear = self.clear_image(row);
        let full = *projection == ChangeProjection::Full;
        let conforms = clear && full && row.conforms(def).is_ok();
        step::source_image(clear, full, conforms)
    }

    fn image_digest(&self, image: &Image, projection: &ChangeProjection) -> Option<[u8; 32]> {
        let row = image.borrow();
        let shape = projected_shape(row, projection);
        let clear = self.clear_image(row);
        let stable = step::bindable(shape, clear) && row.columns.values().all(stable_cell);
        step::digest_allowed(shape, clear, stable).then(|| transition_image(row))
    }

    /// Bind the selected payload after matching. A bare delete carries no positive evidence.
    pub fn transition(
        &self, selection: &Selection, valid: ValidSelect, commit: Cut, interest: u64, event_key: &[u8],
    ) -> Option<ChangeTransition> {
        let projection = changes_step::transition_selection(
            selection.projection == ChangeProjection::Ids, valid == ValidSelect::All, self.before.len(),
        );
        if !step::selection_allowed(selection.table == self.table, selection.admits_place(&self.place), projection) {
            return None;
        }
        let digest = |image| self.image_digest(image, &selection.projection);
        let prior = match self.before.first() {
            Some(row) => Some(digest(row)?),
            None => None,
        };
        let matched = changes_step::transition_matches(self.action.tag(), prior.is_some())?;
        let put = if let ChangeAction::Put(after) = &self.action { Some(digest(after)?) } else { None };
        Some(ChangeTransition {
            binding: transition_binding(selection, valid, commit, interest, event_key, &self.place, &self.id, prior, put),
            matched,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Value, changes_step, stable_cell, transition_columns};
    use rtdb_schema::model::{F32, F64};

    #[test]
    fn a_transition_has_zero_or_one_predecessors_at_both_checks() {
        for before in [0, 1, 2, usize::MAX] {
            assert_eq!(changes_step::transition_source(false, before), before <= 1);
            assert_eq!(changes_step::transition_selection(false, true, before), before <= 1);
        }
        assert!(!changes_step::transition_source(true, 1));
        assert!(!changes_step::transition_selection(true, true, 1));
        assert!(!changes_step::transition_selection(false, false, 1));
    }

    #[test]
    fn only_a_put_can_bind_without_prior_evidence() {
        use changes_step::{ChangeActionTag::*, transition_matches};

        assert_eq!(transition_matches(Put, false), Some(0));
        assert_eq!(transition_matches(Put, true), Some(1));
        assert_eq!(transition_matches(Delete, false), None);
        assert_eq!(transition_matches(Delete, true), Some(1));
        for action in [InstantSeries, Touched, Erased, ErasedAddress, Schema] {
            assert_eq!(transition_matches(action, false), None);
            assert_eq!(transition_matches(action, true), None);
        }
    }

    #[test]
    fn a_clear_image_has_the_bound_address_and_no_omitted_metadata() {
        assert!(changes_step::image_is_clear(true, 0, false, true));
        assert!(!changes_step::image_is_clear(false, 0, false, true));
        assert!(!changes_step::image_is_clear(true, 1, false, true));
        assert!(!changes_step::image_is_clear(true, 0, true, true));
        assert!(!changes_step::image_is_clear(true, 0, false, false));
    }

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
