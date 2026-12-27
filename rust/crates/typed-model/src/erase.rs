use std::{borrow::Cow, collections::BTreeSet};

use bincode::Options;
use rtdb_value::key_id::{held_source, held_unit, is_held_source, GenerationUnit};

use rtdb_domain::typed_tables::{hold_unit, HOLD_ID};

use crate::model::{Row, TableName, Value};

pub mod binding;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_ends;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod hold_cover;

pub const IMAGE_ENCODING: &[u8] = b"rtdb.retention-hold.row\x01";

pub const SOURCE_ID: &str = "source_id";

/// Whether `unit` has the form of a unit that a filter sees on a copy under a hold ([`row_units`]).
pub fn is_shown_on_a_copy(unit: &[u8]) -> bool {
    hold_cover::copy_member(is_held_source(unit), unit.strip_prefix(b"hold:").map(<[u8]>::len))
}

/// The public unit membership of a row. A held copy belongs to its hold and to the record that it is a copy of. What closes a
/// copy, and what an answer about it depends on, is every unit it stores.
pub fn row_units<'a>(table: &TableName, row: &'a Row) -> Cow<'a, BTreeSet<Vec<u8>>> {
    if !table.is_retention_hold() { return Cow::Borrowed(&row.units); }
    let Some(Value::Id(hold)) = row.columns.get(HOLD_ID) else { return Cow::Owned(BTreeSet::new()) };
    let source = match row.columns.get(SOURCE_ID) { Some(Value::Id(source)) => Some(held_source(source)), _ => None };
    Cow::Owned(source.into_iter().chain([hold_unit(hold)]).collect())
}

/// The units a copy of `image` carries under every hold: the [`held_source`] of its record, the exact generations of the
/// image and the [`held_unit`] of every other unit of it.
pub fn source_attachments(image: &Row) -> BTreeSet<Vec<u8>> {
    let mut units: BTreeSet<_> = image.units.iter().map(|unit| match GenerationUnit::from_unit(unit) {
        Some(_) => unit.clone(),
        None => held_unit(unit),
    }).collect();
    units.insert(held_source(&image.id));
    units
}

/// The units a copy of `image` under `hold` carries: its hold's unit and the [`source_attachments`] of the image. Whoever puts
/// a copy takes them from here, and leaves out only a generation that an erase closed.
pub fn held_attachments(hold: &[u8], image: &Row) -> BTreeSet<Vec<u8>> {
    let mut units = source_attachments(image);
    units.insert(hold_unit(hold));
    units
}

/// Encodes the exact typed source row version retained as a retention-hold image.
#[allow(clippy::expect_used, reason = "A row encodes into memory without failing, and a hold must never keep a part of an image.")]
pub fn held_image(row: &Row) -> Vec<u8> {
    let mut image = IMAGE_ENCODING.to_vec();
    image_encoding().serialize_into(&mut image, row).expect("The typed row encodes in memory");
    image
}

pub fn image_encoding() -> impl Options {
    bincode::DefaultOptions::new().with_big_endian().with_fixint_encoding().reject_trailing_bytes()
}
