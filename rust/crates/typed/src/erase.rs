//! Logical erasure decisions shared by durable and embedded writers.

use std::{borrow::Cow, collections::BTreeSet};

use bincode::Options;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, key_id::{GenerationUnit, held_source, held_unit, is_held_preparation, is_held_source, is_held_unit}};

use crate::model::{MAX_KEY_BYTES, Row, TableName, ValidTime, Value, admitted_row_units};

pub mod binding;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod member_reply;
pub mod dated_work;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_ends;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod hold_cover;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod open_units;
pub mod parts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_w29_step;

const IMAGE_ENCODING: &[u8] = b"rtdb.retention-hold.row\x01";

pub const HELD_IMAGE: &str = "image";
pub const HOLD_ID: &str = "hold";
pub const SOURCE_ID: &str = "source_id";
pub const HELD_POSTING_UNITS: &str = "erasure_unit_digests";

/// The columns required to match a stored put against a closure.
pub fn unit_columns(table: &TableRef) -> &'static [&'static str] {
    erase_w29_step::matched_column(crate::seek::is_held_units(table), &[HELD_POSTING_UNITS], &[crate::model::UNITS])
}

/// Every copy under a hold has the same independently erasable attachment.
pub fn hold_unit(hold: &[u8]) -> Vec<u8> {
    use sha2::Digest as _;
    let digest = sha2::Sha256::new_with_prefix(b"rtdb.retention-hold.unit/v1\0").chain_update(hold).finalize();
    [b"hold:".as_slice(), digest.as_slice()].concat()
}

/// Whether `unit` has the form of a unit that a filter sees on a copy under a hold ([`row_units`]).
pub(crate) fn is_shown_on_a_copy(unit: &[u8]) -> bool {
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

/// A held put carries every unit of [`held_attachments`]. It may leave out only a generation, which its erase or an
/// earlier one closed. Its `source_id` is the id of its image, so its row and its posting name the same record.
pub(crate) fn valid_held_attachments(row: &Row) -> bool {
    let (Some(Value::Id(hold)), Some(Value::Binary(image))) = (row.columns.get(HOLD_ID), row.columns.get(HELD_IMAGE)) else {
        return false;
    };
    let Ok(image) = decode_held_image(image) else { return false };
    let same_source = matches!(row.columns.get(SOURCE_ID), Some(Value::Id(id)) if id == &image.id);
    if !hold_cover::copy_identity(hold.len(), same_source) { return false; }
    let expected = held_attachments(hold, &image);
    hold_cover::copy_attachments(
        row.units.is_subset(&expected),
        expected.difference(&row.units).all(|unit| GenerationUnit::from_unit(unit).is_some()),
    )
}

/// Whether `erase` names each held unit beside the unit it stands for, and names none under a hold. A held unit is a
/// digest, so the erase that names it has to say which unit it means, even one that is closed already. No held unit is then
/// closed before its unit, nor does the ledger keep it longer. A hold keeps what it covers and a held unit takes that
/// from every hold, so no erase asks for both. The mark of a preparation belongs to the writer alone, and the unit of a
/// record serves its search alone: an erase that named one would take copies that a hold keeps.
pub(crate) fn names_its_held_units(erase: &crate::submit::EraseUnits) -> bool {
    let companions = std::cell::LazyCell::new(|| {
        erase.units.iter().filter(|u| !is_held_unit(u)).map(|u| held_unit(u)).collect::<BTreeSet<_>>()
    });
    erase.units.iter().all(|unit| {
        let paired = is_held_unit(unit).then(|| companions.contains(unit));
        hold_cover::erase_target(is_held_preparation(unit), is_held_source(unit), erase.hold.is_some(), paired)
    })
}

/// Whether `hold` names its id, the ordinary units that it is on, and records of tables that an erase copies. Every other kind of unit says nothing of what is held: a key
/// generation belongs to all that one key wraps, and the units of holds, copies and preparations stand on copies alone.
pub(crate) fn names_what_it_is_on(hold: &crate::submit::Hold) -> bool {
    hold_cover::hold_header(hold.id.len(), MAX_KEY_BYTES, hold.on.len()) && hold.on.keys().all(|unit| {
        hold_cover::hold_subject(
            is_held_unit(unit), is_held_preparation(unit), is_shown_on_a_copy(unit), GenerationUnit::from_unit(unit).is_some(),
        )
    }) && hold.rows.iter().all(|(table, id)| {
        hold_cover::hold_record(id.len(), MAX_KEY_BYTES, table.is_retention_hold(), binding::is_system_table(table))
    })
}

/// The port the erased-unit rule reads: whether an erase ordered at or before the decision closed `unit`. A port that
/// cannot answer for `unit` (a read beyond what it holds) fails, and the decision fails with it.
pub trait ErasedUnits {
    fn is_erased(&self, unit: &[u8]) -> Result<bool>;
}

/// Refuses `Erased{unit}` for the first of `units` that `ledger` names closed; a port failure passes through. The rule and its
/// contract are [`open_units::open_in_ledger`]'s.
pub fn check_units<'u, L: ErasedUnits + ?Sized>(ledger: &L, units: impl IntoIterator<Item = &'u [u8]>) -> Result<()> {
    let units: Vec<&[u8]> = units.into_iter().collect();
    open_units::open_in_ledger(&units, |unit| ledger.is_erased(unit)).map_err(|barred| match barred {
        open_units::Barred::Closed(unit) => Anomaly::erased(unit.to_vec()),
        open_units::Barred::Unread(error) => error,
    })
}

/// Encodes the exact typed source row version retained as a retention-hold image.
#[allow(clippy::expect_used, reason = "A row encodes into memory without failing, and a hold must never keep a part of an image.")]
pub fn held_image(row: &Row) -> Vec<u8> {
    let mut image = IMAGE_ENCODING.to_vec();
    image_encoding().serialize_into(&mut image, row).expect("The typed row encodes in memory");
    image
}

/// Validates and opens a current retention-hold image without the source table's present definition.
pub fn decode_held_image(image: &[u8]) -> Result<Row> {
    let invalid = || Anomaly::from_code(crate::errors::INVALID_HELD_IMAGE, "Invalid retention-hold row image");
    let body = image.strip_prefix(IMAGE_ENCODING).ok_or_else(invalid)?;
    let row: Row = image_encoding().with_limit(body.len() as u64).deserialize(body).map_err(|_| invalid())?;
    let key = |bytes: &[u8]| hold_cover::image_key(bytes.len(), MAX_KEY_BYTES);
    if !key(&row.id) || !key(&row.place) || !row.units.iter().all(|unit| key(unit)) || !admitted_row_units(&row.units)
        || ValidTime::new(row.valid.from, row.valid.to).is_none() || held_image(&row) != image
    {
        return Err(invalid());
    }
    Ok(row)
}

fn image_encoding() -> impl Options {
    bincode::DefaultOptions::new().with_big_endian().with_fixint_encoding().reject_trailing_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::submit::{EraseUnits, HeldUnit, Hold, HoldAt};
    use rtdb_value::key_id::held_preparation;

    fn hold_on(subject: Vec<u8>) -> Hold {
        Hold {
            id: vec![1], at: HoldAt::Source, on: [(subject, HeldUnit::Stands)].into(), rows: BTreeSet::new(),
        }
    }

    #[test]
    fn the_hold_must_name_an_ordinary_subject_even_when_it_names_a_record() {
        let mut hold = hold_on(vec![3]);
        hold.id = vec![1; MAX_KEY_BYTES];
        hold.rows.insert((TableName::new("app", "records").unwrap(), vec![2; MAX_KEY_BYTES]));
        assert!(names_what_it_is_on(&hold));
        hold.on.clear();
        assert!(!names_what_it_is_on(&hold));
        for unit in [
            held_unit(b"record"), held_preparation(&[1; 32]), held_source(b"record"), hold_unit(b"order"),
            GenerationUnit { protection: [3; 32], generation: 1 }.to_unit(),
        ] {
            assert!(!names_what_it_is_on(&hold_on(unit)));
        }
        let mut mark = hold_unit(b"order");
        assert!(is_shown_on_a_copy(&mark));
        mark.push(1);
        assert!(!is_shown_on_a_copy(&mark));
        for table in [TableName::new("rtdb", "held").unwrap(), binding::attachment_table()] {
            let mut hold = hold_on(vec![3]);
            hold.rows.insert((table, vec![2]));
            assert!(!names_what_it_is_on(&hold));
        }
    }

    #[test]
    fn every_held_digest_needs_its_own_companion_and_excludes_a_hold() {
        let mut erase = EraseUnits {
            units: [vec![1], held_unit(&[1]), held_unit(&[2])].into(),
            hold: None, permit: [0; 32], requested_at: None,
        };
        assert!(!names_its_held_units(&erase));
        erase.units.insert(vec![2]);
        assert!(names_its_held_units(&erase));
        erase.hold = Some(hold_on(vec![1]));
        assert!(!names_its_held_units(&erase));
        erase.units = [vec![1]].into();
        assert!(names_its_held_units(&erase));
        erase.hold = None;
        for private in [held_source(&[1]), held_preparation(&[1; 32])] {
            erase.units = [vec![1], private].into();
            assert!(!names_its_held_units(&erase));
        }
    }

    #[test]
    fn a_copy_keeps_all_plain_attachments_and_only_generations_of_its_exact_image() {
        let generation = |generation| GenerationUnit { protection: [9; 32], generation }.to_unit();
        let image = Row {
            id: vec![1], place: vec![2], valid: ValidTime::ALWAYS, expires: None,
            units: [vec![3], generation(1)].into(), columns: Default::default(),
        };
        let mut copy = Row {
            units: held_attachments(&[4], &image),
            columns: [
                (HOLD_ID.into(), Value::Id(vec![4])),
                (SOURCE_ID.into(), Value::Id(image.id.clone())),
                (HELD_IMAGE.into(), Value::Binary(held_image(&image))),
            ].into(),
            ..image.clone()
        };
        assert!(valid_held_attachments(&copy));
        copy.units.remove(&generation(1));
        assert!(valid_held_attachments(&copy));
        copy.units.insert(generation(2));
        assert!(!valid_held_attachments(&copy));
        copy.units.remove(&generation(2));
        for required in [hold_unit(&[4]), held_source(&image.id), held_unit(&[3])] {
            assert!(copy.units.remove(&required));
            assert!(!valid_held_attachments(&copy));
            copy.units.insert(required);
        }
        copy.columns.insert(SOURCE_ID.into(), Value::Id(vec![5]));
        assert!(!valid_held_attachments(&copy));
        copy.columns.insert(SOURCE_ID.into(), Value::Id(image.id.clone()));
        copy.columns.insert(HOLD_ID.into(), Value::Id(Vec::new()));
        copy.units = held_attachments(&[], &image);
        assert!(!valid_held_attachments(&copy));
    }

    #[test]
    fn the_same_inclusive_width_bound_applies_to_image_ids_places_and_units() {
        let key = vec![2; MAX_KEY_BYTES];
        let row = Row {
            id: key.clone(), place: key.clone(), units: [key].into(), valid: ValidTime::ALWAYS,
            expires: None, columns: Default::default(),
        };
        assert_eq!(decode_held_image(&held_image(&row)).unwrap(), row);
        for key in [Vec::new(), vec![2; MAX_KEY_BYTES + 1]] {
            for invalid in [
                Row { id: key.clone(), ..row.clone() },
                Row { place: key.clone(), ..row.clone() },
                Row { units: [key].into(), ..row.clone() },
            ] {
                assert!(decode_held_image(&held_image(&invalid)).is_err());
            }
        }
    }

    #[test]
    fn held_image_round_trips_exact_typed_values_and_refuses_another_layout() {
        let row = Row {
            id: vec![1], place: vec![2], units: [vec![3]].into(), valid: ValidTime::ALWAYS, expires: Some(50),
            columns: [("mixed".into(), Value::List(vec![
                Value::decimal(10_i128.pow(31), 12).unwrap(),
                Value::Struct([("bits".into(), Value::Float64(crate::model::F64(f64::from_bits(0xfff8_0000_0000_0001))))].into()),
            ]))].into(),
        };
        let mut bytes = held_image(&row);
        assert_eq!(decode_held_image(&bytes).unwrap(), row);
        bytes.push(0);
        assert!(decode_held_image(&bytes).is_err());
        assert!(decode_held_image(br#"{"units":[]}"#).is_err());
    }
}
