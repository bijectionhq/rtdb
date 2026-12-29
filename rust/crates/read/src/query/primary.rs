//! Admission of primary order and physical row cursors.
use crate::filter::{Column, Keyset, OrderKey, Predicate, sought::sought_posting};
use rtdb_schema::model::Value;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod primary_step;

/// Parse the two physical page positions before checking the table mode.
pub fn primary_position(cursor: &Keyset) -> Option<(&[u8], Option<i64>)> {
    match cursor.0.as_slice() {
        [Value::Binary(key)] => Some((key, None)),
        [Value::Binary(key), Value::Timestamp(start)] => Some((key, Some(*start))),
        _ => None,
    }
}

pub fn primary_cursor(cursor: &Keyset, temporal: bool) -> Option<(&[u8], Option<i64>)> {
    primary_position(cursor).filter(|(_, start)| primary_step::primary_cursor_matches_mode(start.is_some(), temporal))
}

/// Whether an ordinary row order is the physical order within its one explicit place.
pub fn primary_order(predicate: &Predicate, order: &[OrderKey]) -> bool {
    primary_step::primary_order_eligible(
        predicate.spans_places(),
        predicate.has_membership(),
        order.len(),
        order.iter().all(|key| key.column == Column::Id),
        predicate.row_filter().and_then(sought_posting).is_some(),
    )
}

/// Validates the shared physical cursor against the query's selected places.
pub(crate) fn check_cursor(predicate: &Predicate, after: Option<&Keyset>, temporal: bool) -> std::result::Result<(), String> {
    let Some(after) = after else { return Ok(()) };
    let (key, _) = primary_cursor(after, temporal)
        .ok_or("A primary row cursor holds a binary storage key and, for valid-time tables, a valid start")?;
    if crate::query::binding::row_named(key, rtdb_schema::model::MAX_KEY_BYTES).is_none_or(|(place, _)| !predicate.admits_place(&place)) {
        return Err("The primary row cursor must name a row key in the selected places".into());
    }
    Ok(())
}
