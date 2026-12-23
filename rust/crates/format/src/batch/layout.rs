//! Where an event page keeps its columns, read once from its schema.
//!
//! [`EventLayout::of`] is the only constructor, and it checks each column's name, type and nullability. So a page of the same
//! schema takes the layout as it is, and only its values are left to check.

use std::ops::Deref;

use arrow_schema::{DataType, Schema, TimeUnit, UnionMode};
use rtdb_value::{error::Result, time::{EventOrigin, EventPosition}};

use super::{find_field, reject_retired_event_fields};
use crate::event::{
    COMMIT_POSITION_FIELD, DELETE_UNITS_FIELD, ENTITY_KEY_FIELD, EVENT_ORIGIN_FIELD, EVENT_POSITION_FIELD, RETRY_HORIZON_FIELD,
    WRITE_ADMISSION_FIELD, invalid,
};

/// The place of each column.
#[derive(Clone, Copy, Debug)]
pub(super) struct Places {
    pub iid: usize,
    pub system_from: usize,
    pub valid_from: usize,
    pub valid_to: usize,
    pub op: usize,
    /// Its operation union has a put leg, which fixes the tag of each leg ([`super::legs::leg`]).
    pub has_put: bool,
    pub recency: Option<usize>,
    pub entity_keys: Option<usize>,
    pub commit_positions: Option<usize>,
    pub origins: Option<usize>,
    pub event_positions: Option<usize>,
    pub admissions: Option<usize>,
    pub units: Option<usize>,
    pub retry_horizons: Option<usize>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct EventLayout(Places);

impl Deref for EventLayout {
    type Target = Places;

    fn deref(&self) -> &Places { &self.0 }
}

impl EventLayout {
    pub(super) fn of(schema: &Schema) -> Result<Self> {
        reject_retired_event_fields(schema)?;
        if find_field(schema, "_event_ordinal").is_some() {
            return Err(invalid("Event pages require the current position encoding"));
        }
        let required = |name: &str| find_field(schema, name).ok_or_else(|| invalid(format!("Missing event field {name}")));
        let op = required("op")?;
        let layout = Places {
            iid: required("_iid")?,
            system_from: instant(schema, required("_system_from")?)?,
            valid_from: instant(schema, required("_valid_from")?)?,
            valid_to: instant(schema, required("_valid_to")?)?,
            op,
            has_put: has_put_leg(schema.field(op).data_type())?,
            recency: find_field(schema, "_recency").map(|index| instant(schema, index)).transpose()?,
            entity_keys: optional(schema, ENTITY_KEY_FIELD, &DataType::Binary, Some(false),
                "Governed events require non-null binary entity keys")?,
            commit_positions: optional(schema, COMMIT_POSITION_FIELD, &DataType::UInt32, Some(false),
                "Governed events require non-null UInt32 commit positions")?,
            origins: optional(schema, EVENT_ORIGIN_FIELD, &DataType::FixedSizeBinary(EventOrigin::WIDTH), None,
                "Event origins have an invalid binary width")?,
            event_positions: optional(schema, EVENT_POSITION_FIELD, &DataType::FixedSizeBinary(EventPosition::WIDTH), None,
                "Event positions require a fixed-width binary column")?,
            admissions: optional(schema, WRITE_ADMISSION_FIELD, &DataType::Binary, Some(true),
                "Write admission requires a nullable binary column")?,
            units: optional(schema, DELETE_UNITS_FIELD, &DataType::Binary, Some(true),
                "Delete units require a nullable binary column")?,
            retry_horizons: optional(schema, RETRY_HORIZON_FIELD, &DataType::Int64, Some(true),
                "Retry horizons require a nullable Int64 column")?,
        };
        if layout.entity_keys.is_some() && layout.commit_positions.is_none() {
            return Err(invalid("Governed event pages require commit positions"));
        }
        Ok(Self(layout))
    }
}

/// The place of the column `name`, where the page has it. Its nullability is free where `nullable` is absent.
fn optional(
    schema: &Schema, name: &str, data_type: &DataType, nullable: Option<bool>, refusal: &'static str,
) -> Result<Option<usize>> {
    let Some(index) = find_field(schema, name) else { return Ok(None); };
    let field = schema.field(index);
    if field.data_type() != data_type || nullable.is_some_and(|nullable| nullable != field.is_nullable()) {
        return Err(invalid(refusal));
    }
    Ok(Some(index))
}

fn instant(schema: &Schema, index: usize) -> Result<usize> {
    let field = schema.field(index);
    if !matches!(field.data_type(), DataType::Timestamp(TimeUnit::Microsecond, _)) {
        return Err(invalid(format!("{} must contain non-null microsecond timestamps", field.name())));
    }
    Ok(index)
}

/// Whether the operation union has a put leg. Its legs are delete, erase, an optional put and an optional redacted, and
/// their tags count up from zero.
fn has_put_leg(op: &DataType) -> Result<bool> {
    let DataType::Union(legs, UnionMode::Dense) = op else {
        return Err(invalid("Event operations must use a dense Arrow union"));
    };
    let mut legs = legs.iter().peekable();
    for (tag, name) in [(0, "delete"), (1, "erase")] {
        if !legs.next().is_some_and(|(id, field)| id == tag && field.name() == name && field.data_type() == &DataType::Null) {
            return Err(invalid("Event operation unions start with delete and erase"));
        }
    }
    let put = legs.next_if(|(_, field)| field.name() == "put");
    if let Some((id, field)) = put
        && (id != 2 || !matches!(field.data_type(), DataType::Struct(_)))
    {
        return Err(invalid("A put operation requires the canonical tag and a document struct"));
    }
    let next_tag = if put.is_some() { 3 } else { 2 };
    if let Some((id, field)) = legs.next()
        && (id != next_tag || field.name() != "redacted" || field.data_type() != &DataType::Null || legs.next().is_some())
    {
        return Err(invalid("The final event operation must be redacted with a null payload"));
    }
    Ok(put.is_some())
}
