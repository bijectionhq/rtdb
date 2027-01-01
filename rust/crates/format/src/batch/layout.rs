//! Where an event page keeps its columns, read once from its schema.
//!
//! [`EventLayout::of`] is the only constructor, and [`event_columns::places`] judges each column's name, type and nullability
//! there. So a page of the same schema takes the layout as it is, and only its values are left to check.

use std::ops::Deref;

use arrow_schema::{DataType, Field, Schema};
use rtdb_storage_encoding::column_type::ColumnKind;
use rtdb_storage_encoding::time::{EventOrigin, EventPosition};
use rtdb_value::error::{Anomaly, Result};

use super::{event_columns::{self, EventColumn, Head, LayoutFault, Places, Widths}, page_rules::{self, LegFault}};
use crate::event::invalid;

#[derive(Clone, Copy, Debug)]
pub(super) struct EventLayout {
    places: Places,
    /// Its operation union has a put leg, which fixes the tag of each leg ([`super::legs::leg`]).
    pub has_put: bool,
    /// Number of validated legs in the operation union (`0..leg_count` are valid tags).
    pub leg_count: i8,
}

impl Deref for EventLayout {
    type Target = Places;

    fn deref(&self) -> &Places { &self.places }
}

impl EventLayout {
    pub(super) fn of(schema: &Schema) -> Result<Self> {
        let fields = schema.fields();
        let widths = Widths {
            origin: u32::try_from(EventOrigin::WIDTH).map_err(invalid)?, position: u32::try_from(EventPosition::WIDTH).map_err(invalid)?,
        };
        let to_head = |field: &Field| Head {
            column: event_columns::column_named(field.name()), kind: ColumnKind::of(field.data_type()), nullable: field.is_nullable(),
        };
        let places = if fields.len() <= 16 {
            let mut stack = [Head { column: EventColumn::Other, kind: None, nullable: false }; 16];
            for (slot, field) in stack.iter_mut().zip(fields.iter()) {
                *slot = to_head(field);
            }
            event_columns::places(stack.get(..fields.len()).unwrap_or(&[]), widths).map_err(refusal)?
        } else {
            let heads: Vec<_> = fields.iter().map(|field| to_head(field)).collect();
            event_columns::places(&heads, widths).map_err(refusal)?
        };
        let (has_put, leg_count) = has_put_leg(schema.field(places.op))?;
        Ok(Self { places, has_put, leg_count })
    }
}

fn refusal(fault: LayoutFault) -> Anomaly {
    match fault {
        LayoutFault::Retired(EventColumn::KeyCheck) => invalid("The event page carries the retired key_check column"),
        LayoutFault::Retired(_) => invalid("Event pages require the current position encoding"),
        LayoutFault::Missing(column) => missing_field(column),
        LayoutFault::Unfit(column) => unfit_field(column),
        LayoutFault::Ungoverned => invalid("Governed event pages require commit positions"),
    }
}

fn missing_field(column: EventColumn) -> Anomaly {
    match column {
        EventColumn::Iid => invalid("Missing event field _iid"),
        EventColumn::SystemFrom => invalid("Missing event field _system_from"),
        EventColumn::ValidFrom => invalid("Missing event field _valid_from"),
        EventColumn::ValidTo => invalid("Missing event field _valid_to"),
        _ => invalid("Missing event field op"),
    }
}

fn unfit_field(column: EventColumn) -> Anomaly {
    let time = |name| invalid(format!("{name} must contain non-null microsecond timestamps"));
    match column {
        EventColumn::SystemFrom => time("_system_from"),
        EventColumn::ValidFrom => time("_valid_from"),
        EventColumn::ValidTo => time("_valid_to"),
        EventColumn::Recency => time("_recency"),
        field => invalid(payload_requirement(field)),
    }
}

fn payload_requirement(column: EventColumn) -> &'static str {
    match column {
        EventColumn::Op => "Event operations must use a dense Arrow union",
        EventColumn::EntityKey => "Governed events require non-null binary entity keys",
        EventColumn::CommitPosition => "Governed events require non-null UInt32 commit positions",
        EventColumn::Origin => "Event origins have an invalid binary width",
        EventColumn::EventPosition => "Event positions require a fixed-width binary column",
        EventColumn::Units => "Delete units require a nullable binary column",
        EventColumn::RetryHorizon => "Retry horizons require a nullable Int64 column",
        _ => "An event column has a type that no Arrow column has",
    }
}

/// Whether the operation union has a put leg. Its legs are delete, erase, an optional put and an optional redacted, and
/// their tags count up from zero.
fn has_put_leg(op: &Field) -> Result<(bool, i8)> {
    let DataType::Union(legs, _) = op.data_type() else {
        return Err(invalid("Event operations must use a dense Arrow union"));
    };
    let map_fault = |fault| invalid(match fault {
        LegFault::Start => "Event operation unions start with delete and erase",
        LegFault::Put => "A put operation requires the canonical tag and a document struct",
        LegFault::Last => "The final event operation must be redacted with a null payload",
    });
    let has_put = if legs.len() <= 4 {
        let mut stack = [(0i8, page_rules::LegKind::Other); 4];
        let mut count = 0usize;
        for ((tag, field), slot) in legs.iter().zip(stack.iter_mut()) {
            *slot = (tag, page_rules::leg_of(field));
            count += 1;
        }
        page_rules::has_put_leg(stack.get(..count).unwrap_or(&[])).map_err(map_fault)?
    } else {
        let kinds: Vec<_> = legs.iter().map(|(tag, field)| (tag, page_rules::leg_of(field))).collect();
        page_rules::has_put_leg(&kinds).map_err(map_fault)?
    };
    let leg_count = i8::try_from(legs.len()).map_err(|_| invalid("Event operation union leg count overflow"))?;
    Ok((has_put, leg_count))
}
