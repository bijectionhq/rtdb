//! Where an event page keeps its columns, read once from its schema.
//!
//! [`EventLayout::of`] is the only constructor, and [`event_columns::places`] judges each column's name, type and nullability
//! there. So a page of the same schema takes the layout as it is, and only its values are left to check.

use std::ops::Deref;

use arrow_schema::{DataType, Field, Schema};
use rtdb_columnar::column_type::ColumnKind;
use rtdb_value::{error::{Anomaly, Result}, time::{EventOrigin, EventPosition}};

use super::{event_columns::{self, EventColumn, Head, LayoutFault, Places, Widths}, page_rules::{self, LegFault}};
use crate::event::{
    COMMIT_POSITION_FIELD, DELETE_UNITS_FIELD, ENTITY_KEY_FIELD, EVENT_ORIGIN_FIELD, EVENT_POSITION_FIELD, RETRY_HORIZON_FIELD,
    WRITE_ADMISSION_FIELD, invalid,
};

#[derive(Clone, Copy, Debug)]
pub(super) struct EventLayout {
    places: Places,
    /// Its operation union has a put leg, which fixes the tag of each leg ([`super::legs::leg`]).
    pub has_put: bool,
}

impl Deref for EventLayout {
    type Target = Places;

    fn deref(&self) -> &Places { &self.places }
}

impl EventLayout {
    pub(super) fn of(schema: &Schema) -> Result<Self> {
        let heads: Vec<_> = schema.fields().iter().map(|field| Head {
            column: column_named(field.name()), kind: ColumnKind::of(field.data_type()), nullable: field.is_nullable(),
        }).collect();
        let widths = Widths {
            origin: u32::try_from(EventOrigin::WIDTH).map_err(invalid)?, position: u32::try_from(EventPosition::WIDTH).map_err(invalid)?,
        };
        let places = event_columns::places(&heads, widths).map_err(refusal)?;
        Ok(Self { places, has_put: has_put_leg(schema.field(places.op))? })
    }
}

/// The names of the columns.
pub(crate) fn column_named(name: &str) -> EventColumn {
    match name {
        "_iid" => EventColumn::Iid,
        "_system_from" => EventColumn::SystemFrom,
        "_valid_from" => EventColumn::ValidFrom,
        "_valid_to" => EventColumn::ValidTo,
        "op" => EventColumn::Op,
        "_recency" => EventColumn::Recency,
        ENTITY_KEY_FIELD => EventColumn::EntityKey,
        COMMIT_POSITION_FIELD => EventColumn::CommitPosition,
        EVENT_ORIGIN_FIELD => EventColumn::Origin,
        EVENT_POSITION_FIELD => EventColumn::EventPosition,
        WRITE_ADMISSION_FIELD => EventColumn::Admission,
        DELETE_UNITS_FIELD => EventColumn::Units,
        RETRY_HORIZON_FIELD => EventColumn::RetryHorizon,
        "key_check" => EventColumn::KeyCheck,
        "_event_ordinal" => EventColumn::EventOrdinal,
        _ => EventColumn::Other,
    }
}

fn refusal(fault: LayoutFault) -> Anomaly {
    let time = |name| invalid(format!("{name} must contain non-null microsecond timestamps"));
    match fault {
        LayoutFault::Retired(EventColumn::KeyCheck) => invalid("The event page carries the retired key_check column"),
        LayoutFault::Retired(_) => invalid("Event pages require the current position encoding"),
        LayoutFault::Missing(EventColumn::Iid) => invalid("Missing event field _iid"),
        LayoutFault::Missing(EventColumn::SystemFrom) => invalid("Missing event field _system_from"),
        LayoutFault::Missing(EventColumn::ValidFrom) => invalid("Missing event field _valid_from"),
        LayoutFault::Missing(EventColumn::ValidTo) => invalid("Missing event field _valid_to"),
        LayoutFault::Missing(_) => invalid("Missing event field op"),
        LayoutFault::Unfit(column) => match column {
            EventColumn::SystemFrom => time("_system_from"),
            EventColumn::ValidFrom => time("_valid_from"),
            EventColumn::ValidTo => time("_valid_to"),
            EventColumn::Recency => time("_recency"),
            EventColumn::Op => invalid("Event operations must use a dense Arrow union"),
            EventColumn::EntityKey => invalid("Governed events require non-null binary entity keys"),
            EventColumn::CommitPosition => invalid("Governed events require non-null UInt32 commit positions"),
            EventColumn::Origin => invalid("Event origins have an invalid binary width"),
            EventColumn::EventPosition => invalid("Event positions require a fixed-width binary column"),
            EventColumn::Admission => invalid("Write admission requires a nullable binary column"),
            EventColumn::Units => invalid("Delete units require a nullable binary column"),
            EventColumn::RetryHorizon => invalid("Retry horizons require a nullable Int64 column"),
            EventColumn::Iid | EventColumn::KeyCheck | EventColumn::EventOrdinal | EventColumn::Other =>
                invalid("An event column has a type that no Arrow column has"),
        },
        LayoutFault::Ungoverned => invalid("Governed event pages require commit positions"),
    }
}

/// Whether the operation union has a put leg. Its legs are delete, erase, an optional put and an optional redacted, and
/// their tags count up from zero.
fn has_put_leg(op: &Field) -> Result<bool> {
    let DataType::Union(legs, _) = op.data_type() else {
        return Err(invalid("Event operations must use a dense Arrow union"));
    };
    let kinds: Vec<_> = legs.iter().map(|(tag, field)| (tag, page_rules::leg_of(field))).collect();
    page_rules::has_put_leg(&kinds).map_err(|fault| invalid(match fault {
        LegFault::Start => "Event operation unions start with delete and erase",
        LegFault::Put => "A put operation requires the canonical tag and a document struct",
        LegFault::Last => "The final event operation must be redacted with a null payload",
    }))
}
