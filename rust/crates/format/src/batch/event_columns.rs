//! Which columns make an event page, and what each of them may be.
//!
//! [`places`] finds each column by its name and judges it by its type and its nullability, so a page of the same schema
//! needs only its values checked. The first column of a name counts, as Arrow counts it.
//! `verification/verus/event_columns` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::column_type::{ColumnKind, TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub const ENTITY_KEY_FIELD: &str = "_entity_key";
pub(crate) const COMMIT_POSITION_FIELD: &str = "_commit_position";
pub const EVENT_ORIGIN_FIELD: &str = "_event_origin";
pub const EVENT_POSITION_FIELD: &str = "_event_position";
pub const WRITE_ADMISSION_FIELD: &str = "_write_admission";
pub const DELETE_UNITS_FIELD: &str = "_delete_units";
pub const RETRY_HORIZON_FIELD: &str = "_retry_horizon";

/// A column of an event page by its name.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
// lean-link: event_evidence
pub enum EventColumn {
    Iid,
    SystemFrom,
    ValidFrom,
    ValidTo,
    Op,
    Recency,
    EntityKey,
    CommitPosition,
    Origin,
    EventPosition,
    Admission,
    Units,
    RetryHorizon,
    /// Columns of earlier formats, which no page has any more.
    KeyCheck,
    EventOrdinal,
    Other,
}

/// Schema admission and projected readers use the same exact column names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==
    if name@ == "_iid"@ { EventColumn::Iid }
    else if name@ == "op"@ { EventColumn::Op }
    else if name@ == "_system_from"@ { EventColumn::SystemFrom }
    else if name@ == "_valid_from"@ { EventColumn::ValidFrom }
    else if name@ == "_valid_to"@ { EventColumn::ValidTo }
    else if name@ == "_recency"@ { EventColumn::Recency }
    else if name@ == "_entity_key"@ { EventColumn::EntityKey }
    else if name@ == "_commit_position"@ { EventColumn::CommitPosition }
    else if name@ == "_event_origin"@ { EventColumn::Origin }
    else if name@ == "_event_position"@ { EventColumn::EventPosition }
    else if name@ == "_write_admission"@ { EventColumn::Admission }
    else if name@ == "_delete_units"@ { EventColumn::Units }
    else if name@ == "_retry_horizon"@ { EventColumn::RetryHorizon }
    else if name@ == "key_check"@ { EventColumn::KeyCheck }
    else if name@ == "_event_ordinal"@ { EventColumn::EventOrdinal }
    else { EventColumn::Other },
))]
pub(crate) fn column_named(name: &str) -> EventColumn {
    if name == "_iid" { return EventColumn::Iid; }
    if name == "op" { return EventColumn::Op; }
    if name == "_system_from" { return EventColumn::SystemFrom; }
    if name == "_valid_from" { return EventColumn::ValidFrom; }
    if name == "_valid_to" { return EventColumn::ValidTo; }
    if name == "_recency" { return EventColumn::Recency; }
    if name == ENTITY_KEY_FIELD { return EventColumn::EntityKey; }
    if name == COMMIT_POSITION_FIELD { return EventColumn::CommitPosition; }
    if name == EVENT_ORIGIN_FIELD { return EventColumn::Origin; }
    if name == EVENT_POSITION_FIELD { return EventColumn::EventPosition; }
    if name == WRITE_ADMISSION_FIELD { return EventColumn::Admission; }
    if name == DELETE_UNITS_FIELD { return EventColumn::Units; }
    if name == RETRY_HORIZON_FIELD { return EventColumn::RetryHorizon; }
    if name == "key_check" { return EventColumn::KeyCheck; }
    if name == "_event_ordinal" { return EventColumn::EventOrdinal; }
    EventColumn::Other
}

/// Readers prune by these three clocks, so their recorded bounds must enclose every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (column is ValidFrom || column is ValidTo || column is SystemFrom),
))]
// lean-link: event_evidence = RTDB.Read.EventEvidence.checkedTime
pub(crate) fn checks_time(column: EventColumn) -> bool {
    matches!(column, EventColumn::ValidFrom | EventColumn::ValidTo | EventColumn::SystemFrom)
}

/// The reader looks for the marker on the system time of the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (column is SystemFrom && observed)))]
// lean-link: event_evidence = RTDB.Read.EventEvidence.redactionMarker
pub(crate) fn marks_redaction(column: EventColumn, observed: bool) -> bool {
    observed && matches!(column, EventColumn::SystemFrom)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (column is Recency)))]
// lean-link: event_evidence = RTDB.Read.EventEvidence.optionalSummary
pub(crate) fn optional_summary(column: EventColumn) -> bool {
    matches!(column, EventColumn::Recency)
}

#[cfg(verus_keep_ghost)]
verus! {

impl EventColumn {
    pub open spec fn tag_spec(self) -> u8 {
        match self {
            Self::Iid => 0,
            Self::SystemFrom => 1,
            Self::ValidFrom => 2,
            Self::ValidTo => 3,
            Self::Op => 4,
            Self::Recency => 5,
            Self::EntityKey => 6,
            Self::CommitPosition => 7,
            Self::Origin => 8,
            Self::EventPosition => 9,
            Self::Admission => 10,
            Self::Units => 11,
            Self::RetryHorizon => 12,
            Self::KeyCheck => 13,
            Self::EventOrdinal => 14,
            Self::Other => 15,
        }
    }
}

impl vstd::std_specs::cmp::PartialEqSpecImpl for EventColumn {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}

}

impl EventColumn {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.tag_spec()))]
    fn tag(self) -> u8 {
        match self {
            Self::Iid => 0,
            Self::SystemFrom => 1,
            Self::ValidFrom => 2,
            Self::ValidTo => 3,
            Self::Op => 4,
            Self::Recency => 5,
            Self::EntityKey => 6,
            Self::CommitPosition => 7,
            Self::Origin => 8,
            Self::EventPosition => 9,
            Self::Admission => 10,
            Self::Units => 11,
            Self::RetryHorizon => 12,
            Self::KeyCheck => 13,
            Self::EventOrdinal => 14,
            Self::Other => 15,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialEq for EventColumn {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool { self.tag() == other.tag() }
}

impl Eq for EventColumn {}

/// What a schema says of one column.
#[derive(Clone, Copy)]
pub struct Head {
    pub column: EventColumn,
    /// `None` for a type that no column has.
    pub kind: Option<ColumnKind>,
    pub nullable: bool,
}

/// How many bytes an origin and a position take.
#[derive(Clone, Copy)]
pub struct Widths {
    pub origin: u32,
    pub position: u32,
}

/// The place of each column.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Places {
    pub iid: usize,
    pub system_from: usize,
    pub valid_from: usize,
    pub valid_to: usize,
    pub op: usize,
    pub recency: Option<usize>,
    pub entity_keys: Option<usize>,
    pub commit_positions: Option<usize>,
    pub origins: Option<usize>,
    pub event_positions: Option<usize>,
    pub admissions: Option<usize>,
    pub units: Option<usize>,
    pub retry_horizons: Option<usize>,
}

/// Why the columns of a schema make no event page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LayoutFault {
    Retired(EventColumn),
    Missing(EventColumn),
    /// The column has another type or nullability than an event page gives it.
    Unfit(EventColumn),
    /// Entity keys without commit positions.
    Ungoverned,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Column `at` is the first with this name, or there is none.
pub open spec fn is_place(heads: Seq<Head>, column: EventColumn, at: Option<usize>) -> bool {
    match at {
        Some(at) => at < heads.len() && heads[at as int].column == column
            && forall|before: int| 0 <= before < at ==> (#[trigger] heads[before]).column != column,
        None => forall|any: int| 0 <= any < heads.len() ==> (#[trigger] heads[any]).column != column,
    }
}

pub open spec fn is_there(heads: Seq<Head>, column: EventColumn) -> bool { !is_place(heads, column, None) }

/// What an event page lets a column of this name be.
pub open spec fn declared(column: EventColumn, kind: ColumnKind, nullable: bool, widths: Widths) -> bool {
    match column {
        EventColumn::SystemFrom | EventColumn::ValidFrom | EventColumn::ValidTo | EventColumn::Recency =>
            kind matches ColumnKind::Timestamp { unit, .. } && unit is Microsecond,
        EventColumn::Op => kind == (ColumnKind::Union { dense: true }),
        EventColumn::EntityKey => kind is Binary && !nullable,
        EventColumn::CommitPosition => kind is UInt32 && !nullable,
        EventColumn::Origin => kind == ColumnKind::FixedSizeBinary(widths.origin),
        EventColumn::EventPosition => kind == ColumnKind::FixedSizeBinary(widths.position),
        EventColumn::Admission | EventColumn::Units => kind is Binary && nullable,
        EventColumn::RetryHorizon => kind is Int64 && nullable,
        EventColumn::Iid | EventColumn::KeyCheck | EventColumn::EventOrdinal | EventColumn::Other => true,
    }
}

pub open spec fn fits(head: Head, widths: Widths) -> bool {
    head.kind matches Some(kind) && declared(head.column, kind, head.nullable, widths)
}

pub open spec fn needed(column: EventColumn) -> bool {
    column is Iid || column is SystemFrom || column is ValidFrom || column is ValidTo || column is Op
}

/// The first column of this name, where the schema has one, is what an event page lets it be.
pub open spec fn settled(heads: Seq<Head>, widths: Widths, column: EventColumn) -> bool {
    &&& needed(column) ==> is_there(heads, column)
    &&& forall|at: usize| #[trigger] is_place(heads, column, Some(at)) ==> fits(heads[at as int], widths)
}

pub open spec fn makes_a_page(heads: Seq<Head>, widths: Widths) -> bool {
    &&& !is_there(heads, EventColumn::KeyCheck) && !is_there(heads, EventColumn::EventOrdinal)
    &&& forall|column: EventColumn| !(column is KeyCheck || column is EventOrdinal || column is Other)
        ==> #[trigger] settled(heads, widths, column)
    &&& is_there(heads, EventColumn::EntityKey) ==> is_there(heads, EventColumn::CommitPosition)
}

impl Places {
    pub open spec fn at(self, column: EventColumn) -> Option<usize> {
        match column {
            EventColumn::Iid => Some(self.iid),
            EventColumn::SystemFrom => Some(self.system_from),
            EventColumn::ValidFrom => Some(self.valid_from),
            EventColumn::ValidTo => Some(self.valid_to),
            EventColumn::Op => Some(self.op),
            EventColumn::Recency => self.recency,
            EventColumn::EntityKey => self.entity_keys,
            EventColumn::CommitPosition => self.commit_positions,
            EventColumn::Origin => self.origins,
            EventColumn::EventPosition => self.event_positions,
            EventColumn::Admission => self.admissions,
            EventColumn::Units => self.units,
            EventColumn::RetryHorizon => self.retry_horizons,
            EventColumn::KeyCheck | EventColumn::EventOrdinal | EventColumn::Other => None,
        }
    }
}

/// A name has one place.
proof fn one_place(heads: Seq<Head>, column: EventColumn, found: Option<usize>, other: usize)
    requires is_place(heads, column, found), is_place(heads, column, Some(other)),
    ensures found == Some(other),
{
    assert(heads[other as int].column == column);
    if let Some(at) = found { assert(heads[at as int].column == column); }
}

}

/// The place of the first column with this name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_place(heads@, column, out)))]
fn place(heads: &[Head], column: EventColumn) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= heads@.len(), forall|before: int| 0 <= before < at ==> (#[trigger] heads@[before]).column != column,
        decreases heads@.len() - at,
    ))]
    while at < heads.len() {
        if heads[at].column == column { return Some(at); }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fits(head, widths)))]
fn admits(head: Head, widths: Widths) -> bool {
    let Some(kind) = head.kind else { return false; };
    match head.column {
        EventColumn::SystemFrom | EventColumn::ValidFrom | EventColumn::ValidTo | EventColumn::Recency =>
            matches!(kind, ColumnKind::Timestamp { unit: TimeUnit::Microsecond, .. }),
        EventColumn::Op => matches!(kind, ColumnKind::Union { dense: true }),
        EventColumn::EntityKey => matches!(kind, ColumnKind::Binary) && !head.nullable,
        EventColumn::CommitPosition => matches!(kind, ColumnKind::UInt32) && !head.nullable,
        EventColumn::Origin => match kind { ColumnKind::FixedSizeBinary(width) => width == widths.origin, _ => false },
        EventColumn::EventPosition => match kind { ColumnKind::FixedSizeBinary(width) => width == widths.position, _ => false },
        EventColumn::Admission | EventColumn::Units => matches!(kind, ColumnKind::Binary) && head.nullable,
        EventColumn::RetryHorizon => matches!(kind, ColumnKind::Int64) && head.nullable,
        EventColumn::Iid | EventColumn::KeyCheck | EventColumn::EventOrdinal | EventColumn::Other => true,
    }
}

/// The place of a column that a page may lack.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !needed(column),
    ensures
        out matches Ok(at) ==> is_place(heads@, column, at) && settled(heads@, widths, column),
        out is Err ==> !settled(heads@, widths, column),
))]
fn optional(heads: &[Head], widths: Widths, column: EventColumn) -> Result<Option<usize>, LayoutFault> {
    let found = place(heads, column);
    if let Some(at) = found {
        if !admits(heads[at], widths) { return Err(LayoutFault::Unfit(column)); }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: usize| #[trigger] is_place(heads@, column, Some(other)) implies fits(heads@[other as int], widths) by {
            one_place(heads@, column, found, other);
        }
    }
    Ok(found)
}

/// The place of a column that every page has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires needed(column),
    ensures
        out matches Ok(at) ==> is_place(heads@, column, Some(at)) && settled(heads@, widths, column),
        out is Err ==> !settled(heads@, widths, column),
))]
fn required(heads: &[Head], widths: Widths, column: EventColumn) -> Result<usize, LayoutFault> {
    let found = place(heads, column);
    let Some(at) = found else { return Err(LayoutFault::Missing(column)); };
    if !admits(heads[at], widths) { return Err(LayoutFault::Unfit(column)); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(heads@[at as int].column == column);
        assert forall|other: usize| #[trigger] is_place(heads@, column, Some(other)) implies fits(heads@[other as int], widths) by {
            one_place(heads@, column, found, other);
        }
    }
    Ok(at)
}

/// EVENT-COLUMNS-1: the place of each column of an event page. A schema is refused exactly where a column is missing, is
/// of an earlier format, or has another type or nullability than an event page gives it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> makes_a_page(heads@, widths),
    out matches Ok(places) ==> forall|column: EventColumn| !(column is KeyCheck || column is EventOrdinal || column is Other)
        ==> is_place(heads@, column, #[trigger] places.at(column)),
))]
pub fn places(heads: &[Head], widths: Widths) -> Result<Places, LayoutFault> {
    if place(heads, EventColumn::KeyCheck).is_some() { return Err(LayoutFault::Retired(EventColumn::KeyCheck)); }
    if place(heads, EventColumn::EventOrdinal).is_some() { return Err(LayoutFault::Retired(EventColumn::EventOrdinal)); }
    let op = required(heads, widths, EventColumn::Op)?;
    let iid = required(heads, widths, EventColumn::Iid)?;
    let system_from = required(heads, widths, EventColumn::SystemFrom)?;
    let valid_from = required(heads, widths, EventColumn::ValidFrom)?;
    let valid_to = required(heads, widths, EventColumn::ValidTo)?;
    let recency = optional(heads, widths, EventColumn::Recency)?;
    let entity_keys = optional(heads, widths, EventColumn::EntityKey)?;
    let commit_positions = optional(heads, widths, EventColumn::CommitPosition)?;
    let origins = optional(heads, widths, EventColumn::Origin)?;
    let event_positions = optional(heads, widths, EventColumn::EventPosition)?;
    let admissions = optional(heads, widths, EventColumn::Admission)?;
    let units = optional(heads, widths, EventColumn::Units)?;
    let retry_horizons = optional(heads, widths, EventColumn::RetryHorizon)?;
    if entity_keys.is_some() && commit_positions.is_none() { return Err(LayoutFault::Ungoverned); }
    let places = Places {
        iid, system_from, valid_from, valid_to, op,
        recency, entity_keys, commit_positions, origins, event_positions, admissions, units, retry_horizons,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|column: EventColumn| !(column is KeyCheck || column is EventOrdinal || column is Other)
            implies #[trigger] settled(heads@, widths, column) && is_place(heads@, column, places.at(column)) by {
            match column {
                EventColumn::Iid => {},
                EventColumn::SystemFrom => {},
                EventColumn::ValidFrom => {},
                EventColumn::ValidTo => {},
                EventColumn::Op => {},
                EventColumn::Recency => {},
                EventColumn::EntityKey => {},
                EventColumn::CommitPosition => {},
                EventColumn::Origin => {},
                EventColumn::EventPosition => {},
                EventColumn::Admission => {},
                EventColumn::Units => {},
                EventColumn::RetryHorizon => {},
                _ => {},
            }
        }
        assert forall|column: EventColumn| !(column is KeyCheck || column is EventOrdinal || column is Other)
            implies is_place(heads@, column, #[trigger] places.at(column)) by {
            assert(settled(heads@, widths, column));
        }
    }
    Ok(places)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const WIDTHS: Widths = Widths { origin: 16, position: 32 };

    fn head(column: EventColumn, kind: ColumnKind, nullable: bool) -> Head { Head { column, kind: Some(kind), nullable } }

    fn page() -> Vec<Head> {
        let instant = ColumnKind::Timestamp { unit: TimeUnit::Microsecond, zoned: true };
        vec![
            head(EventColumn::Iid, ColumnKind::FixedSizeBinary(16), false), head(EventColumn::SystemFrom, instant, false),
            head(EventColumn::ValidFrom, instant, false), head(EventColumn::ValidTo, instant, false),
            head(EventColumn::Op, ColumnKind::Union { dense: true }, false),
        ]
    }

    #[test]
    fn only_a_checked_system_time_marks_redacted_pages() {
        for (name, checked, marked, optional) in [
            ("_iid", false, false, false), ("_valid_from", true, false, false),
            ("_valid_to", true, false, false), ("_system_from", true, true, false),
            ("_recency", false, false, true),
        ] {
            let column = column_named(name);
            assert_eq!(checks_time(column), checked);
            assert_eq!(marks_redaction(column, true), marked);
            assert!(!marks_redaction(column, false));
            assert_eq!(optional_summary(column), optional);
        }
    }

    #[test]
    fn event_names_distinguish_positions_evidence_and_unrecognized_columns() {
        for (name, column) in [
            ("_iid", EventColumn::Iid), ("op", EventColumn::Op), ("_system_from", EventColumn::SystemFrom),
            ("_valid_from", EventColumn::ValidFrom), ("_valid_to", EventColumn::ValidTo),
            ("_recency", EventColumn::Recency), ("_entity_key", EventColumn::EntityKey),
            ("_commit_position", EventColumn::CommitPosition), ("_event_origin", EventColumn::Origin),
            ("_event_position", EventColumn::EventPosition), ("_write_admission", EventColumn::Admission),
            ("_delete_units", EventColumn::Units), ("_retry_horizon", EventColumn::RetryHorizon),
            ("key_check", EventColumn::KeyCheck), ("_event_ordinal", EventColumn::EventOrdinal),
        ] {
            assert_eq!(column_named(name), column);
            assert_eq!(column_named(&format!("{name}\0")), EventColumn::Other);
            assert_eq!(column_named(&name.to_ascii_uppercase()), EventColumn::Other);
        }
    }

    #[test]
    fn an_event_page_has_its_own_columns_with_their_own_types() {
        let mut heads = page();
        assert_eq!(places(&heads, WIDTHS).map(|places| (places.iid, places.op, places.units)), Ok((0, 4, None)));
        assert_eq!(places(&heads[..4], WIDTHS).map(|_| ()), Err(LayoutFault::Missing(EventColumn::Op)));
        heads.push(head(EventColumn::EntityKey, ColumnKind::Binary, false));
        assert_eq!(places(&heads, WIDTHS).map(|_| ()), Err(LayoutFault::Ungoverned));
        heads.push(head(EventColumn::CommitPosition, ColumnKind::UInt32, true));
        assert_eq!(places(&heads, WIDTHS).map(|_| ()), Err(LayoutFault::Unfit(EventColumn::CommitPosition)));
        heads.insert(0, head(EventColumn::KeyCheck, ColumnKind::Binary, false));
        assert_eq!(places(&heads, WIDTHS).map(|_| ()), Err(LayoutFault::Retired(EventColumn::KeyCheck)));
    }

    #[test]
    fn a_time_in_another_unit_is_no_event_time() {
        let mut heads = page();
        heads[1].kind = Some(ColumnKind::Timestamp { unit: TimeUnit::Nanosecond, zoned: true });
        assert_eq!(places(&heads, WIDTHS).map(|_| ()), Err(LayoutFault::Unfit(EventColumn::SystemFrom)));
    }
}
