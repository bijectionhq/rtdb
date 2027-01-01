//! Borrowed filter structure shared by dependency collection and admission.
//! Conjunction and disjunction visit the same children for these checks.
use super::{Column, Compare, Filter, Keyset, OrderKey};
use crate::spatial::SpatialArea;
use rtdb_schema::model::{ColumnType, Value};
use super::kind::Kind;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Time { Start, End, Expiry }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Source<'a> { Id, Units, Time(Time), Field(&'a String) }
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Probe<'a> {
    Compare(Compare, &'a Value),
    Contains(&'a Value),
    Prefix(&'a Value),
    Null,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Test<'a> {
    Single(&'a Column, Probe<'a>),
    In(&'a Column, &'a Vec<Value>),
    Spatial(&'a String, &'a SpatialArea),
    Keyset(&'a Vec<OrderKey>, &'a Keyset),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Branch<'a> {
    Leaf(Test<'a>),
    Terms(&'a Vec<Filter>),
    Negated(&'a Filter),
    Membership(Option<&'a Filter>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *filter {
        Filter::Compare { column, op, value } =>
            out matches Branch::Leaf(Test::Single(c, Probe::Compare(o, v))) && *c == column && o == op && *v == value,
        Filter::Contains { column, value } =>
            out matches Branch::Leaf(Test::Single(c, Probe::Contains(v))) && *c == column && *v == value,
        Filter::Prefix { column, prefix } =>
            out matches Branch::Leaf(Test::Single(c, Probe::Prefix(v))) && *c == column && *v == prefix,
        Filter::IsNull(column) => out matches Branch::Leaf(Test::Single(c, Probe::Null)) && *c == column,
        Filter::In { column, values } => out matches Branch::Leaf(Test::In(c, vs)) && *c == column && *vs == values,
        Filter::Spatial { column, area } => out matches Branch::Leaf(Test::Spatial(c, a)) && *c == column && *a == area,
        Filter::Keyset { order, key, .. } => out matches Branch::Leaf(Test::Keyset(o, k)) && *o == order && *k == key,
        Filter::And(terms) | Filter::Or(terms) => out matches Branch::Terms(ts) && *ts == terms,
        Filter::Not(term) => out matches Branch::Negated(t) && *t == *term,
        Filter::KeyIn { residual, .. } => match residual {
            Some(inner) => out matches Branch::Membership(Some(r)) && *r == *inner,
            None => out == Branch::Membership(None),
        },
    },
))]
pub(super) fn branch(filter: &Filter) -> Branch<'_> {
    match filter {
        Filter::Compare { column, op, value } => Branch::Leaf(Test::Single(column, Probe::Compare(*op, value))),
        Filter::Contains { column, value } => Branch::Leaf(Test::Single(column, Probe::Contains(value))),
        Filter::Prefix { column, prefix } => Branch::Leaf(Test::Single(column, Probe::Prefix(prefix))),
        Filter::IsNull(column) => Branch::Leaf(Test::Single(column, Probe::Null)),
        Filter::In { column, values } => Branch::Leaf(Test::In(column, values)),
        Filter::Spatial { column, area } => Branch::Leaf(Test::Spatial(column, area)),
        Filter::Keyset { order, key, .. } => Branch::Leaf(Test::Keyset(order, key)),
        Filter::And(terms) | Filter::Or(terms) => Branch::Terms(terms),
        Filter::Not(term) => Branch::Negated(&**term),
        Filter::KeyIn { residual, .. } => Branch::Membership(match residual {
            Some(inner) => Some(&**inner),
            None => None,
        }),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (test is Spatial),
))]
pub(super) fn spatial_test(test: Test<'_>) -> bool {
    matches!(test, Test::Spatial(..))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (place && time),
))]
pub(super) fn score_row(place: bool, time: bool) -> bool {
    time && place
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *value {
        ColumnType::Bool => Some(Kind::Bool),
        ColumnType::Int64 => Some(Kind::Int64),
        ColumnType::Float64 => Some(Kind::Float64),
        ColumnType::Utf8 => Some(Kind::Utf8),
        ColumnType::Binary => Some(Kind::Binary),
        ColumnType::Timestamp => Some(Kind::Timestamp),
        ColumnType::Id => Some(Kind::Id),
        _ => None,
    },
))]
pub(super) fn plain_column(value: &ColumnType) -> Option<Kind> {
    match value {
        ColumnType::Bool => Some(Kind::Bool),
        ColumnType::Int64 => Some(Kind::Int64),
        ColumnType::Float64 => Some(Kind::Float64),
        ColumnType::Utf8 => Some(Kind::Utf8),
        ColumnType::Binary => Some(Kind::Binary),
        ColumnType::Timestamp => Some(Kind::Timestamp),
        ColumnType::Id => Some(Kind::Id),
        ColumnType::Vector { .. } | ColumnType::Point | ColumnType::List(_) | ColumnType::Struct(_) | ColumnType::Decimal { .. } | ColumnType::Geometry => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *value {
        Value::Bool(_) => Some(Kind::Bool),
        Value::Int64(_) => Some(Kind::Int64),
        Value::Float64(_) => Some(Kind::Float64),
        Value::Utf8(_) => Some(Kind::Utf8),
        Value::Binary(_) => Some(Kind::Binary),
        Value::Timestamp(_) => Some(Kind::Timestamp),
        Value::Id(_) => Some(Kind::Id),
        _ => None,
    },
))]
pub(super) fn plain_value(value: &Value) -> Option<Kind> {
    match value {
        Value::Bool(_) => Some(Kind::Bool),
        Value::Int64(_) => Some(Kind::Int64),
        Value::Float64(_) => Some(Kind::Float64),
        Value::Utf8(_) => Some(Kind::Utf8),
        Value::Binary(_) => Some(Kind::Binary),
        Value::Timestamp(_) => Some(Kind::Timestamp),
        Value::Id(_) => Some(Kind::Id),
        Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Decimal { .. } | Value::Geometry(_) | Value::Null => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *value {
        Value::Vector(_) => Some(Kind::Vector),
        Value::Point { .. } => Some(Kind::Point),
        Value::List(_) => Some(Kind::List),
        Value::Struct(_) => Some(Kind::Struct),
        Value::Decimal { .. } => Some(Kind::Decimal),
        Value::Geometry(_) => Some(Kind::Geometry),
        _ => None,
    },
))]
pub(super) fn composed_value(value: &Value) -> Option<Kind> {
    match value {
        Value::Vector(_) => Some(Kind::Vector),
        Value::Point { .. } => Some(Kind::Point),
        Value::List(_) => Some(Kind::List),
        Value::Struct(_) => Some(Kind::Struct),
        Value::Decimal { .. } => Some(Kind::Decimal),
        Value::Geometry(_) => Some(Kind::Geometry),
        Value::Bool(_) | Value::Int64(_) | Value::Float64(_) | Value::Utf8(_) | Value::Binary(_) | Value::Timestamp(_) | Value::Id(_) | Value::Null => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *column {
        Column::Id => out is Id,
        Column::Units => out is Units,
        Column::ValidFrom => out == Source::Time(Time::Start),
        Column::ValidTo => out == Source::Time(Time::End),
        Column::Expires => out == Source::Time(Time::Expiry),
        Column::Field(name) => out matches Source::Field(n) && *n == name,
    },
))]
pub(super) fn source(column: &Column) -> Source<'_> {
    match column {
        Column::Id => Source::Id,
        Column::Units => Source::Units,
        Column::ValidFrom => Source::Time(Time::Start),
        Column::ValidTo => Source::Time(Time::End),
        Column::Expires => Source::Time(Time::Expiry),
        Column::Field(name) => Source::Field(name),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match kind { Time::Start => Some(start), Time::End => end, Time::Expiry => expiry },
))]
pub(super) fn system_time(kind: Time, start: i64, end: Option<i64>, expiry: Option<i64>) -> Option<i64> {
    match kind { Time::Start => Some(start), Time::End => end, Time::Expiry => expiry }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *source {
        super::KeySource::Literal(place) => if place@.len() <= max {
            out matches Some(p) && *p == place
        } else { out is None },
        super::KeySource::Indexed { .. } | super::KeySource::IndexedIntervals { .. } => out is None,
    },
))]
pub(super) fn literal_source(source: &super::KeySource, max: usize) -> Option<&Vec<u8>> {
    match source {
        super::KeySource::Literal(place) if place.len() <= max => Some(place),
        super::KeySource::Literal(_) | super::KeySource::Indexed { .. } | super::KeySource::IndexedIntervals { .. } => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (fault is Item),
))]
pub(super) fn item_fault(fault: super::kind::Fault) -> bool {
    matches!(fault, super::kind::Fault::Item { .. })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (places == 0 && prefixes == 0 && !nested),
))]
pub(super) fn literal_scope(places: usize, prefixes: usize, nested: bool) -> bool {
    !nested && places == 0 && prefixes == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (indexed && (exact || family)),
))]
pub(super) fn member_place(indexed: bool, exact: bool, family: bool) -> bool {
    indexed && (exact || family)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (destinations && sources),
))]
pub(super) fn places_fit(destinations: bool, sources: bool) -> bool {
    sources && destinations
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (series || !empty),
))]
pub(super) fn usable_window(series: bool, empty: bool) -> bool {
    !empty || series
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (overlaps != Some(true)),
))]
pub(super) fn interval_step(overlaps: Option<bool>) -> bool {
    !overlaps.unwrap_or(false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if increasing { Some((start, end)) } else { None },
))]
pub(super) fn ordered_range<T>(start: T, end: T, increasing: bool) -> Option<(T, T)> {
    if increasing { Some((start, end)) } else { None }
}
