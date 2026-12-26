//! Framing, drop-order tags and subject binding of a database end statement.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 16))]
pub(super) fn statement_items() -> u64 {
    16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 16))]
pub(super) fn is_statement(count: u64) -> bool {
    count == statement_items()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 2))]
pub(super) fn shared_cut_items() -> u64 {
    2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 2))]
pub(super) fn is_shared_cut(count: u64) -> bool {
    count == shared_cut_items()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (2u64, position, time),
))]
pub(super) fn write_shared<T>(position: u64, time: Option<T>) -> (u64, u64, Option<T>) {
    (shared_cut_items(), position, time)
}

/// A missing or malformed time item differs from an explicit null at the shared position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (items == 2 && time is Some),
        out matches Some(pair) ==> (pair.0 == position && Some(pair.1) == time),
))]
pub(super) fn read_shared<T>(items: u64, position: u64, time: Option<Option<T>>) -> Option<(u64, Option<T>)> {
    if !is_shared_cut(items) { return None; }
    match time {
        Some(value) => Some((position, value)),
        None => None,
    }
}

/// The unreadability deadline precedes the lower bound on admission in the signed record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out[0] == unreadable_by, out[1] == dropped_at,
))]
pub(super) fn drop_times<T>(unreadable_by: Option<T>, dropped_at: Option<T>) -> [Option<T>; 2] {
    [unreadable_by, dropped_at]
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Field<T> {
    Null,
    Present(Option<T>),
}

/// An unreadable non-null item invalidates the statement instead of clearing the optional fact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(None) <==> field is Null,
        out is None <==> field == Field::Present(None),
        out matches Some(Some(value)) ==> field == Field::Present(Some(value)),
))]
pub(super) fn nullable<T>(field: Field<T>) -> Option<Option<T>> {
    match field {
        Field::Null => Some(None),
        Field::Present(Some(value)) => Some(Some(value)),
        Field::Present(None) => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum OrderItem {
    ByNobody,
    ReadDigest,
}

/// After the null check, false states no order. True has no meaning and a non-boolean must carry a digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> marker == Some(true),
        out == Some(OrderItem::ByNobody) <==> marker == Some(false),
        out == Some(OrderItem::ReadDigest) <==> marker is None,
))]
pub(super) fn order_item(marker: Option<bool>) -> Option<OrderItem> {
    match marker {
        Some(false) => Some(OrderItem::ByNobody),
        Some(true) => None,
        None => Some(OrderItem::ReadDigest),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (database && birth)))]
pub(super) fn names_birth(database: bool, birth: bool) -> bool {
    database && birth
}
