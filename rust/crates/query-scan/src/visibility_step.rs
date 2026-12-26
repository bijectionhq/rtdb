//! Generation, label and lifetime decisions of a partition scan.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn generation(expired: bool) -> bool { !expired }
pub open spec fn checks(expired: bool, retyped: usize) -> bool { generation(expired) && retyped > 0 }
pub open spec fn label(governed: bool, needs: bool) -> bool { governed && needs }
pub open spec fn redacted(query: bool, all: bool) -> bool { query && !all }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == generation(expired),
))]
pub(crate) fn uses_generation(expired: bool) -> bool {
    !expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checks(expired, retyped),
))]
pub(crate) fn check_types(expired: bool, retyped: usize) -> bool {
    uses_generation(expired) && retyped != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (column, labels) {
        (Some(name), Some(read)) => Some((name, read)),
        _ => None,
    },
))]
pub(crate) fn filter_labels<'a, T>(column: Option<&'a str>, labels: Option<&'a T>) -> Option<(&'a str, &'a T)> {
    match (column, labels) {
        (Some(name), Some(read)) => Some((name, read)),
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == redacted(query, all),
))]
pub(crate) fn hide_redactions(query: bool, all: bool) -> bool {
    query && !all
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == label(governed, needs),
))]
pub(crate) fn read_label(governed: bool, needs: bool) -> bool {
    governed && needs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at is Some,
))]
pub(crate) fn read_expiry(at: Option<i64>) -> bool {
    at.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (column@ == required@),
))]
pub(crate) fn same_column(column: &str, required: &str) -> bool {
    column == required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!projected),
))]
pub(crate) fn append_column(projected: bool) -> bool {
    !projected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!null),
))]
pub(crate) fn decode_expiry(null: bool) -> bool {
    !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match micros { Some(at) => Some(Some(at)), None => None },
))]
pub(crate) fn expiry_value(micros: Option<i64>) -> Option<Option<i64>> {
    match micros { Some(at) => Some(Some(at)), None => None }
}
