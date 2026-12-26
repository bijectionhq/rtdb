//! Pure decisions for rows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn admits_database(origin: u64, named: bool) -> bool { origin != 0 || !named }
pub(crate) open spec fn staged_timestamp(origin: u64, present: bool) -> bool { origin == 0 && present }
pub(crate) open spec fn missing_timestamp(origin: u64, present: bool) -> bool { origin > 0 && !present }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == width),
))]
pub(crate) fn vector_width(actual: usize, width: usize) -> bool {
    actual == width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls != 0),
))]
pub(crate) fn propagate_nulls(nulls: usize) -> bool {
    nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if always { None } else { Some(from) },
))]
pub(crate) fn encoded_from(always: bool, from: i64) -> Option<i64> {
    if always { None } else { Some(from) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admits_database(origin, named),
))]
pub(crate) fn database_allowed(origin: u64, named: bool) -> bool {
    origin != 0 || !named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == staged_timestamp(origin, present),
))]
pub(crate) fn staged_time(origin: u64, present: bool) -> bool {
    origin == 0 && present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == missing_timestamp(origin, present),
))]
pub(crate) fn missing_time(origin: u64, present: bool) -> bool {
    origin > 0 && !present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!null && finite && !negative),
))]
pub(crate) fn score_valid(null: bool, finite: bool, negative: bool) -> bool {
    !null && finite && !negative
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows && trailing),
))]
pub(crate) fn system_column(rows: bool, trailing: bool) -> bool {
    rows && trailing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!id_null && !place_null),
))]
pub(crate) fn row_address(id_null: bool, place_null: bool) -> bool {
    !id_null && !place_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match from { Some(t) => t, None => i64::MIN },
))]
pub(crate) fn lower_bound(from: Option<i64>) -> i64 {
    match from { Some(t) => t, None => i64::MIN }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == 0),
))]
pub(crate) fn stream_ended(remaining: usize) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual >= required),
))]
pub(crate) fn system_prefix(actual: usize, required: usize) -> bool {
    actual >= required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (observed || declared),
))]
pub(crate) fn read_has_time(observed: bool, declared: bool) -> bool {
    observed || declared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before <= after,
    ensures out as int + before as int == after as int,
))]
pub(crate) fn list_length(before: usize, after: usize) -> usize {
    after - before
}
