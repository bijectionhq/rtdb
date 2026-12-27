//! Which events a HyperLogLog sketch counts, what a sketch is charged, and which estimator reads its registers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The rows `start..end` lie among `rows` rows.
pub(super) open spec fn lie_within(start: int, end: int, rows: int) -> bool { start <= end && end <= rows }

}

/// The charge of a sketch of `sketch` bytes with a name of `name` bytes. It stops at the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        name + sketch <= usize::MAX ==> out == name + sketch,
        name + sketch > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn sketch_charge(name: usize, sketch: usize) -> usize {
    if name > usize::MAX - sketch { usize::MAX } else { name + sketch }
}

/// Whether the rows `start..end` lie in a batch of `rows` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lie_within(start as int, end as int, rows as int),
))]
pub(super) fn range_fits(start: usize, end: usize, rows: usize) -> bool {
    start <= end && end <= rows
}

/// Whether an event of the kind `event` is a put, whose kind is `put`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> event != put,
))]
pub(super) fn is_put(event: i8, put: i8) -> bool {
    event == put
}

/// The hash that a child adds to the sketch of its name. Of several children with one name only the `last` adds any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        index == last ==> out == hash,
        index != last ==> out is None,
))]
pub(super) fn added_hash(hash: Option<i32>, index: usize, last: usize) -> Option<i32> {
    if index == last { hash } else { None }
}
