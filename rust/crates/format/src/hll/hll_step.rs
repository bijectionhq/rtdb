//! Which events a HyperLogLog sketch counts, what a sketch is charged, and which estimator reads its registers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of `registers` registers.
pub(super) open spec fn bytes_of(registers: int) -> int { registers * 4 }

/// The rows `start..end` lie among `rows` rows.
pub(super) open spec fn lie_within(start: int, end: int, rows: int) -> bool { start <= end && end <= rows }

}

/// How a sketch is read.
#[derive(Clone, Copy)]
pub(super) enum Estimator {
    /// By the share of registers that saw nothing.
    Unseen,
    /// By the mean of the registers.
    Mean,
    /// By the mean, corrected for the values that share a hash.
    Crowded,
}

/// The bytes of a sketch of `count` registers. `bits` is `None` where no sketch has that many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bytes) => bits is Some && bytes == bytes_of(count as int),
        None => bits is None || bytes_of(count as int) > usize::MAX,
    },
))]
pub(super) fn sketch_length(count: usize, bits: Option<u32>) -> Option<usize> {
    if bits.is_none() { None } else { count.checked_mul(4) }
}

/// The whole registers in `bytes` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures bytes_of(out as int) <= bytes < bytes_of(out + 1),
))]
pub(super) fn register_count(bytes: usize) -> usize {
    bytes / 4
}

/// How many registers saw nothing, after one more that holds `register`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        register != 0 ==> out == unseen,
        register == 0 && unseen < usize::MAX ==> out == unseen + 1,
        register == 0 && unseen == usize::MAX ==> out == unseen,
))]
pub(super) fn unseen_after(unseen: usize, register: i32) -> usize {
    if register == 0 && unseen < usize::MAX { unseen + 1 } else { unseen }
}

/// The estimator for a sketch whose mean is `small` or stays `below` the crowded range, with `unseen` registers at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unseen <==> small && unseen > 0,
        out is Crowded <==> !small && !below,
))]
pub(super) fn estimator(small: bool, unseen: usize, below: bool) -> Estimator {
    if small {
        if unseen == 0 { Estimator::Mean } else { Estimator::Unseen }
    } else if below {
        Estimator::Mean
    } else {
        Estimator::Crowded
    }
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
