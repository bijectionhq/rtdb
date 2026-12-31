//! The arithmetic of a canonical size: what each kind of value takes, how deep one may nest, and no sum past `u64`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) const MAX_DEPTH: usize = 128;

/// What a value takes before the bytes that depend on its content.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Head {
    /// The tag alone.
    Tag,
    Byte,
    Half,
    Word,
    /// A tag and the length of what follows it.
    Length,
    Long,
    Wide,
}

/// A float that JSON has no number for.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoNumber {
    NotANumber,
    Infinity,
    NegativeInfinity,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes after the tag.
pub(crate) open spec fn payload(head: Head) -> int {
    match head {
        Head::Tag => 0,
        Head::Byte => 1,
        Head::Half => 2,
        Head::Word | Head::Length => 4,
        Head::Long => 8,
        Head::Wide => 16,
    }
}

/// `out` is `sum`, and is absent exactly where no `u64` holds it.
pub(crate) open spec fn exact(out: Option<u64>, sum: int) -> bool {
    match out {
        Some(total) => total == sum,
        None => sum > u64::MAX,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 1 + payload(head)))]
pub(crate) fn head_bytes(head: Head) -> u64 {
    match head {
        Head::Tag => 1,
        Head::Byte => 2,
        Head::Half => 3,
        Head::Word | Head::Length => 5,
        Head::Long => 9,
        Head::Wide => 17,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures exact(out, total + delta)))]
pub(crate) fn grown(total: u64, delta: u64) -> Option<u64> {
    if delta <= u64::MAX - total { Some(total + delta) } else { None }
}

/// The total after the name of a field: one byte and those of its `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures exact(out, total + 1 + key)))]
pub(crate) fn field_grown(total: u64, key: u64) -> Option<u64> {
    match grown(total, 1) {
        Some(tagged) => grown(tagged, key),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures exact(out, total + key + value)))]
pub(crate) fn entry_grown(total: u64, key: u64, value: u64) -> Option<u64> {
    match grown(total, key) {
        Some(keyed) => grown(keyed, value),
        None => None,
    }
}

/// The total after one item of a list of byte strings: a length and its bytes, or the tag of a null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    exact(out, total + match item { Some(len) => 5 + len, None => 1 }),
))]
pub(crate) fn item_grown(total: u64, item: Option<u64>) -> Option<u64> {
    match item {
        Some(len) => entry_grown(total, 5, len),
        None => grown(total, 1),
    }
}

/// The depth of what a value at `depth` holds, or none where no value may stand at `depth`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        depth <= MAX_DEPTH ==> out == Some((depth + 1) as usize),
        depth > MAX_DEPTH ==> out is None,
))]
pub(crate) fn child_depth(depth: usize) -> Option<usize> {
    if depth <= MAX_DEPTH { Some(depth + 1) } else { None }
}

/// The bound of a period, unless `value` is the one that stands for an `open` end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if value == open { None } else { Some(value) },
))]
pub(crate) fn bound(value: i64, open: i64) -> Option<i64> {
    if value != open { Some(value) } else { None }
}

/// The sign of a NaN says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NotANumber <==> nan,
        out is Infinity <==> !nan && positive,
        out is NegativeInfinity <==> !nan && !positive,
))]
pub(crate) fn no_number(nan: bool, positive: bool) -> NoNumber {
    if nan {
        NoNumber::NotANumber
    } else if positive {
        NoNumber::Infinity
    } else {
        NoNumber::NegativeInfinity
    }
}
