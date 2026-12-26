//! Where the parts of an ordered index entry lie, and when they are all there.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The columns that an ordered index keys its entries by.
pub(super) enum KeyColumns {
    Rows(usize),
    Groups(usize),
    /// The codec of SQL, whose entries are not read here.
    Sql,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes that the expiry takes at the end of a payload.
pub(super) open spec fn expiry_bytes(expires: bool) -> int { if expires { 8 } else { 0 } }

/// Where the expiry of a payload starts. A payload that is shorter than it has none.
pub(super) open spec fn tail_at(length: int, expires: bool) -> Option<int> {
    if length >= expiry_bytes(expires) { Some(length - expiry_bytes(expires)) } else { None }
}

/// The time that a stored expiry tells. The last time says that the row never expires.
pub(super) open spec fn told_expiry(stored: i64) -> Option<i64> { if stored == i64::MAX { None } else { Some(stored) } }

}

/// The length that stands before a hashed field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == length))]
pub(super) fn length_word(length: usize) -> u64 {
    length as u64
}

/// How many fields the key of an entry holds after its partitions. None for a key that is not read here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        columns matches KeyColumns::Rows(count) ==> out == Some(count),
        columns matches KeyColumns::Groups(count) ==> out == Some(count),
        columns is Sql ==> out is None,
))]
pub(super) fn key_arity(columns: KeyColumns) -> Option<usize> {
    match columns {
        KeyColumns::Rows(count) | KeyColumns::Groups(count) => Some(count),
        KeyColumns::Sql => None,
    }
}

/// Whether another field is still to be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires read <= arity,
    ensures out <==> read != arity,
))]
pub(super) fn reads_more(read: usize, arity: usize) -> bool {
    read < arity
}

/// The bytes that the expiry takes at the end of a payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == expiry_bytes(expires)))]
pub(super) fn tail_width(expires: bool) -> usize {
    if expires { 8 } else { 0 }
}

/// Where the expiry of a payload starts. None where the payload is too short for the one that it must hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> tail_at(length as int, expires) is Some,
        out matches Some(start) ==> start + expiry_bytes(expires) == length,
))]
pub(super) fn tail_start(length: usize, expires: bool) -> Option<usize> {
    let width = tail_width(expires);
    if length < width { None } else { Some(length - width) }
}

/// The time that a stored expiry tells.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told_expiry(stored)))]
pub(super) fn expiry(stored: i64) -> Option<i64> {
    if stored < i64::MAX { Some(stored) } else { None }
}

/// Whether every byte of a part was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rest == 0))]
pub(super) fn is_spent(rest: usize) -> bool {
    rest == 0
}

/// Whether the key of an entry names the version of the entry. A key without a version says nothing of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_version != Some(false)))]
pub(super) fn agrees(same_version: Option<bool>) -> bool {
    match same_version { Some(same) => same, None => true }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_expiry_takes_the_last_eight_bytes_and_the_last_time_is_none() {
        assert_eq!((tail_start(8, true), tail_start(7, true), tail_start(7, false)), (Some(0), None, Some(7)));
        assert_eq!((expiry(i64::MAX), expiry(i64::MAX - 1)), (None, Some(i64::MAX - 1)));
    }

    #[test]
    fn a_key_is_read_by_its_columns_and_not_by_the_codec_of_sql() {
        assert_eq!((key_arity(KeyColumns::Rows(2)), key_arity(KeyColumns::Groups(0)), key_arity(KeyColumns::Sql)), (Some(2), Some(0), None));
        assert!(reads_more(1, 2) && !reads_more(2, 2));
        assert!(agrees(None) && agrees(Some(true)) && !agrees(Some(false)));
    }
}
