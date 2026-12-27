//! Deadline object retention, canonical names and root digest digits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Deletion<K> {
    Keep,
    Damaged(K),
    Remove,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn removable(page: Option<bool>) -> bool {
    page == Some(false)
}

pub open spec fn digit(c: u8) -> Option<u8> {
    if 48 <= c <= 57 { Some((c - 48) as u8) }
    else if 65 <= c <= 70 { Some((c - 55) as u8) }
    else if 97 <= c <= 102 { Some((c - 87) as u8) }
    else { None }
}

pub open spec fn leading(c: u8) -> Option<u8> {
    if c == 43 { Some(0) } else { digit(c) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if kept { None } else { Some(object) },
))]
pub(crate) fn candidate<T>(kept: bool, object: T) -> Option<T> {
    if kept { None } else { Some(object) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> removable(page),
))]
pub(crate) fn remove_root(page: Option<bool>) -> bool {
    match page { Some(kept) => !kept, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Remove <==> removable(page),
        out is Keep <==> page == Some(true),
        page is None ==> out == Deletion::Damaged(key),
))]
pub(crate) fn root_answer<K>(page: Option<bool>, key: K) -> Deletion<K> {
    #[cfg(verus_keep_ghost)]
    proof! { match page { None | Some(true) | Some(false) => {} } }
    if remove_root(page) { Deletion::Remove }
    else if page.is_none() { Deletion::Damaged(key) }
    else { Deletion::Keep }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_key { Some(value) } else { None },
))]
pub(crate) fn canonical<T>(same_key: bool, value: T) -> Option<T> {
    if same_key { Some(value) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == 64 && ascii),
))]
pub(crate) fn digest_shape(length: usize, ascii: bool) -> bool {
    length == 64 && ascii
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == digit(c), out matches Some(n) ==> n < 16,
))]
pub(crate) fn hex_digit(c: u8) -> Option<u8> {
    if c >= 48 && c <= 57 { Some(c - 48) }
    else if c >= 65 && c <= 70 { Some(c - 55) }
    else if c >= 97 && c <= 102 { Some(c - 87) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == leading(c), out matches Some(n) ==> n < 16,
))]
pub(crate) fn high_digit(c: u8) -> Option<u8> {
    if c == 43 { Some(0) } else { hex_digit(c) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (leading(high), digit(low)) {
        (Some(h), Some(l)) => Some((16 * h + l) as u8),
        _ => None,
    },
))]
pub(crate) fn hex_pair(high: u8, low: u8) -> Option<u8> {
    match (high_digit(high), hex_digit(low)) {
        (Some(h), Some(l)) => Some(16 * h + l),
        _ => None,
    }
}
