//! Fork selection, restore sources and declaration checks for retained memory.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn selected(survives: bool, head: bool) -> bool {
    if survives { head } else { !head }
}

pub open spec fn declared<T>(live: Option<Option<T>>, dropped: Option<T>) -> Option<T> {
    match live { None => dropped, Some(value) => value }
}

pub open spec fn first_visibility(rows: Option<bool>) -> bool {
    rows != Some(true)
}

pub open spec fn retain_deadline(reaction: bool, included: bool) -> bool {
    reaction || included
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(survives, head),
))]
pub(crate) fn keep_section(survives: bool, head: bool) -> bool {
    survives == head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retain_deadline(reaction, included),
))]
pub(crate) fn deadline_stays(reaction: bool, included: bool) -> bool {
    included || reaction
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if empty { None } else { Some((key, bucket)) },
))]
pub(crate) fn keep_bucket<K, V>(key: K, bucket: V, empty: bool) -> Option<(K, V)> {
    if empty { None } else { Some((key, bucket)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if live is Some { live } else { dropped },
))]
pub(crate) fn placement(live: Option<bool>, dropped: Option<bool>) -> Option<bool> {
    match live { Some(value) => Some(value), None => dropped }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == declared(live, dropped),
))]
pub(crate) fn declaration<T>(live: Option<Option<T>>, dropped: Option<T>) -> Option<T> {
    match live { Some(value) => value, None => dropped }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first_visibility(rows),
))]
pub(crate) fn allows_first_visibility(rows: Option<bool>) -> bool {
    match rows { None => true, Some(occupied) => !occupied }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == 0),
))]
pub(crate) fn expiry_bucket_ends(remaining: usize) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior { Some(image) => image, None => (empty, false) },
))]
pub(crate) fn before_image<T>(prior: Option<(T, bool)>, empty: T) -> (T, bool) {
    match prior { Some(image) => image, None => (empty, false) }
}
