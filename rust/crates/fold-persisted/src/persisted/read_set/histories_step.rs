//! History admission, retained event charges and erase boundaries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}

pub(super) open spec fn projects(admitted: bool, put: bool, erase: bool) -> bool {
    (put || erase) && admitted
}

pub(super) open spec fn retained(put: bool, erase: bool) -> Option<bool> {
    if put || erase { Some(put) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(count * 96),
))]
pub(super) fn label_bytes(count: usize) -> usize {
    if count > usize::MAX / 96 { usize::MAX } else { count * 96 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == 0),
))]
pub(super) fn complete(remaining: usize) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (visible && live),
))]
pub(super) fn show_label(visible: bool, live: bool) -> bool {
    visible && live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (projects(admitted, put, erase)),
))]
pub(super) fn project_header(admitted: bool, put: bool, erase: bool) -> bool {
    admitted && (put || erase)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(put, erase),
))]
pub(super) fn charge_document(put: bool, erase: bool) -> Option<bool> {
    if put { Some(true) } else if erase { Some(false) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(overhead + document),
))]
pub(super) fn event_charge(overhead: usize, document: usize) -> usize {
    if document > usize::MAX - overhead { usize::MAX } else { overhead + document }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!erased),
))]
pub(super) fn before_erase(erased: bool) -> bool {
    !erased
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (missing == 0),
))]
pub(super) fn resident(missing: usize) -> bool {
    missing == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if known { None } else { id },
))]
pub(super) fn first_identity<T>(id: Option<T>, known: bool) -> Option<T> {
    if known { None } else { id }
}
