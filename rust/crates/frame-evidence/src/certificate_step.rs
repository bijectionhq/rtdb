//! Certificate identity, singleton birth placement and the evidence required by a read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Route {
    Owner,
    Frame,
    Downgrade,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AnomalyKind {
    Extension,
    Replication,
    Invalid,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn singleton(last: u64, base: u64, previous: u64, predecessor: u64) -> bool {
    last == base && previous == predecessor
}

pub open spec fn plain(owner: bool, scan: bool) -> bool {
    !owner && !scan
}

pub open spec fn route(owner: bool, scan: bool) -> Route {
    if owner { Route::Owner } else if scan { Route::Downgrade } else { Route::Frame }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == expected),
))]
pub(crate) fn same_segment(actual: u128, expected: u128) -> bool {
    actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (supplied == Some(actual)),
))]
pub(crate) fn wire_segment(actual: u128, supplied: Option<u128>) -> bool {
    match supplied {
        Some(id) => same_segment(actual, id),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == singleton(last, base, previous, predecessor),
))]
pub(crate) fn first_batch(last: u64, base: u64, previous: u64, predecessor: u64) -> bool {
    last == base && previous == predecessor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (created ==> empty),
))]
pub(crate) fn predecessor_allowed(created: bool, empty: bool) -> bool {
    !created || empty
}

/// Only a fork naming an import cut needs the interpreter's answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires named ==> call_requires(read, ()),
    ensures
        !named ==> out == Ok(true),
        named ==> call_ensures(read, (), out),
))]
pub(super) fn import_opened<E>(named: bool, read: impl FnOnce() -> Result<bool, E>) -> Result<bool, E> {
    if named { read() } else { Ok(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plain(owner, scan),
))]
pub(crate) fn plain_read(owner: bool, scan: bool) -> bool {
    !(owner || scan)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(owner, scan),
))]
pub(crate) fn frame_route(owner: bool, scan: bool) -> Route {
    if plain_read(owner, scan) {
        Route::Frame
    } else if owner {
        Route::Owner
    } else {
        Route::Downgrade
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!owner && !scan),
))]
pub(crate) fn embedded_allowed(owner: bool, scan: bool) -> bool {
    plain_read(owner, scan)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if extension { AnomalyKind::Extension }
        else if replication { AnomalyKind::Replication } else { AnomalyKind::Invalid },
))]
pub(crate) fn anomaly_kind(extension: bool, replication: bool) -> AnomalyKind {
    if extension { AnomalyKind::Extension }
    else if replication { AnomalyKind::Replication }
    else { AnomalyKind::Invalid }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum BirthCheck { Seal, Identity, Valid }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Valid <==> first && identity && predecessor,
    out is Identity <==> first && !identity,
    out is Seal <==> !first || (identity && !predecessor),
))]
pub(crate) fn birth_check(first: bool, identity: bool, predecessor: bool) -> BirthCheck {
    if !first { BirthCheck::Seal }
    else if !identity { BirthCheck::Identity }
    else if !predecessor { BirthCheck::Seal }
    else { BirthCheck::Valid }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == route(owner, scan), out.1 == (!owner && !scan),
))]
pub(crate) fn read_routes(owner: bool, scan: bool) -> (Route, bool) {
    (frame_route(owner, scan), embedded_allowed(owner, scan))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires hosted ==> call_requires(encode, ()),
    ensures
        !hosted ==> out is None,
        hosted ==> call_ensures(encode, (), out),
))]
pub(crate) fn hosted_opening<T>(hosted: bool, encode: impl FnOnce() -> Option<T>) -> Option<T> {
    if hosted { encode() } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> timed && !judge,
))]
pub(crate) fn time_admitted(timed: bool, judge: bool) -> bool {
    !timed || judge
}
