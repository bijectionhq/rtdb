//! Follower admission, reader binding and cold fork inheritance.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Birth<F, C> {
    Filtered(F, C),
    Shared,
}

pub(crate) enum Witness<O, F> {
    Bound(O, F),
    Inherited(O),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn available(regressed: bool) -> bool {
    !regressed
}

pub open spec fn reader_for<T>(followed: Option<T>, base: T) -> T {
    match followed { Some(reader) => reader, None => base }
}

pub open spec fn window_for<T>(requested: Option<T>, parent: T) -> T {
    match requested { Some(window) => window, None => parent }
}

pub open spec fn route<F, C>(selection: Option<(F, C)>) -> Birth<F, C> {
    match selection {
        Some((filter, cut)) => Birth::Filtered(filter, cut),
        None => Birth::Shared,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == available(regressed),
))]
pub(crate) fn may_capture(regressed: bool) -> bool {
    !regressed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (forall|j: int| 0 <= j < 16 ==> #[trigger] left@[j] == right@[j]),
))]
pub(crate) fn same_database(left: &[u8; 16], right: &[u8; 16]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases 16 - i,
    ))]
    while i < 16 {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { Some(reader) } else { None },
))]
pub(crate) fn bind_reader<T>(same: bool, reader: T) -> Option<T> {
    if same { Some(reader) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reader_for(followed, base),
))]
pub(crate) fn select_reader<T>(followed: Option<T>, base: T) -> T {
    match followed { Some(reader) => reader, None => base }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == window_for(requested, parent),
))]
pub(crate) fn retained_window<T>(requested: Option<T>, parent: T) -> T {
    match requested { Some(window) => window, None => parent }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(staging),
))]
pub(crate) fn cold_staging<T>(staging: T) -> Option<T> {
    Some(staging)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(selection),
))]
pub(crate) fn birth_route<F, C>(selection: Option<(F, C)>) -> Birth<F, C> {
    match selection {
        Some((filter, cut)) => Birth::Filtered(filter, cut),
        None => Birth::Shared,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (window_for(window, parent), Some(staging)),
))]
pub(crate) fn cold_plan<W, S>(window: Option<W>, parent: W, staging: S) -> (W, Option<S>) {
    (retained_window(window, parent), cold_staging(staging))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match floor { Some(at) => Witness::Bound(origin, at), None => Witness::Inherited(origin) },
))]
pub(crate) fn witnessed_origin<O, F>(origin: O, floor: Option<F>) -> Witness<O, F> {
    match floor {
        Some(at) => Witness::Bound(origin, at),
        None => Witness::Inherited(origin),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { Some((opening, stream, reader)) } else { None },
))]
pub(crate) fn followed_services<O, S, R>(opening: O, stream: S, reader: R, same: bool) -> Option<(O, S, R)> {
    match bind_reader(same, reader) {
        Some(read) => Some((opening, stream, read)),
        None => None,
    }
}
