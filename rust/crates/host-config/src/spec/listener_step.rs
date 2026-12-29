//! Which addresses a local developer listener may bind.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Judged<T> {
    /// Neither protocol is named.
    Unnamed,
    /// The first address, pgwire before gRPC, that is not loopback.
    Foreign(T),
    Loopback,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn outside<T>(stated: Option<(T, bool)>) -> Option<T> {
    match stated {
        Some((address, false)) => Some(address),
        _ => None,
    }
}

pub(crate) open spec fn preferred<T>(pgwire: Option<T>, grpc: Option<T>) -> Option<T> {
    match pgwire { Some(address) => Some(address), None => grpc }
}

pub(crate) open spec fn verdict<T>(outsider: Option<T>) -> Judged<T> {
    match outsider { Some(address) => Judged::Foreign(address), None => Judged::Loopback }
}

pub(crate) open spec fn judged<T>(pgwire: Option<(T, bool)>, grpc: Option<(T, bool)>) -> Judged<T> {
    if pgwire is None && grpc is None { Judged::Unnamed }
    else { verdict(preferred(outside(pgwire), outside(grpc))) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> *stated is Some))]
pub(crate) fn is_named<T>(stated: &Option<T>) -> bool {
    match stated {
        Some(_) => true,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*pgwire is Some || *grpc is Some),
))]
pub(crate) fn names_one<T>(pgwire: &Option<T>, grpc: &Option<T>) -> bool {
    is_named(pgwire) || is_named(grpc)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !loopback))]
pub(crate) fn faces_network(loopback: bool) -> bool {
    !loopback
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == outside(stated)))]
pub(crate) fn outsider<T>(stated: Option<(T, bool)>) -> Option<T> {
    match stated {
        Some((address, loopback)) => if faces_network(loopback) { Some(address) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == preferred(pgwire, grpc)))]
pub(crate) fn earlier<T>(pgwire: Option<T>, grpc: Option<T>) -> Option<T> {
    match pgwire {
        Some(address) => Some(address),
        None => grpc,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == preferred(outside(pgwire), outside(grpc)),
))]
pub(crate) fn first_outsider<T>(pgwire: Option<(T, bool)>, grpc: Option<(T, bool)>) -> Option<T> {
    earlier(outsider(pgwire), outsider(grpc))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(outsider)))]
pub(crate) fn bound<T>(outsider: Option<T>) -> Judged<T> {
    match outsider {
        Some(address) => Judged::Foreign(address),
        None => Judged::Loopback,
    }
}

/// Each protocol comes with its address, if it is named, and whether that address is loopback.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judged(pgwire, grpc)))]
pub(crate) fn judge<T>(pgwire: Option<(T, bool)>, grpc: Option<(T, bool)>) -> Judged<T> {
    if names_one(&pgwire, &grpc) { bound(first_outsider(pgwire, grpc)) } else { Judged::Unnamed }
}
