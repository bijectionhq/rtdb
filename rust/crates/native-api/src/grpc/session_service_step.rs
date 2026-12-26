//! What a call of `rtdb.v1` is charged, which right it asks for, and which plan, reader and time it is served with.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The right that a transaction asks for.
#[derive(Clone, Copy)]
pub(super) enum Asked {
    Read,
    Write,
    Erase,
}

/// The method that a path names.
#[derive(Clone, Copy)]
pub(super) enum Method {
    Capabilities,
    Query,
    Transact,
    TxStatus,
    Changes,
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a request of so many bytes takes once it is decoded.
pub open spec fn decoded_bytes(bytes: int) -> int { bytes * 32 + 512 }

}

/// The memory that a request is charged. One that no memory could hold asks for all there can be, which is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        decoded_bytes(bytes as int) <= usize::MAX ==> out == decoded_bytes(bytes as int),
        decoded_bytes(bytes as int) > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn request_charge(bytes: usize) -> usize {
    if bytes <= (usize::MAX - 512) / 32 { bytes * 32 + 512 } else { usize::MAX }
}

/// The right that a transaction needs: to erase where it does nothing else, and to read where it does nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Erase <==> any_erases && every_erases,
        out is Read <==> !(any_erases && every_erases) && empty,
))]
pub(super) fn right_asked(empty: bool, any_erases: bool, every_erases: bool) -> Asked {
    if any_erases && every_erases {
        Asked::Erase
    } else if empty {
        Asked::Read
    } else {
        Asked::Write
    }
}

/// Whether a kept plan answers a statement: it was made under the same scope, from the same text, for the same types.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> scope && text && types,
))]
pub(super) fn plan_answers(scope: bool, text: bool, types: bool) -> bool {
    scope && text && types
}

/// Whether the oldest plan goes before another one is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kept == room,
))]
pub(super) fn plans_full(kept: usize, room: usize) -> bool {
    kept == room
}

/// Whether a statement may run as a query: it writes nothing, and it leaves the read settings to the request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !writes && !selects_settings,
))]
pub(super) fn is_query(writes: bool, selects_settings: bool) -> bool {
    !writes && !selects_settings
}

/// Whether a caller may read a replica, which hides no row from anybody.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> all_labels && unrestricted,
))]
pub(super) fn sees_every_row(all_labels: bool, unrestricted: bool) -> bool {
    all_labels && unrestricted
}

/// Whether the service has the method.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(method is Unknown),
))]
pub(super) fn is_served(method: Method) -> bool {
    match method {
        Method::Capabilities | Method::Query | Method::Transact | Method::TxStatus | Method::Changes => true,
        Method::Unknown => false,
    }
}

/// Whether a method runs a statement, which the default time of the node then bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> method is Query || method is Transact,
))]
pub(super) fn runs_statement(method: Method) -> bool {
    match method {
        Method::Query | Method::Transact => true,
        Method::Capabilities | Method::TxStatus | Method::Changes | Method::Unknown => false,
    }
}
