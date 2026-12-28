//! A record that is absent, one that the store did not give and one that does not decode are three answers. A pass over many
//! records goes on after a damaged one, and stops at one that the store did not give.
//! Verus area `record_apart`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a record that stands cannot be read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: receipt_write
pub enum Undecoded {
    Damaged,
    OtherFormat,
}

/// Only a decoding failure tells us that bytes stand under the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if codec { Some(Undecoded::Damaged) } else if unsupported { Some(Undecoded::OtherFormat) } else { None },
))]
// lean-link: receipt_write = RTDB.Cell.Receipts.decodeFailure
pub fn decode_failure(codec: bool, unsupported: bool) -> Option<Undecoded> {
    if codec { return Some(Undecoded::Damaged); }
    if unsupported { Some(Undecoded::OtherFormat) } else { None }
}

/// A row with unreadable bytes or a malformed key defers only that row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (undecodable || bad_key)))]
// lean-link: receipt_write = RTDB.Cell.Receipts.rowFailure
pub fn row_failure(undecodable: bool, bad_key: bool) -> bool {
    bad_key || undecodable
}

/// What stands under one key, once the store answered.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Apart<T, E> {
    Absent,
    Found(T),
    /// Bytes stand there that this build cannot read.
    Damaged(E),
}

/// Tells a damaged record from one that the store did not give, which stays an error of the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    read matches Ok(None) ==> out == Ok::<Apart<T, (Undecoded, E)>, E>(Apart::Absent),
    read matches Ok(Some(value)) ==> out == Ok::<Apart<T, (Undecoded, E)>, E>(Apart::Found(value)),
    read matches Err(error) ==> match why {
        Some(cause) => out == Ok::<Apart<T, (Undecoded, E)>, E>(Apart::Damaged((cause, error))),
        None => out == Err::<Apart<T, (Undecoded, E)>, E>(error),
    },
))]
pub fn told_apart<T, E>(read: Result<Option<T>, E>, why: Option<Undecoded>) -> Result<Apart<T, (Undecoded, E)>, E> {
    match (read, why) {
        (Ok(None), _) => Ok(Apart::Absent),
        (Ok(Some(value)), _) => Ok(Apart::Found(value)),
        (Err(error), Some(cause)) => Ok(Apart::Damaged((cause, error))),
        (Err(error), None) => Err(error),
    }
}

/// What one receipt means for the start of a node.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StartRuling<E> {
    GoOn,
    /// The node starts, and tells the operator.
    Tell(E),
    /// The receipt is of a format that ended, and its end has no version.
    Refuse,
}

/// Rules over one receipt, where a found one says whether it is legacy. Only a legacy receipt stops the start: no order
/// is answered from one that does not decode.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> receipt == Apart::<bool, E>::Found(true),
    receipt matches Apart::Damaged(error) ==> out == StartRuling::Tell(error),
    out is Tell ==> receipt is Damaged,
))]
pub fn start_over<E>(receipt: Apart<bool, E>) -> StartRuling<E> {
    match receipt {
        Apart::Found(true) => StartRuling::Refuse,
        Apart::Found(false) | Apart::Absent => StartRuling::GoOn,
        Apart::Damaged(error) => StartRuling::Tell(error),
    }
}

/// What the index of a pool says of one database.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Indexed<T, E> {
    /// Its route holds the reference.
    Held(T),
    /// Its route does not decode, so it may hold the reference.
    Unknown(E),
    /// Its route does not hold the reference.
    Elsewhere,
}

/// Judges a reference by the route that it leads to. `held` is the route if that holds the reference.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Elsewhere <==> route is Absent || route == Apart::<Option<T>, E>::Found(None),
    route matches Apart::Found(Some(held)) ==> out == Indexed::<T, E>::Held(held),
    route matches Apart::Damaged(error) ==> out == Indexed::<T, E>::Unknown(error),
))]
pub fn indexed<T, E>(route: Apart<Option<T>, E>) -> Indexed<T, E> {
    match route {
        Apart::Found(Some(held)) => Indexed::Held(held),
        Apart::Damaged(error) => Indexed::Unknown(error),
        Apart::Found(None) | Apart::Absent => Indexed::Elsewhere,
    }
}
