//! The first order to replace a key-encryption key stands, and so does the first word that it was carried out. Verus area
//! `control_words`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: control_words = RTDB.Cell.Settlement.pendingKeyOrder
pub(super) open spec fn pending_key_order(settled: Option<bool>) -> bool {
    match settled {
        None => false,
        Some(told) => !told,
    }
}

}

/// The last representable generation can be the successor, never the one it replaces.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> replaced < u32::MAX,
    out matches Some(next) ==> next == replaced + 1,
))]
pub(super) fn successor(replaced: u32) -> Option<u32> {
    if replaced == u32::MAX { None } else { Some(replaced + 1) }
}

/// Judges an order over the one that `stands`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out is Write <==> !stands,
))]
pub(super) fn ordering<R>(stands: bool) -> Ruling<(), R> {
    if stands { Ruling::Keep } else { Ruling::Write(()) }
}

/// Only an existing order carries the observation that somebody was told before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out is Write <==> pending_key_order(match held { Some((_, told)) => Some(told), None => None }),
    out matches Ruling::Write(kept) ==> held == Some((kept, false)),
))]
pub(super) fn telling<T, R>(held: Option<(T, bool)>) -> Ruling<T, R> {
    match held {
        Some((order, told)) => if told { Ruling::Keep } else { Ruling::Write(order) },
        None => Ruling::Keep,
    }
}
