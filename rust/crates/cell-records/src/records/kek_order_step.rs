//! The first order to replace a key-encryption key stands, and so does the first word that it was carried out. Verus area
//! `control_words` and `w25_c04_steps`.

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

/// What the bounded exchange reported, with the register tag removed.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Exchange<T> {
    Applied(T),
    Kept(Option<T>),
    Contended,
}

/// A settlement can find that no order stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    result matches Exchange::Applied(row) ==> out == Ok::<Option<T>, ()>(Some(row)),
    result matches Exchange::Kept(held) ==> out == Ok::<Option<T>, ()>(held),
    out is Err <==> result is Contended,
))]
pub(super) fn settled<T>(result: Exchange<T>) -> Result<Option<T>, ()> {
    match result {
        Exchange::Applied(row) => Ok(Some(row)),
        Exchange::Kept(held) => Ok(held),
        Exchange::Contended => Err(()),
    }
}

/// An order requires a witness, even if the register reports that nothing changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    result matches Exchange::Applied(row) ==> out == Ok::<T, ()>(row),
    result matches Exchange::Kept(Some(row)) ==> out == Ok::<T, ()>(row),
    out is Err <==> result is Contended || result == Exchange::<T>::Kept(None),
))]
pub(super) fn ordered<T>(result: Exchange<T>) -> Result<T, ()> {
    match settled(result) {
        Ok(Some(row)) => Ok(row),
        Ok(None) | Err(()) => Err(()),
    }
}
