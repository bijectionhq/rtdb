//! The first order to replace a key-encryption key stands, and so does the first word that it was carried out. Verus area
//! `control_words`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Judges an order over the one that `stands`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out is Write <==> !stands,
))]
pub(super) fn ordering<R>(stands: bool) -> Ruling<(), R> {
    if stands { Ruling::Keep } else { Ruling::Write(()) }
}

/// Judges the word that the successor of `order` stands. `told` says that somebody was told before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out is Write <==> order is Some && !told,
    out matches Ruling::Write(kept) ==> order == Some(kept),
))]
pub(super) fn telling<T, R>(order: Option<T>, told: bool) -> Ruling<T, R> {
    match order {
        Some(order) => if told { Ruling::Keep } else { Ruling::Write(order) },
        None => Ruling::Keep,
    }
}
