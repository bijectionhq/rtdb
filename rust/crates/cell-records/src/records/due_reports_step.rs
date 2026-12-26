//! What a due report writes over the stored one, and what its sender is told once the end of the database was asked for again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the exchange of a report ended.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Landed<T> {
    Written(T),
    Kept,
    Contended,
}

/// What the sender of a report is told.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Told<T, K> {
    Applied(T, K),
    Ignored,
    Contended,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn answer<T, K>(ended: bool, landed: Landed<T>, superseded: K) -> Told<T, K> {
    if ended { Told::Ignored } else {
        match landed {
            Landed::Written(record) => Told::Applied(record, superseded),
            Landed::Kept => Told::Ignored,
            Landed::Contended => Told::Contended,
        }
    }
}
}

/// A report for a database that has ended is ignored, also where its write landed: the row was taken back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answer(ended, landed, superseded),
))]
pub(crate) fn told<T, K>(ended: bool, landed: Landed<T>, superseded: K) -> Told<T, K> {
    if ended { return Told::Ignored; }
    match landed {
        Landed::Written(record) => Told::Applied(record, superseded),
        Landed::Kept => Told::Ignored,
        Landed::Contended => Told::Contended,
    }
}

/// The record that an attempt writes, if any, and the keys that it supersedes. An attempt that writes nothing leaves `before`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match applied {
        Some((record, superseded)) => out == (Some(record), superseded),
        None => out.0 is None && out.1 == before,
    },
))]
pub(crate) fn attempted<T, K>(applied: Option<(T, K)>, before: K) -> (Option<T>, K) {
    match applied {
        Some((record, superseded)) => (Some(record), superseded),
        None => (None, before),
    }
}
