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
// lean-link: control_words = RTDB.Cell.Settlement.appliedReport
pub open spec fn told_spec(ended: bool, written: bool) -> bool {
    written && !ended
}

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
    ensures
        out == answer(ended, landed, superseded),
        out is Applied <==> told_spec(ended, landed is Written),
        out is Contended <==> !ended && landed is Contended,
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

#[cfg(test)]
#[test]
fn withdrawal_after_the_exchange_revokes_the_record_and_its_superseded_keys() {
    let (record, keys) = attempted(Some((7, [1, 2])), [3, 4]);
    assert_eq!(record, Some(7));
    assert_eq!(attempted::<u8, _>(None, keys), (None, [1, 2]));
    assert!(matches!(told(false, Landed::Written(7), keys), Told::Applied(7, [1, 2])));
    assert!(matches!(told(true, Landed::Written(7), keys), Told::Ignored));
    assert!(matches!(told(true, Landed::<u8>::Contended, keys), Told::Ignored));
    assert!(matches!(told(false, Landed::<u8>::Contended, keys), Told::Contended));
}
