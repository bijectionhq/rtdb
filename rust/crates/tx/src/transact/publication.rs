#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct Publication<R, E> {
    pub receipt: R,
    pub effects: E,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires observe.requires((&effects,)), apply.requires((&receipt, effects)),
    ensures
        out matches Ok(publication) ==> publication.receipt == receipt,
        out matches Ok(publication) ==> observe.ensures((&effects,), publication.effects),
        out is Ok ==> apply.ensures((&receipt, effects), Ok(())),
        out matches Err(error) ==> apply.ensures((&receipt, effects), Err(error)),
))]
pub(super) fn publish<R, E, Observed, Error>(
    receipt: R,
    effects: Vec<E>,
    observe: impl FnOnce(&Vec<E>) -> Observed,
    apply: impl FnOnce(&R, Vec<E>) -> Result<(), Error>,
) -> Result<Publication<R, Observed>, Error> {
    let observed = observe(&effects);
    #[cfg(verus_keep_ghost)]
    proof! { assert(observe.ensures((&effects,), observed)); };
    let result = apply(&receipt, effects);
    #[cfg(verus_keep_ghost)]
    proof! { assert(apply.ensures((&receipt, effects), result)); };
    match result {
        Ok(_applied) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(_applied == ()); };
            Ok(Publication { receipt, effects: observed })
        }
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if timed {
        if original < u64::MAX { Some((original as int + 1) as u64) } else { None }
    } else {
        Some(original)
    },
))]
pub(super) fn receipt_position(original: u64, timed: bool) -> Option<u64> {
    if timed { original.checked_add(1) } else { Some(original) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pending == source && position == receipt_position
        && (cutoff matches Some(upper) && system_time < upper)),
))]
pub(super) fn settles(
    pending: u64,
    source: u64,
    position: u64,
    receipt_position: u64,
    system_time: i64,
    cutoff: Option<i64>,
) -> bool {
    pending == source && position == receipt_position && matches!(cutoff, Some(upper) if system_time < upper)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (pending == source && source < position)))]
pub(super) fn refuses(pending: u64, source: u64, position: u64) -> bool {
    pending == source && source < position
}
