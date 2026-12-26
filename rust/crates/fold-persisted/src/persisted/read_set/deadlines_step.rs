//! Reaction retention, durable deadline cuts and restored arming identities.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn position(tx: i64) -> Option<u64> {
    if tx < 0 { None } else { Some(tx as u64) }
}

pub open spec fn covered(at: Option<u64>, time: i64, basis: u64, through: i64) -> bool {
    match at {
        Some(p) => p <= basis,
        None => time <= through,
    }
}

pub open spec fn settled<T>(original: T, recorded: Option<Option<T>>) -> Option<T> {
    match recorded {
        Some(value) => value,
        None => Some(original),
    }
}

pub open spec fn live<T>(armed: T, same: Option<bool>) -> Option<T> {
    if same == Some(true) { Some(armed) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !loaded,
))]
pub(crate) fn needs_keys(loaded: bool) -> bool {
    !loaded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match layout {
        Some(value) => Some((id, (principal, value))),
        None => None,
    },
))]
pub(crate) fn layout_entry<I, P, L>(id: I, principal: P, layout: Option<L>) -> Option<(I, (P, L))> {
    match layout {
        Some(value) => Some((id, (principal, value))),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if keys + layouts <= u64::MAX { keys + layouts } else { u64::MAX as int },
))]
pub(crate) fn retained(keys: u64, layouts: u64) -> u64 {
    if layouts > u64::MAX - keys { u64::MAX } else { keys + layouts }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position(tx),
))]
pub(crate) fn transaction(tx: i64) -> Option<u64> {
    if tx >= 0 { Some(tx as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covered(match tx { Some(n) => position(n), None => None }, time, basis, through),
))]
pub(crate) fn durable(tx: Option<i64>, time: i64, basis: u64, through: i64) -> bool {
    let at = match tx { Some(n) => transaction(n), None => None };
    match at {
        Some(p) => basis >= p,
        None => through >= time,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if known { None } else { Some(armed) },
))]
pub(crate) fn pending<T>(armed: T, known: bool) -> Option<T> {
    if known { None } else { Some(armed) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live(armed, same),
))]
pub(crate) fn unchanged<T>(armed: T, same: Option<bool>) -> Option<T> {
    match same {
        Some(true) => Some(armed),
        Some(false) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == settled(original, recorded),
))]
pub(crate) fn identity<T>(original: T, recorded: Option<Option<T>>) -> Option<T> {
    match recorded {
        None => Some(original),
        Some(value) => value,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_real_transaction_owns_the_cut_even_when_time_disagrees() {
    assert!(durable(Some(0), i64::MAX, 0, i64::MIN));
    assert!(!durable(Some(1), i64::MIN, 0, i64::MAX));
    assert!(durable(Some(-1), 7, 0, 7));
    assert!(!durable(Some(i64::MIN), 8, u64::MAX, 7));
    assert!(!durable(None, 8, u64::MAX, 7));
    assert!(durable(None, 7, 0, 7));
}
