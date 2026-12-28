//! Receipt attribution, retry causes and prior use of a client key.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Disclosure { Refusal, Unknown, Deadline }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn private_reason(hold: bool, fenced: bool) -> bool { hold || fenced }

pub open spec fn conclusive(status: Option<bool>) -> bool { status == Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (private_reason(hold, fenced)),
))]
pub(crate) fn reveals_hold(hold: bool, fenced: bool) -> bool {
    hold || fenced
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (behind || staging),
))]
pub(crate) fn erase_held(behind: bool, staging: bool) -> bool {
    behind || staging
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if taken { conflict } else if held { erase } else { other },
))]
pub(crate) fn send_cause<T>(taken: bool, held: bool, conflict: T, erase: T, other: T) -> T {
    if taken { conflict } else if held { erase } else { other }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_key { Some(receipt) } else { None },
))]
pub(crate) fn original<T>(same_key: bool, receipt: T) -> Option<T> {
    if same_key { Some(receipt) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(error),
))]
pub(crate) fn aborted<T>(error: T) -> Option<T> {
    Some(error)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if resumable { None } else { Some(absent) },
))]
pub(crate) fn prior_key<T>(resumable: bool, absent: T) -> Option<T> {
    if resumable { None } else { Some(absent) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reply { Ok(Some(_)) => Some(true), Ok(None) => Some(false), Err(_) => None },
))]
pub(crate) fn lookup_status<T, E>(reply: Result<Option<T>, E>) -> Option<bool> {
    match reply {
        Ok(Some(_)) => Some(true),
        Ok(None) => Some(false),
        Err(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (conclusive(status)),
))]
pub(crate) fn definite_miss(status: Option<bool>) -> bool {
    match status { Some(hit) => !hit, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if conclusive(status) { compared } else { unknown },
))]
pub(crate) fn comparison<T>(status: Option<bool>, compared: T, unknown: T) -> T {
    if definite_miss(status) { compared } else { unknown }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match fate { Disclosure::Refusal => refusal, Disclosure::Unknown => unknown, Disclosure::Deadline => deadline },
))]
pub(crate) fn public_reason<T>(fate: Disclosure, refusal: T, unknown: T, deadline: T) -> T {
    match fate {
        Disclosure::Refusal => refusal,
        Disclosure::Unknown => unknown,
        Disclosure::Deadline => deadline,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RetryStatus<E> { WrongKey, Occupied, Missed, Unknown(E) }

/// A matching key establishes occupancy only. The writer still has to compare the intent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is WrongKey <==> observed == Ok(Some(false)),
    out is Occupied <==> observed == Ok(Some(true)),
    out is Missed <==> observed == Ok(None),
    observed matches Err(error) ==> out == RetryStatus::Unknown(error),
))]
pub(super) fn retry_status<E>(observed: Result<Option<bool>, E>) -> RetryStatus<E> {
    match observed {
        Ok(Some(false)) => RetryStatus::WrongKey,
        Ok(Some(true)) => RetryStatus::Occupied,
        Ok(None) => RetryStatus::Missed,
        Err(error) => RetryStatus::Unknown(error),
    }
}

#[cfg(test)]
#[test]
fn only_a_definite_miss_restores_the_prior_standing() {
    assert!(matches!(retry_status::<u8>(Ok(None)), RetryStatus::Missed));
    assert!(matches!(retry_status::<u8>(Ok(Some(false))), RetryStatus::WrongKey));
    assert!(matches!(retry_status::<u8>(Ok(Some(true))), RetryStatus::Occupied));
    assert!(matches!(retry_status(Err(7)), RetryStatus::Unknown(7)));
}
