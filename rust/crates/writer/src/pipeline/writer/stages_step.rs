//! Preservation of writer handoffs and routes for decisions that append nothing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A current answer needs no evidence. A judged receipt still needs opening.
/// A waiting receipt has been opened and needs only the acknowledged prefix.
pub(crate) enum Decision<A, R> {
    Current(A),
    Judged(R),
    Waiting(R),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn consult(replayed: bool) -> bool { !replayed }

pub open spec fn deferred(end: Option<bool>) -> bool { end == Some(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == writer, out.1 == accepted, out.2@ == waiters@,
))]
pub(crate) fn logged<W, A, T>(writer: W, accepted: A, waiters: Vec<T>) -> (W, A, Vec<T>) {
    (writer, accepted, waiters)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == group, out.1@ == receipts@,
))]
pub(crate) fn published<G, R>(group: G, receipts: Vec<R>) -> (G, Vec<R>) {
    (group, receipts)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match *decision {
        Decision::Current(_) => out is None,
        Decision::Judged(r) | Decision::Waiting(r) => match out { Some(value) => *value == r, None => false },
    },
))]
pub(crate) fn pending<A, R>(decision: &Decision<A, R>) -> Option<&R> {
    match decision {
        Decision::Current(_) => None,
        Decision::Judged(receipt) | Decision::Waiting(receipt) => Some(receipt),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (consult(replayed)),
))]
pub(crate) fn check_prefix(replayed: bool) -> bool {
    !replayed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (deferred(end)),
))]
pub(crate) fn awaits(end: Option<bool>) -> bool {
    matches!(end, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decision {
        Decision::Judged(receipt) => Err(receipt),
        Decision::Current(_) | Decision::Waiting(_) => Ok(decision),
    },
))]
pub(crate) fn opening<A, R>(decision: Decision<A, R>) -> Result<Decision<A, R>, R> {
    match decision {
        Decision::Judged(receipt) => Err(receipt),
        opened => Ok(opened),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match checked { Ok(answer) => Some(answer), Err(_) => None },
))]
pub(crate) fn unappended<A, R>(checked: Result<A, R>) -> Option<A> {
    match checked {
        Ok(answer) => Some(answer),
        Err(_) => None,
    }
}

/// The sealing generation can roll, but the handoff must still belong to the sending tenure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(sender != accepted || !batch_confirms),
))]
pub(super) fn confirmed_group(sender: u64, accepted: u64, batch_confirms: bool) -> bool {
    sender == accepted && batch_confirms
}

#[cfg(test)]
mod confirmation_tests {
    use super::*;

    #[test]
    fn tenure_and_batch_must_both_confirm() {
        assert!(confirmed_group(3, 3, true));
        assert!(!confirmed_group(3, 4, true));
        assert!(!confirmed_group(3, 3, false));
    }
}
