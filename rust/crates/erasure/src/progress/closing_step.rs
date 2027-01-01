//! What is said of several closings together.
//!
//! A pass closes the swaps of every intent that it finds, one keyring after another and one erase after another. It visits each of
//! them whatever became of the others. It may call them closed only if each closing said so, because the disposal deletes what a
//! swap could still name.
//!
//! Verus area `swap_or_mark`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_review = RTDB.Erase.Review.closureBarrier
pub(crate) open spec fn closure_barrier_spec<E>(required: usize, received: usize, failure: Option<E>) -> Result<bool, E> {
    match failure {
        Some(error) => Err(error),
        None => if received == required { Ok(true) } else { Ok(false) },
    }
}

pub(crate) open spec fn all_closed<F>(said: Result<bool, F>) -> bool { said matches Ok(closed) && closed }

}

/// A confirmation round can start only with one receipt for every listed keyring.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == closure_barrier_spec(required, received, failure),
))]
pub(crate) fn closure_barrier<E>(required: usize, received: usize, failure: Option<E>) -> Result<bool, E> {
    match failure {
        None => Ok(required == received),
        Some(first) => Err(first),
    }
}

/// What `so_far` and one more closing say together. The first failure is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        all_closed(out) == (all_closed(so_far) && all_closed(next)),
        (out is Err) == (so_far is Err || next is Err),
        so_far is Err ==> out == so_far,
))]
pub(crate) fn with<F>(so_far: Result<bool, F>, next: Result<bool, F>) -> Result<bool, F> {
    match (so_far, next) {
        (Err(first), _) => Err(first),
        (Ok(_), Err(failure)) => Err(failure),
        (Ok(so_far), Ok(next)) => Ok(so_far && next),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn confirmation_needs_every_receipt_and_keeps_the_first_refusal() {
    assert_eq!(closure_barrier::<u8>(0, 0, None), Ok(true));
    assert_eq!(closure_barrier::<u8>(2, 1, None), Ok(false));
    assert_eq!(closure_barrier::<u8>(2, 3, None), Ok(false));
    assert_eq!(closure_barrier::<u8>(2, 2, None), Ok(true));
    for received in [0, 1, 2] {
        assert_eq!(closure_barrier(2, received, Some(7)), Err(7));
    }
    assert_eq!(with::<u8>(Ok(false), Ok(true)), Ok(false));
    assert_eq!(with(Err(7), Err(8)), Err(7));
}

/// Keep every successful receipt and the first failure in review order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (match next { Ok(receipt) => receipt, Err(_) => None }),
        out.1 == (match first {
            Some(_) => first,
            None => match next { Ok(_) => None, Err(error) => Some(error) },
        }),
))]
pub(crate) fn collect_close<T, E>(first: Option<E>, next: Result<Option<T>, E>) -> (Option<T>, Option<E>) {
    match next {
        Ok(receipt) => (receipt, first),
        Err(error) => match first {
            None => (None, Some(error)),
            Some(prior) => (None, Some(prior)),
        },
    }
}
