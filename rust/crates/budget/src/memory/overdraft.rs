//! What a budget can hold beyond its parent, what it gives back, and when its turn ends.
//!
//! `verification/verus/byte_budget` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Concurrent claims can have passed the same limit check before either was counted.
/// Only the locked balance includes every outstanding charge against the reserve.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total == beyond + bytes,
        out is None <==> beyond + bytes > usize::MAX,
))]
pub(super) fn charge(beyond: usize, bytes: usize) -> Option<usize> {
    beyond.checked_add(bytes)
}

/// A claim that already has the turn or cannot fit never asks the semaphore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !held && beyond + bytes <= usize::MAX,
))]
// lean-link: overdraft = RTDB.System.Overdraft.requests
pub(super) fn needs_turn(beyond: usize, bytes: usize, held: bool) -> bool {
    !held && bytes <= usize::MAX - beyond
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refused {
    TooLarge,
    Lent,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: overdraft = RTDB.System.Overdraft.charged
pub open spec fn hold_spec(
    maximum: nat, beyond: nat, bytes: nat, held: bool, acquired: bool, accepted: bool, balance: nat, owns: bool,
) -> bool {
    (accepted == (beyond + bytes <= maximum && (held || acquired)))
        && (owns == (held || accepted))
        && balance == (if accepted { beyond + bytes } else { beyond })
}
}

/// Update both fields of the locked overdraft, keeping the very same permit on a repeated charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        hold_spec(usize::MAX as nat, *old(balance) as nat, bytes as nat, *old(turn) is Some,
            acquired is Some, out is Ok, *final(balance) as nat, *final(turn) is Some),
        out == Err(Refused::TooLarge) <==> *old(balance) + bytes > usize::MAX,
        out == Err(Refused::Lent) <==> *old(balance) + bytes <= usize::MAX && *old(turn) == None && acquired == None,
        out is Err ==> *final(balance) == *old(balance) && *final(turn) == *old(turn),
        out is Ok ==> *final(balance) == *old(balance) + bytes && *final(turn) != None,
        out is Ok ==> *final(turn) == (if *old(turn) == None { acquired } else { *old(turn) }),
))]
pub(super) fn hold<T>(balance: &mut usize, bytes: usize, turn: &mut Option<T>, acquired: Option<T>) -> Result<(), Refused> {
    let Some(next) = charge(*balance, bytes) else { return Err(Refused::TooLarge); };
    if turn.is_none() { *turn = acquired; }
    if turn.is_none() { return Err(Refused::Lent); }
    *balance = next;
    Ok(())
}

/// Of `bytes` released by an overdraft that holds `beyond` bytes its parent had no room for, those that end the excess. The
/// parent gets back the others. The excess ends first, so the parent never gets back more than it gave.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= bytes, out <= beyond,
        out < bytes ==> out == beyond,
))]
// lean-link: overdraft = RTDB.System.Overdraft.repayment
pub(super) fn repaid(beyond: usize, bytes: usize) -> usize {
    if bytes < beyond { bytes } else { beyond }
}

/// Whether an overdraft that holds `beyond` bytes more than its parent had room for keeps its turn. One that waited for the turn
/// `waited` keeps it to its end. Any other gives it back as soon as it holds no excess, or no other overdraft would ever get it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out ==> beyond == 0,
        beyond == 0 && !waited ==> !out,
        waited ==> out,
))]
// lean-link: overdraft = RTDB.System.Overdraft.retains
pub(super) fn keeps_turn(beyond: usize, waited: bool) -> bool { beyond != 0 || waited }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: overdraft = RTDB.System.Overdraft.released
pub open spec fn release_spec(beyond: nat, bytes: nat, waited: bool, paid: nat, left: nat, keep: bool) -> bool {
    paid <= bytes && paid + left == beyond && (paid == bytes || left == 0) && (keep == (waited || left != 0))
}
}

/// Returns the excess repaid, the remaining balance and whether to retain the turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <= bytes,
        out.0 + out.1 == beyond,
        bytes < beyond ==> out.0 == bytes,
        bytes >= beyond ==> out.0 == beyond,
        out.2 == (waited || bytes < beyond),
        release_spec(beyond as nat, bytes as nat, waited, out.0 as nat, out.1 as nat, out.2),
))]
pub(super) fn release(beyond: usize, bytes: usize, waited: bool) -> (usize, usize, bool) {
    let paid = repaid(beyond, bytes);
    let left = beyond - paid;
    (paid, left, keeps_turn(left, waited))
}

/// Only an ordinary overdraft that is now empty gives back its permit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= bytes,
        out + *final(balance) == *old(balance),
        out < bytes ==> out == *old(balance),
        *final(turn) == (if waited || bytes < *old(balance) { *old(turn) } else { None }),
))]
pub(super) fn repay<T>(balance: &mut usize, bytes: usize, turn: &mut Option<T>, waited: bool) -> usize {
    let (paid, left, keep) = release(*balance, bytes, waited);
    *balance = left;
    if !keep { *turn = None; }
    paid
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn refusals_preserve_the_permit_and_only_an_empty_ordinary_balance_releases_it() {
    let mut balance = 0;
    let mut turn = None;
    assert!(needs_turn(balance, 2, turn.is_some()));
    assert_eq!(hold(&mut balance, 2, &mut turn, None), Err(Refused::Lent));
    assert_eq!((balance, turn), (0, None));
    assert_eq!(hold(&mut balance, 2, &mut turn, Some(41)), Ok(()));
    assert!(!needs_turn(balance, 3, turn.is_some()));
    assert_eq!(hold(&mut balance, 3, &mut turn, None), Ok(()));
    assert!(!needs_turn(balance, usize::MAX, false));
    assert_eq!(hold(&mut balance, usize::MAX, &mut turn, None), Err(Refused::TooLarge));
    assert_eq!((balance, turn), (5, Some(41)));
    assert_eq!(repay(&mut balance, 4, &mut turn, false), 4);
    assert_eq!((balance, turn), (1, Some(41)));
    assert_eq!(repay(&mut balance, 2, &mut turn, true), 1);
    assert_eq!((balance, turn), (0, Some(41)));
    assert_eq!(repay(&mut balance, 0, &mut turn, false), 0);
    assert_eq!((balance, turn), (0, None));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn repayment_ends_an_ordinary_turn_only_at_zero() {
    assert_eq!(release(usize::MAX, usize::MAX - 1, false), (usize::MAX - 1, 1, true));
    assert_eq!(release(5, 5, false), (5, 0, false));
    assert_eq!(release(5, usize::MAX, false), (5, 0, false));
    assert_eq!(release(5, usize::MAX, true), (5, 0, true));
}
