//! What a page does once the caller's account was asked for again.
//!
//! The Verus area `place_authority` proves over [`after_asking`] that no page leaves unless the account holds, and that
//! only an account nobody could judge is asked for again.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Elapsed time and patience share the same horizon. A wait beyond it cannot wrap back to zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if micros as int > u64::MAX as int { u64::MAX as int } else { micros as int },
))]
#[allow(clippy::cast_possible_truncation, reason = "The larger durations take the saturating branch.")]
pub(crate) fn retry_micros(micros: u128) -> u64 {
    if micros > u64::MAX as u128 { u64::MAX } else { micros as u64 }
}

/// What follows an asked account.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AfterAsking<E> {
    /// The page may leave.
    Release,
    /// The page stays here and the account is asked for again.
    AskAgain,
    /// No page leaves any more, for the reason that the asking gave.
    End(E),
}

/// What follows `asked`. `unjudged` says that a failed asking judged nothing. The page has waited `waited_us` of the
/// `patience_us` that its caller grants.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Release == asked is Ok,
        out is AskAgain == (asked is Err && unjudged && waited_us < patience_us),
        out matches AfterAsking::End(error) ==> asked == Err::<(), E>(error),
))]
pub(crate) fn after_asking<E>(asked: Result<(), E>, unjudged: bool, waited_us: u64, patience_us: u64) -> AfterAsking<E> {
    match asked {
        Ok(()) => AfterAsking::Release,
        Err(error) => if unjudged && waited_us < patience_us { AfterAsking::AskAgain } else { AfterAsking::End(error) },
    }
}

/// Retry only an unanswered request. Preserve a final refusal unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match action {
        AfterAsking::Release => out == Ok::<bool, E>(false),
        AfterAsking::AskAgain => out == Ok::<bool, E>(true),
        AfterAsking::End(error) => out == Err::<bool, E>(error),
    },
))]
pub(super) fn wait_for_answer<E>(action: AfterAsking<E>) -> Result<bool, E> {
    match action {
        AfterAsking::Release => Ok(false),
        AfterAsking::AskAgain => Ok(true),
        AfterAsking::End(error) => Err(error),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_wait_ends_on_release_or_a_final_refusal() {
    assert_eq!(wait_for_answer::<u8>(AfterAsking::Release), Ok(false));
    assert_eq!(wait_for_answer::<u8>(AfterAsking::AskAgain), Ok(true));
    assert_eq!(wait_for_answer(AfterAsking::End(7)), Err(7));
}
