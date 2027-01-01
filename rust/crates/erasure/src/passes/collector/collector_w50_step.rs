//! Disposal verdicts that must check the holds an ended database left.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn destroys_spec(gone: bool, retire: bool, sweep: bool) -> bool {
    !(!gone && !retire && !sweep)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires !(gone && retire) && !(gone && sweep) && !(retire && sweep), ensures out == destroys_spec(gone, retire, sweep)))]
pub(super) fn destroys(gone: bool, retire: bool, sweep: bool) -> bool {
    gone || retire || sweep
}

/// Retryable errors prevent release. A terminal refusal still permits the hold review.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match settled {
        Ok(_) => Ok(()),
        Err((error, terminal)) => if terminal { Ok(()) } else { Err(error) },
    }),
))]
pub(super) fn review_holds<T, E>(settled: Result<T, (E, bool)>) -> Result<(), E> {
    match settled {
        Ok(_) | Err((_, true)) => Ok(()),
        Err((error, false)) => Err(error),
    }
}

/// A missing mark makes publication impossible even if the remaining log opens cleanly.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> unreadable == 0 && !owes,
        out.1 <==> missing_mark || unreadable != 0,
))]
pub(in crate::passes) fn publication_facts(missing_mark: bool, unreadable: usize, owes: bool) -> (bool, bool) {
    (unreadable == 0 && !owes, missing_mark || unreadable > 0)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn hold_review_distinguishes_terminal_failure_from_retry() {
    assert_eq!(review_holds::<(), _>(Err((7, false))), Err(7));
    assert_eq!(review_holds::<(), _>(Err((7, true))), Ok(()));
    assert_eq!(publication_facts(true, 0, false), (true, true));
    assert_eq!(publication_facts(false, 0, true), (false, false));
    assert_eq!(publication_facts(false, 1, false), (false, true));
}
