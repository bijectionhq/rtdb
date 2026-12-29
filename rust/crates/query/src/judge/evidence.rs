//! What an answer about stored rows has to show before a guard or a unique condition of a batch rests on it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::unique::counted;
#[cfg(verus_keep_ghost)]
use super::unique::one;

#[cfg(verus_keep_ghost)]
verus! {
/// The change is one that the predecessor holds.
// lean-link: unchanged_guard
pub(super) open spec fn held_by(through: u64, at: Option<u64>) -> bool { at matches Some(position) ==> position <= through }

// lean-link: unchanged_guard = RTDB.Transaction.UnchangedAnswer.EvidenceWindow
pub(super) open spec fn is_of_window_spec(
    since: u64, through: u64, registry: Option<u64>, wholesale: Option<u64>, redacted: Option<u64>,
) -> bool {
    &&& held_by(through, registry)
    &&& held_by(through, wholesale)
    &&& held_by(through, redacted)
    &&& (registry matches Some(at) ==> since < at)
}

// lean-link: unchanged_guard = RTDB.Transaction.UnchangedAnswer.DisclosesErase
pub(super) open spec fn tells_of_an_erase_spec(since: u64, redacted: Option<u64>) -> bool {
    !held_by(since, redacted)
}

/// How the first `n` changed keys move the number of holders. Each states whether it held the tuple before and holds it after.
#[verifier::opaque]
pub(super) open spec fn moved(keys: Seq<(bool, bool)>, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { moved(keys, n - 1) - one(keys[n - 1].0) + one(keys[n - 1].1) }
}

/// The key at `n` contradicts the count: it ends a holder that wasn't counted, or there is no room for one more.
pub(super) open spec fn contradicts(count: u64, keys: Seq<(bool, bool)>, n: int) -> bool {
    count + moved(keys, n) < one(keys[n].0) || count + moved(keys, n + 1) > u64::MAX
}
}

/// Whether the changes that a guard was shown are changes after its basis and up to the predecessor. A change of the whole table
/// or an erase may lie before the basis, a change of the registry may not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == is_of_window_spec(since, through, registry, wholesale, redacted),
))]
pub(super) fn is_of_window(since: u64, through: u64, registry: Option<u64>, wholesale: Option<u64>, redacted: Option<u64>) -> bool {
    let registry = match registry { Some(at) => since < at && at <= through, None => true };
    let wholesale = match wholesale { Some(at) => at <= through, None => true };
    let redacted = match redacted { Some(at) => at <= through, None => true };
    registry && wholesale && redacted
}

/// Whether an erase after the basis removed an image that the guard selects. Only who reads every row may learn of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tells_of_an_erase_spec(since, redacted)))]
pub(super) fn tells_of_an_erase(since: u64, redacted: Option<u64>) -> bool {
    match redacted { Some(at) => since < at, None => false }
}

/// Whether at most one row holds a unique tuple after the batch. `count` rows held it before. `None` where the changed keys
/// contradict the count, so it is no evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(fits) => fits == (count + moved(keys@, keys@.len() as int) <= 1)
        && (forall|n: int| 0 <= n < keys@.len() ==> !#[trigger] contradicts(count, keys@, n)),
    None => exists|n: int| 0 <= n < keys@.len() && #[trigger] contradicts(count, keys@, n),
}))]
pub(super) fn holds_once(count: u64, keys: &[(bool, bool)]) -> Option<bool> {
    let mut holders = count;
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(moved);
        assert(moved(keys@, 0) == 0);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= keys@.len(),
            holders == count + moved(keys@, next as int),
            forall|n: int| 0 <= n < next ==> !#[trigger] contradicts(count, keys@, n),
        decreases keys@.len() - next,
    ))]
    while next < keys.len() {
        let (before, after) = keys[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(moved);
            assert(moved(keys@, next + 1) == moved(keys@, next as int) - one(before) + one(after));
        }
        match counted(holders, before, after) {
            Some(more) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!contradicts(count, keys@, next as int)); }
                holders = more;
            }
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(contradicts(count, keys@, next as int)); }
                return None;
            }
        }
        next += 1;
    }
    Some(holders <= 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_tuple_that_moves_between_two_keys_still_has_one_holder() {
        assert_eq!(holds_once(1, &[(true, false), (false, true)]), Some(true));
        assert_eq!(holds_once(1, &[(false, true)]), Some(false));
        assert_eq!((holds_once(0, &[(true, false)]), holds_once(0, &[])), (None, Some(true)));
        assert_eq!(holds_once(0, &[(true, false), (false, true)]), None);
        assert_eq!(holds_once(u64::MAX, &[(false, true), (true, false)]), None);
    }

    /// Unrun.
    #[test]
    fn a_change_past_the_predecessor_is_no_evidence() {
        assert!(is_of_window(3, 9, Some(4), Some(2), None) && !is_of_window(3, 9, Some(3), None, None));
        assert!(!is_of_window(3, 9, None, Some(10), None) && !is_of_window(3, 9, None, None, Some(10)));
        assert!(tells_of_an_erase(3, Some(4)) && !tells_of_an_erase(3, Some(3)));
        assert!(is_of_window(3, 9, Some(9), Some(3), Some(9)));
        assert!(!is_of_window(3, 9, Some(10), None, None));
    }
}
