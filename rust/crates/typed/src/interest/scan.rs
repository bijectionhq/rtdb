//! Which registry positions a change read compares, and when a feed has told the commit that ended it.
//!
//! `verification/verus/registry_scan` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A feed that stands at `position` has told all of `commit`. A partial position lies inside its own commit.
// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.toldThrough
pub open spec fn has_told(position: u64, inside: bool, commit: u64) -> bool {
    commit < position || (commit == position && !inside)
}

}

/// The position to compare next, where all after `after` and through `compared` are compared. None where the read is at its
/// end or has compared `most` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires after <= compared <= through, compared - after <= most,
    ensures match out {
        Some(next) => next == compared + 1 && next <= through && next - after <= most,
        None => compared == through || compared - after == most,
    },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum and the difference in range.")]
pub(super) fn next(after: u64, compared: u64, through: u64, most: u64) -> Option<u64> {
    if compared < through && compared - after < most { Some(compared + 1) } else { None }
}

/// Whether a feed at `position` owes nothing through the commit `observed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == has_told(position, partial, observed),
        out == (forall|commit: u64| commit <= observed ==> #[trigger] has_told(position, partial, commit)),
))]
pub fn told_through(position: u64, partial: bool, observed: u64) -> bool {
    let out = position > observed || (position == observed && !partial);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out == has_told(position, partial, observed)); }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_read_compares_each_position_and_a_partial_one_is_owed() {
        assert_eq!([next(3, 3, 5, 9), next(3, 5, 5, 9), next(3, 4, 5, 1), next(u64::MAX, u64::MAX, u64::MAX, 1)], [Some(4), None, None, None]);
        assert!(told_through(5, false, 5) && told_through(6, true, 5) && !told_through(5, true, 5) && !told_through(4, false, 5));
    }
}
