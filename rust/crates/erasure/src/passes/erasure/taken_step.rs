//! Whether an erase by unit may take the unit postings.
//!
//! A posting is what a member finds its own rows by when it resolves the erase, and one posting stands for every version of
//! its row. So the postings stay until each living member below the issuer has resolved the erase. Everything else that the
//! erase covers goes at once.
//!
//! Verus area `resolved_posting`. The caller reads the members (`posting_wait.rs`).
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A database below the issuer that has a root, as its newest root and its records show it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Standing {
    /// It ended for good, or its successor resolves in its place. Nobody names a row of its history any more.
    pub(super) ended: bool,
    /// Its newest root shows the erase resolved.
    pub(super) resolved: bool,
    /// Its newest root names no table of unit postings, so no file that it reads holds one.
    pub(super) unposted: bool,
}

/// A database that can come to read a posting of the issuer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Below {
    Rooted(Standing),
    /// An attempt to fork that has no root yet. Its parent resolved the erase or is waited for itself, and named every version
    /// of its history but those that a restore of it took back. A cut from before that restore still shows them.
    Unborn { parent_restored: bool },
}

/// One ledger read against a single opened image.
/// A read failure other than retirement supplies no reading.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_review
pub(super) enum ResolutionReading {
    Retired,
    Current(bool),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn answered(member: Below) -> bool {
    match member {
        Below::Rooted(member) => member.ended || member.resolved || member.unposted,
        Below::Unborn { parent_restored } => !parent_restored,
    }
}

// lean-link: erase_review = RTDB.Erase.Review.ResolutionShown
pub(super) open spec fn resolution_shown(reading: ResolutionReading) -> bool {
    match reading {
        ResolutionReading::Retired => true,
        ResolutionReading::Current(shown) => shown,
    }
}

}

/// A retirement or a reflected resolution discharges exactly its own entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> before > 0 && resolution_shown(reading),
        out matches Some(left) ==> left + 1 == before,
))]
pub(super) fn resolution_left(before: usize, reading: ResolutionReading) -> Option<usize> {
    if before == 0 { return None; }
    match reading {
        ResolutionReading::Retired | ResolutionReading::Current(true) => Some(before - 1),
        ResolutionReading::Current(false) => None,
    }
}

/// Missing images have no count. An opened image must account for every entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining matches Some(count) && count == 0),
))]
// lean-link: erase_review = RTDB.Erase.Review.AllShown
pub(super) fn all_shown(remaining: Option<usize>) -> bool {
    match remaining { Some(left) => left == 0, None => false }
}

/// A live member with postings that owes work must wait even if an old image appears clear.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!ended && !unposted && !owing)))]
// lean-link: erase_review = RTDB.Erase.Review.NeedsEvidence
pub(super) fn needs_evidence(ended: bool, unposted: bool, owing: bool) -> bool {
    !ended && !unposted && !owing
}

/// Recheck the family at the write boundary whenever a swap can remove postings.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!leaves_postings && 0 < edits),
))]
// lean-link: erase_review = RTDB.Erase.Review.RecheckPostings
pub(super) fn recheck_postings(leaves_postings: bool, edits: usize) -> bool {
    !leaves_postings && edits > 0
}

/// A single unresolved member blocks the write, even if the earlier plan was clear.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (waiting == 0)))]
// lean-link: erase_review = RTDB.Erase.Review.ClearToWrite
pub(super) fn clear_to_write(waiting: usize) -> bool {
    waiting == 0
}

/// Whether the postings wait for `member`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !answered(member)))]
pub(super) const fn waits_for(member: Below) -> bool {
    match member {
        Below::Rooted(member) => !member.ended && !member.resolved && !member.unposted,
        Below::Unborn { parent_restored } => parent_restored,
    }
}

/// Whether the postings may go. They wait for one member as for many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < members@.len() ==> answered(#[trigger] members@[i]),
))]
pub(super) fn may_take(members: &[Below]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= members@.len(),
            forall|i: int| 0 <= i < next ==> answered(#[trigger] members@[i]),
        decreases members@.len() - next,
    ))]
    while next < members.len() {
        if waits_for(members[next]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!answered(members@[next as int])); }
            return false;
        }
        next += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!issuer && below)))]
// lean-link: erase_review = RTDB.Erase.Review.PostingRelative
pub(super) fn posting_relative(issuer: bool, below: bool) -> bool {
    below && !issuer
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_cannot_pay_for_a_second_unresolved_entry() {
        use ResolutionReading::{Current, Retired};
        assert!(!all_shown(None));
        let left = resolution_left(2, Retired).unwrap();
        assert!(!all_shown(Some(left)));
        assert!(!all_shown(resolution_left(left, Current(false))));
        assert!(all_shown(resolution_left(left, Current(true))));
        assert!(all_shown(resolution_left(left, Retired)));
        assert_eq!(resolution_left(0, Retired), None);
        assert_eq!(resolution_left(usize::MAX, Current(true)), Some(usize::MAX - 1));
    }

    #[test]
    fn an_owing_member_cannot_clear_a_posting_with_its_old_image() {
        for (ended, unposted, owing, shown, waits) in [
            (false, false, true, true, true),
            (false, false, false, false, true),
            (false, false, false, true, false),
            (true, false, true, false, false),
            (false, true, true, false, false),
        ] {
            let resolved = needs_evidence(ended, unposted, owing) && shown;
            let member = Below::Rooted(Standing { ended, resolved, unposted });
            assert_eq!(waits_for(member), waits);
            assert_eq!(may_take(&[member]), !waits);
        }
    }

    #[test]
    fn one_late_member_blocks_even_a_single_ring_write() {
        assert!(!recheck_postings(false, 0));
        assert!(!recheck_postings(true, 1));
        assert!(recheck_postings(false, 1));
        assert!(clear_to_write(0));
        assert!(!clear_to_write(1));
    }

    #[test]
    fn one_living_member_that_has_not_resolved_keeps_every_posting() {
        let sleeps = Standing { ended: false, resolved: false, unposted: false };
        let ended = Below::Rooted(Standing { ended: true, ..sleeps });
        let resolved = Below::Rooted(Standing { resolved: true, ..sleeps });
        let unposted = Below::Rooted(Standing { unposted: true, ..sleeps });
        assert!(may_take(&[]) && may_take(&[resolved, ended, unposted]));
        assert!(!may_take(&[resolved, Below::Rooted(sleeps), ended, unposted]));
    }

    #[test]
    fn a_fork_under_way_keeps_the_postings_only_where_its_parent_was_restored() {
        assert!(may_take(&[Below::Unborn { parent_restored: false }]));
        assert!(!may_take(&[Below::Unborn { parent_restored: true }]));
    }
}
