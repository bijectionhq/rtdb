//! Whether a head's history leaves out the batch a reported equivocation disputes.
//!
//! A keeper answers an append as equivocation when the batch it holds and the batch the writer sent cannot lie on one
//! history. The report can arrive after another writer replaced the reporting one. Marking that successor quarantined
//! would then stop a history the dispute never touched, so the mark is written only when the head's history holds the
//! disputed batch or when nothing decides it.
//!
//! The head's own genesis, or its parked checkpoint, carries the certified end where its history left the disputed
//! segment (`incident.rs` reads it). [`excludes`] compares that end with the two batches the incident records. It
//! answers `true` only when the end alone rules the held batch out. Every other case is unknown and quarantines.
//!
//! `verification/verus/quarantine_bound` mounts this file, and `RTDB.System.SuccessorCut` states the decision and its law.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A position of a segment with the chain digest of every record through it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: quarantine_bound
pub struct HistoryEnd {
    pub last: u64,
    pub chain: [u8; 32],
}

/// A signed batch: the end it follows and the end it reaches.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: quarantine_bound
pub struct Batch {
    pub previous: HistoryEnd,
    pub end: HistoryEnd,
}

/// The two batches of an equivocation. `held` is `None` when the writer reported no held seal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: quarantine_bound
pub struct Dispute {
    pub held: Option<Batch>,
    pub sent: Batch,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: quarantine_bound
pub open spec fn same_spec(a: HistoryEnd, b: HistoryEnd) -> bool {
    a.last == b.last && a.chain@ == b.chain@
}

/// The history left the segment at an end the reporting writer produced: before its sent batch, or with it.
// lean-link: quarantine_bound = RTDB.System.SuccessorCut.Dispute.own
pub open spec fn own_spec(left: HistoryEnd, dispute: Dispute) -> bool {
    same_spec(left, dispute.sent.previous) || same_spec(left, dispute.sent.end)
}

// lean-link: quarantine_bound = RTDB.System.SuccessorCut.Dispute.excludes
pub open spec fn excluded_spec(left: HistoryEnd, dispute: Dispute) -> bool {
    match dispute.held {
        None => own_spec(left, dispute),
        Some(held) => !same_spec(left, held.end) && (
            own_spec(left, dispute)
            || (same_spec(held.previous, dispute.sent.previous) && left.last <= held.previous.last)
            || (same_spec(held.previous, dispute.sent.previous) && left.last == held.end.last)
        ),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (a@ == b@),
))]
fn same_chain(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        i <= 32,
        forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_spec(*a, *b),
))]
fn same_end(a: &HistoryEnd, b: &HistoryEnd) -> bool {
    a.last == b.last && same_chain(&a.chain, &b.chain)
}

/// Whether a history that left the disputed segment at `left` holds no batch of `dispute`'s held history.
///
/// It does not when it ends exactly at the held batch. Otherwise it is ruled out when it left at an end of the reporting
/// writer's own history, which the keeper says cannot hold the other batch. If both batches follow the same end, it is
/// also ruled out when it left at or before that end, or at the held batch's last position with another chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == excluded_spec(*left, *dispute),
))]
pub fn excludes(left: &HistoryEnd, dispute: &Dispute) -> bool {
    let own = same_end(left, &dispute.sent.previous) || same_end(left, &dispute.sent.end);
    match &dispute.held {
        None => own,
        Some(held) => {
            if same_end(left, &held.end) {
                return false;
            }
            let forked_here = same_end(&held.previous, &dispute.sent.previous);
            own || (forked_here && (left.last <= held.previous.last || left.last == held.end.last))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn end(last: u64, chain: u8) -> HistoryEnd { HistoryEnd { last, chain: [chain; 32] } }

    /// Both batches follow position 4: the writer sent 5..=6 and the keeper holds 5..=7.
    fn forked() -> Dispute {
        Dispute {
            held: Some(Batch { previous: end(4, 1), end: end(7, 9) }),
            sent: Batch { previous: end(4, 1), end: end(6, 2) },
        }
    }

    #[test]
    fn a_history_that_continues_the_held_batch_is_not_excluded() {
        assert!(!excludes(&end(7, 9), &forked()));
    }

    #[test]
    fn a_history_that_left_before_the_fork_or_with_the_sent_batch_is_excluded() {
        assert!(excludes(&end(4, 1), &forked()));
        assert!(excludes(&end(3, 5), &forked()));
        assert!(excludes(&end(6, 2), &forked()));
        assert!(excludes(&end(7, 3), &forked()));
    }

    #[test]
    fn an_end_inside_or_after_the_dispute_decides_nothing() {
        assert!(!excludes(&end(6, 8), &forked()));
        assert!(!excludes(&end(8, 9), &forked()));
    }

    #[test]
    fn batches_that_follow_different_ends_exclude_only_the_writers_own_history() {
        let earlier = Dispute { held: Some(Batch { previous: end(5, 8), end: end(7, 9) }), ..forked() };
        assert!(!excludes(&end(5, 8), &earlier));
        assert!(!excludes(&end(3, 5), &earlier));
        assert!(excludes(&end(4, 1), &earlier));
    }

    #[test]
    fn without_a_held_seal_only_the_writers_own_history_is_excluded() {
        let unheld = Dispute { held: None, ..forked() };
        assert!(excludes(&end(4, 1), &unheld));
        assert!(excludes(&end(6, 2), &unheld));
        assert!(!excludes(&end(3, 5), &unheld));
        assert!(!excludes(&end(7, 9), &unheld));
    }
}
