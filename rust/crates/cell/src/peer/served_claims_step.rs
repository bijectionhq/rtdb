//! How long a reader waits for a node to keep its served claims, which nodes it asks, and what each answer means.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a reader waits for.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Wait {
    /// One node's answer to one claim.
    Keep,
    /// A node of the pool that has opened its served log.
    Open,
    /// The pause before a starting reader asks again.
    Retry,
}

/// What one node answered, or that it did not.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reply<E> {
    Kept,
    Refused(E),
    AnotherAnswer,
    Unreached(E),
}

/// What an answer means to the reader.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Heard<E> {
    Kept,
    Failed(E),
    Mistaken,
}

/// Why no node keeps a claim, where no node said why.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fault {
    NoNode,
    AnotherAnswer,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn seconds(wait: Wait) -> int {
    match wait {
        Wait::Keep => 3,
        Wait::Open => 60,
        Wait::Retry => 1,
    }
}

/// Every candidate is asked, each for its whole time, before a claim of `lease` seconds ends.
pub(super) open spec fn asked_in_time(candidates: int, lease: int) -> bool { candidates * 3 < lease }

pub(super) open spec fn fewer(ranked: usize, candidates: usize) -> usize {
    if ranked < candidates { ranked } else { candidates }
}

pub(super) open spec fn meaning<E>(reply: Reply<E>) -> Heard<E> {
    match reply {
        Reply::Kept => Heard::Kept,
        Reply::Refused(error) => Heard::Failed(error),
        Reply::Unreached(error) => Heard::Failed(error),
        Reply::AnotherAnswer => Heard::Mistaken,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seconds(wait)))]
pub(super) const fn wait_seconds(wait: Wait) -> u64 {
    match wait {
        Wait::Keep => 3,
        Wait::Open => 60,
        Wait::Retry => 1,
    }
}

/// Whether a reader can ask every candidate within one lease of a claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked_in_time(candidates as int, lease as int)))]
pub(super) const fn fits_lease(candidates: usize, lease: u64) -> bool {
    (candidates as u128) * 3 < lease as u128
}

/// The membership that a reader holds, while it is fresh. A stale one is read again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if fresh { held } else { None }))]
pub(super) fn reused<T>(held: Option<T>, fresh: bool) -> Option<T> {
    if fresh { held } else { None }
}

/// How many of the ranked nodes one claim asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fewer(ranked, candidates)))]
pub(super) fn asked_nodes(ranked: usize, candidates: usize) -> usize {
    if ranked < candidates { ranked } else { candidates }
}

/// Only the answer that the claim is kept ends the round. Every other one leaves it to the next node.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == meaning(reply)))]
pub(super) fn heard<E>(reply: Reply<E>) -> Heard<E> {
    match reply {
        Reply::Kept => Heard::Kept,
        Reply::Refused(error) | Reply::Unreached(error) => Heard::Failed(error),
        Reply::AnotherAnswer => Heard::Mistaken,
    }
}

/// Whether the reader drops the membership that ranked the nodes: none of them kept the claim, so they may be gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !kept))]
pub(super) fn forgets(kept: bool) -> bool { !kept }

/// Whether a starting reader refuses. It does once its budget leaves no further attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !another_attempt))]
pub(super) fn gives_up(another_attempt: bool) -> bool { !another_attempt }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match fault {
        Fault::NoNode => "No node of the pool keeps this reader's served claims"@,
        Fault::AnotherAnswer => "The node answered another request"@,
    },
))]
pub(super) fn text(fault: Fault) -> &'static str {
    match fault {
        Fault::NoNode => "No node of the pool keeps this reader's served claims",
        Fault::AnotherAnswer => "The node answered another request",
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_kept_claim_ends_the_round() {
        assert!(matches!(heard::<u8>(Reply::Kept), Heard::Kept));
        assert!(matches!(heard(Reply::Refused(7)), Heard::Failed(7)));
        assert!(matches!(heard(Reply::Unreached(8)), Heard::Failed(8)));
        assert!(matches!(heard::<u8>(Reply::AnotherAnswer), Heard::Mistaken));
    }

    #[test]
    fn the_candidates_fit_a_lease_only_with_time_left() {
        assert!(fits_lease(3, 10));
        assert!(!fits_lease(3, 9));
        assert!(!fits_lease(usize::MAX, u64::MAX));
        assert_eq!((asked_nodes(0, 3), asked_nodes(2, 3), asked_nodes(9, 3)), (0, 2, 3));
    }
}
