//! The database identifier of a node’s served journal, and what a replay of the journal accepts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the durable root is the one that the journal was `born` on. No journal is folded, so its root lies before the
/// first row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (born && through == 0),
))]
pub fn stands_on_birth(born: bool, through: u64) -> bool { born && through == 0 }

/// Whether the row at `at` is the one after `seen`, under the cut of its own position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at == seen + 1 && same_cut),
))]
pub fn follows(seen: u64, at: u64, same_cut: bool) -> bool { seen < u64::MAX && at == seen + 1 && same_cut }

/// Whether what was read, or committed, ends exactly at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> last == through,
))]
pub fn reaches(last: u64, through: u64) -> bool { last == through }

/// Only a pool answer has a deadline. An absent deadline means the lease already ran out.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Lease<T> {
    Permanent,
    Asked(Option<T>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lease matches Lease::Asked(None)),
))]
pub(crate) fn lapsed<T>(lease: Lease<T>) -> bool {
    match lease {
        Lease::Permanent => false,
        Lease::Asked(deadline) => deadline.is_none(),
    }
}

/// Before the first record there is nothing for either keeper to protect.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position > 0,
))]
pub(crate) fn requires_keeper(position: u64) -> bool { position != 0 }

/// A verified append must name the receipt's cursor and cannot claim the journal itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!journal && same_cursor),
))]
pub(super) fn accepts_receipt(journal: bool, same_cursor: bool) -> bool { !journal && same_cursor }

/// A reader may ask for the last committed record itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position <= tip,
))]
pub fn within_tip(position: u64, tip: u64) -> bool { position <= tip }

/// Where the history of a database ends for a claim in it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum History {
    /// Nothing takes back what lies up to here. The log may go on.
    SafeThrough(u64),
    /// A declared loss took back what lies above.
    LostAbove(u64),
}

/// What a position needs before a reader shows it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Needs {
    Nothing,
    /// The log has to confirm it, and the journal a claim on it.
    Claim,
    /// It is not shown any more.
    Revoked,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> (match history { History::SafeThrough(end) => position <= end, History::LostAbove(end) => position <= end }),
        out is Claim <==> (history matches History::SafeThrough(end) && position > end),
        out is Revoked <==> (history matches History::LostAbove(end) && position > end),
))]
pub fn needs(position: u64, history: History) -> Needs {
    match history {
        History::SafeThrough(end) => if position <= end { Needs::Nothing } else { Needs::Claim },
        History::LostAbove(end) => if position <= end { Needs::Nothing } else { Needs::Revoked },
    }
}

/// The first 16 bytes of a digest, which name a node's own database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires digest@.len() >= 16,
    ensures out@ =~= digest@.subrange(0, 16),
))]
#[allow(clippy::indexing_slicing, reason = "Both hold 16 bytes or more, and `at` stays below 16.")]
pub fn database_bytes(digest: &[u8]) -> [u8; 16] {
    let mut id = [0u8; 16];
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16, digest@.len() >= 16,
            forall|i: int| 0 <= i < at ==> #[trigger] id@[i] == digest@[i],
        decreases 16 - at,
    ))]
    while at < 16 {
        id[at] = digest[at];
        at += 1;
    }
    id
}

/// Release a replayed ledger or an append position only at the exact cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if observed == requested { Some(value) } else { None }),
))]
pub(super) fn confirmed<T>(observed: u64, requested: u64, value: T) -> Option<T> {
    if reaches(observed, requested) { Some(value) } else { None }
}

#[cfg(test)]
#[test]
fn confirmation_rejects_both_short_and_long_histories() {
    assert_eq!(confirmed(4, 5, 9), None);
    assert_eq!(confirmed(5, 5, 9), Some(9));
    assert_eq!(confirmed(6, 5, 9), None);
}
