//! How full an erase ledger may become, and by when the units that an erase closed are removed.
//!
//! Verus area `erase_limits`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one subject costs a database that reads its chain's ledgers (`rtdb_fold_core::erasure::Held`). A row or a version stands
/// in the ledger as read, in the masks merged from the chain and, in a fork, in the masks bound to its own history. Each copy
/// is a map entry of at most 56 bytes, and the copies share one allocation of about 80 bytes that names the row's ledger
/// entries. An entry, a closed unit and an erase of the family stand in the ledger as read and in the merged masks, in entries
/// of at most 80 bytes. The nodes of a map are taken as 70 percent full, which keys without an order fill on average.
pub const SUBJECT_BYTES: u64 = 192;

/// How full `subjects` make the ledgers of a chain that new erases may fill to `limit` bytes. The limit stops a new erase
/// alone. Every read goes on above it, and so does an entry that resolves an ancestor's erase: a fork reads the ledgers of its
/// ancestors, whose erases it can neither refuse nor foresee.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LedgerRoom {
    Free,
    /// Past half of the limit: the operator is told, and erases still pass.
    Filling,
    /// Past the limit: no new erase is recorded.
    Full,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn charged(subjects: nat) -> nat { if subjects * SUBJECT_BYTES <= u64::MAX { (subjects * SUBJECT_BYTES) as nat } else { u64::MAX as nat } }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LedgerRoom {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Full <==> charged(subjects as nat) > limit,
            out is Free <==> charged(subjects as nat) <= limit / 2,
    ))]
    pub fn of(subjects: usize, limit: u64) -> Self {
        let bytes = (subjects as u64).saturating_mul(SUBJECT_BYTES);
        if bytes > limit { Self::Full } else if bytes > limit / 2 { Self::Filling } else { Self::Free }
    }
}

/// By when the units of an erase are removed. `earlier` says that its legal deadline `erase_by` runs from before the commit,
/// and `window` is the end of the whole window from the commit on, `None` past the timestamp range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= erase_by,
        out == erase_by || (earlier && window == Some(out)),
        earlier ==> (window matches Some(window) ==> out >= window),
))]
pub(super) fn removal_due(erase_by: i64, earlier: bool, window: Option<i64>) -> i64 {
    match window {
        Some(window) => if earlier && window > erase_by { window } else { erase_by },
        None => erase_by,
    }
}

/// Whether the cached reading covers the requested `chain` with every ledger serving the open root and no missing runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (chain_len == ledgers_len && all_serve && !any_lacks_runs),
))]
pub(super) fn cache_matches_chain(
    chain_len: usize, ledgers_len: usize, all_serve: bool, any_lacks_runs: bool,
) -> bool {
    chain_len == ledgers_len && all_serve && !any_lacks_runs
}

/// Whether a seal preparation request names this database and a non-zero position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && position > 0)))]
pub(super) fn seal_group_valid(same_database: bool, position: u64) -> bool {
    same_database && position > 0
}

/// Whether an entry at `position` lies strictly between `after` and `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after < position && position < through)))]
pub(super) fn position_in_range(position: u64, after: u64, through: u64) -> bool {
    position > after && position < through
}

/// Whether an inherited mask range names a distinct foreign issuer and advances strictly past `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!is_own && is_new && match after { Some(prev) => prev < through, None => true }),
))]
pub(super) fn inherited_range_valid(is_own: bool, is_new: bool, after: Option<u64>, through: u64) -> bool {
    if is_own || !is_new {
        return false;
    }
    match after {
        Some(prev) => prev < through,
        None => true,
    }
}

/// Whether a refresh must confirm a mark over a ledger that has already retired entries or cached entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (has_retired || has_cached_newest)))]
pub(super) fn should_check_whole(has_retired: bool, has_cached_newest: bool) -> bool {
    has_retired || has_cached_newest
}

/// Whether a chain read reached the expected upper bound `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match through { Some(expected) => newest == Some(expected), None => true },
))]
pub(super) fn suffix_reached_through(through: Option<u64>, newest: Option<u64>) -> bool {
    match through {
        Some(expected) => match newest {
            Some(at) => at == expected,
            None => false,
        },
        None => true,
    }
}

/// Whether a database can still use cached runs: it has retired entries and no runs are open yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (has_retired && !has_runs)))]
pub(super) fn ledger_lacks_runs(has_retired: bool, has_runs: bool) -> bool {
    has_retired && !has_runs
}

/// Retirement, confirmed marks and individual entries use the same exclusive
/// lower bound. An empty capture precedes even position zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match candidate {
        None => false,
        Some(next) => match captured { None => true, Some(at) => next > at },
    },
))]
pub(super) fn past_capture(candidate: Option<u64>, captured: Option<u64>) -> bool {
    match (candidate, captured) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(next), Some(at)) => at < next,
    }
}

/// Both the closed units and the family resolutions must match before publishing keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (units && resolutions),
))]
pub(super) fn subjects_step(units: bool, resolutions: bool) -> bool {
    units && resolutions
}

#[cfg(test)]
#[test]
fn remasking_reads_only_the_suffix_after_capture() {
    for captured in [None, Some(0), Some(1), Some(u64::MAX)] {
        for candidate in [None, Some(0), Some(1), Some(u64::MAX)] {
            assert_eq!(past_capture(candidate, captured), candidate > captured);
        }
    }
}

/// A missing request time is distinct from every timestamp, including zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (issued == sealed)))]
pub(super) fn same_request(issued: Option<i64>, sealed: Option<i64>) -> bool {
    match (issued, sealed) {
        (Some(a), Some(b)) => a == b,
        (None, None) => true,
        _ => false,
    }
}

/// A continuation binds the full issuer and erase position independently of whether rows are still owed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (owed == recorded && part == standing),
))]
pub(super) fn same_continuation(owed: bool, recorded: bool, part: Option<(u128, u64)>, standing: Option<(u128, u64)>) -> bool {
    if owed != recorded { return false; }
    match (part, standing) {
        (Some((issuer, at)), Some((other, position))) => issuer == other && at == position,
        (None, None) => true,
        _ => false,
    }
}

#[cfg(test)]
#[test]
fn publication_requires_the_same_request_and_continuation() {
    assert!(!same_request(None, Some(0)));
    assert!(same_request(Some(i64::MIN), Some(i64::MIN)));
    let part = Some((1, u64::MAX));
    assert!(same_continuation(true, true, part, part));
    assert!(!same_continuation(true, false, part, part));
    assert!(!same_continuation(false, false, part, None));
    assert!(!same_continuation(false, false, part, Some((1, 0))));
    assert!(!same_continuation(false, false, part, Some((1 + (1 << 127), u64::MAX))));
}
