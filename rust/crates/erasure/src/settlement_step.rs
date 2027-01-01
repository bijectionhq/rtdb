//! When an erase counts as settled, and when an archived receipt still stands.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the final audit reading permits after a proposal has been armed.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: erase_outstanding
pub(super) enum Prepared {
    Withdraw,
    Publish,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_outstanding = RTDB.Erase.Outstanding.afterArming
pub(super) open spec fn prepared_action_spec<E>(reading: Result<bool, E>) -> Result<Prepared, E> {
    match reading {
        Err(reason) => Err(reason),
        Ok(waits) => if waits { Ok(Prepared::Withdraw) } else { Ok(Prepared::Publish) },
    }
}

// lean-link: erase_outstanding = RTDB.Erase.Outstanding.borrowedJob
pub(super) open spec fn borrowed_job_spec<T>(own: u64, source: u64, read: Option<(T, bool)>) -> Option<(u64, T)> {
    match read {
        None => None,
        Some(pair) => if own < source && pair.1 { Some((source, pair.0)) } else { None },
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == prepared_action_spec(reading),
))]
pub(super) fn prepared_action<E>(reading: Result<bool, E>) -> Result<Prepared, E> {
    match reading {
        Ok(false) => Ok(Prepared::Publish),
        Ok(true) => Ok(Prepared::Withdraw),
        Err(error) => Err(error),
    }
}

/// Only issuer coverage from the commissioned recovery bucket can support a receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_bucket && covered),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.RecoverySource
pub(super) fn recovery_source(same_bucket: bool, covered: bool) -> bool {
    !(!same_bucket || !covered)
}

/// A receipt waits for every older-mask root and for a search that reaches the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!root_owed && !search_owed),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.MayReadSubjects
pub(super) fn read_subjects(root_owed: bool, search_owed: bool) -> bool {
    !(root_owed || search_owed)
}

/// The durable proof, original scope and members of later claims must all be covered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (settles && discharged && !leaves_member),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.MayReadLogs
pub(super) fn read_logs(settles: bool, discharged: bool, leaves_member: bool) -> bool {
    if leaves_member { return false; }
    settles && discharged
}

/// Whether a committed erase is not the one asked about: it has another cut, or the cut is of another database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (same_cut && own_cut),
))]
pub(super) fn foreign_cut(same_cut: bool, own_cut: bool) -> bool {
    !same_cut || !own_cut
}

/// Whether a proposal names an erase other than the one committed at `committed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (same_cut && position == committed),
))]
pub(super) fn other_proposal(same_cut: bool, position: u64, committed: u64) -> bool {
    !same_cut || position != committed
}

/// The later of two times. A receipt is dated by its latest line.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= one, out >= other, out == one || out == other,
))]
pub(super) fn later(one: i64, other: i64) -> i64 {
    if one < other { other } else { one }
}

/// The surface count of two jobs, or `None` where it exceeds the domain of a count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> left + right <= u64::MAX,
        out is Some ==> out->Some_0 == left + right,
))]
pub(super) fn summed(left: u64, right: u64) -> Option<u64> {
    left.checked_add(right)
}

/// Whether an erase closes units of its own. One that resolves another erase closes them for that one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (units > 0 && resolves == 0),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.Originates
pub(super) fn originates(units: usize, resolves: usize) -> bool {
    units > 0 && resolves == 0
}

/// Whether a later erase can stand for this one: it kept its recovery bucket, and closes each unit that this one closes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!moved && originating && closes_all),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.Reopens
pub(super) fn stands_in(moved: bool, originating: bool, closes_all: bool) -> bool {
    !moved && originating && closes_all
}

/// Coverage is read at the discharge's own position, for the member it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (covered == Some(true)),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.Covered
pub(super) fn payment_covers(covered: Option<bool>) -> bool {
    match covered { Some(seen) => seen, None => false }
}

/// Take the exact job whose work the receipt borrowed, or leave the receipt unread.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == borrowed_job_spec(own, source, read),
))]
pub(super) fn borrowed_job<T>(own: u64, source: u64, read: Option<(T, bool)>) -> Option<(u64, T)> {
    if source <= own { return None; }
    match read {
        Some((progress, true)) => Some((source, progress)),
        Some((_, false)) | None => None,
    }
}

/// Whether the job that a receipt settled from still proves what it proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (leases_over && audited && members_current),
))]
pub(super) fn source_stands(leases_over: bool, audited: bool, members_current: bool) -> bool {
    leases_over && audited && members_current
}

/// Whether a log bears the receipt out: it is settled and, in the erase's own job, one of the databases that the receipt lists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (settled && (own ==> listed)),
))]
pub(super) fn log_stands(settled: bool, own: bool, listed: bool) -> bool {
    settled && (!own || listed)
}

/// Whether the disposal of a member is not recorded with the end that the receipt names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> recorded == Some(end),
))]
pub(super) fn end_differs(recorded: Option<u64>, end: u64) -> bool {
    match recorded { Some(recorded) => recorded != end, None => true }
}

/// Whether the issuer left its own rows to later entries. A member owes them only through a resolution.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (issuer && rows_owed),
))]
pub(super) fn owes_rows(issuer: bool, rows_owed: bool) -> bool {
    issuer && rows_owed
}

/// Only a member with neither a row debt nor any resolution evidence can skip the ledger check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (owes || parts > 0 || has_last),
))]
pub(super) fn skip_resolution(owes: bool, parts: usize, has_last: bool) -> bool {
    !owes && parts == 0 && !has_last
}

/// A later loss in the same region cannot shorten its outstanding interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= prior, out <= recorded, out == prior || out == recorded,
))]
pub(super) fn earliest_loss(prior: i64, recorded: i64) -> i64 {
    if recorded < prior { recorded } else { prior }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reopened_debt_withdraws_and_a_failed_reread_authorizes_nothing() {
        assert_eq!(prepared_action::<u8>(Ok(false)), Ok(Prepared::Publish));
        assert_eq!(prepared_action::<u8>(Ok(true)), Ok(Prepared::Withdraw));
        assert_eq!(prepared_action(Err(8)), Err(8));
        assert!(recovery_source(true, true));
        assert!(!recovery_source(false, true));
        assert!(!recovery_source(true, false));
        assert!(!recovery_source(false, false));
        assert!(read_subjects(false, false));
        assert!(!read_subjects(false, true));
        assert!(!read_subjects(true, false));
        assert!(!read_subjects(true, true));
        assert!(read_logs(true, true, false));
        assert!(!read_logs(false, true, false));
        assert!(!read_logs(true, false, false));
        assert!(!read_logs(true, true, true));
    }

    #[test]
    fn a_sibling_job_cannot_pay_for_a_missing_member_or_a_different_medium() {
        assert!(!payment_covers(None));
        assert!(!payment_covers(Some(false)));
        assert!(payment_covers(Some(true)));
        assert_eq!(borrowed_job::<u8>(10, 11, None), None);
        assert_eq!(borrowed_job(10, 11, Some((73, false))), None);
        assert_eq!(borrowed_job(10, 10, Some((73, true))), None);
        assert_eq!(borrowed_job(10, 9, Some((73, true))), None);
        assert_eq!(borrowed_job(10, 11, Some((73, true))), Some((11, 73)));
        assert!(!stands_in(true, originates(1, 0), true));
        assert!(!stands_in(false, originates(1, 1), true));
        assert!(!stands_in(false, originates(1, 0), false));
        assert!(stands_in(false, originates(1, 0), true));
    }
}

/// A target beyond representable time falls back to the legal deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match computed { Some(target) => target, None => deadline }),
))]
pub(super) fn target<T>(computed: Option<T>, deadline: T) -> T {
    match computed {
        Some(target) => target,
        None => deadline,
    }
}

/// Consult the router inventory only after both recovery and the issuer's search are complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same && covered && recovered && !root && !search,
))]
pub(super) fn router_review(same: bool, covered: bool, recovered: bool, root: bool, search: bool) -> bool {
    recovery_source(same, covered) && recovered && read_subjects(root, search)
}

/// Both conditions precede the second read of progress.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> judged && logs))]
pub(super) fn recheck_progress(judged: bool, logs: bool) -> bool {
    judged && logs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ok <==> swept,
        swept ==> out == Ok::<Option<T>, E>(None),
        !swept ==> out == Err::<Option<T>, E>(error),
))]
pub(super) fn unread_after_sweep<T, E>(swept: bool, error: E) -> Result<Option<T>, E> {
    if swept { Ok(None) } else { Err(error) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn settlement_preserves_unexplained_refusals_and_requires_both_reviews() {
    assert_eq!(unread_after_sweep::<u8, _>(false, 7), Err(7));
    assert_eq!(unread_after_sweep::<u8, _>(true, 7), Ok(None));
    assert_eq!(target(None, 9), 9);
    assert_eq!(target(Some(4), 9), 4);
    assert!(router_review(true, true, true, false, false));
    assert!(!router_review(true, true, true, false, true));
    assert!(!recheck_progress(true, false));
    assert!(!recheck_progress(false, true));
}
