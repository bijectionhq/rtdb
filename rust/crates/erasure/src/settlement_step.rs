//! When an erase counts as settled, and when an archived receipt still stands.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_outstanding = RTDB.Erase.Outstanding.borrowedJob
pub(super) open spec fn borrowed_job_spec<T>(own: u64, source: u64, read: Option<(T, bool)>) -> Option<(u64, T)> {
    match read {
        None => None,
        Some(pair) => if own < source && pair.1 { Some((source, pair.0)) } else { None },
    }
}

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
