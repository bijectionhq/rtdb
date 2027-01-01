//! The end of work that rests on several admissions: the earliest of their ends.
//!
//! The Verus area is `typed_steps`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: dated_work = RTDB.Erase.DatedWork.bounded
pub open spec fn finite_spec(time: i64) -> bool {
    i64::MIN < time && time < i64::MAX
}

// lean-link: dated_work = RTDB.Erase.DatedWork.requestWindow
pub open spec fn request_window_spec(decision: i64, issued: i64, expires: i64, lifetime: u64) -> bool {
    finite_spec(decision) && finite_spec(issued) && finite_spec(expires)
        && issued <= decision && issued < expires && expires as int <= issued as int + lifetime as int
}

// lean-link: dated_work = RTDB.Erase.DatedWork.committedOrigin
pub open spec fn committed_origin_spec(
    same_line: bool, position: u64, predecessor: u64, minted: i64, decision: i64, expires: i64,
) -> bool {
    0 < position && (!same_line || position <= predecessor)
        && finite_spec(minted) && finite_spec(expires) && minted <= decision && minted < expires
}

// lean-link: dated_work = RTDB.Erase.DatedWork.mintExpiry
pub open spec fn fixed_expiry_spec(mint: i64, window: u64) -> Option<i64> {
    let finish = mint as int + window as int;
    if (i64::MIN as int) < finish && finish < i64::MAX as int {
        Some(finish as i64)
    } else {
        None
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == finite_spec(time)))]
pub(super) fn finite(time: i64) -> bool {
    time != i64::MIN && time != i64::MAX
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fixed_expiry_spec(mint, window)))]
pub(super) fn fixed_expiry(mint: i64, window: u64) -> Option<i64> {
    let end = mint as i128 + window as i128;
    if end <= i64::MIN as i128 || end >= i64::MAX as i128 {
        None
    } else {
        Some(end as i64)
    }
}

/// Freshness against the witnessed clock is checked separately by earliest_end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == request_window_spec(decision, issued, expires, lifetime),
))]
pub(super) fn request_window(decision: i64, issued: i64, expires: i64, lifetime: u64) -> bool {
    finite(decision) && finite(issued) && finite(expires)
        && issued <= decision && expires > issued
        && expires as i128 - issued as i128 <= lifetime as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == committed_origin_spec(same_line, position, predecessor, minted, decision, expires),
))]
pub(super) fn committed_origin(
    same_line: bool, position: u64, predecessor: u64, minted: i64, decision: i64, expires: i64,
) -> bool {
    position != 0 && (!same_line || predecessor >= position)
        && finite(minted) && minted <= decision && finite(expires) && expires > minted
}

/// The earliest of `first` and `ends`, or `None` where it is not after `lower`. No admission ends before the work does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(until) ==> {
            &&& lower < until <= first
            &&& forall|i: int| 0 <= i < ends@.len() ==> until <= #[trigger] ends@[i]
            &&& until == first || exists|i: int| 0 <= i < ends@.len() && until == #[trigger] ends@[i]
        },
        out is None <==> first <= lower || exists|i: int| 0 <= i < ends@.len() && #[trigger] ends@[i] <= lower,
))]
pub(super) fn earliest_end(first: i64, ends: &[i64], lower: i64) -> Option<i64> {
    let (mut until, mut at): (i64, usize) = (first, 0);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ends@.len(),
            until <= first,
            forall|i: int| 0 <= i < at ==> until <= #[trigger] ends@[i],
            until == first || exists|i: int| 0 <= i < at && until == #[trigger] ends@[i],
        decreases ends@.len() - at,
    ))]
    while at < ends.len() {
        if ends[at] < until { until = ends[at]; }
        at += 1;
    }
    if until > lower { Some(until) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (same_request && same_founder && founder_present && database_present
        && same_database && position > 0 && within_window),
    out matches Some(previous) ==> previous as int + 1 == position as int,
))]
pub(super) fn request_predecessor(
    same_request: bool, same_founder: bool, founder_present: bool, database_present: bool,
    same_database: bool, position: u64, within_window: bool,
) -> Option<u64> {
    if same_request && same_founder && founder_present && database_present && same_database && within_window {
        position.checked_sub(1)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_unit && same_founder && origin_present && ordered),
))]
pub(super) fn committed_evidence(same_unit: bool, same_founder: bool, origin_present: bool, ordered: bool) -> bool {
    same_unit && same_founder && origin_present && ordered
}

#[test]
fn only_bound_evidence_at_a_positive_position_has_a_predecessor() {
    assert_eq!(request_predecessor(true, true, true, true, true, 1, true), Some(0));
    assert_eq!(request_predecessor(true, true, true, true, true, 0, true), None);
    assert_eq!(request_predecessor(true, true, true, true, false, 1, true), None);
    assert_eq!(request_predecessor(true, true, true, true, true, 1, false), None);
    assert!(!committed_evidence(true, false, true, true));
}
