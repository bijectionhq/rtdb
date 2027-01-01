//! Whether the history since a basis is still held, for a guard or a witness that names one.
//!
//! Two frontiers end it. Below the raised floor compaction may have dropped the versions that a change left behind. Below the
//! frontier of the retired erases no ledger entry names the rows that an erase took. `verification/verus/basis_held` mounts
//! this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The basis lies at or past `frontier`, or there is none.
pub(super) open spec fn reaches(since: u64, frontier: Option<u64>) -> bool {
    frontier matches Some(at) ==> at <= since
}

// lean-link: basis_held = RTDB.Writer.BasisHeld.below
pub(super) closed spec fn is_before_spec(since: u64, frontier: Option<u64>) -> bool {
    match frontier {
        Some(edge) => since < edge,
        None => false,
    }
}

// lean-link: basis_held = RTDB.Writer.BasisHeld.retry
pub(super) closed spec fn retired_floor_spec(since: u64, raised: Option<u64>, retired: Option<u64>, head: u64) -> Option<u64> {
    if is_before_spec(since, raised) { raised }
    else if is_before_spec(since, retired) { Some(head) }
    else { None }
}

// lean-link: basis_held = RTDB.Writer.BasisHeld.held
pub(super) closed spec fn is_held_spec(since: u64, latest: u64, raised: Option<u64>, retired: Option<u64>) -> bool {
    since <= latest && !is_before_spec(since, raised) && !is_before_spec(since, retired)
}

} // verus!

/// Whether `since` lies before `frontier`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !reaches(since, frontier), out == is_before_spec(since, frontier)))]
pub(super) fn is_before(since: u64, frontier: Option<u64>) -> bool {
    match frontier {
        Some(at) => since < at,
        None => false,
    }
}

/// The floor that the refusal of a guard since `since` tells, or none where the history since then is held. A caller that starts
/// again at the `raised` floor may find its history. The frontier of the `retired` erases says nothing of where a history
/// begins, so there the caller starts again at `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == retired_floor_spec(since, raised, retired, head),
        out is None <==> reaches(since, raised) && reaches(since, retired),
        !reaches(since, raised) ==> out == raised,
        out matches Some(floor) ==> since < floor || floor == head,
))]
pub(super) fn retired_floor(since: u64, raised: Option<u64>, retired: Option<u64>, head: u64) -> Option<u64> {
    if is_before(since, raised) { return raised; }
    if is_before(since, retired) { Some(head) } else { None }
}

/// Whether a witness since `since` can be judged at `latest`: its cut is no later, and the history since then is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == is_held_spec(since, latest, raised, retired),
        out <==> since <= latest && reaches(since, raised) && reaches(since, retired),
))]
pub(super) fn is_held(since: u64, latest: u64, raised: Option<u64>, retired: Option<u64>) -> bool {
    since <= latest && !is_before(since, raised) && !is_before(since, retired)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_basis_at_a_frontier_is_held_and_one_below_it_is_told_where_to_start_again() {
        assert_eq!(retired_floor(5, Some(5), Some(5), 9), None);
        assert_eq!(retired_floor(4, Some(5), Some(7), 9), Some(5));
        assert_eq!(retired_floor(6, Some(5), Some(7), 9), Some(9));
        assert!(is_held(9, 9, None, Some(9)) && !is_held(10, 9, None, None) && !is_held(4, 9, Some(5), None));
    }
}
