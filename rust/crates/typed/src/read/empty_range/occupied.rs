//! The first commit at which a key range that held no row holds one.
//!
//! A range is empty through a version only if the count of its rows is zero at every version of the interval. A count at the end
//! alone passes over a row that came and went. The Verus area is `empty_range`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one commit adds to the count of the rows in the range.
#[derive(Clone, Copy)]
pub struct Counted {
    pub at: u64,
    pub rows: i128,
}

/// A count of rows went below zero, so the evidence is corrupt.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Negative;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: empty_range = RTDB.Read.SignedCount.witnessAfter
pub open spec fn witness_after_spec(after: u64, occupied: Option<u64>) -> Option<u64> {
    match occupied {
        None => Some(after),
        Some(_) => None,
    }
}

// lean-link: empty_range = RTDB.Read.SignedCount.intervalStart
pub open spec fn first_in_interval(after: u64, cut: u64, found: Option<u64>) -> bool {
    match found {
        None => cut <= after,
        Some(first) => first == after + 1 && first <= cut,
    }
}

/// `out` is the first of `commits` that adds a row to an empty range. No commit before it changes the count.
pub open spec fn first_row(commits: Seq<Counted>, out: Result<Option<u64>, Negative>) -> bool {
    match out {
        Ok(None) => forall|i: int| 0 <= i < commits.len() ==> (#[trigger] commits[i]).rows == 0,
        Ok(Some(at)) => exists|i: int| 0 <= i < commits.len() && (#[trigger] commits[i]).rows > 0 && commits[i].at == at
            && forall|j: int| 0 <= j < i ==> (#[trigger] commits[j]).rows == 0,
        Err(_) => exists|i: int| 0 <= i < commits.len() && (#[trigger] commits[i]).rows < 0
            && forall|j: int| 0 <= j < i ==> (#[trigger] commits[j]).rows == 0,
    }
}

}

/// Only an absence query needs complete row authority at this gate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(absence && !unrestricted)))]
// lean-link: empty_range = RTDB.Read.SignedCount.MayInspect
pub fn scope_permits(absence: bool, unrestricted: bool) -> bool {
    !absence || unrestricted
}

/// Keep the excluded lower version, even if the first included version is the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == witness_after_spec(after, occupied)))]
pub fn witness_after(after: u64, occupied: Option<u64>) -> Option<u64> {
    if occupied.is_none() { Some(after) } else { None }
}

/// The first version of (after, cut]. An empty interval cannot issue an absence witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures first_in_interval(after, cut, out)))]
pub fn first_version(after: u64, cut: u64) -> Option<u64> {
    if after < cut { Some(after + 1) } else { None }
}

/// Read the initial count as one commit, then the net changes only if that count was zero.
/// The commits in each call start from zero and are in the order of their positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures first_row(commits@, out)))]
pub fn first_occupied(commits: &[Counted]) -> Result<Option<u64>, Negative> {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= commits@.len(), forall|i: int| 0 <= i < next ==> (#[trigger] commits@[i]).rows == 0,
        decreases commits@.len() - next,
    ))]
    while next < commits.len() {
        let commit = commits[next];
        #[cfg(verus_keep_ghost)]
        proof! { assert(commit == commits@[next as int]); }
        if commit.rows > 0 { return Ok(Some(commit.at)); }
        if commit.rows < 0 { return Err(Negative); }
        next += 1;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_empty_history_holds_the_excluded_bound() {
        assert!(!scope_permits(true, false));
        assert!(scope_permits(true, true));
        assert!(scope_permits(false, false));
        assert!(scope_permits(false, true));
        let last = u64::MAX;
        assert_eq!(witness_after(last - 1, None), Some(last - 1));
        assert_eq!(witness_after(last - 1, Some(last)), None);
        assert_eq!(witness_after(0, Some(1)), None);
    }

    #[test]
    fn a_single_included_version_may_be_the_last_representable_one() {
        assert_eq!(first_version(4, 3), None);
        assert_eq!(first_version(u64::MAX, u64::MAX), None);
        let last = first_version(u64::MAX - 1, u64::MAX).unwrap();
        assert_eq!(last, u64::MAX);
        let initial = |rows| first_occupied(&[Counted { at: last, rows }]);
        assert_eq!(initial(-1), Err(Negative));
        assert_eq!(initial(0), Ok(None));
        assert_eq!(initial(1), Ok(Some(last)));
    }

    #[test]
    fn a_row_that_came_and_went_occupied_the_range() {
        let commits = |rows: &[(u64, i128)]| rows.iter().map(|&(at, rows)| Counted { at, rows }).collect::<Vec<_>>();
        assert_eq!(first_occupied(&commits(&[])), Ok(None));
        assert_eq!(first_occupied(&commits(&[(4, 0), (6, 0)])), Ok(None));
        assert_eq!(first_occupied(&commits(&[(4, 0), (6, 1), (7, -1)])), Ok(Some(6)));
        assert_eq!(first_occupied(&commits(&[(4, -1), (6, 1)])), Err(Negative));
    }
}
