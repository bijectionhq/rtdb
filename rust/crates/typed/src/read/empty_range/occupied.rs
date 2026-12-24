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

/// The commit that first puts a row in the range, which holds none before `commits`. They are in the order of their positions.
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
    fn a_row_that_came_and_went_occupied_the_range() {
        let commits = |rows: &[(u64, i128)]| rows.iter().map(|&(at, rows)| Counted { at, rows }).collect::<Vec<_>>();
        assert_eq!(first_occupied(&commits(&[])), Ok(None));
        assert_eq!(first_occupied(&commits(&[(4, 0), (6, 0)])), Ok(None));
        assert_eq!(first_occupied(&commits(&[(4, 0), (6, 1), (7, -1)])), Ok(Some(6)));
        assert_eq!(first_occupied(&commits(&[(4, -1), (6, 1)])), Err(Negative));
    }
}
