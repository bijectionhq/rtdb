//! Whether a version number means one commit on two version lines.
//!
//! A line reads each of its ancestors, itself among them, through a last version. Up to there the two number the same
//! commits, and past it each numbers its own. So a number means one commit on two lines exactly where both read it from one
//! ancestor. The Verus area is `line_versions`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Both lines read `version` of the ancestor that they read through these cuts.
pub(crate) open spec fn both(cuts: (u64, u64), version: u64) -> bool {
    version <= cuts.0 && version <= cuts.1
}

/// Both lines read `version` of one of the first `n` ancestors.
pub(crate) open spec fn joined(cuts: Seq<(u64, u64)>, n: int, version: u64) -> bool {
    exists|i: int| 0 <= i < n && #[trigger] both(cuts[i], version)
}

pub(crate) open spec fn alike(shared: Option<u64>, version: u64) -> bool {
    match shared { Some(through) => version <= through, None => false }
}

}

/// The last version that two lines share. `cuts` has the last version that each reads of each ancestor of both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|version: u64| #[trigger] alike(out, version) <==> joined(cuts@, cuts@.len() as int, version)))]
pub(super) fn shared_through(cuts: &[(u64, u64)]) -> Option<u64> {
    let mut found: Option<u64> = None;
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= cuts@.len(), forall|version: u64| #[trigger] alike(found, version) <==> joined(cuts@, next as int, version),
        decreases cuts@.len() - next,
    ))]
    while next < cuts.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = found; }
        let (one, other) = cuts[next];
        let through = if one <= other { one } else { other };
        found = match found {
            Some(held) => if held < through { Some(through) } else { Some(held) },
            None => Some(through),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|version: u64| #[trigger] alike(found, version) <==> joined(cuts@, next + 1, version) by {
                assert(alike(before, version) <==> joined(cuts@, next as int, version));
                assert(alike(found, version) == (alike(before, version) || both(cuts@[next as int], version)));
                if joined(cuts@, next as int, version) {
                    let i = choose|i: int| 0 <= i < next && #[trigger] both(cuts@[i], version);
                    assert(both(cuts@[i], version));
                }
            }
        }
        next += 1;
    }
    found
}

/// Whether `version` means one commit on two lines that share the versions `shared` through this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alike(shared, version)))]
pub(super) fn means_one_commit(shared: Option<u64>, version: u64) -> bool {
    match shared { Some(through) => version <= through, None => false }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn two_lines_share_the_longest_prefix_that_both_read_of_one_ancestor() {
        assert_eq!(shared_through(&[]), None);
        assert_eq!(shared_through(&[(u64::MAX, u64::MAX), (4, 4)]), Some(u64::MAX), "a line shares all of itself");
        assert_eq!(shared_through(&[(3, 3), (9, 5)]), Some(5));
        assert_eq!(shared_through(&[(9, 5), (3, 3)]), Some(5));
        assert!(means_one_commit(Some(5), 5) && !means_one_commit(Some(5), 6) && !means_one_commit(None, 0));
    }
}
