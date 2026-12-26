//! Where the versions of a fork child begin.
//!
//! What a child inherits is judged by versions of the line it was cut from: a cap hides the ones above it, and an undone span
//! names the ones that a restore took back. A commit of the child that took such a version would be hidden, or read as undone.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn natural(version: Option<u64>) -> Option<nat> {
    match version { Some(at) => Some(at as nat), None => None }
}

/// The child's first available version under a finite version bound.
// lean-link: cap_settlement = RTDB.System.Compose.CapSettlement.lineStart
pub(super) open spec fn line_start_spec(first: nat, taken: Option<nat>, limit: nat) -> Option<nat> {
    match taken {
        None => Some(first),
        Some(marker) => if marker < limit {
            if marker < first { Some(first) } else { Some(marker + 1) }
        } else { None },
    }
}

}

/// The version of the child's first commit, which its log holds at `first`. `taken` is the highest version that a cap, a marker
/// or the birth of the child names. The commit takes its log position where that lies above, and else the next version. None
/// says that no version is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    natural(out) == line_start_spec(first as nat, natural(taken), u64::MAX as nat),
    out matches Some(at) ==> {
        &&& first <= at
        &&& taken matches Some(highest) ==> highest < at
        &&& at == first || (taken matches Some(highest) && at == highest + 1)
    },
    out is None <==> taken == Some(u64::MAX),
))]
pub(super) fn line_start(first: u64, taken: Option<u64>) -> Option<u64> {
    match taken {
        Some(highest) if first <= highest => if highest == u64::MAX { None } else { Some(highest + 1) },
        _ => Some(first),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::line_start;

    #[test]
    fn a_child_begins_above_every_version_that_it_inherits() {
        assert_eq!([None, Some(3), Some(4), Some(5), Some(9)].map(|taken| line_start(5, taken)),
            [Some(5), Some(5), Some(5), Some(6), Some(10)]);
        assert_eq!(line_start(5, Some(u64::MAX)), None);
        assert_eq!(line_start(u64::MAX, Some(u64::MAX - 1)), Some(u64::MAX));
        assert_eq!(line_start(u64::MAX - 1, Some(u64::MAX - 1)), Some(u64::MAX));
        assert_eq!(line_start(u64::MAX, Some(u64::MAX)), None);
    }
}
