//! Whether a database that joined an erase's scope during a pass was born holding nothing the erase covers.
//!
//! The pass did not walk it, so its birth root has to answer. What the pass proved of the database that owned that root
//! answers for two kinds of root: those it saw retained and resolved, and every root published after the newest one it
//! walked, since the history had resolved the erase by then. Any other root may have been released before the walk with
//! its rows still in it.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a birth root at position `at` holds nothing the erase covers. `walked` tells that a pass proved something of
/// the root's owner, `newest` is the position of the owner's newest root at that walk, absent where it had published
/// none, and `held` tells that this very root was among those the walk proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (walked && (held || match newest { None => true, Some(newest) => newest < at })),
))]
pub(super) fn starts_clean(walked: bool, newest: Option<u64>, held: bool, at: u64) -> bool {
    if !walked { return false; }
    if held { return true; }
    match newest {
        None => true,
        Some(newest) => newest < at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_proven_or_later_root_starts_clean() {
        assert!(!starts_clean(false, None, true, 9), "nothing is proved of a database no pass walked");
        assert!(starts_clean(true, Some(7), false, 8));
        assert!(starts_clean(true, Some(7), true, 3));
        assert!(!starts_clean(true, Some(7), false, 7), "another root at the same position can be the one it replaced");
        assert!(!starts_clean(true, Some(7), false, 3), "a root released before the walk was never read");
        assert!(starts_clean(true, None, false, 1), "it had published nothing, so every root of its own is later");
    }
}
