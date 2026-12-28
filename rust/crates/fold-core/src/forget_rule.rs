//! Which lifetimes of taken files a table's catalog may forget.
//!
//! A publication that takes a file leaves its lifetime behind. A start reads the log again from the version that its root
//! covers, and knows a publication that the root's pages hold already by the lifetimes of its inputs. So only what ended at
//! or below the newest published root may go: no start reads the record that ended it again. A later horizon merge asks
//! which files were live at its base, and [`forgotten_through`] is what it is refused by
//! ([`crate::publish::judge_files`]). `verification/verus/publication_rule` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The lifetime ended at or below what the newest published root covers.
pub open spec fn may_go(removed: Option<Version>, covered: Version) -> bool {
    removed is Some && (removed->0).0 <= covered.0
}

} // verus!

/// The places in `removed` of the lifetimes that may go, in order and at most `most` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() <= most,
    forall|k: int| 0 <= k < out@.len() ==> (#[trigger] out@[k]) < removed@.len() && may_go(removed@[out@[k] as int], covered),
    forall|k: int, l: int| 0 <= k < l < out@.len() ==> #[trigger] out@[k] < #[trigger] out@[l],
    out@.len() < most ==> forall|i: int| 0 <= i < removed@.len() && may_go(#[trigger] removed@[i], covered)
        ==> exists|k: int| 0 <= k < out@.len() && #[trigger] out@[k] == i,
))]
pub fn ended_lives(removed: &[Option<Version>], covered: Version, most: usize) -> Vec<usize> {
    let mut out: Vec<usize> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= removed@.len(), out@.len() <= most,
            forall|k: int| 0 <= k < out@.len() ==> (#[trigger] out@[k]) < at && may_go(removed@[out@[k] as int], covered),
            forall|k: int, l: int| 0 <= k < l < out@.len() ==> #[trigger] out@[k] < #[trigger] out@[l],
            forall|i: int| 0 <= i < at && may_go(#[trigger] removed@[i], covered)
                ==> exists|k: int| 0 <= k < out@.len() && #[trigger] out@[k] == i,
        decreases removed@.len() - at,
    ))]
    while at < removed.len() && out.len() < most {
        let goes = match &removed[at] { Some(ended) => ended.0 <= covered.0, None => false };
        if goes {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = out@; }
            out.push(at);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(out@[before.len() as int] == at);
                assert forall|i: int| 0 <= i < at + 1 && may_go(#[trigger] removed@[i], covered)
                    implies exists|k: int| 0 <= k < out@.len() && #[trigger] out@[k] == i by {
                    if i < at {
                        let k = choose|k: int| 0 <= k < before.len() && #[trigger] before[k] == i;
                        assert(out@[k] == i);
                    }
                }
            }
        }
        at += 1;
    }
    out
}

/// The highest version at which a lifetime that the catalog forgot had ended, once those that ended at `removed` go too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    before.0 <= out.0,
    forall|i: int| 0 <= i < removed@.len() ==> (#[trigger] removed@[i]).0 <= out.0,
    out == before || exists|i: int| 0 <= i < removed@.len() && #[trigger] removed@[i] == out,
))]
pub fn forgotten_through(before: Version, removed: &[Version]) -> Version {
    let mut out = before;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= removed@.len(), before.0 <= out.0,
            forall|i: int| 0 <= i < at ==> (#[trigger] removed@[i]).0 <= out.0,
            out == before || exists|i: int| 0 <= i < at && #[trigger] removed@[i] == out,
        decreases removed@.len() - at,
    ))]
    while at < removed.len() {
        let ended = removed[at];
        if ended.0 > out.0 { out = ended; }
        at += 1;
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_lifetime_goes_once_a_published_root_covers_its_end() {
        let lives = [Some(Version(3)), None, Some(Version(7)), Some(Version(8)), Some(Version(2))];
        assert_eq!(ended_lives(&lives, Version(7), 9), [0, 2, 4]);
        assert_eq!(ended_lives(&lives, Version(7), 2), [0, 2]);
        assert!(ended_lives(&lives, Version(1), 9).is_empty());
        assert_eq!(forgotten_through(Version(4), &[Version(3), Version(7)]), Version(7));
        assert_eq!(forgotten_through(Version(9), &[Version(3), Version(7)]), Version(9));
    }
}
