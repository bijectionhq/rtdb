//! When no retained root shows the version that an index entry names.
//!
//! The retraction of a version often lies beside another file than its row. A restore that undoes the version, or a drop of
//! its table, lets a merge leave the row out while the retraction stays, and no unit finds the retraction any more. Its key
//! is content of the row. An erase by unit takes every entry that no retained root shows, whatever its unit was: no read
//! misses one. A root that shows the version still stores its row, so there the row says whose it is.
//!
//! `verification/verus/unseen_entry` mounts this file. The caller finds what each root shows, and names every root of every
//! database that the erase reaches.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The versions that one retained root shows of a file: none before the last drop of the table that every read comes
/// after, and none past the cap of the restore or fork over the file.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct Shown {
    pub(crate) from: u64,
    pub(crate) to: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Shown {
    pub(crate) open spec fn shows(self, version: u64) -> bool { self.from <= version && version <= self.to }
}

/// Some root was asked, and none shows `version`.
pub(crate) open spec fn unseen(roots: Seq<Shown>, version: u64) -> bool {
    roots.len() > 0 && forall|i: int| 0 <= i < roots.len() ==> !(#[trigger] roots[i]).shows(version)
}

}

/// Whether no root of `roots` shows `version`. Without a root nothing is known, and the entry stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unseen(roots@, version)))]
pub(crate) fn hidden(roots: &[Shown], version: u64) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= roots@.len(),
            forall|i: int| 0 <= i < next ==> !(#[trigger] roots@[i]).shows(version),
        decreases roots@.len() - next,
    ))]
    while next < roots.len() {
        let root = roots[next];
        if root.from <= version && version <= root.to { return false; }
        next += 1;
    }
    next > 0
}

/// Whether the sections of a file can name a version that no root shows, where each one lies between `oldest` and `newest`.
/// Only such a file is opened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|version: u64| oldest <= version && version <= newest && #[trigger] unseen(roots@, version) ==> out,
))]
pub(crate) fn may_hide(roots: &[Shown], oldest: u64, newest: u64) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= roots@.len(),
        decreases roots@.len() - next,
    ))]
    while next < roots.len() {
        let root = roots[next];
        if root.from <= oldest && newest <= root.to {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|version: u64| oldest <= version && version <= newest implies !#[trigger] unseen(roots@, version) by {
                    assert(roots@[next as int].shows(version));
                }
            }
            return false;
        }
        next += 1;
    }
    next > 0
}

#[cfg(test)]
mod tests {
    use super::*;

    const WHOLE: Shown = Shown { from: 0, to: u64::MAX };
    const RESTORED: Shown = Shown { from: 0, to: 5 };
    const DROPPED: Shown = Shown { from: 9, to: u64::MAX };

    #[test]
    fn an_entry_goes_only_once_no_retained_root_shows_its_version() {
        assert!(hidden(&[RESTORED], 7) && hidden(&[DROPPED], 7));
        assert!(hidden(&[RESTORED, DROPPED], 7), "each root hides it for a reason of its own");
        assert!(!hidden(&[RESTORED, WHOLE], 7), "an older root or a fork still shows it");
        assert!(!hidden(&[RESTORED], 5) && !hidden(&[DROPPED], 9));
        assert!(!hidden(&[], 7), "nothing was asked");
    }

    #[test]
    fn a_file_is_opened_only_where_every_root_hides_a_version_that_it_can_name() {
        assert!(may_hide(&[RESTORED], 0, 7) && may_hide(&[DROPPED], 3, 7) && may_hide(&[RESTORED, DROPPED], 3, 7));
        assert!(!may_hide(&[RESTORED], 0, 5) && !may_hide(&[DROPPED], 9, 12));
        assert!(!may_hide(&[RESTORED, WHOLE], 0, 7) && !may_hide(&[], 0, 7));
    }
}
