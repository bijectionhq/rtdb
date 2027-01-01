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
/// after, and none past the cap of the restore or fork over the file. A fork at a valid time shows of these only what starts
/// at `until` or before it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Shown {
    pub(crate) from: u64,
    pub(crate) to: u64,
    pub(crate) until: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Shown {
    pub(crate) open spec fn shows(self, version: u64, starts: i64) -> bool {
        self.from <= version && version <= self.to && starts <= self.until
    }
}

/// Some root was asked, and none shows what `version` says from the valid time `starts` on.
pub(crate) open spec fn unseen(roots: Seq<Shown>, version: u64, starts: i64) -> bool {
    roots.len() > 0 && forall|i: int| 0 <= i < roots.len() ==> !(#[trigger] roots[i]).shows(version, starts)
}

}

/// Only views other than the inline first view enter the additional membership index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (first != view)))]
pub(super) fn additional_view(first: Shown, view: Shown) -> bool {
    first.from != view.from || first.to != view.to || first.until != view.until
}

/// A section without a generation can name any version, including zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= oldest,
        generation is None ==> out == 0,
        generation matches Some(at) ==> out == (if at < oldest { at } else { oldest }),
))]
pub(super) fn oldest_generation(oldest: u64, generation: Option<u64>) -> u64 {
    match generation {
        None => 0,
        Some(at) => if at < oldest { at } else { oldest },
    }
}

/// Each root contributes its own cap, including a root retained across a restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if newest < cap { cap } else { newest }),
))]
pub(super) fn newest_cap(newest: u64, cap: u64) -> u64 {
    if cap > newest { cap } else { newest }
}

/// Either a version found in a file or a version hidden from every retained root can require a retraction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (files == 0 && roots == 0),
))]
pub(super) fn search_needed(files: usize, roots: usize) -> bool {
    files > 0 || roots > 0
}

/// Whether no root of `roots` shows an entry of `version` whose valid slice begins at `starts`. Without a root nothing is
/// known, and the entry stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unseen(roots@, version, starts)))]
pub(crate) fn hidden(roots: &[Shown], version: u64, starts: i64) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= roots@.len(),
            forall|i: int| 0 <= i < next ==> !(#[trigger] roots@[i]).shows(version, starts),
        decreases roots@.len() - next,
    ))]
    while next < roots.len() {
        let root = roots[next];
        if root.from <= version && version <= root.to && starts <= root.until { return false; }
        next += 1;
    }
    next > 0
}

/// Whether the sections of a file can name a version that no root shows, where each one lies between `oldest` and `newest`.
/// Only such a file is opened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|version: u64, starts: i64| oldest <= version && version <= newest && #[trigger] unseen(roots@, version, starts) ==> out,
))]
pub(crate) fn may_hide(roots: &[Shown], oldest: u64, newest: u64) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= roots@.len(),
        decreases roots@.len() - next,
    ))]
    while next < roots.len() {
        let root = roots[next];
        if root.from <= oldest && newest <= root.to && root.until == i64::MAX {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|version: u64, starts: i64| oldest <= version && version <= newest
                    implies !#[trigger] unseen(roots@, version, starts) by {
                    assert(roots@[next as int].shows(version, starts));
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

    const WHOLE: Shown = Shown { from: 0, to: u64::MAX, until: i64::MAX };
    const RESTORED: Shown = Shown { to: 5, ..WHOLE };
    const DROPPED: Shown = Shown { from: 9, ..WHOLE };
    const AT_VALID_TIME: Shown = Shown { until: 100, ..WHOLE };

    #[test]
    fn a_missing_generation_and_an_older_restore_cannot_narrow_the_search() {
        let oldest = [Some(9), None, Some(12)].into_iter().fold(u64::MAX, oldest_generation);
        let newest = [7, 5].into_iter().fold(0, newest_cap);
        assert_eq!((oldest, newest), (0, 7));
        assert!(may_hide(&[RESTORED], oldest, newest));
        assert!(search_needed(0, 1));
        assert!(search_needed(1, 0));
        assert!(!search_needed(0, 0));
    }

    #[test]
    fn an_entry_goes_only_once_no_retained_root_shows_its_version() {
        assert!(hidden(&[RESTORED], 7, 0) && hidden(&[DROPPED], 7, 0));
        assert!(hidden(&[RESTORED, DROPPED], 7, 0), "each root hides it for a reason of its own");
        assert!(!hidden(&[RESTORED, WHOLE], 7, 0), "an older root or a fork still shows it");
        assert!(!hidden(&[RESTORED], 5, 0) && !hidden(&[DROPPED], 9, 0));
        assert!(!hidden(&[], 7, 0), "nothing was asked");
    }

    #[test]
    fn a_fork_at_a_valid_time_shows_no_entry_that_starts_after_it() {
        assert!(hidden(&[AT_VALID_TIME], 7, 101) && !hidden(&[AT_VALID_TIME], 7, 100));
        assert!(!hidden(&[AT_VALID_TIME, WHOLE], 7, 101), "the parent still shows it");
        assert!(!hidden(&[AT_VALID_TIME], 7, i64::MIN), "an entry without a slice says nothing of its valid time");
    }

    #[test]
    fn a_file_is_opened_only_where_every_root_hides_a_version_that_it_can_name() {
        assert!(may_hide(&[RESTORED], 0, 7) && may_hide(&[DROPPED], 3, 7) && may_hide(&[RESTORED, DROPPED], 3, 7));
        assert!(may_hide(&[AT_VALID_TIME], 0, 7));
        assert!(!may_hide(&[RESTORED], 0, 5) && !may_hide(&[DROPPED], 9, 12));
        assert!(!may_hide(&[RESTORED, WHOLE], 0, 7) && !may_hide(&[AT_VALID_TIME, WHOLE], 0, 7) && !may_hide(&[], 0, 7));
    }
}
