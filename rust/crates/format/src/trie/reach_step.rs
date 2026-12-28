#![allow(unexpected_cfgs)]

//! When a scan may leave a file or a page unread.
//!
//! With these tests the scan answers from the pages it reads as it would from all of them
//! (`RTDB.Read.FileReach.scan_reads_the_row`).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: dated_file = RTDB.Read.FileReach.CanPrune
pub open spec fn can_prune(bypass: bool, complete: bool) -> bool {
    !bypass && complete
}

/// The bounds of a page meet those of a read: its versions are valid from `valid_from` and until `valid_to`, start at
/// `system_from` or later, and none is current from `until` on. The read asks for valid times in `[lo, hi)` and system
/// times in `[since, till)`.
// lean-link: dated_file = RTDB.Read.FileReach.meets
pub open spec fn meets(
    valid_from: int, valid_to: int, system_from: int, until: int, lo: int, hi: int, since: int, till: int,
) -> bool {
    valid_from < hi && lo < valid_to && system_from < till && (lo < until || since < until)
}

/// A page is read whenever it holds a version that the read can show, whether or not that version matches a filter.
/// `closed` is the system time of the version that closed it, at the valid time `valid`.
pub proof fn a_shown_version_is_read(
    valid_from: int, valid_to: int, system_from: int, until: int, lo: int, hi: int, since: int, till: int,
    first: int, last: int, start: int, closed: int, valid: int, system: int,
)
    requires
        valid_from <= first, last <= valid_to, system_from <= start,
        (if last < closed { last } else { closed }) <= until,
        first <= valid < last, start <= system < closed,
        lo <= valid < hi, since <= system < till,
    ensures meets(valid_from, valid_to, system_from, until, lo, hi, since, till),
{
}

/// A page that shows a version but may hold no match is read when the scan is stale or when its newest version is as
/// new as the oldest of a matching page, which it may supersede.
// lean-link: dated_file = RTDB.Read.FileReach.Supersedes
pub open spec fn supersedes(newest: int, oldest_match: int, stale: bool) -> bool {
    stale || oldest_match <= newest
}

/// The bounds of a page allow a version of it to end, in valid or in system time, a version of the page `of`.
pub open spec fn ends(page: Extent, of: Extent) -> bool {
    of.system.0 <= page.system.1 && page.valid.0 < of.valid.1 && of.valid.0 < page.valid.1
}

/// A page none of whose versions is current from `until` on may erase a match. An erase covers all of valid time and never
/// ends.
pub open spec fn erases(page: Extent, until: Option<i64>, read: Limits) -> bool {
    page.valid.0 == i64::MIN && page.valid.1 == i64::MAX && (until matches Some(until) ==> read.least < until)
}

/// One of its versions may lie beside a match that starts at `first` or later.
pub open spec fn meets_first(until: Option<i64>, first: (i64, i64)) -> bool {
    until matches Some(until) ==> first.0 <= until || first.1 <= until
}

/// The page ends no version of the page `of`, by the bounds that `extent` reads there.
pub open spec fn spared<P, X: Fn(&P) -> Option<Extent>>(page: Extent, extent: X, of: &P) -> bool {
    exists|bounds: Extent| #[trigger] call_ensures(extent, (of,), Some(bounds)) && !ends(page, bounds)
}

/// A page is read whenever it holds a version that ends one of a matching page, so the times that a scan projects are those
/// of all the pages. The version starts at `start` no earlier than the match at `match_start`, both are valid at `valid`,
/// and at that valid time a third one closed it at `closed`.
pub proof fn a_version_that_ends_a_match_is_read(
    page: Extent, until: i64, of: Extent, first: (i64, i64),
    from: int, to: int, start: int, closed: int, match_from: int, match_to: int, match_start: int, valid: int,
)
    requires
        page.valid.0 <= from, to <= page.valid.1, page.system.0 <= start <= page.system.1,
        of.valid.0 <= match_from, match_to <= of.valid.1, of.system.0 <= match_start <= of.system.1,
        first.0 <= of.valid.0, first.1 <= of.system.0,
        from <= valid < to, match_from <= valid < match_to, match_start <= start <= closed,
        (if valid + 1 < closed { valid + 1 } else { closed }) <= until,
    ensures ends(page, of), meets_first(Some(until), first), first.1 <= page.system.1,
{
}

/// A page is read whenever it holds an erase of a version of a matching page.
pub proof fn an_erase_of_a_match_is_read(page: Extent, until: i64, read: Limits, first: (i64, i64), start: int, match_start: int)
    requires
        page.valid.0 <= i64::MIN, i64::MAX <= page.valid.1, start <= page.system.1,
        first.1 <= match_start <= start, until == i64::MAX, read.least < i64::MAX,
    ensures erases(page, Some(until), read), first.1 <= page.system.1,
{
}

}

/// The least start and the greatest end of a page's versions in valid time, and their least and greatest start in system
/// time.
#[derive(Clone, Copy)]
pub struct Extent {
    pub valid: (i64, i64),
    pub system: (i64, i64),
}

/// What a scan needs of a page that shows nothing.
#[derive(Clone, Copy)]
pub struct Limits {
    /// The least time that it asks for, valid or system.
    pub least: i64,
    /// It projects the times of its rows as they are stored.
    pub projects: bool,
}

/// Whether a version of a page may end one of the page `of`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends(page, of)))]
fn may_end(page: Extent, of: Extent) -> bool {
    of.system.0 <= page.system.1 && page.valid.0 < of.valid.1 && of.valid.0 < page.valid.1
}

/// Whether a version of a page may end one of the first `count` pages. One without bounds may hold anything.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= matches@.len(), forall|of: &P| #[trigger] call_requires(extent, (of,)),
    ensures !out ==> forall|i: int| 0 <= i < count ==> spared(page, extent, #[trigger] matches@[i]),
))]
fn ends_one<P, X: Fn(&P) -> Option<Extent>>(page: Extent, matches: &[&P], count: usize, extent: X) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count <= matches@.len(),
            forall|of: &P| #[trigger] call_requires(extent, (of,)),
            forall|j: int| 0 <= j < i ==> spared(page, extent, #[trigger] matches@[j]),
        decreases count - i,
    ))]
    while i < count {
        match extent(matches[i]) {
            Some(of) => {
                if may_end(page, of) { return true; }
                #[cfg(verus_keep_ghost)]
                proof! { assert(spared(page, extent, matches@[i as int])); }
            }
            None => return true,
        }
        i += 1;
    }
    false
}

/// Whether a page that shows nothing may erase a match of the first `count` pages or end one whose times the scan projects.
/// `first` is the least start of these pages, in valid and in system time. `extent` reads the bounds of a page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= matches@.len(), forall|of: &P| #[trigger] call_requires(extent, (of,)),
    ensures
        !out && first.1 <= page.system.1 ==> !erases(page, until, read),
        !out && first.1 <= page.system.1 && read.projects && meets_first(until, first) ==> forall|i: int| 0 <= i < count ==>
            spared(page, extent, #[trigger] matches@[i]),
        out ==> first.1 <= page.system.1 && (erases(page, until, read) || read.projects && meets_first(until, first)),
))]
pub fn may_limit<P, X: Fn(&P) -> Option<Extent>>(
    page: Extent, until: Option<i64>, read: Limits, first: (i64, i64), matches: &[&P], count: usize, extent: X,
) -> bool {
    if page.system.1 < first.1 { return false; }
    let (applies, beside) = match until {
        Some(until) => (read.least < until, first.0 <= until || first.1 <= until),
        None => (true, true),
    };
    if page.valid.0 == i64::MIN && page.valid.1 == i64::MAX && applies { return true; }
    if !read.projects || !beside { return false; }
    ends_one(page, matches, count, extent)
}

/// Bypassing the scan must not require inspecting any page bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !bypass ==> call_requires(complete, ()),
    ensures
        bypass ==> !out,
        !bypass ==> call_ensures(complete, (), out),
        (out == can_prune(bypass, false) && (bypass || call_ensures(complete, (), false)))
            || (out == can_prune(bypass, true) && call_ensures(complete, (), true)),
))]
pub fn prune_temporally<F: Fn() -> bool>(bypass: bool, complete: F) -> bool {
    !bypass && complete()
}

/// Whether `known` holds of every page. A page that it does not hold of has no bounds to be skipped by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|page: &P| #[trigger] call_requires(known, (page,)),
    ensures
        out ==> forall|i: int| 0 <= i < pages@.len() ==> call_ensures(known, (#[trigger] pages@[i],), true),
        !out ==> exists|i: int| 0 <= i < pages@.len() && call_ensures(known, (#[trigger] pages@[i],), false),
))]
pub fn all_known<P, K: Fn(&P) -> bool>(pages: &[&P], known: K) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= pages@.len(),
            forall|page: &P| #[trigger] call_requires(known, (page,)),
            forall|j: int| 0 <= j < i ==> call_ensures(known, (#[trigger] pages@[j],), true),
        decreases pages@.len() - i,
    ))]
    while i < pages.len() {
        if !known(pages[i]) { return false; }
        i += 1;
    }
    true
}

/// Whether a page may hold a version that a read shows. `valid` is the least start and the greatest end of its versions'
/// valid times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == meets(valid.0 as int, valid.1 as int, system_from as int, until as int,
        read_valid.0 as int, read_valid.1 as int, read_system.0 as int, read_system.1 as int),
))]
pub fn may_show(valid: (i64, i64), system_from: i64, until: i64, read_valid: (i64, i64), read_system: (i64, i64)) -> bool {
    valid.0 < read_valid.1 && read_valid.0 < valid.1 && system_from < read_system.1
        && (read_valid.0 < until || read_system.0 < until)
}

/// Whether a page that may hold a shown version, but no match, must be read. It must where it holds a version as new as
/// the oldest of a matching page, which it may supersede. It also must where the scan reads a page that shows nothing
/// (`stale`): that page's matches are all superseded, by versions of any age.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == supersedes(newest as int, oldest_match as int, stale)))]
pub fn may_supersede(newest: i64, oldest_match: i64, stale: bool) -> bool {
    stale || oldest_match <= newest
}

#[cfg(test)]
mod tests {
    use super::{Extent, Limits, all_known, may_limit};

    const MATCH: Extent = Extent { valid: (10, 20), system: (5, 7) };
    const READ: Limits = Limits { least: 3, projects: true };

    fn limits(page: Extent, until: Option<i64>, read: Limits, of: Option<Extent>) -> bool {
        may_limit(page, until, read, (10, 5), &[&of], 1, |of: &Option<Extent>| *of)
    }

    #[test]
    fn a_page_limits_a_match_that_one_of_its_versions_may_end() {
        let page = Extent { valid: (19, 30), system: (0, 5) };
        assert!(limits(page, Some(10), READ, Some(MATCH)));
        assert!(limits(page, None, READ, Some(MATCH)));
        assert!(limits(Extent { valid: (0, 11), ..page }, Some(5), READ, Some(MATCH)));
        assert!(limits(Extent { valid: (90, 99), ..page }, Some(10), READ, None), "a page without bounds");
        for (page, until, read) in [
            (Extent { system: (0, 4), ..page }, Some(10), READ),
            (Extent { valid: (20, 30), ..page }, Some(10), READ),
            (Extent { valid: (0, 10), ..page }, Some(10), READ),
            (page, Some(4), READ),
            (page, Some(10), Limits { projects: false, ..READ }),
        ] {
            assert!(!limits(page, until, read, Some(MATCH)));
        }
    }

    #[test]
    fn a_page_with_an_erase_limits_every_older_match() {
        let page = Extent { valid: (i64::MIN, i64::MAX), system: (5, 5) };
        let read = Limits { least: 3, projects: false };
        assert!(limits(page, Some(i64::MAX), read, Some(MATCH)));
        assert!(limits(page, None, read, Some(MATCH)));
        assert!(!limits(page, Some(3), read, Some(MATCH)));
        assert!(!limits(Extent { system: (0, 4), ..page }, Some(i64::MAX), read, Some(MATCH)));
        assert!(!limits(Extent { valid: (i64::MIN, 90), ..page }, Some(i64::MAX), read, Some(MATCH)));
    }

    #[test]
    fn bypass_never_inspects_the_bounds() {
        assert!(!super::prune_temporally(true, || panic!("unexpected bounds check")));
        assert!(!super::prune_temporally(false, || false));
        assert!(super::prune_temporally(false, || true));
    }

    #[test]
    fn one_page_without_bounds_is_told() {
        assert!(all_known(&[], |page: &Option<u8>| page.is_some()));
        assert!(all_known(&[&Some(1), &Some(2)], |page| page.is_some()));
        assert!(!all_known(&[&Some(1), &None], |page| page.is_some()));
    }
}
