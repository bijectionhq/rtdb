//! Which pages a scan reads.
//!
//! It reads each page that shows something and may hold a match, and then each page that may supersede, erase or constrain
//! one of those. `chosen` is what a scan needs of the pages to answer as from all of them
//! (`RTDB.Read.CatalogHistory.catalog_scan_reads`). `verification/verus/dated_file` mounts this file.

#![allow(unexpected_cfgs)]

use super::reach_step::may_supersede;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::reach_step::supersedes;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Recorded<P> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<P, T> Recorded<P> for T {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Judged<P> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<P, C> Judged<P> for C {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// What a page records, and the scan's times.
pub trait Recorded<P> {
    /// The page may show a version to the scan.
    spec fn shows(&self, page: P) -> bool;
    /// The least start of the page's versions, in system time.
    spec fn starts(&self, page: P) -> i64;
    /// Their greatest start.
    spec fn newest(&self, page: P) -> i64;
    /// The page may hold an erase that still applies.
    spec fn erases(&self, page: P) -> bool;
    /// The scan asks for system times before this one.
    spec fn till(&self) -> i64;
    spec fn limits(&self, page: P, first: (i64, i64), matches: Seq<&P>) -> bool;
}

pub trait Judged<P> {
    /// The page may hold a match.
    spec fn may_match(&self, page: P) -> bool;
}

/// What a scan that reads `out` of the pages `all` relies on. `oldest` is no later than the start of any matching page.
/// Unless the scan is stale, it reads no page that shows nothing and starts before the end of its times.
// lean-link: dated_file = RTDB.Read.CatalogHistory.Chosen
pub open spec fn chosen_of<P>(
    all: Seq<P>, out: Seq<P>, shows: spec_fn(P) -> bool, may_match: spec_fn(P) -> bool, starts: spec_fn(P) -> int,
    newest: spec_fn(P) -> int, erases: spec_fn(P) -> bool, till: int, oldest: int, stale: bool,
) -> bool {
    &&& forall|i: int| 0 <= i < out.len() ==> all.contains(#[trigger] out[i])
    &&& forall|i: int| 0 <= i < all.len() && shows(#[trigger] all[i]) && may_match(all[i]) ==> oldest <= starts(all[i])
    &&& forall|i: int| 0 <= i < all.len() && shows(#[trigger] all[i])
            && (may_match(all[i]) || supersedes(newest(all[i]), oldest, stale)) ==> out.contains(all[i])
    &&& !stale ==> forall|i: int| 0 <= i < out.len() ==> shows(#[trigger] out[i]) || till <= starts(out[i])
    &&& out.len() > 0 ==> forall|i: int| 0 <= i < all.len() && erases(#[trigger] all[i]) && till <= newest(all[i])
            ==> out.contains(all[i])
}

/// `chosen_of` by the tests of `pages` and `content`.
pub open spec fn chosen<P, T: Recorded<P>, C: Judged<P>>(
    pages: T, content: C, all: Seq<&P>, out: Seq<&P>, oldest: int, stale: bool,
) -> bool {
    chosen_of(
        all, out, |page: &P| pages.shows(*page), |page: &P| content.may_match(*page),
        |page: &P| pages.starts(*page) as int, |page: &P| pages.newest(*page) as int,
        |page: &P| pages.erases(*page), pages.till() as int, oldest, stale,
    )
}

proof fn pushed<A>(s: Seq<A>, x: A)
    ensures
        s.push(x).contains(x),
        forall|y: A| s.contains(y) ==> #[trigger] s.push(x).contains(y),
{
    assert(s.push(x)[s.len() as int] == x);
    assert forall|y: A| s.contains(y) implies #[trigger] s.push(x).contains(y) by {
        let i = choose|i: int| 0 <= i < s.len() && s[i] == y;
        assert(s.push(x)[i] == y);
    }
}

}

/// The tests of one page.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait PageTests<P>: Recorded<P> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == self.shows(*page),
        out ==> self.starts(*page) < self.till(),
    ))]
    fn may_show(&self, page: &P) -> bool;

    /// The least start of the page's versions in valid time and in system time, and the greatest in system time.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.1 == self.starts(*page), out.2 == self.newest(*page),
    ))]
    fn bounds(&self, page: &P) -> (i64, i64, i64);

    /// Whether a page that is no match may matter to one.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures self.shows(*page) || self.erases(*page) ==> out))]
    fn may_matter(&self, page: &P) -> bool;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (self.starts(*page) < self.till())))]
    fn starts_in_time(&self, page: &P) -> bool;

    /// Whether a page that shows nothing may erase one of the first `count` pages' matches or constrain its times. `first`
    /// is the least start of those pages, in valid time and in system time.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires count <= pages@.len(),
        ensures
            out == self.limits(*page, first, pages@.take(count as int)),
            self.erases(*page) && first.1 <= self.newest(*page) ==> out,
    ))]
    fn may_limit(&self, page: &P, first: (i64, i64), pages: &[&P], count: usize) -> bool;
}

/// The caller's test of a page's content.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Content<P>: Judged<P> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == old(self).may_match(*page),
        forall|other: P| #[trigger] final(self).may_match(other) == old(self).may_match(other),
    ))]
    fn matches(&mut self, page: &P) -> bool;
}

/// Puts the pages that a scan reads in `emitted`: the matches, and then the pages that matter to them. Both keep the order of
/// `eligible`. `dependent` is a worklist. `content` is asked once, in order, of each page that shows something.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires old(emitted)@.len() == 0, old(dependent)@.len() == 0,
    ensures exists|oldest: int, stale: bool|
        #[trigger] chosen(*pages, *old(content), eligible@, final(emitted)@, oldest, stale),
))]
pub fn select<'a, P, T: PageTests<P>, C: Content<P>>(
    pages: &T, content: &mut C, eligible: &[&'a P], emitted: &mut Vec<&'a P>, dependent: &mut Vec<&'a P>,
) {
    let mut first_valid = i64::MAX;
    let mut first_system = i64::MAX;
    let mut k = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            k <= eligible@.len(),
            forall|other: P| #[trigger] content.may_match(other) == old(content).may_match(other),
            forall|i: int| 0 <= i < emitted@.len() ==> eligible@.contains(#[trigger] emitted@[i]) && pages.shows(*emitted@[i]),
            forall|i: int| 0 <= i < dependent@.len() ==> eligible@.contains(#[trigger] dependent@[i]),
            forall|j: int| 0 <= j < k && pages.shows(*#[trigger] eligible@[j]) && old(content).may_match(*eligible@[j])
                ==> emitted@.contains(eligible@[j]) && first_system <= pages.starts(*eligible@[j]),
            forall|j: int| 0 <= j < k && (pages.shows(*#[trigger] eligible@[j]) || pages.erases(*eligible@[j]))
                ==> emitted@.contains(eligible@[j]) || dependent@.contains(eligible@[j]),
            emitted@.len() > 0 ==> first_system < pages.till(),
        decreases eligible@.len() - k,
    ))]
    while k < eligible.len() {
        let page = eligible[k];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(eligible@.contains(eligible@[k as int]));
            pushed(emitted@, page);
            pushed(dependent@, page);
        }
        if pages.may_show(page) && content.matches(page) {
            let (valid, system, _) = pages.bounds(page);
            if valid < first_valid { first_valid = valid; }
            if system < first_system { first_system = system; }
            emitted.push(page);
        } else if pages.may_matter(page) {
            dependent.push(page);
        }
        k += 1;
    }
    let count = emitted.len();
    if count == 0 {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(chosen(*pages, *old(content), eligible@, emitted@, i64::MAX + 1, false)); }
        return;
    }
    let first = (first_valid, first_system);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost matched = emitted@; }
    let mut stale = false;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= dependent@.len(),
            emitted@ == matched,
            count == matched.len(),
            !stale ==> forall|j: int| 0 <= j < i ==> pages.shows(*#[trigger] dependent@[j])
                || pages.till() <= pages.starts(*dependent@[j]) || !pages.limits(*dependent@[j], first, matched),
        decreases dependent@.len() - i,
    ))]
    while i < dependent.len() && !stale {
        let page = dependent[i];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(emitted@.take(count as int) =~= matched); }
        stale = !pages.may_show(page) && pages.starts_in_time(page)
            && pages.may_limit(page, first, emitted.as_slice(), count);
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(emitted@.take(count as int) =~= matched); }
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= dependent@.len(),
            count == matched.len(),
            count <= emitted@.len(),
            emitted@.take(count as int) == matched,
            first.1 < pages.till(),
            forall|j: int| 0 <= j < dependent@.len() ==> eligible@.contains(#[trigger] dependent@[j]),
            !stale ==> forall|j: int| 0 <= j < dependent@.len() ==> pages.shows(*#[trigger] dependent@[j])
                || pages.till() <= pages.starts(*dependent@[j]) || !pages.limits(*dependent@[j], first, matched),
            forall|j: int| 0 <= j < emitted@.len() ==> eligible@.contains(#[trigger] emitted@[j])
                && (!stale ==> pages.shows(*emitted@[j]) || pages.till() <= pages.starts(*emitted@[j])),
            forall|page: &P| matched.contains(page) ==> #[trigger] emitted@.contains(page),
            forall|j: int| 0 <= j < i && pages.shows(*#[trigger] dependent@[j])
                && supersedes(pages.newest(*dependent@[j]) as int, first.1 as int, stale) ==> emitted@.contains(dependent@[j]),
            forall|j: int| 0 <= j < i && pages.erases(*#[trigger] dependent@[j])
                && pages.till() <= pages.newest(*dependent@[j]) ==> emitted@.contains(dependent@[j]),
        decreases dependent@.len() - i,
    ))]
    while i < dependent.len() {
        let page = dependent[i];
        let retained = if pages.may_show(page) {
            may_supersede(pages.bounds(page).2, first.1, stale)
        } else {
            pages.may_limit(page, first, emitted.as_slice(), count)
        };
        if retained {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                pushed(emitted@, page);
                assert(emitted@.push(page).take(count as int) =~= emitted@.take(count as int));
            }
            emitted.push(page);
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|j: int| 0 <= j < eligible@.len() && pages.shows(*#[trigger] eligible@[j])
            && (old(content).may_match(*eligible@[j]) || supersedes(pages.newest(*eligible@[j]) as int, first.1 as int, stale))
            implies emitted@.contains(eligible@[j]) by {
            if !matched.contains(eligible@[j]) {
                let d = choose|d: int| 0 <= d < dependent@.len() && dependent@[d] == eligible@[j];
                assert(emitted@.contains(dependent@[d]));
            }
        }
        assert forall|j: int| 0 <= j < eligible@.len() && pages.erases(*#[trigger] eligible@[j])
            && pages.till() <= pages.newest(*eligible@[j]) implies emitted@.contains(eligible@[j]) by {
            if !matched.contains(eligible@[j]) {
                let d = choose|d: int| 0 <= d < dependent@.len() && dependent@[d] == eligible@[j];
                assert(emitted@.contains(dependent@[d]));
            }
        }
        assert(chosen(*pages, *old(content), eligible@, emitted@, first.1 as int, stale));
    }
}
