//! Which pages a scan reads.
//!
//! It reads each page that shows something and may hold a match, and then each page that may supersede, erase or constrain
//! one of those. `chosen` is what a scan needs of the pages to answer as from all of them
//! (`RTDB.Read.CatalogHistory.catalog_scan_reads`). `verification/verus/dated_file` mounts this file.

#![allow(unexpected_cfgs)]

use super::reach_step::{Extent, Limits, may_limit, may_show, may_supersede};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::reach_step::{erases, meets, supersedes};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Judged<P> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<P, C> Judged<P> for C {}

/// The bounds and projection limits of a scan.
#[derive(Clone, Copy)]
pub struct ScanBounds {
    pub valid: (i64, i64),
    pub system: (i64, i64),
    pub limits: Limits,
}

/// A page paired with its temporal bounds and recency.
pub struct Dated<'a, P> {
    pub page: &'a P,
    pub extent: Extent,
    pub recency: i64,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub trait Judged<P> {
    /// The page may hold a match.
    spec fn may_match(&self, page: P) -> bool;
}

/// The page may show a version to the scan.
pub open spec fn page_shows(read: ScanBounds, extent: Extent, recency: i64) -> bool {
    meets(
        extent.valid.0 as int, extent.valid.1 as int, extent.system.0 as int, recency as int,
        read.valid.0 as int, read.valid.1 as int, read.system.0 as int, read.system.1 as int,
    )
}

/// The page may hold an erase that still applies.
pub open spec fn page_erases(read: ScanBounds, extent: Extent, recency: i64) -> bool {
    erases(extent, Some(recency), read.limits)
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

/// `chosen_of` by the scan bounds and the caller's content test.
pub open spec fn chosen<'a, 'b, P, C: Judged<P>>(
    read: ScanBounds, content: C, all: Seq<&'b Dated<'a, P>>, out: Seq<&'b Dated<'a, P>>, oldest: int, stale: bool,
) -> bool {
    chosen_of(
        all, out,
        |page: &'b Dated<'a, P>| page_shows(read, page.extent, page.recency),
        |page: &'b Dated<'a, P>| content.may_match(*page.page),
        |page: &'b Dated<'a, P>| page.extent.system.0 as int,
        |page: &'b Dated<'a, P>| page.extent.system.1 as int,
        |page: &'b Dated<'a, P>| page_erases(read, page.extent, page.recency),
        read.system.1 as int, oldest, stale,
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
        #[trigger] chosen(read, *old(content), eligible@, final(emitted)@, oldest, stale),
))]
pub fn select<'a, 'b, P, C: Content<P>>(
    read: ScanBounds, content: &mut C, eligible: &[&'b Dated<'a, P>],
    emitted: &mut Vec<&'b Dated<'a, P>>, dependent: &mut Vec<&'b Dated<'a, P>>,
) {
    let mut first_valid = i64::MAX;
    let mut first_system = i64::MAX;
    let mut k = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            k <= eligible@.len(),
            forall|other: P| #[trigger] content.may_match(other) == old(content).may_match(other),
            forall|i: int| 0 <= i < emitted@.len() ==> eligible@.contains(#[trigger] emitted@[i])
                && page_shows(read, emitted@[i].extent, emitted@[i].recency),
            forall|i: int| 0 <= i < dependent@.len() ==> eligible@.contains(#[trigger] dependent@[i]),
            forall|j: int| 0 <= j < k && page_shows(read, (#[trigger] eligible@[j]).extent, eligible@[j].recency)
                && old(content).may_match(*eligible@[j].page)
                ==> emitted@.contains(eligible@[j]) && first_system <= eligible@[j].extent.system.0,
            forall|j: int| 0 <= j < k
                && (page_shows(read, (#[trigger] eligible@[j]).extent, eligible@[j].recency)
                    || page_erases(read, eligible@[j].extent, eligible@[j].recency))
                ==> emitted@.contains(eligible@[j]) || dependent@.contains(eligible@[j]),
            emitted@.len() > 0 ==> first_system < read.system.1,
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
        let shows = may_show(page.extent.valid, page.extent.system.0, page.recency, read.valid, read.system);
        if shows && content.matches(page.page) {
            let valid = page.extent.valid.0;
            let system = page.extent.system.0;
            if valid < first_valid { first_valid = valid; }
            if system < first_system { first_system = system; }
            emitted.push(page);
        } else if page.extent.system.0 < read.system.1
            || (page.extent.valid.0 == i64::MIN && page.extent.valid.1 == i64::MAX)
        {
            dependent.push(page);
        }
        k += 1;
    }
    let count = emitted.len();
    if count == 0 {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(chosen(read, *old(content), eligible@, emitted@, i64::MAX + 1, false)); }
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
            !stale ==> forall|j: int| 0 <= j < i ==> page_shows(read, (#[trigger] dependent@[j]).extent, dependent@[j].recency)
                || read.system.1 <= dependent@[j].extent.system.0
                || !(page_erases(read, dependent@[j].extent, dependent@[j].recency) && first.1 <= dependent@[j].extent.system.1),
        decreases dependent@.len() - i,
    ))]
    while i < dependent.len() && !stale {
        let page = dependent[i];
        let shows = may_show(page.extent.valid, page.extent.system.0, page.recency, read.valid, read.system);
        let extent_of = {
            #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == Some(of.extent)))]
            |of: &Dated<'a, P>| -> Option<Extent> { Some(of.extent) }
        };
        stale = !shows && page.extent.system.0 < read.system.1
            && may_limit(page.extent, Some(page.recency), read.limits, first, emitted.as_slice(), count, extent_of);
        i += 1;
    }
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= dependent@.len(),
            count == matched.len(),
            count <= emitted@.len(),
            emitted@.take(count as int) == matched,
            first.1 < read.system.1,
            forall|j: int| 0 <= j < dependent@.len() ==> eligible@.contains(#[trigger] dependent@[j]),
            !stale ==> forall|j: int| 0 <= j < dependent@.len() ==>
                page_shows(read, (#[trigger] dependent@[j]).extent, dependent@[j].recency)
                || read.system.1 <= dependent@[j].extent.system.0
                || !(page_erases(read, dependent@[j].extent, dependent@[j].recency) && first.1 <= dependent@[j].extent.system.1),
            forall|j: int| 0 <= j < emitted@.len() ==> eligible@.contains(#[trigger] emitted@[j])
                && (!stale ==> page_shows(read, emitted@[j].extent, emitted@[j].recency)
                    || read.system.1 <= emitted@[j].extent.system.0),
            forall|page: &'b Dated<'a, P>| matched.contains(page) ==> #[trigger] emitted@.contains(page),
            forall|j: int| 0 <= j < i && page_shows(read, (#[trigger] dependent@[j]).extent, dependent@[j].recency)
                && supersedes(dependent@[j].extent.system.1 as int, first.1 as int, stale) ==> emitted@.contains(dependent@[j]),
            forall|j: int| 0 <= j < i && page_erases(read, (#[trigger] dependent@[j]).extent, dependent@[j].recency)
                && read.system.1 <= dependent@[j].extent.system.1 ==> emitted@.contains(dependent@[j]),
        decreases dependent@.len() - i,
    ))]
    while i < dependent.len() {
        let page = dependent[i];
        let shows = may_show(page.extent.valid, page.extent.system.0, page.recency, read.valid, read.system);
        let retained = if shows {
            may_supersede(page.extent.system.1, first.1, stale)
        } else if !stale && page.extent.system.0 < read.system.1 {
            false
        } else {
            let extent_of = {
                #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == Some(of.extent)))]
                |of: &Dated<'a, P>| -> Option<Extent> { Some(of.extent) }
            };
            may_limit(page.extent, Some(page.recency), read.limits, first, emitted.as_slice(), count, extent_of)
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
        assert forall|j: int| 0 <= j < eligible@.len()
            && page_shows(read, (#[trigger] eligible@[j]).extent, eligible@[j].recency)
            && (old(content).may_match(*eligible@[j].page)
                || supersedes(eligible@[j].extent.system.1 as int, first.1 as int, stale))
            implies emitted@.contains(eligible@[j]) by {
            if !matched.contains(eligible@[j]) {
                let d = choose|d: int| 0 <= d < dependent@.len() && dependent@[d] == eligible@[j];
                assert(emitted@.contains(dependent@[d]));
            }
        }
        assert forall|j: int| 0 <= j < eligible@.len()
            && page_erases(read, (#[trigger] eligible@[j]).extent, eligible@[j].recency)
            && read.system.1 <= eligible@[j].extent.system.1 implies emitted@.contains(eligible@[j]) by {
            if !matched.contains(eligible@[j]) {
                let d = choose|d: int| 0 <= d < dependent@.len() && dependent@[d] == eligible@[j];
                assert(emitted@.contains(dependent@[d]));
            }
        }
        assert(chosen(read, *old(content), eligible@, emitted@, first.1 as int, stale));
    }
}
