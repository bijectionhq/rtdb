use vstd::prelude::*;

use crate::change_step::{live_proof, owner_proves, page_fits, FeedTerms, OwnerClaim, PageClaim};
use crate::delivery::{moves_on, within_limits};

verus! {

/// Only bare genesis and an exclusive certificate of this position can skip the other validators.
fn direct_evidence(through: u64, owner: bool, certificate: Option<u64>, inherited: bool, sealed: bool, framed: bool) {
    let route = crate::change_step::page_proof(through, owner, certificate, inherited, sealed, framed);
    assert((route is Genesis || route is Certificate) ==> (!owner && !inherited && !framed && !sealed));
    assert((route is Genesis || route is Certificate) ==> (certificate == Some(through) || (certificate is None && through == 0)));
}

/// A matching certificate suffices at both inclusive limits of an evidence feed.
fn accepts_certified_boundary(page: PageClaim)
    requires page.certificate == Some(page.through),
{
    let feed = FeedTerms { after: page.through, end: Some(page.through), groups: page.groups, evidence: true };
    let accepted = page_fits(feed, page);
    assert(accepted);
}

/// A page that claims the end of the feed and proves it by nothing is not delivered.
pub(crate) fn no_end_is_claimed_without_a_proof(feed: FeedTerms, page: PageClaim)
    requires feed.end == Some(page.through), page.certificate is None, page.owner is None, !page.inherited, !page.exact,
{
    let out = page_fits(feed, page);
    assert(!out);
}

/// Evidence that the reader did not ask for never reaches it unseen.
pub(crate) fn no_evidence_comes_unasked(feed: FeedTerms, page: PageClaim)
    requires !feed.evidence, page.certificate is Some,
{
    let out = page_fits(feed, page);
    assert(!out);
}

/// A time of an owner that no witness bears out proves nothing.
pub(crate) fn no_owner_time_goes_unwitnessed(claim: OwnerClaim, through: u64, end: Option<u64>)
    requires claim.timed, !claim.witnessed,
{
    let out = owner_proves(Some(claim), through, end);
    assert(!out);
}

/// A page that begins at a whole commit and ends there again takes nobody on.
pub(crate) fn no_page_stands_still(after: u64, same_event: bool) {
    let out = moves_on(after, after, false, same_event);
    assert(!out);
    let route = live_proof(true, true, false, out);
    assert(route is Refuse);
}

/// Resuming within a commit requires moving to a different delivery or finishing the commit.
pub(crate) fn owner_resume(after: u64, same_event: bool, inherited: bool) {
    let advances = moves_on(after, after, true, same_event);
    let route = live_proof(true, true, inherited, advances);
    assert(route is Owner <==> !same_event && !inherited);
}

/// Only an indivisible delivery gets the byte exception, and it still spends an event slot.
pub(crate) fn oversized_page(count: usize, most: usize, bytes: usize, target: usize)
    requires bytes > target,
{
    let accepted = within_limits(count, most, bytes, target);
    assert(accepted <==> count == 1 && most > 0);
}

}
