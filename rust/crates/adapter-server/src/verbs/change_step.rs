//! Which page of a change feed answers the feed that was opened. Verus area `change_page_fit`.
//!
//! The port that reads the history makes the page. The verb holds what the feed asked for, and a page that begins elsewhere,
//! passes the end, or claims an end that it does not prove is an error of this server. It is never delivered.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a page claims, beside its rows.
#[derive(Clone, Copy)]
pub(super) struct PageClaim {
    pub(super) through: u64,
    /// The position of the certificate that it carries.
    pub(super) certificate: Option<u64>,
    /// The position through which an owner says that it is complete.
    pub(super) owner: Option<u64>,
    pub(super) inherited: bool,
    pub(super) framed: bool,
    pub(super) sealed: bool,
    /// Its seal is the Exact one of a cut.
    pub(super) exact: bool,
    pub(super) groups: usize,
}

/// What the feed was opened with.
#[derive(Clone, Copy)]
pub(super) struct FeedTerms {
    pub(super) after: u64,
    pub(super) end: Option<u64>,
    /// The most groups of a page. 0 sets no limit.
    pub(super) groups: usize,
    pub(super) evidence: bool,
}

/// Whether the page proves that it is complete at `through`: by a certificate or an owner's claim of that very position, by
/// what it inherited, or by the frame and the Exact seal of the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (page.certificate == Some(page.through) || page.owner == Some(page.through) || page.inherited
        || (page.certificate is None && page.framed && page.sealed && page.exact)),
))]
pub(super) fn proves_its_end(page: PageClaim) -> bool {
    let certified = match page.certificate { Some(at) => at == page.through, None => page.framed && page.sealed && page.exact };
    let owned = match page.owner { Some(at) => at == page.through, None => false };
    certified || owned || page.inherited
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (feed.after <= page.through
        && (feed.end is Some ==> page.through <= feed.end->0)
        && (feed.end == Some(page.through) ==> page.certificate == Some(page.through)
            || page.owner == Some(page.through) || page.inherited
            || (page.certificate is None && page.framed && page.sealed && page.exact))
        && (feed.groups == 0 || page.groups <= feed.groups)
        && (feed.evidence || (!page.sealed && page.certificate is None && !page.framed && !page.inherited))),
))]
pub(super) fn page_fits(feed: FeedTerms, page: PageClaim) -> bool {
    if page.through < feed.after { return false; }
    if let Some(end) = feed.end {
        if page.through > end { return false; }
        if page.through == end && !proves_its_end(page) { return false; }
    }
    if feed.groups != 0 && page.groups > feed.groups { return false; }
    feed.evidence || !(page.sealed || page.certificate.is_some() || page.framed || page.inherited)
}

/// What an owner says of the changes that it holds.
#[derive(Clone, Copy)]
pub(super) struct OwnerClaim {
    pub(super) version: u64,
    pub(super) certificate: Option<u64>,
    pub(super) timed: bool,
    pub(super) witnessed: bool,
}

/// Whether the owner proves a page that ends at `through`: it is complete there, no further than the end of the feed, by a
/// certificate of its own position, and a time comes with the witness of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (claim is Some && claim->0.version >= through && (end is Some ==> claim->0.version <= end->0)
        && claim->0.certificate == Some(claim->0.version) && claim->0.timed == claim->0.witnessed),
))]
pub(super) fn owner_proves(claim: Option<OwnerClaim>, through: u64, end: Option<u64>) -> bool {
    let Some(claim) = claim else { return false; };
    let within = match end { Some(end) => claim.version <= end, None => true };
    let certified = match claim.certificate { Some(at) => at == claim.version, None => false };
    claim.version >= through && within && certified && claim.timed == claim.witnessed
}

/// Whether a page takes its reader on. One that ends at the position where it began does so only by an event within it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through != after || (began_within && !same_event))))]
pub(super) fn moves_on(after: u64, through: u64, began_within: bool, same_event: bool) -> bool {
    through != after || (began_within && !same_event)
}

/// Whether a page is within the limits of its reader. One delivery is told whatever its size, since no smaller page has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (deliveries <= most && (deliveries == 1 || bytes <= most_bytes)),
))]
pub(super) fn within_limits(deliveries: usize, most: usize, bytes: usize, most_bytes: usize) -> bool {
    deliveries <= most && (deliveries == 1 || bytes <= most_bytes)
}

/// The remaining validation for a sealed page outside an owner-scoped feed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageProof {
    Genesis,
    Certificate,
    CheckInheritance,
    CheckSeal,
    Refuse,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Genesis <==> !owner && certificate is None && !inherited && through == 0 && !sealed && !framed,
        out is Certificate <==> !owner && certificate == Some(through) && !inherited && !sealed && !framed,
        out is CheckInheritance <==> !owner && certificate is None && inherited,
        out is CheckSeal <==> !owner && certificate is None && !inherited && through > 0,
        out is Refuse <==> owner || (certificate is Some && (certificate != Some(through) || inherited || sealed || framed))
            || (certificate is None && !inherited && through == 0 && (sealed || framed)),
))]
pub(super) fn page_proof(
    through: u64, owner: bool, certificate: Option<u64>, inherited: bool, sealed: bool, framed: bool,
) -> PageProof {
    if owner {
        return PageProof::Refuse;
    }
    if let Some(version) = certificate {
        return if version == through && !inherited && !sealed && !framed {
            PageProof::Certificate
        } else {
            PageProof::Refuse
        };
    }
    if inherited {
        PageProof::CheckInheritance
    } else if through > 0 {
        PageProof::CheckSeal
    } else if sealed || framed {
        PageProof::Refuse
    } else {
        PageProof::Genesis
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const BARE: PageClaim = PageClaim {
        through: 9, certificate: None, owner: None, inherited: false, framed: false, sealed: false, exact: false, groups: 2,
    };
    const FEED: FeedTerms = FeedTerms { after: 4, end: None, groups: 0, evidence: true };

    #[test]
    fn certificates_preclude_other_proofs_and_only_bare_genesis_skips_seal_validation() {
        assert_eq!(page_proof(0, false, None, false, false, false), PageProof::Genesis);
        assert_eq!(page_proof(0, false, None, false, true, false), PageProof::Refuse);
        assert_eq!(page_proof(1, false, None, false, false, false), PageProof::CheckSeal);
        assert_eq!(page_proof(1, false, None, true, false, false), PageProof::CheckInheritance);
        assert_eq!(page_proof(1, false, Some(1), false, false, false), PageProof::Certificate);
        assert_eq!(page_proof(1, false, Some(0), false, false, false), PageProof::Refuse);
        assert_eq!(page_proof(1, false, Some(1), true, false, false), PageProof::Refuse);
        assert_eq!(page_proof(1, true, Some(1), false, false, false), PageProof::Refuse);
    }

    #[test]
    fn a_page_at_the_end_proves_it() {
        assert!(page_fits(FEED, BARE));
        assert!(page_fits(FeedTerms { groups: BARE.groups, after: BARE.through, ..FEED }, BARE));
        let ends = FeedTerms { end: Some(9), ..FEED };
        assert!(!page_fits(ends, BARE));
        assert!(!page_fits(ends, PageClaim { certificate: Some(8), ..BARE }));
        assert!(!page_fits(ends, PageClaim { framed: true, sealed: true, ..BARE }));
        for proven in [
            PageClaim { certificate: Some(9), ..BARE }, PageClaim { owner: Some(9), ..BARE }, PageClaim { inherited: true, ..BARE },
            PageClaim { framed: true, sealed: true, exact: true, ..BARE },
        ] {
            assert!(page_fits(ends, proven));
        }
        assert!(!page_fits(FeedTerms { end: Some(8), ..FEED }, PageClaim { certificate: Some(9), ..BARE }));
    }

    #[test]
    fn a_page_goes_back_nowhere_and_brings_what_was_asked() {
        assert!(!page_fits(FeedTerms { after: 10, ..FEED }, BARE));
        assert!(!page_fits(FeedTerms { groups: 1, ..FEED }, BARE));
        assert!(!page_fits(FeedTerms { evidence: false, ..FEED }, PageClaim { framed: true, ..BARE }));
        assert!(page_fits(FeedTerms { evidence: false, ..FEED }, BARE));
    }

    #[test]
    fn an_owner_proves_by_a_certificate_of_its_own_position() {
        let claim = OwnerClaim { version: 9, certificate: Some(9), timed: true, witnessed: true };
        assert!(owner_proves(Some(claim), 8, Some(9)));
        assert!(!owner_proves(None, 8, None));
        assert!(!owner_proves(Some(claim), 10, None));
        assert!(!owner_proves(Some(claim), 8, Some(8)));
        assert!(!owner_proves(Some(OwnerClaim { certificate: Some(8), ..claim }), 8, None));
        assert!(!owner_proves(Some(OwnerClaim { witnessed: false, ..claim }), 8, None));
    }

    #[test]
    fn one_large_delivery_leaves_and_two_do_not() {
        assert!(within_limits(1, 5, 100, 10));
        assert!(!within_limits(2, 5, 100, 10));
        assert!(!within_limits(6, 5, 1, 10));
        assert!(moves_on(4, 4, true, false) && !moves_on(4, 4, false, false) && !moves_on(4, 4, true, true));
    }
}
