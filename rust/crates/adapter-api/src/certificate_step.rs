//! Admission of the openings, windows and page bounds that a certificate states.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: certificate_page = RTDB.Read.CertificatePage.atOrAfter
pub open spec fn above(position: u64, after: u64) -> bool { position >= after }

// lean-link: certificate_page = RTDB.Read.CertificatePage.bare
pub open spec fn bare(first: bool, second: bool, third: bool) -> bool { !first && !second && !third }

// lean-link: certificate_page = RTDB.Read.CertificatePage.origin
pub open spec fn origin(position: u64, frame: bool, sealed: bool) -> bool { position == 0 && !frame && !sealed }

// lean-link: certificate_page = RTDB.Read.CertificatePage.atBirth
pub open spec fn at_birth(position: u64, stated: Option<i64>, through: u64, signed: Option<i64>) -> bool {
    position > 0 && position == through && stated == signed
}

// lean-link: certificate_page = RTDB.Read.CertificatePage.withinBirth
pub open spec fn within_birth(position: u64, stated: Option<i64>, through: u64, signed: Option<i64>) -> bool {
    position <= through && (position == through ==> stated == signed)
}

/// The cursor that ends one record before the first record of a gap.
// lean-link: certificate_page = RTDB.Read.CertificatePage.registryBase
pub open spec fn registry_base_spec(after: u64, selected: Option<u64>, first: u64) -> Option<u64> {
    if selected == Some(after) && first > after + 1 { Some((first - 1) as u64) } else { None }
}

// lean-link: certificate_page = RTDB.Read.CertificatePage.birthInputs
pub open spec fn birth_inputs_spec<S, F>(certificate: bool, sealed: Option<S>, frame: Option<F>) -> Option<(S, F)> {
    if certificate {
        None
    } else {
        match sealed {
            None => None,
            Some(seal) => match frame {
                None => None,
                Some(opening) => Some((seal, opening)),
            },
        }
    }
}

// lean-link: certificate_page = RTDB.Read.CertificatePage.ownerRoute
pub(super) open spec fn owner_route_spec(
    resumed: u64, after: u64, position: u64, complete: u64, bare_page: bool,
) -> OwnerRoute {
    if !bare_page || resumed != after || position < after || position > complete {
        OwnerRoute::Refuse
    } else if after == position {
        OwnerRoute::CheckEvents
    } else {
        OwnerRoute::Advanced
    }
}

// lean-link: certificate_page = RTDB.Read.CertificatePage.scanTokens
pub open spec fn scan_tokens_spec<T>(
    before: Option<(bool, T)>, after: Option<(bool, T)>,
) -> Option<(Option<T>, Option<T>)> {
    match (before, after) {
        (None, None) => Some((None, None)),
        (Some((same, token)), None) => if same { Some((Some(token), None)) } else { None },
        (None, Some((same, token))) => if same { Some((None, Some(token))) } else { None },
        (Some((same, token)), Some((next_same, next))) => if same && next_same {
            Some((Some(token), Some(next)))
        } else {
            None
        },
    }
}
}

/// Only a nonempty gap after the cursor signed at birth can enlarge the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == registry_base_spec(after, selected, first),
        out is Some <==> (selected == Some(after) && first > after + 1),
        out matches Some(base) ==> (after < base && base + 1 == first),
))]
pub(super) fn registry_base(after: u64, selected: Option<u64>, first: u64) -> Option<u64> {
    if selected == Some(after) && first > 0 && first - 1 > after {
        Some(first - 1)
    } else {
        None
    }
}

/// A birth opens its own sealed frame and cannot also cite an ordinary certificate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == birth_inputs_spec(certificate, sealed, frame),
        out is Some <==> (!certificate && sealed is Some && frame is Some),
        out matches Some(pair) ==> (Some(pair.0) == sealed && Some(pair.1) == frame),
))]
pub(super) fn birth_inputs<S, F>(certificate: bool, sealed: Option<S>, frame: Option<F>) -> Option<(S, F)> {
    match (certificate, sealed, frame) {
        (false, Some(seal), Some(opening)) => Some((seal, opening)),
        _ => None,
    }
}

/// Both the identity and the digest must match their entire wire value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (named@ == expected@)))]
pub(super) fn anchor_matches(named: &[u8], expected: &[u8]) -> bool {
    let same = named == expected;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(named@ =~= expected@); } }
    same
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: certificate_page
pub(super) enum BirthRoot<T> {
    Genesis(Option<T>),
    Imported { root: T, opened: bool },
}

/// A genesis may omit its root. An import must open the root it claims.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match source {
        BirthRoot::Genesis(root) => Some(root),
        BirthRoot::Imported { root, opened } => if opened { Some(Some(root)) } else { None },
    },
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.birthRoot
pub(super) fn birth_root<T>(source: BirthRoot<T>) -> Option<Option<T>> {
    match source {
        BirthRoot::Genesis(root) => Some(root),
        BirthRoot::Imported { root, opened: true } => Some(Some(root)),
        BirthRoot::Imported { opened: false, .. } => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (position > 0)))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.realPosition
pub(super) fn real_position(position: u64) -> bool {
    position != 0
}

/// A branch attests only its version. A loss can also sign the endpoint time. The caller rejects the origin before opening the frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> within_birth(position, stated, through, signed),
))]
pub(super) fn inherited_end(position: u64, stated: Option<i64>, through: u64, signed: Option<i64>) -> bool {
    position < through || (position == through && stated == signed)
}

/// An exact birth read rejects a strict prefix, even with the signed time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at_birth(position, stated, through, signed),
))]
pub(super) fn birth_end(position: u64, stated: Option<i64>, through: u64, signed: Option<i64>) -> bool {
    real_position(position) && position == through && inherited_end(position, stated, through, signed)
}

/// Only an Exact seal that brings its genesis and its seal bytes opens a frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exact && genesis > 0 && seal > 0),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.sealInlined
pub(super) fn seal_inlined(exact: bool, genesis: usize, seal: usize) -> bool {
    exact && genesis > 0 && seal > 0
}

/// A batch digest has the size of a SHA-256 digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (length == 32),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.digestSized
pub(super) fn digest_sized(length: usize) -> bool {
    length == 32
}

/// The empty cut needs no frame, and one that carries a frame is not the empty cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> origin(position, frame, sealed),
))]
pub(super) fn origin_stands_alone(position: u64, frame: bool, sealed: bool) -> bool {
    position == 0 && !frame && !sealed
}

/// The stated time is the signed one. A frame that signs no time leaves the stated one as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (signed matches Some(time) ==> stated == Some(time)),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.signedTime
pub(super) fn signed_time_stands(signed: Option<i64>, stated: Option<i64>) -> bool {
    match (signed, stated) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(signed), Some(stated)) => signed == stated,
    }
}

/// A scan page carries its certificate and no evidence beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bare(anchor, frame, sealed),
))]
pub(super) fn scan_evidence_bare(anchor: bool, frame: bool, sealed: bool) -> bool {
    !anchor && !frame && !sealed
}

/// A page is complete exactly when its window ends where the requested one does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (complete <==> ends_at == requested),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.completes
pub(super) fn completes_window(complete: bool, ends_at: Option<u64>, requested: Option<u64>) -> bool {
    let reached = match (ends_at, requested) {
        (None, None) => true,
        (Some(ends_at), Some(requested)) => ends_at == requested,
        (None, Some(_)) | (Some(_), None) => false,
    };
    complete == reached
}

/// A certificate states the version that was asked of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (stated == requested),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.versionAgrees
pub(super) fn version_agrees(stated: u64, requested: u64) -> bool {
    stated == requested
}

/// An owner opening binds no scan window and no read selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!window && !selection),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.ownerOpening
pub(super) fn owner_opening_bare(window: bool, selection: bool) -> bool {
    !window && !selection
}

/// A selection that names no table asks for the coverage of the whole database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tables == 0),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.coversDatabase
pub(super) fn covers_database(tables: usize) -> bool {
    tables == 0
}

/// A change page resumes at the asked position, never ends below it, and is neither an owner page nor inherited.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resumes && above(position, after) && !owner && !inherited),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.changePage
pub(super) fn change_page_admitted(resumes: bool, position: u64, after: u64, owner: bool, inherited: bool) -> bool {
    resumes && position >= after && !owner && !inherited
}

/// An inherited page resumes at the asked position and ends at a real cut that is not below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resumes && above(position, after) && position != 0),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.inheritedPage
pub(super) fn inherited_page_admitted(resumes: bool, position: u64, after: u64) -> bool {
    resumes && position >= after && position != 0
}

/// An inherited page carries no evidence of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bare(sealed, frame, certificate) && !owner),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.inheritedEvidence
pub(super) fn inherited_evidence_bare(sealed: bool, frame: bool, certificate: bool, owner: bool) -> bool {
    !sealed && !frame && !certificate && !owner
}

/// An owner page ends between the asked position and the position its owner is complete through.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resumes && above(position, after) && position <= complete),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.ownerPage
pub(super) fn owner_page_bounds(resumes: bool, position: u64, after: u64, complete: u64) -> bool {
    resumes && position >= after && position <= complete
}

/// Within one version a page starts behind a whole event key, and its end, where it has one, is a later whole key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (start == Some(32usize) && (end is None || (end == Some(32usize) && later))),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.eventWindow
pub(super) fn event_window_admitted(start: Option<usize>, end: Option<usize>, later: bool) -> bool {
    match (start, end) {
        (Some(start), None) => start == 32,
        (Some(start), Some(end)) => start == 32 && end == 32 && later,
        (None, _) => false,
    }
}

/// An owner page names the asked owner and carries no evidence beside the one of its complete position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_owner && bare(sealed, frame, certificate) && !inherited),
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.ownerEvidence
pub(super) fn owner_evidence_bare(same_owner: bool, sealed: bool, frame: bool, certificate: bool, inherited: bool) -> bool {
    same_owner && !sealed && !frame && !certificate && !inherited
}

/// A page can advance within a version only by advancing its event cursor.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: certificate_page
pub(super) enum OwnerRoute {
    Refuse,
    CheckEvents,
    Advanced,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == owner_route_spec(resumed, after, position, complete, bare_page),
    out is CheckEvents <==> (bare_page && resumed == after && after == position && position <= complete),
    out is Advanced <==> (bare_page && resumed == after && after < position && position <= complete),
    out is Refuse <==> (!bare_page || resumed != after || position < after || position > complete),
))]
pub(super) fn owner_route(resumed: u64, after: u64, position: u64, complete: u64, bare_page: bool) -> OwnerRoute {
    if !bare_page || !owner_page_bounds(resumed == after, position, after, complete) {
        return OwnerRoute::Refuse;
    }
    if position == after { OwnerRoute::CheckEvents } else { OwnerRoute::Advanced }
}

/// Only projections of one event use interest as the tie-breaker.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (keys is Less || (keys is Equal && previous < next)),
))]
pub(crate) fn event_follows(keys: Ordering, previous: u64, next: u64) -> bool {
    match keys {
        Ordering::Less => true,
        Ordering::Equal => previous < next,
        Ordering::Greater => false,
    }
}

/// Release the staged history only for an exact match, including the absence of a signed time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if epoch == stated_epoch && time == stated_time { Some(candidate) } else { None },
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.ownerHistory
pub(super) fn owner_history<T>(
    epoch: u64, time: Option<i64>, stated_epoch: u64, stated_time: Option<i64>, candidate: T,
) -> Option<T> {
    if epoch != stated_epoch { return None; }
    match (time, stated_time) {
        (None, None) => Some(candidate),
        (Some(signed), Some(stated)) if signed == stated => Some(candidate),
        _ => None,
    }
}

/// Only one strict query and one answer can participate in a scan page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count == 1 { first } else { None },
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.scanItem
pub(super) fn scan_item<T>(count: usize, first: Option<T>) -> Option<T> {
    if count == 1 { first } else { None }
}

/// Only ordinary rows terminate a scan. Section rows must continue it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (complete != section)))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.scanShape
pub(super) fn scan_shape(complete: bool, section: bool) -> bool {
    complete != section
}

/// A scan cursor is the only continuation. Neither a row keyset nor a ranked page can accompany it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !keyset && !ranked && !metadata { Ok(next) } else { Err(()) },
))]
// lean-link: certificate_page = RTDB.Read.CertificatePage.scanNext
pub(super) fn scan_next<T>(keyset: bool, ranked: bool, metadata: bool, next: Option<T>) -> Result<Option<T>, ()> {
    if keyset || ranked || metadata { Err(()) } else { Ok(next) }
}

/// Each present cursor must bind the page cut. Keep both opaque tokens in their original slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == scan_tokens_spec(before, after),
    out is Some <==> ((before matches Some((same, _)) ==> same) && (after matches Some((same, _)) ==> same)),
    out matches Some(pair) ==> (
        before == (match pair.0 { Some(token) => Some((true, token)), None => None })
        && after == (match pair.1 { Some(token) => Some((true, token)), None => None })),
))]
pub(super) fn scan_tokens<T>(before: Option<(bool, T)>, after: Option<(bool, T)>) -> Option<(Option<T>, Option<T>)> {
    let predecessor = match before {
        Some((false, _)) => return None,
        Some((true, token)) => Some(token),
        None => None,
    };
    let successor = match after {
        Some((false, _)) => return None,
        Some((true, token)) => Some(token),
        None => None,
    };
    Some((predecessor, successor))
}
