//! Pure read-stream, registration, authority-renewal, and watch-event decisions
//! for `adapter-server/src/verbs.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PinFeedDispatch {
    Record,
    OutOfWindow,
    InvalidRequest,
    Rebound,
}

/// Whether a read stream page satisfies the strict-scan window-certificate requirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!strict_scan || has_scan_window),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.scanWindow
pub fn strict_scan_certificate_valid(strict_scan: bool, has_scan_window: bool) -> bool {
    !strict_scan || has_scan_window
}

/// An ordinary evidence request needs the batch seal unless its cut is genesis.
/// A strict scan opens its evidence through the window certificate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (asked && position != Some(0u64) && !strict_scan),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.exactSealRequired
pub(super) fn exact_seal_required(asked: bool, position: Option<u64>, strict_scan: bool) -> bool {
    asked && position != Some(0) && !strict_scan
}

/// Whether a subsequent read page preserves the stream's admitted cut, evidence, register state, and EDEP proof.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches && speculative_matches && cut_matches && evidence_matches
            && version_matches && digest_matches && edep_matches),
))]
pub fn read_page_basis_matches(
    db_matches: bool,
    speculative_matches: bool,
    cut_matches: bool,
    evidence_matches: bool,
    version_matches: bool,
    digest_matches: bool,
    edep_matches: bool,
) -> bool {
    db_matches && speculative_matches && cut_matches && evidence_matches
        && version_matches && digest_matches && edep_matches
}

/// Whether a read stream terminates after yielding the current page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (complete || strict_scan),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.terminalRead
pub fn read_stream_should_stop(complete: bool, strict_scan: bool) -> bool {
    complete || strict_scan
}

/// Whether an event cursor's event key has the 32-byte digest length required for acknowledgement.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len == 32),
))]
pub fn event_key_is_digest(len: usize) -> bool {
    len == 32
}

/// Whether a change-feed registration may open an indexed selection (`holds_nothing` feeds cannot).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !holds_nothing,
))]
pub fn register_indexed_admitted(holds_nothing: bool) -> bool {
    !holds_nothing
}

/// Whether a credential's capability chain fits within the byte ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (chain_len <= max_bytes),
))]
pub fn authority_chain_within_limit(chain_len: usize, max_bytes: usize) -> bool {
    chain_len <= max_bytes
}

/// Whether renewing an existing authority handle succeeded under the same underlying authority.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_authority && renewed),
))]
pub fn authority_renewal_admitted(same_authority: bool, renewed: bool) -> bool {
    same_authority && renewed
}

/// Classifies a decoded `PinFeedOrder` into its verb-level dispatch outcome.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        is_record ==> (action is Record),
        (!is_record && is_missing_expiry) ==> (action is OutOfWindow),
        (!is_record && !is_missing_expiry && is_invalid_request) ==> (action is InvalidRequest),
        (!is_record && !is_missing_expiry && !is_invalid_request) ==> (action is Rebound),
))]
pub fn pin_feed_dispatch(
    is_record: bool,
    is_missing_expiry: bool,
    is_invalid_request: bool,
) -> PinFeedDispatch {
    if is_record {
        PinFeedDispatch::Record
    } else if is_missing_expiry {
        PinFeedDispatch::OutOfWindow
    } else if is_invalid_request {
        PinFeedDispatch::InvalidRequest
    } else {
        PinFeedDispatch::Rebound
    }
}

/// Whether the feed of a sealed range goes on after a page from `after` through `through`. It ends at the version it was
/// asked for and at a page that does not advance. The archive of an owner states no last cut, so without a version its feed
/// is one page.
#[cfg_attr(verus_keep_ghost, verus_spec(goes_on =>
    ensures
        goes_on ==> through > after,
        goes_on == (through > after && until != Some(through) && (until is Some || !owner_scoped)),
))]
pub fn sealed_feed_continues(after: u64, through: u64, until: Option<u64>, owner_scoped: bool) -> bool {
    match until {
        Some(until) => through > after && through != until,
        None => through > after && !owner_scoped,
    }
}

/// Whether a plain row page is admissible for a sealed range (refused when indexed).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !request_indexed,
))]
pub fn sealed_rows_page_admitted(request_indexed: bool) -> bool {
    !request_indexed
}

/// Whether a database watch-subscription event matches the subscribed database and carries a payload.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches && has_event),
))]
pub fn watch_event_valid(db_matches: bool, has_event: bool) -> bool {
    db_matches && has_event
}
