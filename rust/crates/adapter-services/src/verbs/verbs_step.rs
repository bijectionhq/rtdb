//! Pure read-stream, registration, authority-renewal, and watch-event decisions
//! for `adapter-services/src/verbs.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

/// Whether a subsequent read page preserves the stream's admitted cut and evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches && speculative_matches && cut_matches && evidence_matches),
))]
pub fn read_page_basis_matches(
    db_matches: bool,
    speculative_matches: bool,
    cut_matches: bool,
    evidence_matches: bool,
) -> bool {
    db_matches && speculative_matches && cut_matches && evidence_matches
}

/// Whether a read stream terminates after yielding the current page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (complete || strict_scan),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.terminalRead
pub fn read_stream_should_stop(complete: bool, strict_scan: bool) -> bool {
    complete || strict_scan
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if ended { None } else { Some(session) },
))]
pub(crate) fn next_session<T>(session: T, ended: bool) -> Option<T> {
    if ended { None } else { Some(session) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match expected { Some(database) => database, None => bound },
))]
pub(crate) fn reply_database<T>(expected: Option<T>, bound: T) -> T {
    match expected { Some(database) => database, None => bound }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same { Some(admission) } else { None },
))]
pub(crate) fn renewal<T>(same: bool, admission: T) -> Option<T> {
    if same { Some(admission) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match answer { Ok(value) => out == Some(Ok::<T, E>(value)), Err(error) => out == if absent { None } else { Some(Err::<T, E>(error)) } },
))]
pub(crate) fn archive_answer<T, E>(answer: Result<T, E>, absent: bool) -> Option<Result<T, E>> {
    match answer { Ok(value) => Some(Ok(value)), Err(error) => if absent { None } else { Some(Err(error)) } }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn session_renewal_and_archive_absence_preserve_scope() {
    assert_eq!(next_session(7, true), None);
    assert_eq!(next_session(7, false), Some(7));
    assert_eq!(reply_database(Some(3), 9), 3);
    assert_eq!(reply_database(None, 9), 9);
    assert_eq!(renewal(false, 1), None);
    assert_eq!(renewal(true, 1), Some(1));
    assert_eq!(archive_answer(Err::<u8, _>(2), true), None);
    assert_eq!(archive_answer(Err::<u8, _>(2), false), Some(Err(2)));
    assert_eq!(archive_answer(Ok::<_, u8>(3), true), Some(Ok(3)));
}
