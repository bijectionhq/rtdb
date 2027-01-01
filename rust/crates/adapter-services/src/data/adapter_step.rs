//! Pure read admission, witness-sealing, fuse-record, submit-work, and cut-refusal decisions
//! for `adapter-services/src/data/adapter.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadCutRefusalKind {
    CertificateRequired,
    SealUnavailable,
    CutRetired,
    CutUnsealable,
    Other,
}

/// Whether a read that records an all-place series is admissible (needs writer epoch, catalog attachment, non-speculative).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!records_all_place || (has_writer_epoch && has_catalog && !is_speculative)),
))]
pub fn all_place_series_admitted(
    records_all_place: bool,
    has_writer_epoch: bool,
    has_catalog: bool,
    is_speculative: bool,
) -> bool {
    !records_all_place || (has_writer_epoch && has_catalog && !is_speculative)
}

/// Whether a cut retirement/undo error maps to `InvalidReadWitness` for a count-contributor redemption.
#[cfg_attr(verus_keep_ghost, verus_spec(invalid_witness =>
    ensures
        invalid_witness == (redeems_count && (cut_retired || cut_undone)),
))]
pub fn count_redemption_invalid_witness(
    redeems_count: bool,
    cut_retired: bool,
    cut_undone: bool,
) -> bool {
    redeems_count && (cut_retired || cut_undone)
}

/// A named count or aggregate on another owner needs committed selection evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!local && !speculative && (counted || aggregate) && named),
))]
pub fn placed_summary(local: bool, speculative: bool, counted: bool, aggregate: bool, named: bool) -> bool {
    !local && !speculative && (counted || aggregate) && named
}

/// Ranked and fused answers on a valid-time table must name an instant to be sealed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((local || !speculative && (indexed || exact || summary))
        && (text.0 && text.1 ==> text.2)),
))]
pub fn seal_selection(
    local: bool, speculative: bool, indexed: bool, exact: bool, summary: bool, text: (bool, bool, bool),
) -> bool {
    let (ranked, valid_time, instant) = text;
    (local || !speculative && (indexed || exact || summary)) && (!ranked || !valid_time || instant)
}

/// An oversized selection must be held if its membership cannot travel inline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((indexed || summary || complete) && !inline && !held),
))]
pub fn missing_carrier(indexed: bool, summary: bool, complete: bool, inline: bool, held: bool) -> bool {
    (indexed || summary || complete) && !inline && !held
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub struct InvalidRecords;

/// A nonempty record list must correspond to the entire committed page before any hold is taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ok(false) <==> speculative || unasked,
    out == Ok(true) <==> !speculative && !unasked && (records == 0 || records == answers),
    out is Err <==> !speculative && !unasked && records > 0 && records != answers,
))]
pub fn confirm_records(speculative: bool, unasked: bool, records: usize, answers: usize) -> Result<bool, InvalidRecords> {
    if speculative || unasked { return Ok(false); }
    if records > 0 && records != answers { return Err(InvalidRecords); }
    Ok(true)
}

/// Shared and per-component observations exclude each other. Every membership needs one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (components == queries && match records {
        Some(count) => !shared && count == queries,
        None => shared || !membership,
    }),
))]
pub fn fused_records(components: usize, queries: usize, shared: bool, records: Option<usize>, membership: bool) -> bool {
    if components != queries { return false; }
    match records {
        Some(count) => !shared && count == queries,
        None => shared || !membership,
    }
}

/// A query can pin a selection only without staged edits and with a bounded place set.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> unstaged && !every_place,
))]
pub fn select_witness(unstaged: bool, every_place: bool) -> bool {
    unstaged && !every_place
}

/// In a per-component batch, every membership must have its own observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> membership && record is None,
    out matches Ok(observation) ==> observation == record,
))]
pub fn component_record<T>(membership: bool, record: Option<T>) -> Result<Option<T>, InvalidRecords> {
    if membership && record.is_none() { return Err(InvalidRecords); }
    Ok(record)
}

/// Whether a read collects per-answer witness tokens.
#[cfg_attr(verus_keep_ghost, verus_spec(collect =>
    ensures
        collect == (!unwitnessed && !redeems_count && (local_sections || !is_speculative)),
))]
pub fn should_collect_read_witnesses(
    unwitnessed: bool,
    redeems_count: bool,
    local_sections: bool,
    is_speculative: bool,
) -> bool {
    !unwitnessed && !redeems_count && (local_sections || !is_speculative)
}

/// Whether a complete-aggregate query has a valid witness carrier (local, indexed members, exact destinations, or placed summary).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!complete || local_sections || indexed_members || exact_dest || placed_summary),
))]
pub fn complete_aggregate_witness_admitted(
    complete: bool,
    local_sections: bool,
    indexed_members: bool,
    exact_dest: bool,
    placed_summary: bool,
) -> bool {
    !complete || local_sections || indexed_members || exact_dest || placed_summary
}

/// Whether a speculative read must be refused because an answer returned a retained continuation cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (is_speculative && has_retained_cursor),
))]
pub fn speculative_cursor_refused(is_speculative: bool, has_retained_cursor: bool) -> bool {
    is_speculative && has_retained_cursor
}

/// Whether post-confirmation verification must refuse an answer whose membership footprint has neither witness nor recorded handle.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (!redeems_count && !has_witness && recorded_empty && has_memberships),
))]
pub fn post_confirm_witness_missing(
    redeems_count: bool,
    has_witness: bool,
    recorded_empty: bool,
    has_memberships: bool,
) -> bool {
    !redeems_count && !has_witness && recorded_empty && has_memberships
}

/// Classifies a cut-related read anomaly in strict priority order.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        needs_cert ==> (kind is CertificateRequired),
        (!needs_cert && seal_unavail && has_seal_pos) ==> (kind is SealUnavailable),
        (!needs_cert && !(seal_unavail && has_seal_pos) && cut_retired) ==> (kind is CutRetired),
        (!needs_cert && !(seal_unavail && has_seal_pos) && !cut_retired && cut_unsealable) ==> (kind is CutUnsealable),
        (!needs_cert && !(seal_unavail && has_seal_pos) && !cut_retired && !cut_unsealable) ==> (kind is Other),
))]
pub fn read_cut_refusal_kind(
    needs_cert: bool,
    seal_unavail: bool,
    has_seal_pos: bool,
    cut_retired: bool,
    cut_unsealable: bool,
) -> ReadCutRefusalKind {
    if needs_cert {
        ReadCutRefusalKind::CertificateRequired
    } else if seal_unavail && has_seal_pos {
        ReadCutRefusalKind::SealUnavailable
    } else if cut_retired {
        ReadCutRefusalKind::CutRetired
    } else if cut_unsealable {
        ReadCutRefusalKind::CutUnsealable
    } else {
        ReadCutRefusalKind::Other
    }
}

/// A hold carries both endpoints and the class of its action, including an explicit zero cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (after is Some && until is Some),
    out matches Some((cut, expiry, kind)) ==> after == Some(cut) && until == Some(expiry) && kind == class,
))]
pub(crate) fn pin_hold<C>(after: Option<u64>, until: Option<i64>, class: C) -> Option<(u64, i64, C)> {
    match (after, until) {
        (Some(cut), Some(expiry)) => Some((cut, expiry, class)),
        _ => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_history_hold_requires_both_bounds_and_keeps_its_class() {
    assert_eq!(pin_hold(Some(0), Some(-1), "read"), Some((0, -1, "read")));
    assert_eq!(pin_hold(Some(7), Some(0), "durable"), Some((7, 0, "durable")));
    assert_eq!(pin_hold(None, Some(1), "read"), None);
    assert_eq!(pin_hold(Some(0), None, "durable"), None);
    assert_eq!(pin_hold(None, None, "read"), None);
}

/// Only evidence for the requested commit can be signed, and destruction needs attestation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> requested != recorded,
    requested == recorded && attested ==> out == Some(destroyed),
    requested == recorded && !attested ==> out == Some(pending),
))]
pub(crate) fn erasure_status<T>(requested: u64, recorded: u64, attested: bool, destroyed: T, pending: T) -> Option<T> {
    if requested != recorded { return None; }
    if attested { Some(destroyed) } else { Some(pending) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn destruction_evidence_is_bound_to_the_requested_commit() {
    assert_eq!(erasure_status(4, 5, true, "destroyed", "pending"), None);
    assert_eq!(erasure_status(4, 4, false, "destroyed", "pending"), Some("pending"));
    assert_eq!(erasure_status(4, 4, true, "destroyed", "pending"), Some("destroyed"));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if exact { requested } else { absent },
))]
pub(crate) fn requested_evidence<T>(exact: bool, requested: T, absent: T) -> T {
    if exact { requested } else { absent }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if unasked { None } else { Some(witnesses) },
))]
pub(crate) fn page_witnesses<T>(unasked: bool, witnesses: T) -> Option<T> {
    if unasked { None } else { Some(witnesses) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if head && empty { bound } else { None },
))]
pub(crate) fn head_lower_bound<T>(head: bool, empty: bool, bound: Option<T>) -> Option<T> {
    if head && empty { bound } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> answered == 0,
))]
pub(crate) fn genesis_opening(answered: u64) -> Result<(), ()> {
    if answered == 0 { Ok(()) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if bindings == 0 { None } else { certificate },
))]
pub(crate) fn selection_certificate<T>(certificate: Option<T>, bindings: usize) -> Option<T> {
    if bindings == 0 { None } else { certificate }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match selection { None => (false, false), Some((all, exact)) => (!all, exact) },
))]
pub(crate) fn selection_flags(selection: Option<(bool, bool)>) -> (bool, bool) {
    match selection { None => (false, false), Some((all, exact)) => (!all, exact) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> record == Some(true),
))]
pub(crate) fn shared_record(record: Option<bool>) -> bool {
    matches!(record, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if requested { cut } else { None },
))]
pub(crate) fn signable_cut<T>(requested: bool, cut: Option<T>) -> Option<T> {
    if requested { cut } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(replica && speculative),
))]
pub(crate) fn speculation_allowed(replica: bool, speculative: bool) -> bool {
    !replica || !speculative
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match part { Ok(value) => out == Some(value), Err(_) => out is None },
))]
pub(crate) fn verified_frame_part<T, E>(part: Result<T, E>) -> Option<T> {
    match part { Ok(value) => Some(value), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if retired { match refused { Some(p) => Some(p), None => at } } else { match at { Some(p) => Some(p), None => refused } },
))]
pub(crate) fn refusal_position(at: Option<u64>, refused: Option<u64>, retired: bool) -> Option<u64> {
    match (at, refused) { (Some(a), Some(r)) => if retired { Some(r) } else { Some(a) }, (Some(p), None) | (None, Some(p)) => Some(p), (None, None) => None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn speculative_and_exact_read_evidence_stay_distinct() {
    assert!(!speculation_allowed(true, true));
    assert!(speculation_allowed(true, false));
    assert!(speculation_allowed(false, true));
    assert_eq!(requested_evidence(true, 7, 0), 7);
    assert_eq!(page_witnesses(true, 7), None);
    assert_eq!(head_lower_bound(true, false, Some(7)), None);
    assert_eq!(head_lower_bound(true, true, Some(7)), Some(7));
    assert_eq!(genesis_opening(1), Err(()));
    assert_eq!(genesis_opening(0), Ok(()));
    assert_eq!(selection_certificate(Some(7), 0), None);
    assert_eq!(selection_flags(Some((true, true))), (false, true));
    assert!(!shared_record(Some(false)));
    assert_eq!(signable_cut(false, Some(7)), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn retirement_names_the_refused_position_and_inheritance_the_requested_one() {
    assert_eq!(refusal_position(Some(4), Some(7), true), Some(7));
    assert_eq!(refusal_position(Some(4), Some(7), false), Some(4));
    assert_eq!(refusal_position(None, Some(7), false), Some(7));
    assert_eq!(verified_frame_part::<u8, _>(Err(())), None);
}
