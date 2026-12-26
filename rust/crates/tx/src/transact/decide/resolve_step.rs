//! Internal resolution framing, member identity and retry eligibility.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_value::lex;
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tagged(domain: Seq<u8>, message: Seq<u8>) -> Seq<u8> {
    domain + message
}

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.localMember
pub open spec fn names_member_spec(member: [u8; 16], database: [u8; 16]) -> bool {
    member@ == database@
}

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.inNamespace
pub open spec fn in_namespace_spec(namespace: Option<[u8; 32]>, expected: [u8; 32]) -> bool {
    match namespace { None => false, Some(bytes) => bytes@ == expected@ }
}

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.replayReceipt
pub open spec fn replay_receipt_spec<T>(same: bool, receipt: T) -> Option<T> {
    if same { Some(receipt) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left@ == right@,
))]
pub(super) fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    matches!(lex::compare(left, right), Ordering::Equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == names_member_spec(*member, *database),
))]
pub(crate) fn names_member(member: &[u8; 16], database: &[u8; 16]) -> bool {
    same_bytes(member, database)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == in_namespace_spec(namespace, expected),
))]
pub(crate) fn in_namespace(namespace: Option<[u8; 32]>, expected: [u8; 32]) -> bool {
    match namespace {
        Some(bytes) => same_bytes(&bytes, &expected),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> validation is Ok,
))]
pub(crate) fn admitted<E>(validation: Result<(), E>) -> bool {
    matches!(validation, Ok(()))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replay_receipt_spec(same, receipt),
))]
pub(crate) fn replay_receipt<T>(same: bool, receipt: T) -> Option<T> {
    if !same { None } else { Some(receipt) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if domain + message <= usize::MAX { domain + message } else { usize::MAX as int },
))]
pub(super) fn payload_size(domain: usize, message: usize) -> usize {
    if message > usize::MAX - domain { usize::MAX } else { domain + message }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == domain@,
))]
pub(super) fn request_prefix(domain: &[u8], message_len: usize) -> Vec<u8> {
    let mut request = Vec::with_capacity(payload_size(domain.len(), message_len));
    request.extend_from_slice(domain);
    request
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == tagged(domain@, message@),
))]
pub(super) fn request_payload(domain: &[u8], message: &[u8]) -> Vec<u8> {
    let mut request = request_prefix(domain, message.len());
    request.extend_from_slice(message);
    request
}

/// One effect and strictly ordered digests give a single canonical resolution.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!duplicate && ordered),
))]
// lean-link: erase_admission = RTDB.Writer.EraseAdmission.uniqueResolution
pub(super) fn unique_resolution(duplicate: bool, ordered: bool) -> bool {
    ordered && !duplicate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (canonical && slot && fingerprint && applied && !adapter && admitted_at <= committed),
))]
// lean-link: erase_admission = RTDB.Writer.EraseAdmission.resolutionReceipt
pub(super) fn resolution_receipt(
    canonical: bool, slot: bool, fingerprint: bool, applied: bool, adapter: bool, admitted_at: i64, committed: i64,
) -> bool {
    if adapter || !applied || admitted_at > committed { return false; }
    canonical && slot && fingerprint
}

/// An edit is permitted only when it releases the erased stock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!edits && !floors && settlement != Some(false)),
))]
// lean-link: erase_admission = RTDB.Writer.EraseAdmission.resolutionMetadata
pub(super) fn resolution_metadata(edits: bool, floors: bool, settlement: Option<bool>) -> bool {
    if edits || floors { return false; }
    match settlement { Some(release) => release, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (part == 0),
))]
// lean-link: erase_admission = RTDB.Writer.EraseAdmission.takesModels
pub(super) fn takes_models(part: u64) -> bool {
    part == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_retries_require_the_member_namespace_and_exact_receipt() {
        assert!(names_member(&[1; 16], &[1; 16]));
        assert!(!names_member(&[1; 16], &[2; 16]));
        assert!(!in_namespace(None, [1; 32]));
        assert!(!in_namespace(Some([1; 32]), [2; 32]));
        assert!(in_namespace(Some([1; 32]), [1; 32]));
        assert_eq!(replay_receipt(true, 7), Some(7));
        assert_eq!(replay_receipt(false, 7), None);
    }

    #[test]
    fn a_resolution_requires_one_ordered_effect_and_permits_only_a_staging_release() {
        assert!(unique_resolution(false, true));
        assert!(!unique_resolution(true, true));
        assert!(!unique_resolution(false, false));
        assert!(resolution_receipt(true, true, true, true, false, 1, 1));
        assert!(!resolution_receipt(true, true, true, true, false, 2, 1));
        assert!(!resolution_receipt(true, true, true, true, true, 1, 1));
        assert!(!resolution_receipt(true, true, true, false, false, 1, 1));
        assert!(resolution_metadata(false, false, None));
        assert!(resolution_metadata(false, false, Some(true)));
        assert!(!resolution_metadata(false, false, Some(false)));
        assert!(!resolution_metadata(false, true, Some(true)));
        assert!(!resolution_metadata(true, false, None));
        assert!(takes_models(0));
        assert!(!takes_models(1));
    }
}
