//! Pure verified decision steps for `unit_store.rs`.
//!
//! Covers page read executor selection, recovery shipment gating and record verification, sealer admission and claim tagging,
//! plaintext put routing, tiered read fallback, view composition bounds, coalesced scan window
//! eligibility, chunk-open error continuation, and provider read/list dispatch.
//!
//! `verification/verus/infra_engine_steps` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Prefer the executor bound to the opening runtime when the store clock provides one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        current matches Some(bound) ==> out == bound,
        current is None ==> out == clock,
))]
pub(crate) fn page_executor<'a, T>(current: Option<&'a T>, clock: &'a T) -> &'a T {
    match current {
        Some(bound) => bound,
        None => clock,
    }
}

/// Decision before shipping a recovery object from serving storage.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryShipGate {
    LocalHistory,
    InvalidFamily,
    Ship,
}

/// Decides whether a recovery shipment checks local history, rejects the key family, or ships.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is LocalHistory <==> !has_history,
        out is InvalidFamily <==> has_history && !family_ships,
        out is Ship <==> has_history && family_ships,
))]
pub fn recovery_ship_gate(has_history: bool, family_ships: bool) -> RecoveryShipGate {
    if !has_history {
        RecoveryShipGate::LocalHistory
    } else if !family_ships {
        RecoveryShipGate::InvalidFamily
    } else {
        RecoveryShipGate::Ship
    }
}

/// Decision after comparing stored serving bytes against the recorded digest for recovery shipment.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryRecordOutcome {
    SendCopy,
    CheckExistingCopy,
    PropagateError,
}

/// Classifies the result of `hold_to_record` during recovery object shipment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SendCopy <==> hold_ok,
        out is CheckExistingCopy <==> !hold_ok && unlike_record,
        out is PropagateError <==> !hold_ok && !unlike_record,
))]
pub fn recovery_record_outcome(hold_ok: bool, unlike_record: bool) -> RecoveryRecordOutcome {
    if hold_ok {
        RecoveryRecordOutcome::SendCopy
    } else if unlike_record {
        RecoveryRecordOutcome::CheckExistingCopy
    } else {
        RecoveryRecordOutcome::PropagateError
    }
}

/// Whether the observed sealed byte length matches the length declared in the unit header.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed_len == header_sealed_len),
))]
pub fn unit_length_matches_header(observed_len: u64, header_sealed_len: u64) -> bool {
    observed_len == header_sealed_len
}

/// Whether opening one chunk in `open_what_is_left` may proceed to the next chunk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (open_ok || key_punctured),
))]
pub fn chunk_open_continues(open_ok: bool, key_punctured: bool) -> bool {
    open_ok || key_punctured
}

/// Precheck result before a store constructs a `Sealer` for a unit upload.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealerPrecheck {
    InvalidKey,
    ForeignKeyring,
    UnsealedFamily,
    UntaggedUpload,
    Ready,
}

/// Validates key shape, keyring ownership, lineage confinement, family sealability, and sealing handle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidKey <==> is_page_view,
        out is ForeignKeyring <==> !is_page_view && has_sealing && (!belongs_to_keys || !lineage_matches),
        out is UnsealedFamily <==> !is_page_view && !(has_sealing && (!belongs_to_keys || !lineage_matches)) && !family_sealed,
        out is UntaggedUpload <==> !is_page_view && !has_sealing && family_sealed,
        out is Ready <==> !is_page_view && has_sealing && belongs_to_keys && lineage_matches && family_sealed,
))]
pub fn sealer_precheck(
    is_page_view: bool,
    has_sealing: bool,
    belongs_to_keys: bool,
    lineage_matches: bool,
    family_sealed: bool,
) -> SealerPrecheck {
    if is_page_view {
        SealerPrecheck::InvalidKey
    } else if has_sealing && (!belongs_to_keys || !lineage_matches) {
        SealerPrecheck::ForeignKeyring
    } else if !family_sealed {
        SealerPrecheck::UnsealedFamily
    } else if !has_sealing {
        SealerPrecheck::UntaggedUpload
    } else {
        SealerPrecheck::Ready
    }
}

/// Whether a store's `sealer` must tag the upload claim before sealing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_claim && has_tag),
))]
pub fn sealer_needs_claim_tag(is_claim: bool, has_tag: bool) -> bool {
    is_claim && has_tag
}

/// Whether a view read should try the node-local read tiers before reading directly from the provider.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_tiers && !fresh),
))]
pub fn use_tiered_view(has_tiers: bool, fresh: bool) -> bool {
    has_tiers && !fresh
}

/// Each reservation retains just the requested bytes. A coalesced window funds its scratch separately.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == length, out.1 == 0,
))]
pub(crate) fn read_allocation(length: usize) -> (usize, usize) {
    (length, 0)
}

/// Whether a byte range `[start, end)` lies within an object of length `length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (start <= end && end <= length),
))]
pub fn valid_byte_range(start: u64, end: u64, length: u64) -> bool {
    start <= end && end <= length
}

/// Whether a composed view must verify its base header at the provider because no base page opened.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !base_opened,
))]
pub fn view_needs_header_check(base_opened: bool) -> bool {
    !base_opened
}

/// Outcome of validating a unit copy read from a peer or provider against an expected plaintext digest.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerCopyOutcome {
    KeepAndReturn,
    FallbackToProvider,
}

/// Decides whether a zone peer's opened copy is kept and returned or discarded in favor of the provider.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is KeepAndReturn <==> verified,
        out is FallbackToProvider <==> !verified,
))]
pub fn peer_copy_outcome(verified: bool) -> PeerCopyOutcome {
    if verified {
        PeerCopyOutcome::KeepAndReturn
    } else {
        PeerCopyOutcome::FallbackToProvider
    }
}

/// Storage space classification for routing plaintext `put` calls.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PutSpace {
    Immutable,
    Register,
    UnitOrLease,
}

/// Concrete routing decision for `UnitStore::put` after root-of-positions checks.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PutSpaceAction {
    PublishImmutable,
    CreateRegister,
    RejectInvalid,
}

/// Routes a non-root `put` call according to its family's storage space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PublishImmutable <==> space is Immutable,
        out is CreateRegister <==> space is Register,
        out is RejectInvalid <==> space is UnitOrLease,
))]
pub fn put_space_action(space: PutSpace) -> PutSpaceAction {
    match space {
        PutSpace::Immutable => PutSpaceAction::PublishImmutable,
        PutSpace::Register => PutSpaceAction::CreateRegister,
        PutSpace::UnitOrLease => PutSpaceAction::RejectInvalid,
    }
}

/// Whether an occupied `put` (root or register) succeeds as an idempotent retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (created || (has_existing && bytes_match)),
))]
pub fn put_occupied_admitted(created: bool, has_existing: bool, bytes_match: bool) -> bool {
    created || (has_existing && bytes_match)
}

/// Bypass affects fills only. Either local tier can serve an existing sealed range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_unit && (nvme || tiers)),
))]
pub(crate) fn scan_cache_available(nvme: bool, tiers: bool, is_unit: bool) -> bool {
    (nvme || tiers) && is_unit
}

/// Whether a scan read is eligible to coalesce its ranges into a single sealed window read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_tiers && range_count >= 1 && is_sealed_family && !is_page_view),
))]
pub fn scan_window_eligible(
    has_tiers: bool,
    range_count: usize,
    is_sealed_family: bool,
    is_page_view: bool,
) -> bool {
    has_tiers && range_count >= 1 && is_sealed_family && !is_page_view
}

/// Whether one scan range is non-empty and within the object length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (start < end && end <= length),
))]
pub fn scan_range_valid(start: u64, end: u64, length: u64) -> bool {
    start < end && end <= length
}

/// Whether two adjacent scan ranges are strictly contiguous (`prev_end == next_start`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prev_end == next_start),
))]
pub fn scan_ranges_contiguous(prev_end: u64, next_start: u64) -> bool {
    prev_end == next_start
}

/// Whether the sealed bytes read for a coalesced scan window match the expected physical span length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed_len == expected_len),
))]
pub fn scan_window_complete(observed_len: usize, expected_len: usize) -> bool {
    observed_len == expected_len
}

/// Kind of post-read verification requested by `ObjectRead`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadVerifyKind {
    None,
    Digest,
    ExactLength,
}

/// Verification result for bytes returned by `ProviderBackend::read_object`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadVerifyOutcome {
    Ok,
    DigestMismatch,
    LengthMismatch,
}

/// Checks whether bytes read from the provider satisfy the requested digest or exact-length check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> (
            kind is None
            || (kind is Digest && digest_matches)
            || (kind is ExactLength && observed_len == expected_len)
        ),
        out is DigestMismatch <==> kind is Digest && !digest_matches,
        out is LengthMismatch <==> kind is ExactLength && observed_len != expected_len,
))]
pub fn verify_read_outcome(
    kind: ReadVerifyKind,
    digest_matches: bool,
    observed_len: usize,
    expected_len: usize,
) -> ReadVerifyOutcome {
    match kind {
        ReadVerifyKind::None => ReadVerifyOutcome::Ok,
        ReadVerifyKind::Digest => {
            if digest_matches {
                ReadVerifyOutcome::Ok
            } else {
                ReadVerifyOutcome::DigestMismatch
            }
        }
        ReadVerifyKind::ExactLength => {
            if observed_len == expected_len {
                ReadVerifyOutcome::Ok
            } else {
                ReadVerifyOutcome::LengthMismatch
            }
        }
    }
}

/// Dispatch mode for `ProviderBackend::list`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListDispatch {
    AllSpaces,
    OneSpace,
    EmptyUnknown,
}

/// Selects how `ProviderBackend::list` enumerates objects for an optional directory key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AllSpaces <==> !has_directory,
        out is OneSpace <==> has_directory && has_space,
        out is EmptyUnknown <==> has_directory && !has_space,
))]
pub fn list_dispatch(has_directory: bool, has_space: bool) -> ListDispatch {
    if !has_directory {
        ListDispatch::AllSpaces
    } else if has_space {
        ListDispatch::OneSpace
    } else {
        ListDispatch::EmptyUnknown
    }
}

/// Whether `ProviderBackend::list` appends the archive manifest head entry to its listing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_directory && has_manifest),
))]
pub fn list_appends_manifest(has_directory: bool, has_manifest: bool) -> bool {
    has_directory && has_manifest
}

/// Whether a register slice `[start, end)` fits within a buffer of `len` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (start <= end && end <= len),
))]
pub fn valid_register_slice(start: usize, end: usize, len: usize) -> bool {
    start <= end && end <= len
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.start == 0 && out.end == 2,
))]
pub(crate) fn sealing_rounds() -> std::ops::Range<usize> {
    0..2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> layout == source,
))]
pub(crate) fn tiles_source(layout: u64, source: u64) -> bool {
    layout == source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if valid && adjacent { Some(span) } else { None },
))]
pub(crate) fn scan_span<T>(valid: bool, adjacent: bool, span: T) -> Option<T> {
    if valid && adjacent { Some(span) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if matches_digest { Some(bytes) } else { None },
))]
pub(crate) fn checked_digest<T>(matches_digest: bool, bytes: T) -> Option<T> {
    if matches_digest { Some(bytes) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count <= limit && repeats != Some(true),
))]
pub(crate) fn listing_valid(count: usize, limit: usize, repeats: Option<bool>) -> bool {
    count <= limit && match repeats { Some(same) => !same, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length_known && !resident,
))]
pub(crate) fn prefetch_needed(length_known: bool, resident: bool) -> bool {
    length_known && !resident
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> absent,
))]
pub(crate) fn checked_delete(absent: bool) -> Option<()> {
    if absent { Some(()) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if verified_header == Some(false) { None } else { Some(bytes) },
))]
pub(crate) fn view_copy<T>(verified_header: Option<bool>, bytes: T) -> Option<T> {
    match verified_header {
        Some(false) => None,
        Some(true) | None => Some(bytes),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> start <= at < end && limit - replacement == end - start,
        out matches Some(offset) ==> offset == replacement + (at - start) && replacement <= offset < limit,
))]
pub(crate) fn patch_offset(start: u64, end: u64, replacement: u64, limit: u64, at: u64) -> Option<u64> {
    if at < start || at >= end || limit < replacement || limit - replacement != end - start { return None; }
    Some(replacement + (at - start))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> end < limit && !patched,
))]
pub(crate) fn coalesce_base(end: u64, limit: u64, patched: bool) -> bool {
    end < limit && !patched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires checked matches Err(e) ==> call_requires(mismatch, (&e,)),
    ensures
        checked is Ok ==> out matches Ok(None),
        checked matches Err(e) ==> {
            ||| call_ensures(mismatch, (&e,), true) && out == Result::<Option<E>, E>::Ok(Some(e))
            ||| call_ensures(mismatch, (&e,), false) && out == Result::<Option<E>, E>::Err(e)
        },
))]
pub(crate) fn matching_copy<T, E>(checked: Result<T, E>, mismatch: impl FnOnce(&E) -> bool) -> Result<Option<E>, E> {
    match checked {
        Ok(_) => Ok(None),
        Err(error) => match recovery_record_outcome(false, mismatch(&error)) {
            RecoveryRecordOutcome::CheckExistingCopy => Ok(Some(error)),
            RecoveryRecordOutcome::PropagateError | RecoveryRecordOutcome::SendCopy => Err(error),
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if claims { tag } else { None },
))]
pub(crate) fn claim_tag<T>(claims: bool, tag: Option<T>) -> Option<T> {
    if sealer_needs_claim_tag(claims, tag.is_some()) { tag } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_layout { Some(header) } else { None },
))]
pub(crate) fn checked_layout<T>(same_layout: bool, header: T) -> Option<T> {
    if same_layout { Some(header) } else { None }
}
