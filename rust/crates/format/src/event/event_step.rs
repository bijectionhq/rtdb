//! Pure verified decision and accounting steps for `event.rs`.
//!
//! Covers change-key phase predicates and digest-slice length bounds, admission
//! and decision-binding length validation, document/stored byte accounting,
//! put-document presence, put-identity read mode selection, and delete-units
//! visibility gating.
//!
//! `verification/verus/w8_ffc_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Wire phase byte identifying writer change receipts.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WRITER_CHANGE_PHASE: u8 = 1;
/// Wire phase byte identifying exact-image erase repair receipts.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const EXACT_IMAGE_CHANGE_PHASE: u8 = 4;
/// Fixed byte length of a `DecisionBinding` commitment.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DECISION_BINDING_LEN: usize = 64;
/// Total byte length of a change-event receipt key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const CHANGE_KEY_LEN: usize = 32;

/// Whether the leading byte of a 32-byte change key marks a writer change receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first_byte == WRITER_CHANGE_PHASE),
))]
pub fn is_writer_phase(first_byte: u8) -> bool {
    first_byte == WRITER_CHANGE_PHASE
}

/// Whether the leading byte of a 32-byte change key marks an exact-image receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first_byte == EXACT_IMAGE_CHANGE_PHASE),
))]
pub fn is_exact_image_phase(first_byte: u8) -> bool {
    first_byte == EXACT_IMAGE_CHANGE_PHASE
}

/// Number of SHA-256 digest bytes copied into a 32-byte change key starting at `digest_offset`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        digest_offset <= CHANGE_KEY_LEN ==> out as int == CHANGE_KEY_LEN as int - digest_offset as int,
        digest_offset > CHANGE_KEY_LEN ==> out == 0usize,
))]
pub fn digest_copy_len(digest_offset: usize) -> usize {
    if digest_offset <= CHANGE_KEY_LEN {
        CHANGE_KEY_LEN - digest_offset
    } else {
        0
    }
}

/// Whether a raw byte slice has the exact 64-byte length of a `DecisionBinding`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == DECISION_BINDING_LEN),
))]
pub fn decision_binding_len_valid(len: usize) -> bool {
    len == DECISION_BINDING_LEN
}

/// How `EventRef::put_identity` reads a stored `_id` cell.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PutIdentityMode {
    Absent,
    OwnedEntityKey,
    PlainEntityId,
}

/// Selects how `EventRef::put_identity` decodes the `_id` column cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Absent <==> !has_stored_column,
        out is OwnedEntityKey <==> (has_stored_column && has_entity_key),
        out is PlainEntityId <==> (has_stored_column && !has_entity_key),
))]
pub fn put_identity_mode(has_stored_column: bool, has_entity_key: bool) -> PutIdentityMode {
    if !has_stored_column {
        PutIdentityMode::Absent
    } else if has_entity_key {
        PutIdentityMode::OwnedEntityKey
    } else {
        PutIdentityMode::PlainEntityId
    }
}

/// Accumulates one field's conservative document allocation bound: `accumulated + cell_bytes * 4 + field_name_len + 512`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total)
            ==> total as int == accumulated as int + cell_bytes as int * 4 + field_name_len as int + 512,
        out is None
            ==> accumulated as int + cell_bytes as int * 4 + field_name_len as int + 512 > usize::MAX as int,
))]
pub fn document_allocation_step(
    accumulated: usize,
    cell_bytes: usize,
    field_name_len: usize,
) -> Option<usize> {
    let scaled = match cell_bytes.checked_mul(4) {
        Some(v) => v,
        None => return None,
    };
    let with_name = match scaled.checked_add(field_name_len) {
        Some(v) => v,
        None => return None,
    };
    let with_overhead = match with_name.checked_add(512) {
        Some(v) => v,
        None => return None,
    };
    accumulated.checked_add(with_overhead)
}

/// Accumulates exact decoded cell bytes for `PageEvent::document_bytes` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == accumulated as int + cell_bytes as int,
        out is None ==> accumulated as int + cell_bytes as int > usize::MAX as int,
))]
pub fn document_bytes_step(accumulated: usize, cell_bytes: usize) -> Option<usize> {
    accumulated.checked_add(cell_bytes)
}

/// Whether a page event addresses a put document in its page's put leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_put_leg && is_put_op),
))]
pub fn event_has_put_document(has_put_leg: bool, is_put_op: bool) -> bool {
    has_put_leg && is_put_op
}

/// Sums document, header, and side-column bytes for a stored page event without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == document as int + header as int + beside as int,
        out is None ==> document as int + header as int + beside as int > usize::MAX as int,
))]
pub fn stored_event_bytes(document: usize, header: usize, beside: usize) -> Option<usize> {
    let with_header = match document.checked_add(header) {
        Some(v) => v,
        None => return None,
    };
    with_header.checked_add(beside)
}

/// Whether a page event still exposes its delete-units bytes at its row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_delete && retains_admission && row_valid),
))]
pub fn shows_delete_units(is_delete: bool, retains_admission: bool, row_valid: bool) -> bool {
    is_delete && retains_admission && row_valid
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AbsentCell {
    Undefined,
    Null,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Undefined <==> is_nothing,
        out is Null <==> !is_nothing,
))]
pub fn absent_cell(is_nothing: bool) -> AbsentCell {
    if is_nothing { AbsentCell::Undefined } else { AbsentCell::Null }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!keyed_only || is_identity),
))]
pub fn shows_put_cell(keyed_only: bool, is_identity: bool) -> bool {
    !keyed_only || is_identity
}

/// Once the identity column is found, hide the other cells and revoke admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        *final(keyed_only),
        !*final(retains_admission),
        out <==> (!*old(keyed_only) && has_other_cell),
))]
pub fn keep_key_step(keyed_only: &mut bool, retains_admission: &mut bool, has_other_cell: bool) -> bool {
    let removed = !*keyed_only && has_other_cell;
    *keyed_only = true;
    *retains_admission = false;
    removed
}
