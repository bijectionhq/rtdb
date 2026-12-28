//! Pure verified admission, staging, memory-bound, and visibility steps for `live/transaction.rs`.
//!
//! Covers write-admission and delete-unit eligibility, event position invariants,
//! non-empty batch checks, concatenation eligibility, table visibility, segment freshness,
//! SQL column conflict checks, placement declaration gating, and checked memory reservation bounds.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a buffered event can accept write admission (has none yet and is not redacted).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_admission && !is_redacted),
))]
pub fn event_accepts_admission(has_admission: bool, is_redacted: bool) -> bool {
    !has_admission && !is_redacted
}

/// Whether a staged delete can attach erasure units (no trailing batch and last event is a plain delete).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_last_batch && last_is_plain_delete),
))]
pub fn delete_event_accepts_units(has_last_batch: bool, last_is_plain_delete: bool) -> bool {
    !has_last_batch && last_is_plain_delete
}

/// Whether an incoming event leaves commit and event positions unassigned for the transaction buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (commit_position == 0u64 && !has_position),
))]
pub fn event_positions_unassigned(commit_position: u64, has_position: bool) -> bool {
    commit_position == 0 && !has_position
}

/// Computes the checked memory charge `doc_bytes + admission_bytes + 4096 + schema_len + table_len` for one staged event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int
            == doc_bytes as int + admission_bytes as int + 4096 + schema_len as int + table_len as int,
        out is None ==> doc_bytes as int + admission_bytes as int + 4096 + schema_len as int + table_len as int
            > usize::MAX as int,
))]
pub fn event_admission_bytes(
    doc_bytes: usize,
    admission_bytes: usize,
    schema_len: usize,
    table_len: usize,
) -> Option<usize> {
    let a = match doc_bytes.checked_add(admission_bytes) {
        Some(v) => v,
        None => return None,
    };
    let b = match a.checked_add(4096) {
        Some(v) => v,
        None => return None,
    };
    let c = match b.checked_add(schema_len) {
        Some(v) => v,
        None => return None,
    };
    c.checked_add(table_len)
}

/// Computes the checked batch header reservation `schema_len + table_len + 4096`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == schema_len as int + table_len as int + 4096,
        out is None ==> schema_len as int + table_len as int + 4096 > usize::MAX as int,
))]
pub fn batch_header_reservation_bytes(schema_len: usize, table_len: usize) -> Option<usize> {
    let name_len = match schema_len.checked_add(table_len) {
        Some(v) => v,
        None => return None,
    };
    name_len.checked_add(4096)
}

/// Whether an unpositioned Arrow batch contains at least one row to stage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 0usize),
))]
pub fn batch_has_rows(rows: usize) -> bool {
    rows > 0
}

/// Whether a staged batch can concatenate directly with subsequent batches (no assembled differing schemas).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !has_assembled_declarations,
))]
pub fn batch_can_concat(has_assembled_declarations: bool) -> bool {
    !has_assembled_declarations
}

/// Whether a table is visible through the transaction buffer (pending locally or present in the base).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_pending || in_base),
))]
pub fn table_visible_in_buffer(has_pending: bool, in_base: bool) -> bool {
    has_pending || in_base
}

/// Whether a cached transaction segment already reflects both the write position and declared types.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (done_eq_position && declared_eq),
))]
pub fn segment_is_current(done_eq_position: bool, declared_eq: bool) -> bool {
    done_eq_position && declared_eq
}

/// Whether a `CREATE TABLE` column conflicts with an earlier SQL declaration in the same transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_declared && !types_equal),
))]
pub fn sql_column_conflicts(has_declared: bool, types_equal: bool) -> bool {
    has_declared && !types_equal
}

/// Whether a column declaration matches the existing pending type and needs no merge or reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_existing && types_equal),
))]
pub fn column_type_unchanged(has_existing: bool, types_equal: bool) -> bool {
    has_existing && types_equal
}

/// Whether a non-home placement class requires recording a placement declaration on the transaction buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !is_home,
))]
pub fn placement_requires_declaration(is_home: bool) -> bool {
    !is_home
}

/// Both coordinates must match before a pending SQL declaration can shadow the snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> schema@ == wanted_schema@ && name@ == wanted_name@,
))]
pub(crate) fn declares_table(schema: &str, name: &str, wanted_schema: &str, wanted_name: &str) -> bool {
    schema == wanted_schema && name == wanted_name
}
