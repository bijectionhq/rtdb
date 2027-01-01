//! Pure verified decision steps carved from `format/src/batch.rs`.
//!
//! Covers row-bounds checks, event-page header and layout budget arithmetic, tombstone and
//! put-batch input validation, put compaction and shared-backing settlement plans, optional
//! position-layout resolution, redacted-leg inclusion, put-column build routing, event read
//! reservation accounting, retry-horizon and spill-range guards, and empty recency attachment.
//!
//! `verification/verus/format_col_engine_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Tag mirroring `EventPositionLayout` for pure position-column encoding decisions.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PositionLayoutTag {
    Unpositioned,
    Positioned,
    Mixed,
}

/// Resolution of how `with_event_positions` handles the optional event-position column.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PositionLayoutAction {
    Omit,
    CheckUnpositioned,
    EncodePositioned,
    EncodeMixed,
}

/// Strategy for encoding values of one put column after fast-path gather/selected attempts.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PutEncodeMode {
    FundedCopy,
    FundedBuild,
    PlainCopy,
    PlainBuild,
}

/// Only inspect a put schema when its logical type is still missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_put && !cached),
))]
pub fn needs_put_seed(has_put: bool, cached: bool) -> bool {
    has_put && !cached
}

/// Both representations of the put types must cover exactly the Arrow children.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (children == named && children == ordered),
))]
pub fn put_seed_widths_match(children: usize, named: usize, ordered: usize) -> bool {
    children == named && children == ordered
}

#[cfg(test)]
#[test]
fn put_seed_requires_an_uncached_put_and_both_widths() {
    assert!(needs_put_seed(true, false));
    assert!(!needs_put_seed(true, true));
    assert!(!needs_put_seed(false, false));
    assert!(!needs_put_seed(false, true));
    assert!(put_seed_widths_match(0, 0, 0));
    assert!(put_seed_widths_match(2, 2, 2));
    assert!(!put_seed_widths_match(2, 1, 2));
    assert!(!put_seed_widths_match(2, 2, 3));
    assert!(!put_seed_widths_match(2, 1, 1));
}

/// Whether a row index lies strictly within a batch of `len` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> row < len,
))]
pub fn row_in_bounds(row: usize, len: usize) -> bool {
    row < len
}

/// Checked total reservation for event page headers (`rows * 256 + 65_536 + metadata`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == (rows as int) * 256 + 65_536 + (metadata as int)),
        out is None <==> (rows as int) * 256 + 65_536 + (metadata as int) > usize::MAX as int,
))]
pub fn event_charges_bound(rows: usize, metadata: usize) -> Option<usize> {
    if rows > usize::MAX / 256 {
        return None;
    }
    let row_bytes = rows * 256;
    if row_bytes > usize::MAX - 65_536 {
        return None;
    }
    let headers = row_bytes + 65_536;
    if metadata > usize::MAX - headers {
        return None;
    }
    Some(metadata + headers)
}

/// Whether `types_bytes` and `layout_bytes` fit together inside `max_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (types_bytes <= max_bytes && layout_bytes <= max_bytes - types_bytes),
))]
pub fn layout_fits_budget(types_bytes: usize, layout_bytes: usize, max_bytes: usize) -> bool {
    types_bytes <= max_bytes && layout_bytes <= max_bytes - types_bytes
}

/// Validates tombstone IID width, null count, and optional delete-interval count agreement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            value_width == 16
            && null_count == 0
            && match intervals_len {
                Some(n) => n == iids_len,
                None => true,
            }
        ),
))]
pub fn tombstone_inputs_valid(
    iids_len: usize,
    value_width: i32,
    null_count: usize,
    intervals_len: Option<usize>,
) -> bool {
    if value_width != 16 || null_count != 0 {
        return false;
    }
    match intervals_len {
        Some(n) => n == iids_len,
        None => true,
    }
}

/// Validates that put-batch documents and headers agree on count, nullability, struct kind, and ops.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            doc_len == headers_len
            && null_count == 0
            && is_struct
            && all_valid_headers
        ),
))]
pub fn put_batch_inputs_valid(
    doc_len: usize,
    headers_len: usize,
    null_count: usize,
    is_struct: bool,
    all_valid_headers: bool,
) -> bool {
    doc_len == headers_len && null_count == 0 && is_struct && all_valid_headers
}

/// Initial selected-byte estimate (`rows * 64 + 4096`) for put-batch compaction evaluation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == (rows as int) * 64 + 4096),
        out is None <==> (rows as int) * 64 + 4096 > usize::MAX as int,
))]
pub fn put_compaction_initial_selected(rows: usize) -> Option<usize> {
    if rows > usize::MAX / 64 {
        return None;
    }
    let scaled = rows * 64;
    if scaled > usize::MAX - 4096 {
        return None;
    }
    Some(scaled + 4096)
}

/// Whether put-batch compaction measurement must inspect cells (hidden rows or below retained size).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (hidden || selected < retained),
))]
pub fn put_compaction_scan_continues(hidden: bool, selected: usize, retained: usize) -> bool {
    hidden || selected < retained
}

/// Computes shared-backing accounting `(shared, shared_bytes, layout_bytes, document_bytes)` for `put_batch`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((shared, shared_bytes, layout_bytes, document_bytes)) ==> (
            shared == (funded && !copied)
            && shared_bytes == if funded && !copied { doc_buffer_bytes } else { 0 }
            && layout_bytes == if funded && !copied { doc_layout_bytes } else { 0 }
            && document_bytes == doc_array_bytes - shared_bytes
        ),
        out is None <==> (funded && !copied && doc_array_bytes < doc_buffer_bytes),
))]
pub fn put_batch_shared_plan(
    funded: bool,
    copied: bool,
    doc_array_bytes: usize,
    doc_buffer_bytes: usize,
    doc_layout_bytes: usize,
) -> Option<(bool, usize, usize, usize)> {
    let shared = funded && !copied;
    let shared_bytes = if shared { doc_buffer_bytes } else { 0 };
    let layout_bytes = if shared { doc_layout_bytes } else { 0 };
    if doc_array_bytes < shared_bytes {
        return None;
    }
    Some((shared, shared_bytes, layout_bytes, doc_array_bytes - shared_bytes))
}

/// Checked memory bound for `put_batch` header columns, documents, keys, and layout overhead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int
                == (rows as int) * (row_bytes as int)
                    + (document_bytes as int)
                    + (keys_bytes as int)
                    + (layout_bytes as int)
                    + 4096
        ),
        row_bytes > 0 ==> (
            out is None <==> (
                (rows as int) * (row_bytes as int)
                    + (document_bytes as int)
                    + (keys_bytes as int)
                    + (layout_bytes as int)
                    + 4096
                    > usize::MAX as int
            )
        ),
))]
pub fn put_batch_header_bound(
    rows: usize,
    row_bytes: usize,
    document_bytes: usize,
    keys_bytes: usize,
    layout_bytes: usize,
) -> Option<usize> {
    let header_bytes = if row_bytes == 0 {
        0usize
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod(usize::MAX as int, row_bytes as int);
            let q = (usize::MAX as int) / (row_bytes as int);
            let r = (usize::MAX as int) % (row_bytes as int);
            assert(((rows as int) <= q) <==> ((rows as int) * (row_bytes as int) <= (usize::MAX as int))) by (nonlinear_arith)
                requires
                    row_bytes > 0usize,
                    usize::MAX as int == (row_bytes as int) * q + r,
                    0 <= r < row_bytes as int;
        }
        if rows > usize::MAX / row_bytes {
            return None;
        } else {
            rows * row_bytes
        }
    };
    if header_bytes > usize::MAX - document_bytes {
        return None;
    }
    let a = header_bytes + document_bytes;
    if a > usize::MAX - keys_bytes {
        return None;
    }
    let b = a + keys_bytes;
    if b > usize::MAX - layout_bytes {
        return None;
    }
    let c = b + layout_bytes;
    if c > usize::MAX - 4096 {
        return None;
    }
    Some(c + 4096)
}

/// Checked final retained-byte settlement `batch_bytes - shared_bytes + layout_bytes` for `put_batch`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (
            batch_bytes >= shared_bytes
            && v as int == (batch_bytes as int) - (shared_bytes as int) + (layout_bytes as int)
        ),
        out is None <==> (
            batch_bytes < shared_bytes
            || (batch_bytes - shared_bytes) as int + (layout_bytes as int) > usize::MAX as int
        ),
))]
pub fn put_batch_retained_bytes(
    batch_bytes: usize,
    shared_bytes: usize,
    layout_bytes: usize,
) -> Option<usize> {
    if batch_bytes < shared_bytes {
        return None;
    }
    let net = batch_bytes - shared_bytes;
    if net > usize::MAX - layout_bytes {
        return None;
    }
    Some(net + layout_bytes)
}

/// Resolves the action for `with_event_positions` from an optional declared layout and row scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Omit <==> (declared is None && all_none),
        out is CheckUnpositioned <==> (declared matches Some(PositionLayoutTag::Unpositioned)),
        out is EncodePositioned <==> (
            (declared matches Some(PositionLayoutTag::Positioned))
            || (declared is None && !all_none)
        ),
        out is EncodeMixed <==> (declared matches Some(PositionLayoutTag::Mixed)),
))]
pub fn resolve_position_layout(
    declared: Option<PositionLayoutTag>,
    all_none: bool,
) -> PositionLayoutAction {
    match declared {
        Some(PositionLayoutTag::Unpositioned) => PositionLayoutAction::CheckUnpositioned,
        Some(PositionLayoutTag::Positioned) => PositionLayoutAction::EncodePositioned,
        Some(PositionLayoutTag::Mixed) => PositionLayoutAction::EncodeMixed,
        None => {
            if all_none {
                PositionLayoutAction::Omit
            } else {
                PositionLayoutAction::EncodePositioned
            }
        }
    }
}

/// Whether the operation union must include the `redacted` leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (redacted_count > 0 || declared_redacted_leg),
))]
pub fn include_redacted_leg(redacted_count: i32, declared_redacted_leg: bool) -> bool {
    redacted_count > 0 || declared_redacted_leg
}

/// Selects the put-column value encoder based on copy mode and memory-budget presence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is FundedCopy <==> (has_memory && copy),
        out is FundedBuild <==> (has_memory && !copy),
        out is PlainCopy <==> (!has_memory && copy),
        out is PlainBuild <==> (!has_memory && !copy),
))]
pub fn put_encode_mode(copy: bool, has_memory: bool) -> PutEncodeMode {
    if has_memory {
        if copy { PutEncodeMode::FundedCopy } else { PutEncodeMode::FundedBuild }
    } else if copy {
        PutEncodeMode::PlainCopy
    } else {
        PutEncodeMode::PlainBuild
    }
}

/// Checked envelope byte estimate for reading one event row (struct + 512 + key + admission + units).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (
            v as int == (header_size as int) + 512 + (key_len as int) + (admission_len as int) + (units_len as int)
        ),
        out is None <==> (
            (header_size as int) + 512 + (key_len as int) + (admission_len as int) + (units_len as int)
                > usize::MAX as int
        ),
))]
pub fn event_read_envelope_bytes(
    header_size: usize,
    key_len: usize,
    admission_len: usize,
    units_len: usize,
) -> Option<usize> {
    if header_size > usize::MAX - 512 {
        return None;
    }
    let a = header_size + 512;
    if a > usize::MAX - key_len {
        return None;
    }
    let b = a + key_len;
    if b > usize::MAX - admission_len {
        return None;
    }
    let c = b + admission_len;
    if c > usize::MAX - units_len {
        return None;
    }
    Some(c + units_len)
}

/// Checked accumulator step `bytes + cell + name_len + 256` for projected put-column read reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == (bytes as int) + (cell as int) + (name_len as int) + 256),
        out is None <==> ((bytes as int) + (cell as int) + (name_len as int) + 256 > usize::MAX as int),
))]
pub fn event_read_column_bytes(bytes: usize, cell: usize, name_len: usize) -> Option<usize> {
    if bytes > usize::MAX - cell {
        return None;
    }
    let a = bytes + cell;
    if a > usize::MAX - name_len {
        return None;
    }
    let b = a + name_len;
    if b > usize::MAX - 256 {
        return None;
    }
    Some(b + 256)
}

/// Whether `append_put_admission` may attach an admission to a single unadmitted put batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (rows == 1 && !has_existing_column),
))]
pub fn put_admission_allowed(rows: usize, has_existing_column: bool) -> bool {
    rows == 1 && !has_existing_column
}

/// Checked reservation `rows * per_row + overhead` for evidence or retry-horizon columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == (rows as int) * (per_row as int) + (overhead as int)),
        per_row > 0 ==> (
            out is None <==> ((rows as int) * (per_row as int) + (overhead as int) > usize::MAX as int)
        ),
))]
pub fn linear_column_bytes(rows: usize, per_row: usize, overhead: usize) -> Option<usize> {
    let scaled = if per_row == 0 {
        0usize
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod(usize::MAX as int, per_row as int);
            let q = (usize::MAX as int) / (per_row as int);
            let r = (usize::MAX as int) % (per_row as int);
            assert(((rows as int) <= q) <==> ((rows as int) * (per_row as int) <= (usize::MAX as int))) by (nonlinear_arith)
                requires
                    per_row > 0usize,
                    usize::MAX as int == (per_row as int) * q + r,
                    0 <= r < per_row as int;
        }
        if rows > usize::MAX / per_row {
            return None;
        } else {
            rows * per_row
        }
    };
    if scaled > usize::MAX - overhead {
        return None;
    }
    Some(scaled + overhead)
}

/// The schema charge before gathering cells or relaying a source through a different layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> n == field * 8 + 4096,
    out is None <==> field * 8 + 4096 > usize::MAX,
))]
pub fn copy_schema_bytes(field: usize) -> Option<usize> {
    linear_column_bytes(field, 8, 4096)
}

/// Read the consecutive offsets of a list or map. Arrow owns the ordering of the offsets.
#[allow(clippy::indexing_slicing, reason = "Both indices are bounded by the remaining length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> row + 1 < offsets@.len() && offsets@[row as int] >= 0 && offsets@[row + 1] >= 0,
    out matches Some(span) ==> span.start == offsets@[row as int] && span.end == offsets@[row + 1],
))]
pub fn rows_of(offsets: &[i32], row: usize) -> Option<std::ops::Range<usize>> {
    if row >= offsets.len() || offsets.len() - row < 2 { return None; }
    let start = offsets[row];
    let end = offsets[row + 1];
    if start < 0 || end < 0 { return None; }
    Some(start as usize..end as usize)
}

#[cfg(test)]
#[test]
fn gather_uses_both_offsets_and_never_wraps_its_charge() {
    assert_eq!(rows_of(&[0, 3, 5], 1), Some(3..5));
    assert_eq!(rows_of(&[3, 3], 0), Some(3..3));
    assert_eq!(rows_of(&[3], 0), None);
    assert_eq!(rows_of(&[0, 1], usize::MAX), None);
    assert_eq!(rows_of(&[-1, 0], 0), None);
    assert_eq!(rows_of(&[0, -1], 0), None);
    let last = (usize::MAX - 4096) / 8;
    assert_eq!(copy_schema_bytes(last), Some(usize::MAX - 7));
    assert_eq!(copy_schema_bytes(last + 1), None);
    assert_eq!(copy_schema_bytes(last).and_then(|bytes| spill_column_cell_bound(bytes, 8)), None);
}

/// Whether a spill-compaction range set passes its header-level layout preconditions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_first && !iid_is_ree && put_unencoded),
))]
pub fn spill_ranges_header_ok(has_first: bool, iid_is_ree: bool, put_unencoded: bool) -> bool {
    has_first && !iid_is_ree && put_unencoded
}

/// Adds the bytes of one copied cell to the reservation of its column. `cell_bytes` already bounds its payload and places,
/// and the copy takes its room once, so nothing multiplies it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == (bound as int) + (cell_bytes as int)),
        out is None <==> ((bound as int) + (cell_bytes as int) > usize::MAX as int),
))]
pub fn spill_column_cell_bound(bound: usize, cell_bytes: usize) -> Option<usize> {
    if bound > usize::MAX - cell_bytes {
        return None;
    }
    Some(bound + cell_bytes)
}

/// Whether `event_batch_with_recency` must insert an empty `_recency` column on an empty page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (recency && events_empty),
))]
pub fn needs_empty_recency_column(recency: bool, events_empty: bool) -> bool {
    recency && events_empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires alignment > 0,
    ensures
        out < alignment,
        out == 0 <==> len % alignment == 0,
        out != 0 ==> out + len % alignment == alignment,
))]
pub fn slab_padding(len: usize, alignment: usize) -> usize {
    let remainder = len % alignment;
    if remainder == 0 { 0 } else { alignment - remainder }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end,
    ensures out.0 == start, out.0 + out.1 == end,
))]
pub fn slab_span(start: usize, end: usize) -> (usize, usize) {
    (start, end - start)
}

/// Capacity hint including the writer's slack, independent of the final allocation charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires origin_width + position_width + 97 <= usize::MAX,
    ensures
        out == 16 + 3 * 8 + 1 + 4 + 32
            + (if general { 8int } else { 0int })
            + (if recency { 8int } else { 0int })
            + (if commits { 4int } else { 0int })
            + origin_width + position_width,
))]
pub fn slab_row_bytes(general: bool, recency: bool, commits: bool, origin_width: usize, position_width: usize) -> usize {
    let base = if general { 85usize } else { 77usize };
    let times = if recency { 8usize } else { 0usize };
    let positions = if commits { 4usize } else { 0usize };
    base + times + positions + origin_width + position_width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> id == selected && put,
))]
pub fn selected_put_leg(id: i8, selected: i8, put: bool) -> bool {
    id == selected && put
}

/// Whether a page of `written` columns keeps the schema of an earlier one of `held` columns. The first `same` columns of
/// the two have the same names. `operations` says that the page took its operation union from that schema, `plain` that
/// the schema has no metadata, and `positions` that its position column is nullable exactly where the page's is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> operations && plain && positions && same == written && same == held,
))]
pub fn keeps_schema(operations: bool, plain: bool, positions: bool, written: usize, held: usize, same: usize) -> bool {
    operations && plain && positions && same == written && same == held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> keys || nonzero_commit,
))]
pub fn needs_commit_column(keys: bool, nonzero_commit: bool) -> bool {
    keys || nonzero_commit
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FundedPositions {
    Omit,
    Positioned,
    Mixed,
    UnexpectedPosition,
    MissingPosition,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Omit <==> (action is Omit || (action is CheckUnpositioned && all_none)),
        out is UnexpectedPosition <==> (action is CheckUnpositioned && !all_none),
        out is MissingPosition <==> (action is EncodePositioned && any_none),
        out is Positioned <==> (action is EncodePositioned && !any_none),
        out is Mixed <==> action is EncodeMixed,
))]
pub fn funded_positions(action: PositionLayoutAction, all_none: bool, any_none: bool) -> FundedPositions {
    match action {
        PositionLayoutAction::Omit => FundedPositions::Omit,
        PositionLayoutAction::CheckUnpositioned => {
            if all_none { FundedPositions::Omit } else { FundedPositions::UnexpectedPosition }
        }
        PositionLayoutAction::EncodePositioned => {
            if any_none { FundedPositions::MissingPosition } else { FundedPositions::Positioned }
        }
        PositionLayoutAction::EncodeMixed => FundedPositions::Mixed,
    }
}
