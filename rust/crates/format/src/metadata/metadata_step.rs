//! Pure verified decision steps carved from `format/src/metadata.rs`.
//!
//! Covers trie child ordering and bucket counts, recency ceiling monotonicity, leaf/page
//! parity and physical row count checks, point-directory prefix bounds, page-metadata and
//! sketch memory reservations, leaf counter updates, statistics assembly dispatch, direct
//! leaf-span eligibility, typed Arrow statistics selection, and metadata field filtering.
//!
//! `verification/verus/format_col_engine_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Copy strategy for assembling non-struct, non-boolean column statistics spans.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssemblyMode {
    AllNull,
    Empty,
    Nullable,
    Selected,
}

/// Whether `child` precedes `parent` in post-order node numbering and fits in `i32`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (child < parent && child <= i32::MAX as usize),
))]
pub fn child_precedes_parent(child: usize, parent: usize) -> bool {
    child < parent && child <= i32::MAX as usize
}

/// Whether an IID branch has the required four buckets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> len == 4,
))]
pub fn iid_bucket_count_valid(len: usize) -> bool {
    len == 4
}

/// Whether a recency ceiling `upper` is nondecreasing relative to the preceding ceiling `earlier`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match earlier {
            Some(prev) => prev <= upper,
            None => true,
        },
))]
pub fn recency_ceiling_nondecreasing(earlier: Option<i64>, upper: i64) -> bool {
    match earlier {
        Some(prev) => prev <= upper,
        None => true,
    }
}

/// Whether a metadata tree with recency branches enabled may admit a recency branch node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> recency_branches,
))]
pub fn recency_branch_allowed(recency_branches: bool) -> bool {
    recency_branches
}

/// Whether a metadata file's leaf count matches its data file's page count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> leaves == pages,
))]
pub fn leaf_counts_match(leaves: usize, pages: usize) -> bool {
    leaves == pages
}

/// Whether a leaf's `_iid` column summary count agrees with the physical row count in its point route.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (expected_rows <= i64::MAX as usize && match iid_count {
            Some(c) => c == expected_rows as i64,
            None => false,
        }),
))]
pub fn leaf_row_count_matches(iid_count: Option<i64>, expected_rows: usize) -> bool {
    if expected_rows > i64::MAX as usize {
        return false;
    }
    match iid_count {
        Some(c) => c == expected_rows as i64,
        None => false,
    }
}

/// Validates the columns-list field name, nullability, and row-to-page count of run statistics.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_columns_name && null_count == 0 && batch_rows == page_count),
))]
pub fn run_statistics_header_valid(
    is_columns_name: bool,
    null_count: usize,
    batch_rows: usize,
    page_count: usize,
) -> bool {
    is_columns_name && null_count == 0 && batch_rows == page_count
}

/// Whether a point-directory prefix leaves at least one byte for the statistics suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (prefix_length as u64) < file_length,
))]
pub fn point_prefix_fits_file(prefix_length: usize, file_length: u64) -> bool {
    (prefix_length as u64) < file_length
}

/// Whether a read point-directory prefix length matches the published `RunIndexRef` (if any).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match pub_prefix_len {
            Some(expected) => expected as usize == actual_prefix_len,
            None => true,
        },
))]
pub fn point_prefix_matches_publication(
    pub_prefix_len: Option<u32>,
    actual_prefix_len: usize,
) -> bool {
    match pub_prefix_len {
        Some(expected) => expected as usize == actual_prefix_len,
        None => true,
    }
}

/// Whether a metadata or run-statistics Arrow IPC file contains the required single record batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> page_count == 1,
))]
pub fn single_batch_page_count(page_count: usize) -> bool {
    page_count == 1
}

/// Whether a valid-time grain in microseconds is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> grain_micros > 0,
))]
pub fn valid_time_grain_positive(grain_micros: i64) -> bool {
    grain_micros > 0
}

/// Checked base memory reservation `array_bytes * 4 + 65_536 + num_rows * 16` for page metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == (array_bytes as int) * 4 + 65_536 + (num_rows as int) * 16),
        out is None <==> ((array_bytes as int) * 4 + 65_536 + (num_rows as int) * 16 > usize::MAX as int),
))]
pub fn page_metadata_base_bytes(array_bytes: usize, num_rows: usize) -> Option<usize> {
    if array_bytes > usize::MAX / 4 {
        return None;
    }
    let a = array_bytes * 4;
    if a > usize::MAX - 65_536 {
        return None;
    }
    let b = a + 65_536;
    if num_rows > usize::MAX / 16 {
        return None;
    }
    let c = num_rows * 16;
    if b > usize::MAX - c {
        return None;
    }
    Some(b + c)
}

/// Checked per-array reservation addition `bytes + array_len * (32 + sort_bytes) + 4096`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        bloom_k_bytes <= usize::MAX - 32,
    ensures
        out matches Some(v) ==> (
            v as int == (bytes as int)
                + (array_len as int) * (32 + if is_byte_backed { bloom_k_bytes as int } else { 0 })
                + 4096
        ),
        out is None <==> (
            (bytes as int)
                + (array_len as int) * (32 + if is_byte_backed { bloom_k_bytes as int } else { 0 })
                + 4096
                > usize::MAX as int
        ),
))]
pub fn page_metadata_array_bytes(
    bytes: usize,
    array_len: usize,
    is_byte_backed: bool,
    bloom_k_bytes: usize,
) -> Option<usize> {
    let per_row = if is_byte_backed { 32 + bloom_k_bytes } else { 32 };
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(usize::MAX as int, per_row as int);
        let q = (usize::MAX as int) / (per_row as int);
        let r = (usize::MAX as int) % (per_row as int);
        assert(((array_len as int) <= q) <==> ((array_len as int) * (per_row as int) <= (usize::MAX as int))) by (nonlinear_arith)
            requires
                per_row > 0usize,
                usize::MAX as int == (per_row as int) * q + r,
                0 <= r < per_row as int;
    }
    if array_len > usize::MAX / per_row {
        return None;
    }
    let row_bytes = array_len * per_row;
    if bytes > usize::MAX - row_bytes {
        return None;
    }
    let with_rows = bytes + row_bytes;
    if with_rows > usize::MAX - 4096 {
        return None;
    }
    Some(with_rows + 4096)
}

/// Checked sketch-scratch reservation `(name_len + register_bytes + 256) * 2` for one put column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == ((name_len as int) + (register_bytes as int) + 256) * 2),
        out is None <==> (((name_len as int) + (register_bytes as int) + 256) * 2 > usize::MAX as int),
))]
pub fn sketch_entry_bytes(name_len: usize, register_bytes: usize) -> Option<usize> {
    if name_len > usize::MAX - register_bytes {
        return None;
    }
    let a = name_len + register_bytes;
    if a > usize::MAX - 256 {
        return None;
    }
    let b = a + 256;
    if b > usize::MAX / 2 {
        return None;
    }
    Some(b * 2)
}

/// Checked serialization-bound addition `(name_len + sketch_len) * 4 + 64` for one folded sketch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == ((name_len as int) + (sketch_len as int)) * 4 + 64),
        out is None <==> (((name_len as int) + (sketch_len as int)) * 4 + 64 > usize::MAX as int),
))]
pub fn serialization_sketch_bytes(name_len: usize, sketch_len: usize) -> Option<usize> {
    if name_len > usize::MAX - sketch_len {
        return None;
    }
    let a = name_len + sketch_len;
    if a > usize::MAX / 4 {
        return None;
    }
    let b = a * 4;
    if b > usize::MAX - 64 {
        return None;
    }
    Some(b + 64)
}

/// Checked column-count and row-count update when appending a leaf to `MetadataBuilder`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((next_cols, next_rows)) ==> (
            next_cols as int == (col_count as int) + (added_cols as int)
            && next_cols <= i32::MAX as usize
            && added_rows <= i64::MAX as usize
            && next_rows as int == (row_count as int) + (added_rows as int)
            && page_count <= i32::MAX as usize
        ),
        out is None <==> (
            (col_count as int) + (added_cols as int) > i32::MAX as int
            || added_rows > i64::MAX as usize
            || (row_count as int) + (added_rows as int) > i64::MAX as int
            || page_count > i32::MAX as usize
        ),
))]
pub fn append_leaf_counts(
    col_count: usize,
    added_cols: usize,
    row_count: i64,
    added_rows: usize,
    page_count: usize,
) -> Option<(usize, i64)> {
    if col_count > i32::MAX as usize || added_cols > (i32::MAX as usize) - col_count {
        return None;
    }
    let next_cols = col_count + added_cols;
    if added_rows > i64::MAX as usize {
        return None;
    }
    let added_i64 = added_rows as i64;
    if row_count > i64::MAX - added_i64 {
        return None;
    }
    let next_rows = row_count + added_i64;
    if page_count > i32::MAX as usize {
        return None;
    }
    Some((next_cols, next_rows))
}

/// Selects the leaf-array copy path in `assemble_statistics`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AllNull <==> source_count == 0,
        out is Empty <==> (source_count > 0 && total_len == 0),
        out is Nullable <==> (source_count > 0 && total_len > 0 && has_absences),
        out is Selected <==> (source_count > 0 && total_len > 0 && !has_absences),
))]
pub fn statistics_assembly_mode(
    source_count: usize,
    total_len: usize,
    has_absences: bool,
) -> AssemblyMode {
    if source_count == 0 {
        AssemblyMode::AllNull
    } else if total_len == 0 {
        AssemblyMode::Empty
    } else if has_absences {
        AssemblyMode::Nullable
    } else {
        AssemblyMode::Selected
    }
}

/// Whether a page leaf may join a direct statistics assembly without shifting child offsets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (leaf_base == place || !has_child_offsets),
))]
pub fn leaf_direct_span_eligible(
    leaf_base: usize,
    place: usize,
    has_child_offsets: bool,
) -> bool {
    leaf_base == place || !has_child_offsets
}

/// Whether a stored leaf cell qualifies for typed Arrow statistics scanning without value decoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_list_kind && types_match && typed_layout),
))]
pub fn can_use_arrow_statistics(
    is_list_kind: bool,
    types_match: bool,
    typed_layout: bool,
) -> bool {
    is_list_kind && types_match && typed_layout
}

/// Whether a field name in a column statistics struct is a non-kind metadata header field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_col_name || is_root_col || is_count || is_redacted),
))]
pub fn is_stat_metadata_field(
    is_col_name: bool,
    is_root_col: bool,
    is_count: bool,
    is_redacted: bool,
) -> bool {
    is_col_name || is_root_col || is_count || is_redacted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (utf8 && !extension),
))]
pub(crate) fn direct_name_field(utf8: bool, extension: bool) -> bool {
    utf8 && !extension
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if end <= length { Some(start) } else { None },
))]
pub(crate) fn name_span(start: usize, end: usize, length: usize) -> Option<usize> {
    if end <= length { Some(start) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= last, out >= place, out == last || out == place,
))]
pub(crate) fn later_child(last: i32, place: i32) -> i32 {
    if place > last { place } else { last }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_recency == branches),
))]
pub(crate) fn leaf_recency_matches(has_recency: bool, branches: bool) -> bool {
    has_recency == branches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (entries == 1),
))]
pub(crate) fn only_sketches(entries: usize) -> bool {
    entries == 1
}

#[cfg(test)]
#[test]
fn direct_names_require_plain_utf8_and_a_covered_end() {
    assert!(direct_name_field(true, false));
    assert!(!direct_name_field(true, true));
    assert!(!direct_name_field(false, false));
    assert_eq!(name_span(2, 5, 5), Some(2));
    assert_eq!(name_span(2, 6, 5), None);
}
