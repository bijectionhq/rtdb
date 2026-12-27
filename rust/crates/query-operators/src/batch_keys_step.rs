//! Pure projection-width, capacity-doubling, compaction-threshold and memory-bound
//! decision steps for batch key indexes (`keys::batch`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const POSITIONS_BASE_OVERHEAD: usize = 512;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const KEY_READ_BASE_BOUND: usize = 256;

/// Whether a projected column index is within the source batch's column count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> position < batch_columns,
))]
pub(crate) fn projection_position_valid(position: usize, batch_columns: usize) -> bool {
    position < batch_columns
}

/// Computes the effective key width: explicit projection length if present, else batch width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match positions_len { Some(n) => n, None => batch_columns },
))]
pub(crate) fn projection_width(positions_len: Option<usize>, batch_columns: usize) -> usize {
    match positions_len {
        Some(n) => n,
        None => batch_columns,
    }
}

/// Whether an Arrow list cell is eligible for direct plain-list key binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (row < array_len && types_match && plain_meta && !is_null),
))]
pub(crate) fn plain_list_cell_eligible(
    row: usize,
    array_len: usize,
    types_match: bool,
    plain_meta: bool,
    is_null: bool,
) -> bool {
    row < array_len && types_match && plain_meta && !is_null
}

/// Whether a scalar child reader is accepted by `PlainListKey` (rejects Null/F32/F64).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !is_excluded_reader,
))]
pub(crate) fn plain_list_reader_allowed(is_excluded_reader: bool) -> bool {
    !is_excluded_reader
}

/// Computes the overflow-checked element slice `(start, start + width)` for a fixed-size list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((lo, hi)) ==> (lo == start && hi as int == start as int + width as int),
    out is None <==> (start as int + width as int > usize::MAX as int),
))]
pub(crate) fn fixed_list_range(start: usize, width: usize) -> Option<(usize, usize)> {
    if start > usize::MAX - width {
        None
    } else {
        Some((start, start + width))
    }
}

/// Computes the overflow-checked allocation bound for `Positions` holding `rows` entries:
/// `rows * (4 * (row_size + 4) + 4 * (entry_size + 1)) + 512`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == (rows as int) * (4 * ((row_size as int) + 4) + 4 * ((entry_size as int) + 1)) + POSITIONS_BASE_OVERHEAD as int,
    out is None <==> ((rows as int) * (4 * ((row_size as int) + 4) + 4 * ((entry_size as int) + 1)) + POSITIONS_BASE_OVERHEAD as int > usize::MAX as int),
))]
pub(crate) fn positions_allocation_bound(
    rows: usize,
    row_size: usize,
    entry_size: usize,
) -> Option<usize> {
    if rows == 0 {
        return Some(POSITIONS_BASE_OVERHEAD);
    }
    if row_size > usize::MAX - 4 || entry_size > usize::MAX - 1 {
        #[cfg(verus_keep_ghost)]
        proof! {
            let r = rows as int;
            let p = 4 * ((row_size as int) + 4) + 4 * ((entry_size as int) + 1);
            let m = usize::MAX as int;
            assert(r * p + 512 > m) by (nonlinear_arith) requires r >= 1, p > m, m >= 0;
        }
        return None;
    }
    let a = row_size + 4;
    let b = entry_size + 1;
    if a > usize::MAX / 4 || b > usize::MAX / 4 {
        #[cfg(verus_keep_ghost)]
        proof! {
            let r = rows as int;
            let p = 4 * (a as int) + 4 * (b as int);
            let m = usize::MAX as int;
            assert(r * p + 512 > m) by (nonlinear_arith) requires r >= 1, p > m, m >= 0;
        }
        return None;
    }
    let per_a = 4 * a;
    let per_b = 4 * b;
    if per_a > usize::MAX - per_b {
        #[cfg(verus_keep_ghost)]
        proof! {
            let r = rows as int;
            let p = (per_a as int) + (per_b as int);
            let m = usize::MAX as int;
            assert(r * p + 512 > m) by (nonlinear_arith) requires r >= 1, p > m, m >= 0;
        }
        return None;
    }
    let per_row = per_a + per_b;
    let max_rows = usize::MAX / per_row;
    if rows > max_rows {
        #[cfg(verus_keep_ghost)]
        proof! {
            let (r, p, q, m) = (rows as int, per_row as int, max_rows as int, usize::MAX as int);
            assert(r * p > m) by (nonlinear_arith) requires p >= 1, q == m / p, r > q, m >= 0;
        }
        return None;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let (r, p, q, m) = (rows as int, per_row as int, max_rows as int, usize::MAX as int);
        assert(r * p <= m) by (nonlinear_arith) requires p >= 1, q == m / p, 0 <= r <= q, m >= 0;
    }
    let prod = rows * per_row;
    if prod > usize::MAX - POSITIONS_BASE_OVERHEAD {
        return None;
    }
    Some(prod + POSITIONS_BASE_OVERHEAD)
}

/// Adds one cached key column's bound `col_bound + 4 * slot_size` to `bound` with overflow checks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == bound as int + col_bound as int + 4 * (slot_size as int),
    out is None <==> (bound as int + col_bound as int + 4 * (slot_size as int) > usize::MAX as int),
))]
pub(crate) fn key_read_bound_add(
    bound: usize,
    col_bound: usize,
    slot_size: usize,
) -> Option<usize> {
    if bound > usize::MAX - col_bound {
        return None;
    }
    let a = bound + col_bound;
    if slot_size > usize::MAX / 4 {
        return None;
    }
    let slot_bytes = 4 * slot_size;
    if a > usize::MAX - slot_bytes {
        return None;
    }
    Some(a + slot_bytes)
}

/// Adds map-entry overhead `4 * (entry_size + 1)` to a decoded scalar key's `payload` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == payload as int + 4 * ((entry_size as int) + 1),
    out is None <==> (payload as int + 4 * ((entry_size as int) + 1) > usize::MAX as int),
))]
pub(crate) fn decoded_entry_bytes(payload: usize, entry_size: usize) -> Option<usize> {
    if entry_size > usize::MAX - 1 {
        return None;
    }
    let step = entry_size + 1;
    if step > usize::MAX / 4 {
        return None;
    }
    let overhead = 4 * step;
    if payload > usize::MAX - overhead {
        return None;
    }
    Some(payload + overhead)
}

/// Only the first occurrence of a key can consult the set predicate or propagate its error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first ==> call_requires(accept, ()),
    ensures
        !first ==> out == Ok(false),
        first ==> call_ensures(accept, (), out),
))]
pub(crate) fn distinct_bit<E, F: FnOnce() -> Result<bool, E>>(first: bool, accept: F) -> Result<bool, E> {
    if first { accept() } else { Ok(false) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn duplicates_skip_the_predicate_and_first_keys_keep_its_answer() {
    assert_eq!(distinct_bit(false, || panic!("duplicate key")), Ok::<_, u8>(false));
    for answer in [Ok(true), Ok(false), Err(7u8)] {
        assert_eq!(distinct_bit(true, || answer), answer);
    }
}

/// Whether `finish_distinct_argument` should compact the retained source page (`count <= source_len / 2` and typed).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (count <= source_len / 2 && has_typed_reader),
))]
pub(crate) fn distinct_arg_should_compact(
    count: usize,
    source_len: usize,
    has_typed_reader: bool,
) -> bool {
    count <= source_len / 2 && has_typed_reader
}

/// Computes the next doubled admission capacity `clamp(max(admitted * 2, 1), 0..=batch_len)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    batch_len == 0 ==> out == 0,
    batch_len > 0 ==> (1 <= out && out <= batch_len),
    admitted <= batch_len ==> out >= admitted,
    (batch_len > 0 && admitted == 0) ==> out == 1,
))]
pub(crate) fn next_admitted_capacity(admitted: usize, batch_len: usize) -> usize {
    if batch_len == 0 {
        return 0;
    }
    let doubled = if admitted > usize::MAX / 2 {
        usize::MAX
    } else {
        admitted * 2
    };
    let grown = if doubled >= 1 { doubled } else { 1 };
    if grown <= batch_len { grown } else { batch_len }
}

/// Computes the global group/distinct key index `previous + known.unwrap_or(current_len)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(idx) ==> idx as int == previous as int + match known { Some(k) => k as int, None => current_len as int },
    out is None <==> (previous as int + match known { Some(k) => k as int, None => current_len as int } > usize::MAX as int),
))]
pub(crate) fn identify_row_index(
    previous: usize,
    known: Option<usize>,
    current_len: usize,
) -> Option<usize> {
    let offset = match known {
        Some(k) => k,
        None => current_len,
    };
    if previous > usize::MAX - offset {
        None
    } else {
        Some(previous + offset)
    }
}

/// Whether `identify_keys` compacts the new page via `select_keys` rather than `compact_group_key_columns`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!has_positions && compact),
))]
pub(crate) fn use_select_keys_compaction(has_positions: bool, compact: bool) -> bool {
    !has_positions && compact
}

/// Whether a probe key can use the direct decoded-scalar comparison fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!has_typed && !has_uri && values_empty),
))]
pub(crate) fn direct_decoded_eligible(
    has_typed: bool,
    has_uri: bool,
    values_empty: bool,
) -> bool {
    !has_typed && !has_uri && values_empty
}

/// Overflow-checked addition for key scratch and page reservations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == a as int + b as int,
    out is None <==> (a as int + b as int > usize::MAX as int),
))]
pub(crate) fn checked_key_bytes_add(a: usize, b: usize) -> Option<usize> {
    if a > usize::MAX - b {
        None
    } else {
        Some(a + b)
    }
}
