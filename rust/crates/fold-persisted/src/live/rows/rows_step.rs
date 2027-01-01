//! Live header reuse, time bounds, retained charges and physical fast paths.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn same_count(headers: usize, rows: usize) -> bool { headers == rows }

    pub open spec fn reusable(counts_match: bool, layout_matches: bool) -> bool {
        counts_match && layout_matches
    }
}

/// A non-union describes the operation directly.
/// A union without a put leg contributes no document, even if another leg is a struct.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    put_leg is None ==> out == Some(op),
    put_leg is Some ==> put_leg == Some(out),
))]
pub(super) fn put_source<T>(op: T, put_leg: Option<Option<T>>) -> Option<T> {
    match put_leg {
        Some(leg) => leg,
        None => Some(op),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_count(headers, rows),
))]
pub(crate) fn headers_match(headers: usize, rows: usize) -> bool {
    headers == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reusable(same_rows, same_layout),
))]
pub(crate) fn reuse_headers(same_rows: bool, same_layout: bool) -> bool {
    same_rows && same_layout
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if data as int + headers as int <= u64::MAX as int { data as int + headers as int } else { u64::MAX as int },
))]
pub(crate) fn batch_charge(data: u64, headers: u64) -> u64 {
    data.saturating_add(headers)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (captured || inferred || declared),
))]
pub(crate) fn include_put(captured: bool, inferred: bool, declared: bool) -> bool {
    captured || inferred || declared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!any_horizon && !has_column),
))]
pub(crate) fn retry_column_unchanged(any_horizon: bool, has_column: bool) -> bool {
    !any_horizon && !has_column
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first == time && last == time),
))]
pub(crate) fn uniform_time(first: i64, last: i64, time: i64) -> bool {
    first == time && last == time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && same_metadata),
))]
pub(crate) fn canonical_field(same_type: bool, same_metadata: bool) -> bool {
    same_type && same_metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls == 0 && rows >= 128),
))]
pub(crate) fn compressible(nulls: usize, rows: usize) -> bool {
    nulls == 0 && rows >= 128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cached == requested),
))]
pub(crate) fn cached_column(cached: usize, requested: usize) -> bool {
    cached == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!keys && !positions && !origins),
))]
pub(crate) fn plain_batch(keys: bool, positions: bool, origins: bool) -> bool {
    !keys && !positions && !origins
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_schema && same_budget),
))]
pub(crate) fn joinable(same_schema: bool, same_budget: bool) -> bool {
    same_schema && same_budget
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if estimate as int * 3 + 1024 <= usize::MAX as int { Some((estimate as int * 3 + 1024) as usize) } else { None },
))]
pub(crate) fn iid_reservation(estimate: usize) -> Option<usize> {
    match estimate.checked_mul(3) {
        Some(bytes) => bytes.checked_add(1024),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if first < low { first } else { low }),
        out.1 == (if last > high { last } else { high }),
))]
pub(crate) fn time_span(first: i64, last: i64, low: i64, high: i64) -> (i64, i64) {
    let start = if first < low { first } else { low };
    let end = if last > high { last } else { high };
    (start, end)
}

/// Whether binary cells of `length` bytes have the declared width. No cell has a negative width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> declared == length,
))]
pub(crate) fn has_width(declared: i32, length: usize) -> bool {
    declared >= 0 && declared as usize == length
}

/// Whether events whose puts all match the declared types are written under those alone: there is a type and a put.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> declared > 0 && puts > 0,
))]
pub(crate) fn written_as_declared(declared: usize, puts: usize) -> bool {
    declared > 0 && puts > 0
}

/// How the puts of a batch must agree with the put types of an earlier batch of the table before it is written under them.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TemplateMatch {
    Refused,
    /// No type is declared, so each value must have exactly the type of its column.
    Exact,
    /// The declared types are those of the template, so each value must fit its declared type.
    Absorbed,
    /// The template also carries undeclared columns, so check the puts against its full schema.
    Subset,
}

/// A captured schema is written as it was declared. Any other batch may take the `template` put types of an earlier one
/// where those are read back from Arrow unchanged (`direct`) and no declaration differs from them.
/// `same` says that the template has each of the `declared` types, so equal counts leave it no further one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Exact <==> !captured && direct && template > 0 && declared == 0,
    out is Subset <==> !captured && direct && 0 < declared && declared < template && same,
    out is Absorbed <==> !captured && direct && template > 0 && declared == template && same,
))]
pub(crate) fn template_match(captured: bool, direct: bool, template: usize, declared: usize, same: bool) -> TemplateMatch {
    if captured || !direct || template == 0 {
        TemplateMatch::Refused
    } else if declared == 0 {
        TemplateMatch::Exact
    } else if declared == template && same {
        TemplateMatch::Absorbed
    } else if declared < template && same {
        TemplateMatch::Subset
    } else {
        TemplateMatch::Refused
    }
}

/// Whether a batch is written with put columns. A put without a field still needs the column that says it is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> include && (fields > 0 || any_put),
))]
pub(crate) fn writes_put_columns(include: bool, fields: usize, any_put: bool) -> bool {
    include && (fields > 0 || any_put)
}

/// Whether the item type of a list column is the one inferred from a list of `items` binary items. No item gives the type of nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        items == 0 ==> out == nothing,
        items > 0 ==> out == binary,
))]
pub(crate) fn exact_items(items: usize, nothing: bool, binary: bool) -> bool {
    if items == 0 { nothing } else { binary }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug)]
pub(super) enum BatchStorage<A, C> {
    Arrow(A),
    Compact(C),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*storage) is Compact,
))]
pub(super) fn is_compact<A, C>(storage: &BatchStorage<A, C>) -> bool {
    match storage {
        BatchStorage::Arrow(_) => false,
        BatchStorage::Compact(_) => true,
    }
}

/// Only native Arrow storage carries entity keys and origins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (*storage) is Compact,
    out matches Some(arrow) ==> *storage == BatchStorage::Arrow(*arrow),
))]
pub(super) fn metadata_source<A, C>(storage: &BatchStorage<A, C>) -> Option<&A> {
    match storage {
        BatchStorage::Arrow(arrow) => Some(arrow),
        BatchStorage::Compact(_) => None,
    }
}

pub(super) const MAX_COMPACT_ROWS: usize = 4;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (1 <= rows && rows <= 4 && (horizons is None || horizons == Some(rows))),
))]
pub(super) fn compact_shape(rows: usize, horizons: Option<usize>) -> bool {
    if rows == 0 || rows > MAX_COMPACT_ROWS {
        return false;
    }
    match horizons {
        None => true,
        Some(count) => count == rows,
    }
}

/// Compact rows can reconstruct only positioned puts without auxiliary event metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put && positioned && !committed && !origin && !key && !recency && document),
))]
pub(super) fn compact_event(
    put: bool, positioned: bool, committed: bool, origin: bool, key: bool, recency: bool, document: bool,
) -> bool {
    put && positioned && !committed && !origin && !key && !recency && document
}

/// The slab must fit both the compact allocation limit and the reserved Arrow peak.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (slab <= 65536 && slab <= peak && payload <= u32::MAX as usize),
))]
pub(super) fn compact_fits(slab: usize, peak: usize, payload: usize) -> bool {
    slab <= 65_536 && slab <= peak && payload <= u32::MAX as usize
}

/// Offset in the flat cell vector, before checking against its actual length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(i) ==> i as int == row as int * width as int + col as int,
    out is None ==> row as int * width as int + col as int > usize::MAX as int,
))]
pub(super) fn cell_offset(row: usize, width: usize, col: usize) -> Option<usize> {
    let base = match row.checked_mul(width) {
        Some(base) => base,
        None => return None,
    };
    base.checked_add(col)
}

/// Charge the backing bytes and a fixed cost per row or projected column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if bytes as int + count as int * unit as int <= usize::MAX as int {
        bytes as int + count as int * unit as int
    } else { usize::MAX as int },
))]
pub(super) fn compact_charge(bytes: usize, count: usize, unit: usize) -> usize {
    match count.checked_mul(unit) {
        Some(extra) => bytes.saturating_add(extra),
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> count + len > u32::MAX,
        out matches Some((end, add)) ==> end as int == count + len && (add <==> len != 0),
))]
pub(super) fn append_extent(count: u32, len: u32) -> Option<(u32, bool)> {
    match count.checked_add(len) {
        Some(end) => Some((end, len != 0)),
        None => None,
    }
}

/// A selected byte or list extent must fit both the packed offset and the source arena.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (start as int + len as int <= u32::MAX as int
        && start as int + len as int <= available as int),
    out matches Some(end) ==> end as int == start as int + len as int,
))]
pub(super) fn selected_extent_end(start: u32, len: u32, available: usize) -> Option<usize> {
    match start.checked_add(len) {
        Some(end) if end as usize <= available => Some(end as usize),
        Some(_) | None => None,
    }
}

/// Only compatible parts contribute to the concatenated header count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (!compatible || rows as int + added as int > usize::MAX as int),
    out matches Some(n) ==> n as int == rows as int + added as int,
))]
pub(super) fn concat_rows(compatible: bool, rows: usize, added: usize) -> Option<usize> {
    if compatible { rows.checked_add(added) } else { None }
}

/// Both arenas use 32-bit offsets, while cell indices use the native address width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (rows > 0 && bytes <= u32::MAX as usize && spans <= u32::MAX as usize
        && rows as int * cols as int <= usize::MAX as int),
    out matches Some(n) ==> n as int == rows as int * cols as int,
))]
pub(super) fn concat_cells(rows: usize, cols: usize, bytes: usize, spans: usize) -> Option<usize> {
    if rows == 0 || bytes > u32::MAX as usize || spans > u32::MAX as usize {
        return None;
    }
    rows.checked_mul(cols)
}

/// Headers stay charged when the Arrow peak settles to the compact slab.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (slab <= 65536 && slab <= bound && payload <= u32::MAX as usize
        && bound as int + headers as int <= usize::MAX as int),
    out matches Some((peak, settled)) ==> peak as int == bound as int + headers as int
        && settled as int == slab as int + headers as int && settled <= peak,
))]
pub(super) fn concat_reservation(slab: usize, bound: usize, payload: usize, headers: usize) -> Option<(usize, usize)> {
    if !compact_fits(slab, bound, payload) {
        return None;
    }
    match (bound.checked_add(headers), slab.checked_add(headers)) {
        (Some(peak), Some(settled)) => Some((peak, settled)),
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!prefix_ordered || inversion),
))]
pub(super) fn extend_page_order(prefix_ordered: bool, inversion: bool) -> bool {
    prefix_ordered && !inversion
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_leg && offset as int == first as int + row as int),
))]
pub(super) fn operation_at_offset(same_leg: bool, first: usize, row: usize, offset: usize) -> bool {
    match first.checked_add(row) {
        Some(expected) => same_leg && offset == expected,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> page_order == Some(true),
))]
pub(super) fn known_page_order(page_order: Option<bool>) -> bool {
    match page_order {
        Some(ordered) => ordered,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (*storage) is Arrow,
    out matches Some(compact) ==> *storage == BatchStorage::Compact(*compact),
))]
pub(super) fn compact_source<A, C>(storage: &BatchStorage<A, C>) -> Option<&C> {
    match storage {
        BatchStorage::Arrow(_) => None,
        BatchStorage::Compact(compact) => Some(compact),
    }
}

/// One list validity byte and offset, then item validity bits, i32 offsets and payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> n as int == 5 + (count as int + 7) / 8 + 4 * count as int + payload as int,
    out is None ==> 5 + (count as int + 7) / 8 + 4 * count as int + payload as int > usize::MAX as int,
))]
pub(super) fn binary_list_bytes(count: usize, payload: usize) -> Option<usize> {
    let offsets = match count.checked_mul(4) {
        Some(bytes) => bytes,
        None => return None,
    };
    let marks = (count + 7) / 8;
    let layout = match offsets.checked_add(5 + marks) {
        Some(bytes) => bytes,
        None => return None,
    };
    layout.checked_add(payload)
}

/// The page header and one struct validity byte precede the column charges.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> n as int == 161 + columns as int,
    out is None ==> 161 + columns as int > usize::MAX as int,
))]
pub(super) fn stored_row_bytes(columns: usize) -> Option<usize> {
    columns.checked_add(160 + 1)
}

#[cfg(test)]
mod tests {
    use super::{binary_list_bytes, stored_row_bytes};

    #[test]
    fn compact_charges_round_up_marks_and_refuse_overflow() {
        assert_eq!(binary_list_bytes(0, 0), Some(5));
        assert_eq!(binary_list_bytes(8, 3), Some(41));
        assert_eq!(binary_list_bytes(9, 3), Some(46));
        assert_eq!(binary_list_bytes(usize::MAX, 0), None);
        assert_eq!(binary_list_bytes(1, usize::MAX), None);
        assert_eq!(stored_row_bytes(usize::MAX - 161), Some(usize::MAX));
        assert_eq!(stored_row_bytes(usize::MAX - 160), None);
    }
}
