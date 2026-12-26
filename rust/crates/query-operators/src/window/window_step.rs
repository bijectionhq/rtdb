//! What a window holds of its pages, where its partitions start, and which rows of a run a shift reads.
//!
//! `verification/verus/w18_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a shifted cell gives to a packed text column.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TextCell {
    Null,
    Text,
    /// A cell that a packed text column cannot hold.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn bytes_of(count: usize, each: usize, spare: usize) -> int { count * each + spare }

/// The row number of a window is a signed number of 64 bits.
pub(crate) open spec fn numbered(total: int) -> bool { total <= i64::MAX && total <= usize::MAX }

}

/// The bytes for `count` entries of `each` bytes and `spare` more, where the machine can address them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes_of(count, each, spare) <= usize::MAX,
        out matches Some(bytes) ==> bytes == bytes_of(count, each, spare),
))]
pub(crate) fn storage(count: usize, each: usize, spare: usize) -> Option<usize> {
    match count.checked_mul(each) {
        Some(bytes) => bytes.checked_add(spare),
        None => None,
    }
}

/// An order requires at least one key and room for every key and the reservation header.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (width > 0 && width * each + 256 <= usize::MAX),
        out matches Some(bytes) ==> bytes == width * each + 256,
))]
pub(crate) fn order_storage(width: usize, each: usize) -> Option<usize> {
    if width == 0 { None } else { storage(width, each, 256) }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LogicalKey { Absent, Nothing, Matching, Different }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PhysicalKey { Null(bool), Matching, Different }

/// A nullable all-null key is constant for any logical type that can contain a row.
/// A populated key needs the planned layout in every supplied description.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (array_agrees && !extension && match physical {
        PhysicalKey::Null(nullable) => nullable && !(logical is Nothing),
        PhysicalKey::Matching => logical is Absent || logical is Matching,
        PhysicalKey::Different => false,
    }),
))]
pub(crate) fn admits_layout(array_agrees: bool, extension: bool, physical: PhysicalKey, logical: LogicalKey) -> bool {
    if !array_agrees || extension { return false; }
    match physical {
        PhysicalKey::Null(nullable) => nullable && !matches!(logical, LogicalKey::Nothing),
        PhysicalKey::Matching => matches!(logical, LogicalKey::Absent | LogicalKey::Matching),
        PhysicalKey::Different => false,
    }
}

/// The bytes for the entries held and one more, with a fixed head of 256 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (held + 1) * each + 256 <= usize::MAX && held < usize::MAX,
        out matches Some(bytes) ==> bytes == (held + 1) * each + 256,
))]
pub(crate) fn storage_with_next(held: usize, each: usize) -> Option<usize> {
    if held < usize::MAX { storage(held + 1, each, 256) } else { None }
}

/// Whether a page shows that the pages are not cut as the ordinary sort cuts them: it follows a short one, or is too long.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> after_short || length > page_rows))]
pub(crate) fn breaks_pages(after_short: bool, length: usize, page_rows: usize) -> bool {
    after_short || length > page_rows
}

/// Whether a page has room left, so that only the last one may be so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length < page_rows))]
pub(crate) fn is_short(length: usize, page_rows: usize) -> bool {
    length < page_rows
}

/// The rows after one more page, where each still has a number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> numbered(total + length),
        out matches Some(rows) ==> rows == total + length,
))]
pub(crate) fn rows_after(total: usize, length: usize) -> Option<usize> {
    match total.checked_add(length) {
        Some(rows) => if rows as u128 <= 9_223_372_036_854_775_807 { Some(rows) } else { None },
        None => None,
    }
}

/// Whether the order of the input spared a sort: it held to the end, and there were rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held && total != 0))]
pub(crate) fn spares_sort(held: bool, total: usize) -> bool {
    held && total != 0
}

/// Whether a row begins a partition: it is the first row, or its group is not that of the row before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> previous != Some(group)))]
pub(crate) fn begins_partition(previous: Option<i64>, group: i64) -> bool {
    match previous {
        Some(before) => before != group,
        None => true,
    }
}

/// The end of `length` rows from `first`, where one page of `held` rows has them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> first + length <= held,
        out matches Some(end) ==> end == first + length,
))]
pub(crate) fn end_in_page(first: usize, length: usize, held: usize) -> Option<usize> {
    if first <= held && length <= held - first { Some(first + length) } else { None }
}

/// The last of `length` rows from `start`. A run of no rows has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> length > 0 && start + length - 1 <= usize::MAX,
        out matches Some(row) ==> row == start + length - 1,
))]
pub(crate) fn last_row(start: usize, length: usize) -> Option<usize> {
    if length == 0 { None } else { start.checked_add(length - 1) }
}

/// The rows of `[start, end)` that read a row as `[from, to)`, with the rows before and behind them, which read none. LEAD
/// reads up to `bound`, and LAG from it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= bound <= end,
    ensures
        lead ==> out == (start, bound, 0usize, (end - bound) as usize),
        !lead ==> out == (bound, end, (bound - start) as usize, 0usize),
        out.2 + (out.1 - out.0) + out.3 == end - start,
))]
pub(crate) fn reading_rows(lead: bool, start: usize, end: usize, bound: usize) -> (usize, usize, usize, usize) {
    if lead { (start, bound, 0, end - bound) } else { (bound, end, bound - start, 0) }
}

/// The rows from the first target to the last one, or no rows where one of them is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires last matches Some(row) ==> row < usize::MAX,
    ensures
        first is None || last is None ==> out == (0usize, 0usize),
        first is Some && last is Some ==> out.0 == first->0 && out.1 == last->0 + 1,
))]
pub(crate) fn target_rows(first: Option<usize>, last: Option<usize>) -> (usize, usize) {
    match (first, last) {
        (Some(first), Some(last)) => (first, last + 1),
        _ => (0, 0),
    }
}

/// What a cell of a column is to a packed text column. A nullable column of type NULL gives NULL, unless its logical type has
/// no value at all, and text with an extension type is no plain text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Null <==> null_type && nullable && !nothing,
        out is Text <==> !(null_type && nullable && !nothing) && utf8 && !extended,
))]
pub(crate) fn text_cell(null_type: bool, nullable: bool, nothing: bool, utf8: bool, extended: bool) -> TextCell {
    if null_type && nullable && !nothing {
        TextCell::Null
    } else if utf8 && !extended {
        TextCell::Text
    } else {
        TextCell::Other
    }
}

/// NULL occupies its own rank independently of direction.
/// Descending order reverses the full unsigned interval of present words.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        word is None ==> (out.0 == !nulls_first && out.1 == 0),
        word matches Some(value) ==> (out.0 == nulls_first
            && (if descending { out.1 + value == u64::MAX } else { out.1 == value })),
))]
pub(crate) fn numeric_rank(word: Option<u64>, nulls_first: bool, descending: bool) -> (bool, u64) {
    match word {
        None => (!nulls_first, 0),
        Some(value) => (nulls_first, if descending { u64::MAX - value } else { value }),
    }
}

/// The partition heap needs a nonempty bound within policy and space for its initial inventory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 0 < count <= maximum && budget >= 256,
))]
pub(crate) fn admits_heap(count: usize, maximum: usize, budget: usize) -> bool {
    count != 0 && count <= maximum && budget >= 256
}

/// Reserve one slot at first, then double up to the partition limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held < limit,
    ensures
        0 < out,
        held + out <= limit,
        held == 0 ==> out == 1,
        held > 0 ==> out == (if held + held <= limit { held as int } else { limit - held }),
))]
pub(crate) fn heap_growth(held: usize, limit: usize) -> usize {
    if held == 0 { return 1; }
    let remaining = limit - held;
    if held < remaining { held } else { remaining }
}

/// One output page holds every selected row up to the configured page boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= selected, out <= page_rows, out == selected || out == page_rows,
))]
pub(crate) fn page_capacity(selected: usize, page_rows: usize) -> usize {
    if selected < page_rows { selected } else { page_rows }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod policy_tests {
    use super::*;

    #[test]
    fn a_layout_needs_both_descriptions_except_for_nullable_nulls() {
        use LogicalKey as L;
        use PhysicalKey as P;
        for logical in [L::Absent, L::Matching, L::Different, L::Nothing] {
            for physical in [P::Null(true), P::Null(false), P::Matching, P::Different] {
                let expected = match logical {
                    L::Absent | L::Matching => physical == P::Null(true) || physical == P::Matching,
                    L::Different => physical == P::Null(true),
                    L::Nothing => false,
                };
                assert_eq!(admits_layout(true, false, physical, logical), expected);
                assert!(!admits_layout(true, true, physical, logical));
                assert!(!admits_layout(false, false, physical, logical));
                assert!(!admits_layout(false, true, physical, logical));
            }
        }
    }

    #[test]
    fn input_order_requires_a_nonempty_funded_key_layout() {
        assert_eq!(order_storage(0, 8), None);
        assert_eq!(order_storage(3, 8), Some(280));
        assert_eq!(order_storage(1, usize::MAX - 256), Some(usize::MAX));
        assert_eq!(order_storage(1, usize::MAX - 255), None);
        assert_eq!(order_storage(usize::MAX, 2), None);
    }

    #[test]
    fn heap_admission_includes_exact_limits() {
        assert!(!admits_heap(0, 0, 256));
        assert!(!admits_heap(1, 0, 256));
        assert!(!admits_heap(1, 1, 255));
        assert!(admits_heap(1, 1, 256));
    }

    #[test]
    fn partition_and_output_growth_respect_distinct_bounds() {
        assert_eq!(heap_growth(0, 1), 1);
        assert_eq!(heap_growth(3, 7), 3);
        assert_eq!(heap_growth(4, 7), 3);
        assert_eq!(heap_growth(usize::MAX - 1, usize::MAX), 1);
        assert_eq!(page_capacity(0, 4), 0);
        assert_eq!(page_capacity(7, 4), 4);
        assert_eq!(page_capacity(3, 4), 3);
    }
}
