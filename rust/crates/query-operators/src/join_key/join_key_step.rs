//! Size and identifier decisions shared by planning and rebinding the two join inputs.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn layout(left: int, right: int, held: int) -> int {
    (left + right) * 4 + held
}

pub(super) open spec fn highest(left: Option<u32>, right: Option<u32>) -> Option<u32> {
    match (left, right) {
        (None, _) => right,
        (_, None) => left,
        (Some(a), Some(b)) => if a >= b { left } else { right },
    }
}

}

/// The next page of hashes or a second schema must fit beside the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> left + right <= usize::MAX,
    out matches Some(total) ==> total == left + right,
))]
pub(crate) fn sum_of(left: usize, right: usize) -> Option<usize> {
    left.checked_add(right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> layout(left as int, right as int, held as int) <= usize::MAX,
    out matches Some(bytes) ==> bytes == layout(left as int, right as int, held as int),
))]
pub(crate) fn layout_bytes(left: usize, right: usize, held: usize) -> Option<usize> {
    let both = match sum_of(left, right) { Some(bytes) => bytes, None => return None };
    match both.checked_mul(4) {
        Some(bytes) => sum_of(bytes, held),
        None => None,
    }
}

/// Before the predicate is bound, the initial layout also owns its fixed overhead.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (left + right) * 4 + 4096 <= usize::MAX,
    out matches Some(bytes) ==> bytes == (left + right) * 4 + 4096,
))]
pub(super) fn initial_bytes(left: usize, right: usize) -> Option<usize> {
    layout_bytes(left, right, 4096)
}

/// Rebinding retains both original schemas along with the two projected schemas.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (originals + left + right) * 4 + held <= usize::MAX,
    out matches Some(bytes) ==> bytes == (originals + left + right) * 4 + held,
))]
pub(super) fn resolved_bytes(originals: usize, left: usize, right: usize, held: usize) -> Option<usize> {
    match sum_of(originals, left) {
        Some(through_left) => layout_bytes(through_left, right, held),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> layout_bytes + condition * 8 <= usize::MAX,
    out matches Some(bytes) ==> bytes == layout_bytes + condition * 8,
))]
pub(super) fn with_condition(layout_bytes: usize, condition: usize) -> Option<usize> {
    match condition.checked_mul(8) {
        Some(bytes) => sum_of(layout_bytes, bytes),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows * 4 <= usize::MAX,
    out matches Some(bytes) ==> bytes == rows * 4,
))]
pub(crate) fn hash_bytes(rows: usize) -> Option<usize> {
    rows.checked_mul(4)
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HashPage<'a> {
    Empty,
    ByRow,
    Project(&'a [usize]),
}

/// A nonempty page without equijoin keys still contributes one hash per row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Empty <==> rows == 0,
    out is ByRow <==> (rows > 0 && positions@.len() == 0),
    out is Project <==> (rows > 0 && positions@.len() > 0),
    out matches HashPage::Project(order) ==> order@ == positions@,
))]
pub(super) fn hash_page(rows: usize, positions: &[usize]) -> HashPage<'_> {
    if rows == 0 { HashPage::Empty }
    else if positions.is_empty() { HashPage::ByRow }
    else { HashPage::Project(positions) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == highest(left, right),
    out is None <==> (left is None && right is None),
    out matches Some(id) ==> (left matches Some(a) ==> id >= a) && (right matches Some(b) ==> id >= b),
))]
pub(super) fn larger_id(left: Option<u32>, right: Option<u32>) -> Option<u32> {
    match (left, right) {
        (Some(a), Some(b)) => Some(if a > b { a } else { b }),
        (Some(a), None) => Some(a),
        (None, other) => other,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> id == u32::MAX,
    out matches Some(next) ==> next == id + 1,
))]
pub(super) fn id_after(id: u32) -> Option<u32> {
    id.checked_add(1)
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum KeyColumn {
    Existing(u32),
    Fresh(u32),
    Exhausted,
}

/// A direct key never spends an identifier, including after the last computed key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Existing <==> column is Some,
    out matches KeyColumn::Existing(id) ==> column == Some(id) && *final(next) == *old(next),
    out is Fresh <==> (column is None && *old(next) is Some),
    out matches KeyColumn::Fresh(id) ==> *old(next) == Some(id)
        && (*final(next) is None <==> id == u32::MAX)
        && (*final(next) matches Some(after) ==> after == id + 1),
    out is Exhausted <==> (column is None && *old(next) is None),
    out is Exhausted ==> *final(next) is None,
))]
pub(super) fn key_column(column: Option<u32>, next: &mut Option<u32>) -> KeyColumn {
    if let Some(id) = column { return KeyColumn::Existing(id); }
    let Some(id) = *next else { return KeyColumn::Exhausted };
    *next = id_after(id);
    KeyColumn::Fresh(id)
}

/// With no columns, start at zero. Exhaustion must never recycle a projected identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (left == Some(u32::MAX) || right == Some(u32::MAX)),
    out == Some(0u32) <==> (left is None && right is None),
    out matches Some(next) ==> (highest(left, right) matches Some(id) ==> next == id + 1),
    out matches Some(next) ==> (left matches Some(a) ==> next > a) && (right matches Some(b) ==> next > b),
))]
pub(super) fn first_free_id(left: Option<u32>, right: Option<u32>) -> Option<u32> {
    match larger_id(left, right) {
        Some(id) => id_after(id),
        None => Some(0),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows * keys <= usize::MAX,
    out matches Some(cells) ==> cells == rows * keys,
))]
pub(super) fn failure_cells(rows: usize, keys: usize) -> Option<usize> {
    rows.checked_mul(keys)
}

/// Only computed programs have slots in a failure mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> width <= programs@.len(),
    out matches Some((columns, keys)) ==> (
        columns@ == programs@.subrange(0, width as int)
        && keys@ == programs@.subrange(width as int, programs@.len() as int)
    ),
))]
pub(super) fn split_programs<T>(programs: &[T], width: usize) -> Option<(&[T], &[T])> {
    if width > programs.len() { None } else { Some(programs.split_at(width)) }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ColumnCheck { Advance, Complete, Mismatch }

/// Rebinding may change types but cannot permute, add or drop an input column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Complete <==> (planned is None && runtime is None),
    out is Advance <==> (planned is Some && planned == runtime),
    out is Mismatch <==> planned != runtime,
))]
pub(super) fn check_column(planned: Option<u32>, runtime: Option<u32>) -> ColumnCheck {
    match (planned, runtime) {
        (None, None) => ColumnCheck::Complete,
        (Some(a), Some(b)) if a == b => ColumnCheck::Advance,
        _ => ColumnCheck::Mismatch,
    }
}

/// Each projected equality remains at the index of its key.
/// The non-key predicates, if any, contribute a single trailing comparison.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match theta { None => keys@, Some(predicate) => keys@.push(predicate) },
))]
pub(super) fn comparisons<T>(mut keys: Vec<T>, theta: Option<T>) -> Vec<T> {
    if let Some(predicate) = theta { keys.push(predicate); }
    keys
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum KeyFailure<E> { Defer(E), Abort(E) }

/// Only row-local errors can be masked by a failed comparison on the other keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if row_local { KeyFailure::Defer(error) } else { KeyFailure::Abort(error) },
))]
pub(super) fn key_failure<E>(error: E, row_local: bool) -> KeyFailure<E> {
    if row_local { KeyFailure::Defer(error) } else { KeyFailure::Abort(error) }
}

/// The gather has one page, with the original row numbers, even after earlier successes are omitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match failure {
        None => None,
        Some(first) => Some(((0usize, row), first)),
    },
))]
// lean-link: join_failures = RTDB.Query.Failures.failedRow
pub(super) fn failed_row<E>(row: usize, failure: Option<E>) -> Option<((usize, usize), E)> {
    let Some(error) = failure else { return None };
    Some(((0, row), error))
}

/// Keep the earliest error for the row and mark every failing computed key independently.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    *final(first) == if *old(first) is None { Some(error) } else { *old(first) },
    final(mask)@ == if index < old(mask)@.len() {
        old(mask)@.update(index as int, true)
    } else { old(mask)@ },
))]
#[allow(clippy::indexing_slicing, reason = "The key index is checked against this row's mask.")]
pub(super) fn record_failure<E>(first: &mut Option<E>, mask: &mut [bool], index: usize, error: E) {
    if first.is_none() { *first = Some(error); }
    if index < mask.len() { mask[index] = true; }
}

/// chunks_exact requires a nonzero stride even when the mask is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0,
    keys > 0 ==> out == keys,
    keys == 0 ==> out == 1,
))]
pub(super) fn row_cells(keys: usize) -> usize {
    if keys == 0 { 1 } else { keys }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn matching_columns_advance_until_both_schemas_end() {
        assert_eq!(check_column(Some(9), Some(9)), ColumnCheck::Advance);
        assert_eq!(check_column(None, None), ColumnCheck::Complete);
        assert_eq!(check_column(None, Some(0)), ColumnCheck::Mismatch);
        assert_eq!(check_column(Some(0), None), ColumnCheck::Mismatch);
        assert_eq!(check_column(Some(9), Some(10)), ColumnCheck::Mismatch);
    }

    #[test]
    fn repeated_keys_precede_the_single_theta_and_system_errors_abort() {
        assert_eq!(comparisons(vec![3, 1, 3], Some(7)), [3, 1, 3, 7]);
        assert_eq!(comparisons(vec![3, 1, 3], None), [3, 1, 3]);
        assert_eq!(comparisons(Vec::new(), Some(7)), [7]);
        assert_eq!(key_failure("memory", false), KeyFailure::Abort("memory"));
        assert_eq!(key_failure("row", true), KeyFailure::Defer("row"));
    }

    #[test]
    fn a_keyless_page_still_receives_row_numbers_and_projection_keeps_repeated_keys() {
        assert_eq!(hash_page(0, &[7]), HashPage::Empty);
        assert_eq!(hash_page(1, &[]), HashPage::ByRow);
        assert_eq!(hash_page(2, &[2, 0, 2]), HashPage::Project(&[2, 0, 2]));
    }

    #[test]
    fn retry_splits_at_the_original_width_and_keeps_source_row_numbers() {
        let programs = [10, 11, 12, 13];
        let (columns, keys) = split_programs(&programs, 2).unwrap();
        assert_eq!(columns, &[10, 11]);
        assert_eq!(keys, &[12, 13]);
        assert!(split_programs(&programs, 4).unwrap().1.is_empty());
        assert!(split_programs(&programs, 5).is_none());
        let failures = [None, Some("first"), None, Some("second")];
        let picks = failures.into_iter().enumerate().filter_map(|(row, error)| failed_row(row, error));
        assert_eq!(picks.collect::<Vec<_>>(), [((0, 1), "first"), ((0, 3), "second")]);
    }

    #[test]
    fn a_later_failed_key_marks_its_own_cell_and_keeps_the_first_error() {
        let mut first = None;
        let mut mask = [false; 4];
        record_failure(&mut first, &mut mask, 1, String::from("first"));
        record_failure(&mut first, &mut mask, 3, String::from("later"));
        record_failure(&mut first, &mut mask, usize::MAX, String::from("outside"));
        assert_eq!(first.as_deref(), Some("first"));
        assert_eq!(mask, [false, true, false, true]);
    }

    #[test]
    fn existing_keys_do_not_consume_or_require_a_fresh_id() {
        let mut next = Some(u32::MAX);
        assert_eq!(key_column(Some(7), &mut next), KeyColumn::Existing(7));
        assert_eq!(key_column(None, &mut next), KeyColumn::Fresh(u32::MAX));
        assert_eq!(next, None);
        assert_eq!(key_column(Some(9), &mut next), KeyColumn::Existing(9));
        assert_eq!(key_column(None, &mut next), KeyColumn::Exhausted);
        assert_eq!(next, None);
    }

    #[test]
    fn the_highest_column_is_used_once() {
        assert_eq!(first_free_id(None, None), Some(0));
        assert_eq!(first_free_id(None, Some(0)), Some(1));
        assert_eq!(first_free_id(Some(9), Some(9)), Some(10));
        assert_eq!(first_free_id(Some(u32::MAX - 1), Some(7)), Some(u32::MAX));
        assert_eq!(first_free_id(Some(7), Some(u32::MAX)), None);
        assert_eq!(id_after(u32::MAX), None);
    }

    #[test]
    fn rebinding_keeps_the_original_schemas_and_the_prior_lease() {
        assert_eq!(initial_bytes(1, 2), Some(4108));
        assert_eq!(resolved_bytes(3, 5, 7, usize::MAX - 60), Some(usize::MAX));
        assert_eq!(resolved_bytes(3, 5, 7, usize::MAX - 59), None);
        assert_eq!(resolved_bytes(usize::MAX, 1, 0, 0), None);
    }

    #[test]
    fn each_reservation_checks_the_last_byte() {
        let max = usize::MAX;
        assert_eq!(layout_bytes(1, 2, max - 12), Some(max));
        assert_eq!(layout_bytes(1, 2, max - 11), None);
        assert_eq!(layout_bytes(max, 1, 0), None);
        assert_eq!(with_condition(max - 8, 1), Some(max));
        assert_eq!(with_condition(max - 7, 1), None);
        assert_eq!(with_condition(0, max / 8 + 1), None);
        assert_eq!(hash_bytes(max / 4 + 1), None);
        assert_eq!(hash_bytes(1), Some(size_of::<u32>()));
        assert_eq!(failure_cells(max, 0), Some(0));
        assert_eq!(failure_cells(max, 2), None);
        assert_eq!(row_cells(0), 1);
        assert_eq!(row_cells(3), 3);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub(super) fn gather_failures_step(count: usize) -> bool {
    count != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_single_deferred_failure_needs_a_gather() {
    assert!(!gather_failures_step(0));
    assert!(gather_failures_step(1));
}
