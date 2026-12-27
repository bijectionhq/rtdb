//! Change feed selection, erasure and history bounds.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !cells && (columns == None || columns == Some(0)),
))]
pub(super) fn series_interest(cells: bool, columns: Option<usize>) -> bool {
    !cells && match columns { Some(n) => n == 0, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> mark is Some && version <= mark->Some_0,
))]
pub(super) fn series_marked(mark: Option<u64>, version: u64) -> bool {
    match mark { Some(at) => at >= version, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !signed && (!typed || hold),
))]
pub(super) fn named_histories(signed: bool, typed: bool, hold: bool) -> bool {
    signed || (typed && !hold)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if first == 0 { 0 as int } else { first - 1 },
))]
pub(super) fn window_since(first: u64) -> u64 {
    if first == 0 { 0 } else { first - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> owned == Some(true),
))]
pub(super) fn outside_cells(owned: Option<bool>) -> bool {
    match owned { Some(inside) => !inside, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !erase { 0 as int } else if key == usize::MAX { key as int } else { key + 1 },
))]
pub(super) fn erase_end_bytes(erase: bool, key: usize) -> usize {
    if !erase { 0 } else if key == usize::MAX { key } else { key + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= ordering, out >= cut, out == ordering || out == cut,
))]
pub(super) fn applied(ordering: u64, cut: u64) -> u64 {
    if ordering > cut { ordering } else { cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if cap == 0 { None } else { Some(cap) },
))]
pub(super) fn restore_time_position(cap: u64) -> Option<u64> {
    if cap > 0 { Some(cap) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if key + end + overhead > usize::MAX { usize::MAX as int } else { key + end + overhead },
))]
pub(super) fn touch_bytes(key: usize, end: usize, overhead: usize) -> usize {
    if end > usize::MAX - key || overhead > usize::MAX - key - end {
        usize::MAX
    } else {
        key + end + overhead
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !hidden || covered,
))]
pub(super) fn inspect_tombstone(hidden: bool, covered: bool) -> bool {
    hidden && !covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if at == after { receipt } else { None },
))]
pub(super) fn scan_receipt<K>(at: u64, after: u64, receipt: Option<K>) -> Option<K> {
    if at == after { receipt } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if requested == 0 { 2 as int } else if requested == usize::MAX { requested as int } else { requested + 1 },
))]
pub(super) fn scan_count(requested: usize) -> usize {
    if requested == 0 { 2 } else if requested == usize::MAX { requested } else { requested + 1 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_the_cursor_commit_resumes_at_a_receipt() {
        assert_eq!(scan_count(0), 2);
        assert_eq!(scan_count(usize::MAX), usize::MAX);
        assert_eq!(scan_receipt(8, 8, Some(3)), Some(3));
        assert_eq!(scan_receipt(9, 8, Some(3)), None);
        assert_eq!(restore_time_position(0), None);
        assert_eq!(restore_time_position(1), Some(1));
    }

    #[test]
    fn the_series_mark_includes_its_own_version() {
        assert!(series_marked(Some(7), 7));
        assert!(!series_marked(Some(7), 8));
        assert!(!series_marked(None, 0));
        assert!(series_interest(false, Some(0)));
        assert!(!series_interest(false, Some(1)));
        assert!(!series_interest(true, None));
    }

    #[test]
    fn an_erase_charges_the_terminated_key_and_saturates() {
        assert_eq!(touch_bytes(5, erase_end_bytes(true, 5), 8), 19);
        assert_eq!(touch_bytes(5, erase_end_bytes(false, 5), 8), 13);
        assert_eq!(touch_bytes(usize::MAX, 1, 0), usize::MAX);
        assert_eq!(touch_bytes(usize::MAX - 2, 1, 2), usize::MAX);
        assert_eq!(erase_end_bytes(true, usize::MAX), usize::MAX);
    }
}
