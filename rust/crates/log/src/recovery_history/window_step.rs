//! Inclusive retirement windows and the search for the first missing marker.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> records > 0 && width > 0,
    out matches Some(last) ==> width > 0 && last == (records - 1) / width,
))]
pub(super) fn last_window(records: u64, width: u64) -> Option<u64> {
    if records == 0 || width == 0 { None } else { Some((records - 1) / width) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> low < high,
    out matches Some(mid) ==> low <= mid && mid < high && mid == low + (high - low) / 2,
))]
pub(super) fn probe_window(low: u64, high: u64) -> Option<u64> {
    if low < high { Some(low + (high - low) / 2) } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_windows_need_no_extra_marker() {
        assert_eq!(last_window(0, 16), None);
        assert_eq!(last_window(16, 16), Some(0));
        assert_eq!(last_window(17, 16), Some(1));
        assert_eq!(last_window(u64::MAX, 1), Some(u64::MAX - 1));
    }

    #[test]
    fn probes_split_even_at_the_last_position() {
        assert_eq!(probe_window(0, u64::MAX), Some(u64::MAX / 2));
        assert_eq!(probe_window(u64::MAX - 1, u64::MAX), Some(u64::MAX - 1));
        assert_eq!(probe_window(u64::MAX, u64::MAX), None);
    }
}
