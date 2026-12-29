//! COPY message charges and retained file bounds.

#![allow(unexpected_cfgs)]

use rtdb_ipc::{
    admission_step::{checked_allocation_add, checked_allocation_mul},
    allocation::copy_metadata,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Overflow {
    Metadata,
    Body,
    Total,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn framing(metadata: int, body: int) -> int {
    64 * metadata + 4 * body
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> framing(metadata as int, body as int) <= usize::MAX,
    out matches Ok(bytes) ==> bytes == framing(metadata as int, body as int),
    out == Err(Overflow::Metadata) <==> 64 * metadata > usize::MAX,
    out == Err(Overflow::Body) <==> 64 * metadata <= usize::MAX && 4 * body > usize::MAX,
    out == Err(Overflow::Total) <==> 64 * metadata <= usize::MAX && 4 * body <= usize::MAX
        && framing(metadata as int, body as int) > usize::MAX,
))]
pub(crate) fn framed(metadata: usize, body: usize) -> Result<usize, Overflow> {
    let Some(header) = copy_metadata(metadata, 0) else { return Err(Overflow::Metadata); };
    let Some(payload) = checked_allocation_mul(body, 4) else { return Err(Overflow::Body); };
    match checked_allocation_add(header, payload) {
        Some(total) => Ok(total),
        None => Err(Overflow::Total),
    }
}

/// Only a plain record can use the tighter per-column descriptor estimate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> record && !compressed))]
pub(crate) fn by_columns(record: bool, compressed: bool) -> bool {
    record && !compressed
}

/// Only ordered endpoints inside the retained input may become slice indices.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (start <= end && end <= length),
    out matches Some((lo, hi)) ==> lo == start && hi == end && lo <= hi && hi <= length,
))]
pub(crate) fn retained_range_step(start: u64, end: u64, length: usize) -> Option<(usize, usize)> {
    if start <= end && end <= length as u64 {
        Some((start as usize, end as usize))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_ranges_include_the_end_but_never_wrap() {
        assert_eq!(retained_range_step(1, 3, 3), Some((1, 3)));
        assert_eq!(retained_range_step(3, 3, 3), Some((3, 3)));
        assert_eq!(retained_range_step(2, 1, 3), None);
        assert_eq!(retained_range_step(0, 4, 3), None);
        assert_eq!(retained_range_step(0, u64::MAX, 3), None);
    }

    #[test]
    fn framing_distinguishes_the_first_overflow() {
        let header = usize::MAX / 64;
        let payload = usize::MAX / 4;
        assert_eq!(framed(header, 15), Ok(usize::MAX - 3));
        assert_eq!(framed(header, 16), Err(Overflow::Total));
        assert_eq!(framed(header, payload + 1), Err(Overflow::Body));
        assert_eq!(framed(header + 1, payload + 1), Err(Overflow::Metadata));
    }

    #[test]
    fn only_plain_records_attempt_the_column_bound() {
        assert!(by_columns(true, false));
        assert!(!by_columns(true, true));
        assert!(!by_columns(false, false));
        assert!(!by_columns(false, true));
    }
}
