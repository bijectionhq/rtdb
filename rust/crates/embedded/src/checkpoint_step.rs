//! Decisions on the scalar evidence gathered while encoding and restoring an image.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (current && (!has_sections || covered))
))]
pub(crate) fn batch_delta(current: bool, has_sections: bool, covered: bool) -> bool {
    current && (!has_sections || covered)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> (reserve + (buffers + 1) * 64 + (rows + 7) / 8 <= u64::MAX),
    out matches Some(total) ==> total == reserve + (buffers + 1) * 64 + (rows + 7) / 8,
))]
pub(crate) fn reserve_node(reserve: u64, buffers: u64, rows: u64) -> Option<u64> {
    let aligned = (buffers as u128 + 1) * 64;
    let bitmap = (rows as u128 + 7) / 8;
    let total = reserve as u128 + aligned + bitmap;
    if total > u64::MAX as u128 { None } else { Some(total as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bits + 7) / 8))]
pub(crate) fn byte_width(bits: u16) -> u64 {
    (bits as u64 + 7) / 8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (columns > 0 && unencoded)))]
pub(crate) fn additive(columns: usize, unencoded: bool) -> bool {
    columns != 0 && unencoded
}

pub(crate) enum StreamCharge { Reject, Direct, Subset, Copy }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Reject) <==> (same && redacted),
    (out is Direct) <==> (same && !redacted),
    (out is Subset) <==> (!same && !redacted && known),
    (out is Copy) <==> (!same && (redacted || !known)),
))]
pub(crate) fn stream_charge(same: bool, redacted: bool, known: bool) -> StreamCharge {
    if same {
        if redacted { StreamCharge::Reject } else { StreamCharge::Direct }
    } else if known && !redacted {
        StreamCharge::Subset
    } else {
        StreamCharge::Copy
    }
}

pub(crate) enum CompactCharge { Reject, Count(u64), Copy }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *charge {
        StreamCharge::Reject => out is Reject,
        StreamCharge::Direct => out == CompactCharge::Count(0),
        StreamCharge::Subset => match overhead {
            Some(bytes) => out == CompactCharge::Count(bytes),
            None => out is Copy,
        },
        StreamCharge::Copy => out is Copy,
    },
))]
pub(crate) fn compact_charge(charge: &StreamCharge, overhead: Option<u64>) -> CompactCharge {
    match charge {
        StreamCharge::Reject => CompactCharge::Reject,
        StreamCharge::Direct => CompactCharge::Count(0),
        StreamCharge::Subset => match overhead {
            Some(bytes) => CompactCharge::Count(bytes),
            None => CompactCharge::Copy,
        },
        StreamCharge::Copy => CompactCharge::Copy,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (count != original)))]
pub(crate) fn omitted_rows(count: usize, original: usize) -> bool {
    count != original
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (prior || skipped)))]
pub(crate) fn any_omission(prior: bool, skipped: bool) -> bool {
    prior || skipped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> !stream,
    out matches Some(at) ==> at == version,
))]
pub(crate) fn declaration_at(stream: bool, version: u64) -> Option<u64> {
    if stream { None } else { Some(version) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_charge_distinguishes_rejection_from_schema_copy() {
        assert!(matches!(compact_charge(&StreamCharge::Reject, None), CompactCharge::Reject));
        assert!(matches!(compact_charge(&StreamCharge::Direct, None), CompactCharge::Count(0)));
        assert!(matches!(compact_charge(&StreamCharge::Subset, Some(7)), CompactCharge::Count(7)));
        assert!(matches!(compact_charge(&StreamCharge::Subset, None), CompactCharge::Copy));
        assert!(matches!(compact_charge(&StreamCharge::Copy, None), CompactCharge::Copy));
    }

    #[test]
    fn reserve_includes_validity_alignment_and_partial_bytes() {
        assert_eq!(reserve_node(1, 1, 9), Some(131));
        assert_eq!(reserve_node(u64::MAX - 64, 0, 0), Some(u64::MAX));
        assert_eq!(reserve_node(u64::MAX - 64, 0, 1), None);
        assert_eq!(reserve_node(0, u64::MAX, 0), None);
        assert_eq!(byte_width(9), 2);
    }

    #[test]
    fn incremental_charges_require_unchanged_sections_and_layout() {
        assert!(!batch_delta(true, true, false));
        assert!(batch_delta(true, false, false));
        assert!(!batch_delta(false, true, true));
        assert!(!additive(0, true));
        assert!(matches!(stream_charge(true, true, true), StreamCharge::Reject));
        assert!(matches!(stream_charge(true, false, true), StreamCharge::Direct));
        assert!(matches!(stream_charge(false, false, true), StreamCharge::Subset));
        assert!(matches!(stream_charge(false, true, true), StreamCharge::Copy));
        assert!(any_omission(omitted_rows(1, 2), false));
        assert_eq!(declaration_at(false, 7), Some(7));
        assert_eq!(declaration_at(true, 7), None);
    }
}
