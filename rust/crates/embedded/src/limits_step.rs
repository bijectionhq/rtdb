//! Byte and count limits for the embedded journal, checkpoint images and expiry pages.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> size <= limit))]
pub(crate) fn fits(size: u64, limit: u64) -> bool {
    size <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (count > 0 && all_remove)))]
pub(crate) fn removal_only(count: usize, all_remove: bool) -> bool {
    count != 0 && all_remove
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if reducing { maximum } else { configured })))]
pub(crate) fn image_limit(reducing: bool, configured: usize, maximum: usize) -> usize {
    if reducing { maximum } else { configured }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (floor && signed_from && erases && erased && lineage)
))]
pub(crate) fn same_checkpoint_base(floor: bool, signed_from: bool, erases: bool, erased: bool, lineage: bool) -> bool {
    floor && signed_from && erases && erased && lineage
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!redefined && !renewed)))]
pub(crate) fn incremental_write(redefined: bool, renewed: bool) -> bool {
    !redefined && !renewed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (types && declarations && placement)))]
pub(crate) fn same_table_layout(types: bool, declarations: bool, placement: bool) -> bool {
    types && declarations && placement
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!redacted && known_fields)))]
pub(crate) fn same_stream_layout(redacted: bool, known_fields: bool) -> bool {
    !redacted && known_fields
}

/// The slots or bytes that a fixed-size type declares. Arrow writes them signed, and a negative width has no layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> (0 <= declared),
    out matches Some(width) ==> width == declared,
))]
#[allow(clippy::cast_sign_loss, reason = "The declared width is not negative there.")]
pub(crate) fn slot_width(declared: i32) -> Option<u64> {
    if declared < 0 { None } else { Some(declared as u64) }
}

/// The charge of one absent fixed-size list: its validity mark and a full slot for every element.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> (1 + width * element <= u64::MAX),
    out matches Some(bytes) ==> bytes == 1 + width * element,
))]
pub(crate) fn absent_list_bytes(width: u64, element: u64) -> Option<u64> {
    match width.checked_mul(element) {
        Some(slots) => slots.checked_add(1),
        None => None,
    }
}

/// The charge after one more event. Only a put carries the cells that its batch left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> (charged + stored + (if put { extra as int } else { 0int }) <= u64::MAX),
    out matches Some(total) ==> total == charged + stored + (if put { extra as int } else { 0int }),
))]
pub(crate) fn event_charge(charged: u64, stored: u64, extra: u64, put: bool) -> Option<u64> {
    let absent = if put { extra } else { 0 };
    match stored.checked_add(absent) {
        Some(event) => charged.checked_add(event),
        None => None,
    }
}

/// How the puts of a staged batch lie under the columns of the measured stream.
pub(crate) enum PutLayout {
    /// Only a copy under the unified schema tells what the puts cost.
    Unknown,
    Whole,
    /// Every column is a measured one, and some of the table's are absent.
    Missing,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Unknown) <==> !(measured && contained),
    (out is Whole) <==> (measured && contained && complete),
    (out is Missing) <==> (measured && contained && !complete),
))]
pub(crate) fn put_layout(measured: bool, contained: bool, complete: bool) -> PutLayout {
    if !measured || !contained {
        PutLayout::Unknown
    } else if complete {
        PutLayout::Whole
    } else {
        PutLayout::Missing
    }
}

#[cfg(test)]
mod tests {
    use super::{PutLayout, absent_list_bytes, event_charge, put_layout, slot_width};

    #[test]
    fn a_charge_beyond_the_counter_is_none() {
        assert_eq!([slot_width(-1), slot_width(0), slot_width(i32::MAX)], [None, Some(0), Some(2_147_483_647)]);
        assert_eq!(absent_list_bytes(3, 5), Some(16));
        assert_eq!(absent_list_bytes(0, u64::MAX), Some(1));
        assert_eq!(absent_list_bytes(1, u64::MAX), None);
        assert_eq!(absent_list_bytes(2, u64::MAX), None);
        assert_eq!(event_charge(7, 20, 3, true), Some(30));
        assert_eq!(event_charge(7, 20, 3, false), Some(27));
        assert_eq!(event_charge(0, 1, u64::MAX, false), Some(1));
        assert_eq!(event_charge(0, 1, u64::MAX, true), None);
        assert_eq!(event_charge(u64::MAX, 1, 0, false), None);
    }

    #[test]
    fn only_contained_columns_of_a_measured_stream_avoid_the_copy() {
        for complete in [false, true] {
            assert!(matches!(put_layout(false, true, complete), PutLayout::Unknown));
            assert!(matches!(put_layout(true, false, complete), PutLayout::Unknown));
        }
        assert!(matches!(put_layout(true, true, true), PutLayout::Whole));
        assert!(matches!(put_layout(true, true, false), PutLayout::Missing));
    }
}
