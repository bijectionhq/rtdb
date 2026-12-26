//! Arrow parameter limits and the charges retained by argument schemas and type vectors.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows > 0)))]
// lean-link: column_charge = RTDB.Read.ColumnCharge.firstArgument
pub(crate) fn has_first_row(rows: usize) -> bool { rows != 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows > limit)))]
pub(crate) fn row_breach(rows: usize, limit: usize) -> bool { rows > limit }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (columns > limit)))]
pub(crate) fn batch_breach(columns: usize, limit: usize) -> bool { columns > limit }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 1, out.1 == 65535))]
pub(crate) const fn single_row_limits() -> (usize, usize) { (1, 65_535) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held + extra <= usize::MAX,
    out matches Some(n) ==> n == held + extra,
))]
pub(crate) fn plus(held: usize, extra: usize) -> Option<usize> { held.checked_add(extra) }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_charge = RTDB.Read.ColumnCharge.argumentSlots
pub open spec fn all_of_spec(count: nat, width: nat) -> nat {
    count * width
}

// lean-link: column_charge = RTDB.Read.ColumnCharge.metadataCost
pub open spec fn with_entry_spec(held: nat, key: nat, value: nat) -> nat {
    held + 8 * (key + value) + 128
}

// lean-link: column_charge = RTDB.Read.ColumnCharge.fieldCost
pub open spec fn with_field_spec(held: nat, size: nat) -> nat {
    held + 8 * size + 2048
}

// lean-link: column_charge = RTDB.Read.ColumnCharge.emptySlots
pub open spec fn spare_places_spec(capacity: nat, used: nat) -> nat {
    if used < capacity { (capacity - used) as nat } else { 0 }
}

// lean-link: column_charge = RTDB.Read.ColumnCharge.typeStorage
pub open spec fn list_bytes_spec(spare: nat, width: nat) -> nat {
    spare * width + 256
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> all_of_spec(count as nat, width as nat) <= usize::MAX,
    out matches Some(n) ==> n == all_of_spec(count as nat, width as nat),
))]
pub(crate) fn all_of(count: usize, width: usize) -> Option<usize> { count.checked_mul(width) }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RowCharge {
    Empty,
    Overflow,
    Slots(usize),
}

/// A missing first row takes precedence over an unaddressable output vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Empty <==> rows == 0,
    out is Overflow <==> rows > 0 && count * width > usize::MAX,
    out is Slots <==> rows > 0 && count * width <= usize::MAX,
    out matches RowCharge::Slots(bytes) ==> bytes == count * width,
))]
pub(crate) fn first_row_charge(rows: usize, count: usize, width: usize) -> RowCharge {
    if !has_first_row(rows) { return RowCharge::Empty; }
    match all_of(count, width) {
        None => RowCharge::Overflow,
        Some(bytes) => RowCharge::Slots(bytes),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held + 8 * size + overhead <= usize::MAX,
    out matches Some(n) ==> n == held + 8 * size + overhead,
))]
fn with_eightfold(held: usize, size: usize, overhead: usize) -> Option<usize> {
    let payload = match all_of(size, 8) { Some(n) => n, None => return None };
    let bytes = match plus(payload, overhead) { Some(n) => n, None => return None };
    plus(held, bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> with_entry_spec(held as nat, key as nat, value as nat) <= usize::MAX,
    out matches Some(n) ==> n == with_entry_spec(held as nat, key as nat, value as nat),
))]
pub(crate) fn with_entry(held: usize, key: usize, value: usize) -> Option<usize> {
    let size = match plus(key, value) { Some(n) => n, None => return None };
    with_eightfold(held, size, 128)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> with_field_spec(held as nat, size as nat) <= usize::MAX,
    out matches Some(n) ==> n == with_field_spec(held as nat, size as nat),
))]
pub(crate) fn with_field(held: usize, size: usize) -> Option<usize> {
    with_eightfold(held, size, 2048)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used <= capacity,
    ensures used + out == capacity, out == spare_places_spec(capacity as nat, used as nat),
))]
pub(crate) fn spare_places(capacity: usize, used: usize) -> usize { capacity - used }

/// Occupied slots are included in each logical type's retained bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> list_bytes_spec(spare as nat, width as nat) <= usize::MAX,
    out matches Some(n) ==> n == list_bytes_spec(spare as nat, width as nat),
))]
pub(crate) fn list_bytes(spare: usize, width: usize) -> Option<usize> {
    let bytes = match all_of(spare, width) { Some(n) => n, None => return None };
    plus(256, bytes)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_missing_row_precedes_slot_overflow_and_zero_arguments_cost_no_slots() {
        assert!(matches!(first_row_charge(0, usize::MAX, 2), RowCharge::Empty));
        assert!(matches!(first_row_charge(1, usize::MAX, 2), RowCharge::Overflow));
        assert!(matches!(first_row_charge(2, 1, usize::MAX), RowCharge::Slots(usize::MAX)));
        assert!(matches!(first_row_charge(1, 0, usize::MAX), RowCharge::Slots(0)));
        assert!(matches!(first_row_charge(4, 3, 8), RowCharge::Slots(24)));
    }

    #[test]
    fn metadata_and_fields_pay_their_own_overhead() {
        assert_eq!(with_entry(8192, 2, 3), Some(8360));
        assert_eq!(with_field(8360, 5), Some(10448));
        assert_eq!(with_entry(0, usize::MAX, 1), None);
        assert_eq!(with_field(0, usize::MAX / 8 + 1), None);
        assert_eq!(with_entry(usize::MAX - 128, 0, 0), Some(usize::MAX));
        assert_eq!(with_entry(usize::MAX - 127, 0, 0), None);
    }

    #[test]
    fn unused_type_slots_are_charged_even_after_compaction() {
        assert_eq!(list_bytes(spare_places(8, 3), 16), Some(336));
        assert_eq!(list_bytes(spare_places(3, 3), usize::MAX), Some(256));
        assert_eq!(list_bytes(2, usize::MAX), None);
        assert_eq!(list_bytes(1, usize::MAX - 255), None);
    }
}
