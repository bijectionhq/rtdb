//! Which field layouts and packed values the gather paths may take as they are.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Every byte is zero.
pub open spec fn all_zero(bytes: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == 0u8
}

/// The first byte of a value of `width` bytes that lies `row` places after `offset`.
pub open spec fn value_start(row: int, offset: int, width: int) -> int { (row + offset) * width }

pub open spec fn null_covers(masked: bool, nullable: bool) -> bool { masked || nullable }

}

/// Whether a null above a child can cover it: one further up, or one of its own parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == null_covers(masked, nullable)))]
pub(super) fn masks(masked: bool, nullable: bool) -> bool {
    nullable || masked
}

/// Whether a union leg keeps its tag: no leg before it has its name, and the declared leg of that name, if any, is of its type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fresh && named != Some(false)))]
pub(super) fn leg_stays(fresh: bool, named: Option<bool>) -> bool {
    match named {
        Some(same) => fresh && same,
        None => fresh,
    }
}

/// Whether a field of an admitted type is plain: its metadata says nothing more of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bare && admitted))]
pub(super) fn plain(bare: bool, admitted: bool) -> bool {
    admitted && bare
}

/// Whether a union cell is null in a leg other than the null one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> union && !null_leg && null))]
pub(super) fn null_in_leg(union: bool, null_leg: bool, null: bool) -> bool {
    union && null && !null_leg
}

/// Whether the elements of a sequence can be read as packed numbers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> list && numeric))]
pub(super) fn packs(list: bool, numeric: bool) -> bool {
    numeric && list
}

/// Whether the key of a map entry is refused: only one that is known to hold a value passes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> null != Some(false)))]
pub(super) fn refuses_key(null: Option<bool>) -> bool {
    match null {
        Some(null) => null,
        None => true,
    }
}

/// The bytes of one packed value, from the first to behind the last. None where no address holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(place) => place.0 == value_start(row as int, offset as int, width as int) && place.1 == place.0 + width,
        None => row + offset > usize::MAX
            || value_start(row as int, offset as int, width as int) + width > usize::MAX,
    },
))]
pub(super) fn value_window(row: usize, offset: usize, width: usize) -> Option<(usize, usize)> {
    let Some(at) = row.checked_add(offset) else { return None };
    let Some(start) = at.checked_mul(width) else { return None };
    match start.checked_add(width) {
        Some(end) => Some((start, end)),
        None => None,
    }
}

/// Whether a packed null holds no original bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> all_zero(bytes@)))]
pub(super) fn zeroed(bytes: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == 0u8,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[at as int] != 0u8); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (inspect && list && numeric),
))]
pub(crate) fn inspect_packed(inspect: bool, list: bool, numeric: bool) -> bool {
    inspect && packs(list, numeric)
}

#[test]
fn packed_inspection_requires_numeric_list_and_request() {
    assert!(inspect_packed(true, true, true));
    assert!(!inspect_packed(false, true, true));
    assert!(!inspect_packed(true, false, true));
    assert!(!inspect_packed(true, true, false));
}
