//! Wire evidence, issuer references and fixed-width identifiers for inherited erases.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn position_fields(position: u64) -> (Option<u64>, Option<u64>) {
    (Some(position), None)
}

pub open spec fn from_frame(reflected: Option<u64>) -> bool {
    reflected is None
}

pub open spec fn slot(index: u32, count: usize) -> Option<usize> {
    if index < count { Some(index as usize) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(crate) fn names_ancestor(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position_fields(position),
))]
pub(crate) fn entry_fields(position: u64) -> (Option<u64>, Option<u64>) {
    (Some(position), None::<u64>)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> from_frame(reflected),
))]
pub(crate) fn uses_frame(reflected: Option<u64>) -> bool {
    reflected.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == slot(index, count),
))]
pub(crate) fn issuer_index(index: u32, count: usize) -> Option<usize> {
    if (index as usize) < count { Some(index as usize) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == Some(rows as u64), out.1 == Some(subjects as u64),
))]
pub(crate) fn list_counts(rows: usize, subjects: usize) -> (Option<u64>, Option<u64>) {
    (Some(rows as u64), Some(subjects as u64))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (through || exact > 0),
))]
pub(crate) fn has_marks(through: bool, exact: usize) -> bool {
    through || exact != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length == 16,
))]
pub(crate) fn identifier_width(length: usize) -> bool {
    length == 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> bytes@.len() == 16,
        out is Some ==> (out->Some_0)@ == bytes@,
))]
pub(crate) fn identifier(bytes: &[u8]) -> Option<[u8; 16]> {
    if !identifier_width(bytes.len()) { return None; }
    let mut id = [0u8; 16];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() == 16,
            i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] id@[j] == bytes@[j],
        decreases 16 - i,
    ))]
    while i < 16 {
        id[i] = bytes[i];
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@ =~= bytes@); }
    Some(id)
}
