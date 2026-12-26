//! Census declaration bounds, name alphabet and bucket selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(groups: int, counters: int, limit: int) -> bool {
    groups + counters <= limit
}

pub open spec fn bucket(found: Option<usize>, count: usize) -> usize {
    match found { Some(i) => i, None => count }
}

pub open spec fn allowed(byte: u8) -> bool {
    97 <= byte <= 122 || 48 <= byte <= 57 || byte == 95 || byte == 45
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version > 0),
))]
pub(crate) fn valid_version(version: u32) -> bool {
    version > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits(groups as int, counters as int, limit as int)),
))]
pub(crate) fn entries_fit(groups: usize, counters: usize, limit: usize) -> bool {
    groups <= limit && counters <= limit - groups
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0 && bytes <= limit),
))]
pub(crate) fn name_length(bytes: usize, limit: usize) -> bool {
    bytes > 0 && bytes <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> allowed(byte),
))]
pub(crate) fn name_byte(byte: u8) -> bool {
    (byte >= b'a' && byte <= b'z') || (byte >= b'0' && byte <= b'9') || byte == b'_' || byte == b'-'
}

/// Checks the entire spelling. The caller still answers for whether the name carries row data.
#[allow(clippy::indexing_slicing, reason = "The loop stays inside the checked name.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < name@.len() <= limit
        && (forall|i: int| 0 <= i < name@.len() ==> allowed(#[trigger] name@[i]))),
))]
pub(crate) fn fixed_name(name: &[u8], limit: usize) -> bool {
    if !name_length(name.len(), limit) { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < name@.len() <= limit,
            at <= name@.len(),
            forall|i: int| 0 <= i < at ==> allowed(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !name_byte(name[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!allowed(name@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (schema != 0 && table != 0),
))]
pub(crate) fn names_table(schema: usize, table: usize) -> bool {
    schema != 0 && table != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (correct_field && named),
))]
pub(crate) fn valid_counter(correct_field: bool, named: bool) -> bool {
    correct_field && named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && overlaps),
))]
pub(crate) fn intersects(same_table: bool, overlaps: bool) -> bool {
    same_table && overlaps
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bucket(found, count),
))]
pub(crate) fn bucket_index(found: Option<usize>, count: usize) -> usize {
    match found { Some(index) => index, None => count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count != 0),
))]
pub(crate) fn hash_counters(count: usize) -> bool {
    count != 0
}
