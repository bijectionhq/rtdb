//! Byte layout of the two compartment hash inputs and the keyring prefix.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The segment bounds and loop invariants cover every byte index.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn key_byte(domain: Seq<u8>, lineage: Seq<u8>, unit: Seq<u8>, i: int) -> u8 {
    if i < 33 { domain[i] } else if i < 49 { lineage[i - 33] } else { unit[i - 49] }
}

pub open spec fn scope_byte(domain: Seq<u8>, unit: Seq<u8>, i: int) -> u8 {
    if i < 20 { domain[i] } else { unit[i - 20] }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> index < width,
))]
pub(crate) fn in_domain(index: usize, width: usize) -> bool {
    index < width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 33 <= index < 49,
))]
pub(crate) fn in_lineage(index: usize) -> bool {
    index >= 33 && index < 49
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 81,
    ensures out == key_byte(domain@, lineage@, unit@, i as int),
))]
pub(crate) fn key_input_byte(domain: &[u8; 33], lineage: &[u8; 16], unit: &[u8; 32], i: usize) -> u8 {
    if in_domain(i, 33) { domain[i] }
    else if in_lineage(i) { lineage[i - 33] }
    else { unit[i - 49] }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 52,
    ensures out == scope_byte(domain@, unit@, i as int),
))]
pub(crate) fn object_input_byte(domain: &[u8; 20], unit: &[u8; 32], i: usize) -> u8 {
    if in_domain(i, 20) { domain[i] } else { unit[i - 20] }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 16,
    ensures out == digest@[i as int],
))]
pub(crate) fn id_byte(digest: &[u8; 32], i: usize) -> u8 {
    digest[i]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|j: int| 0 <= j < 81 ==> #[trigger] out@[j] == key_byte(domain@, lineage@, unit@, j),
))]
pub(crate) fn key_input(domain: &[u8; 33], lineage: &[u8; 16], unit: &[u8; 32]) -> [u8; 81] {
    let mut input = [0u8; 81];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 81,
            forall|j: int| 0 <= j < i ==> #[trigger] input@[j] == key_byte(domain@, lineage@, unit@, j),
        decreases 81 - i,
    ))]
    while i < 81 {
        input[i] = key_input_byte(domain, lineage, unit, i);
        i += 1;
    }
    input
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|j: int| 0 <= j < 52 ==> #[trigger] out@[j] == scope_byte(domain@, unit@, j),
))]
pub(crate) fn object_prefix(domain: &[u8; 20], unit: &[u8; 32]) -> [u8; 52] {
    let mut prefix = [0u8; 52];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 52,
            forall|j: int| 0 <= j < i ==> #[trigger] prefix@[j] == scope_byte(domain@, unit@, j),
        decreases 52 - i,
    ))]
    while i < 52 {
        prefix[i] = object_input_byte(domain, unit, i);
        i += 1;
    }
    prefix
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|j: int| 0 <= j < 16 ==> #[trigger] out@[j] == digest@[j],
))]
pub(crate) fn keyring(digest: &[u8; 32]) -> [u8; 16] {
    let mut id = [0u8; 16];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] id@[j] == digest@[j],
        decreases 16 - i,
    ))]
    while i < 16 {
        id[i] = id_byte(digest, i);
        i += 1;
    }
    id
}
