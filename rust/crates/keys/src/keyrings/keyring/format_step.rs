//! Keyring format words, layout admission, run lengths and subtree fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn layout(object_bits: u8, page_bits: u8) -> (u8, u8) {
    (object_bits, page_bits)
}

pub open spec fn accepts(fields: (u8, u8), object_bits: u8, page_bits: u8) -> bool {
    fields.0 == object_bits && fields.1 == page_bits
}

pub open spec fn header(n: u32) -> (u8, u8, u8, u8) {
    ((n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8)
}

pub open spec fn version(a: u8, b: u8, c: u8, d: u8) -> u32 {
    ((a as u32) << 24u32) | ((b as u32) << 16u32) | ((c as u32) << 8u32) | (d as u32)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out[0], out[1], out[2], out[3]) == header(n),
))]
pub(crate) fn format_bytes(n: u32) -> [u8; 4] {
    [(n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == version(bytes[0], bytes[1], bytes[2], bytes[3]),
))]
pub(crate) fn read_format(bytes: [u8; 4]) -> u32 {
    (bytes[0] as u32) << 24 | (bytes[1] as u32) << 16 | (bytes[2] as u32) << 8 | bytes[3] as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (format == current),
))]
pub(crate) fn supported(format: u32, current: u32) -> bool {
    format == current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if entries > u32::MAX { None } else { Some(entries as u32) },
))]
pub(crate) fn run_count(entries: usize) -> Option<u32> {
    if entries > u32::MAX as usize { None } else { Some(entries as u32) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out[0], out[1]) == layout(objects, pages),
))]
pub(crate) fn leaf_layout(objects: u8, pages: u8) -> [u8; 2] {
    [objects, pages]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (accepts((bytes[0], bytes[1]), objects, pages)),
))]
pub(crate) fn reads_layout(bytes: [u8; 2], objects: u8, pages: u8) -> bool {
    bytes[0] == objects && bytes[1] == pages
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out[0] == depth,
        forall|i: int| 1 <= i < 9 ==> #[trigger] out@[i] == p@[i - 1],
))]
pub(crate) fn subtree_bytes(depth: u8, p: [u8; 8]) -> [u8; 9] {
    [depth, p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7]]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == h[0],
        forall|i: int| 0 <= i < 8 ==> #[trigger] out.1@[i] == h@[i + 1],
))]
pub(crate) fn subtree_fields(h: [u8; 9]) -> (u8, [u8; 8]) {
    (h[0], [h[1], h[2], h[3], h[4], h[5], h[6], h[7], h[8]])
}
