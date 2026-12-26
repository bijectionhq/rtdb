//! Successor identity, birth coordinates and the stores named by a declared loss.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The loop invariants bound both indices.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same(a: [u8; 16], b: [u8; 16]) -> bool {
    forall|j: int| 0 <= j < 16 ==> #[trigger] a@[j] == #[trigger] b@[j]
}

pub open spec fn digit(n: int) -> int {
    if n < 10 { 48 + n } else { 87 + n }
}

pub open spec fn reported(silent: bool, absent: bool) -> bool {
    silent || absent
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same(*a, *b),
))]
pub(crate) fn same_id(a: &[u8; 16], b: &[u8; 16]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] a@[j] == #[trigger] b@[j],
        decreases 16 - i,
    ))]
    while i < 16 {
        if a[i] != b[i] { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|j: int| 0 <= j < ids@.len() && #[trigger] same(ids@[j], *next),
))]
pub(crate) fn named_before(ids: &[[u8; 16]], next: &[u8; 16]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ids@.len(),
            forall|j: int| 0 <= j < i ==> !(#[trigger] same(ids@[j], *next)),
        decreases ids@.len() - i,
    ))]
    while i < ids.len() {
        if same_id(&ids[i], next) { return true; }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == byte / 16, out.1 == byte % 16, out.0 < 16, out.1 < 16,
))]
pub(crate) fn nibbles(byte: u8) -> (u8, u8) {
    (byte / 16, byte % 16)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n < 16,
    ensures out == digit(n as int),
))]
pub(crate) fn hex_digit(n: u8) -> u8 {
    if n < 10 { 48 + n } else { 87 + n }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == digit((byte / 16) as int), out.1 == digit((byte % 16) as int),
))]
pub(crate) fn hex_byte(byte: u8) -> (u8, u8) {
    let (high, low) = nibbles(byte);
    (hex_digit(high), hex_digit(low))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !silent,
))]
pub(crate) fn absent(silent: bool) -> bool {
    !silent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reported(silent, absent),
))]
pub(crate) fn accounted(silent: bool, absent: bool) -> bool {
    silent || absent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (segment && through == end),
))]
pub(crate) fn same_end(segment: bool, through: u64, end: u64) -> bool {
    segment && through == end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if empty { Some((0u64, initial)) } else { fork },
))]
pub(crate) fn birth<T>(empty: bool, initial: T, fork: Option<(u64, T)>) -> Option<(u64, T)> {
    if empty { Some((0, initial)) } else { fork }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (segment_end && complete),
))]
pub(crate) fn given_up_range(segment_end: bool, complete: bool) -> bool {
    segment_end && complete
}
