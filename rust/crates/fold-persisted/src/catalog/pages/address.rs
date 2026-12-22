//! Byte layout shared by immutable publication, admission recovery and collection.
#![allow(unexpected_cfgs)]

use rtdb_value::ordered_hex::fixed;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn directory(space: Seq<u8>) -> Seq<u8> {
        seq![99u8, 97, 116, 97, 108, 111, 103, 47] + fixed::hex(space)
    }

    pub(super) open spec fn base(space: Seq<u8>, seq: u64) -> Seq<u8> {
        directory(space).push(47u8) + fixed::digits(seq, 16)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == directory(space@), out@.len() == 72,
))]
fn start(space: &[u8; 32], capacity: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(&[b'c', b'a', b't', b'a', b'l', b'o', b'g', b'/']);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= seq![99u8, 97, 116, 97, 108, 111, 103, 47]); }
    fixed::append(&mut out, space);
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == directory(space@), out@.len() == 72,
))]
pub(super) fn prefix(space: &[u8; 32]) -> Vec<u8> {
    start(space, 72)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == match suffix {
            Some(name) => base(space@, seq).push(45u8) + fixed::hex(name@),
            None => base(space@, seq),
        },
        out@.len() == if suffix.is_some() { 154nat } else { 89nat },
))]
pub(super) fn key(space: &[u8; 32], seq: u64, suffix: Option<&[u8; 32]>) -> Vec<u8> {
    let mut out = start(space, if suffix.is_some() { 154 } else { 89 });
    out.push(b'/');
    out.extend_from_slice(&fixed::encode(seq));
    if let Some(name) = suffix {
        out.push(b'-');
        fixed::append(&mut out, name);
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == directory(space@) + seq![47u8, 99, 101, 110, 115, 117, 115, 45] + fixed::hex(name@),
        out@.len() == 144,
))]
pub(super) fn snapshot(space: &[u8; 32], name: &[u8; 32]) -> Vec<u8> {
    let mut out = start(space, 144);
    out.extend_from_slice(&[b'/', b'c', b'e', b'n', b's', b'u', b's', b'-']);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= directory(space@) + seq![47u8, 99, 101, 110, 115, 117, 115, 45]); }
    fixed::append(&mut out, name);
    out
}

/// Only a whole, direct sequence component contributes to the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (directory.len() == 72 && raw.len() == 89 &&
            raw@.take(72) == directory@ && raw@[72] == 47u8 &&
            forall|i: int| 73 <= i < 89 ==> fixed::valid(#[trigger] raw@[i])),
        out matches Some(seq) ==> raw@ == directory@.push(47u8) + fixed::digits(seq, 16),
))]
pub(super) fn listed(directory: &[u8], raw: &[u8]) -> Option<u64> {
    if directory.len() != 72 || raw.len() != 89 || &raw[..72] != directory || raw[72] != b'/' {
        return None;
    }
    let body = &raw[73..];
    let seq = fixed::decode(body);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(raw@.take(72) =~= directory@);
        assert(raw@ =~= directory@.push(47u8) + body@);
        if seq.is_some() {
            assert forall|i: int| 73 <= i < 89 implies fixed::valid(#[trigger] raw@[i]) by {
                assert(raw@[i] == body@[i - 73]);
            }
        } else if forall|i: int| 73 <= i < 89 ==> fixed::valid(#[trigger] raw@[i]) {
            assert forall|i: int| 0 <= i < 16 implies fixed::valid(#[trigger] body@[i]) by {
                assert(body@[i] == raw@[73 + i]);
            }
        }
    }
    seq
}

#[cfg(verus_keep_ghost)]
verus! {
    // All reservations visible in these bytes lie below the proposed count.
    // Malformed names, other spaces and non-child slots create no obligation.
    pub(super) open spec fn covered(directory: Seq<u8>, raw: Seq<u8>, bound: u64) -> bool {
        forall|seq: u64| 0x8000_0000_0000_0000u64 <= seq < 0xc000_0000_0000_0000u64 &&
            raw == directory.push(47u8) + (#[trigger] fixed::digits(seq, 16)) ==>
                (seq as int) < 0x8000_0000_0000_0000u64 + bound as int
    }
}

/// Raise the projection cursor by exactly the amount required by this
/// physical name, including a failed upload or an already retired page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        next <= out,
        next <= 0x4000_0000_0000_0000u64 ==> out <= 0x4000_0000_0000_0000u64,
        directory.len() == 72 ==> covered(directory@, raw@, out),
        directory.len() == 72 ==> forall|bound: u64|
            (out <= bound) == (next <= bound && #[trigger] covered(directory@, raw@, bound)),
))]
pub(super) fn observe(directory: &[u8], raw: &[u8], next: u64) -> u64 {
    let found = listed(directory, raw);
    let out = match found {
        Some(seq) => crate::catalog::readback::include(next, seq),
        None => next,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        if directory.len() == 72 {
            assert forall|seq: u64| raw@ == directory@.push(47u8) + (#[trigger] fixed::digits(seq, 16))
                implies found == Some(seq) by {
                fixed::spelling(seq, 16);
                assert(raw@.take(72) =~= directory@);
                assert(raw@[72] == 47u8);
                assert forall|i: int| 73 <= i < 89 implies fixed::valid(#[trigger] raw@[i]) by {
                    assert(raw@[i] == fixed::digits(seq, 16)[i - 73]);
                }
                assert(found.is_some());
                assert(raw@.skip(73) =~= fixed::digits(found.unwrap(), 16));
                assert(raw@.skip(73) =~= fixed::digits(seq, 16));
                fixed::same(found.unwrap(), seq);
            }
            assert forall|bound: u64| (out <= bound) ==
                (next <= bound && #[trigger] covered(directory@, raw@, bound)) by {
                if out <= bound {
                    assert forall|seq: u64| 0x8000_0000_0000_0000u64 <= seq < 0xc000_0000_0000_0000u64 &&
                        raw@ == directory@.push(47u8) + (#[trigger] fixed::digits(seq, 16)) implies
                        (seq as int) < 0x8000_0000_0000_0000u64 + bound as int by {
                        assert(found == Some(seq));
                    }
                } else if next <= bound {
                    let seq = found.unwrap();
                    assert(raw@ == directory@.push(47u8) + fixed::digits(seq, 16));
                    assert(!covered(directory@, raw@, bound));
                }
            }
        }
    }
    out
}

/// Every admitted name can account for at most one permanent refusal
/// along a sequence of distinct preparations. Count even opaque tops.
/// Saturation leaves more retries than the child namespace can consume.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        state.0 <= out.0,
        state.0 <= 0x4000_0000_0000_0000u64 ==> out.0 <= 0x4000_0000_0000_0000u64,
        directory.len() == 72 ==> covered(directory@, raw@, out.0),
        directory.len() == 72 ==> forall|bound: u64|
            (out.0 <= bound) == (state.0 <= bound && #[trigger] covered(directory@, raw@, bound)),
        out.1 as int == if state.1 == u64::MAX { u64::MAX as int } else { state.1 as int + 1 },
))]
pub(super) fn reservation(directory: &[u8], raw: &[u8], state: (u64, u64)) -> (u64, u64) {
    (observe(directory, raw, state.0), state.1.saturating_add(1))
}
