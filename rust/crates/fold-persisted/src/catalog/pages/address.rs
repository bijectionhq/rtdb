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
