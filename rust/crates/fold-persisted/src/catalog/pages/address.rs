//! Byte layout shared by immutable publication, admission recovery and collection.
#![allow(unexpected_cfgs)]

use rtdb_value::ordered_hex::fixed;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::is_ascii_spec_bytes, utf8::{self, encode_utf8}};

pub(super) const DIRECTORY_BYTES: usize = 72;
pub(super) const CHILD_BYTES: usize = DIRECTORY_BYTES + 1 + 16;
pub(super) const TOP_BYTES: usize = CHILD_BYTES + 1 + 64;
pub(super) const SNAPSHOT_BYTES: usize = DIRECTORY_BYTES + 8 + 64;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn directory(space: Seq<u8>) -> Seq<u8> {
        seq![99u8, 97, 116, 97, 108, 111, 103, 47] + fixed::hex(space)
    }

    pub(super) open spec fn base(space: Seq<u8>, seq: u64) -> Seq<u8> {
        directory(space).push(47u8) + fixed::digits(seq, 16)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures encode_utf8(final(out)@) == directory(space@), final(out)@.len() == 72,
))]
fn start(space: &[u8; 32], out: &mut String) {
    out.clear();
    out.push_str("catalog/");
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_strlit("catalog/");
        is_ascii_spec_bytes("catalog/");
        assert(out@ =~= "catalog/"@);
        assert(encode_utf8(out@) =~= seq![99u8, 97, 116, 97, 108, 111, 103, 47]);
        fixed::width(space@);
    }
    fixed::append(out, space);
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures encode_utf8(result@) == directory(space@), encode_utf8(result@).len() == 72, encode_utf8(result@).len() == DIRECTORY_BYTES,
))]
pub(super) fn prefix(space: &[u8; 32], mut buffer: String) -> String {
    start(space, &mut buffer);
    #[cfg(verus_keep_ghost)]
    proof! { fixed::width(space@); }
    buffer
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures encode_utf8(final(out)@) == encode_utf8(old(out)@) + fixed::digits(seq, 16),
))]
fn sequence(out: &mut String, seq: u64) {
    let digits = fixed::encode(seq);
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            digits@ == fixed::digits(seq, 16),
            forall|j: int| 0 <= j < 16 ==> fixed::valid(#[trigger] digits@[j]),
            encode_utf8(out@) == encode_utf8(old(out)@) + digits@.take(i as int),
        decreases 16 - i,
    ))]
    while i < 16 {
        let byte = digits[i];
        #[cfg(verus_keep_ghost)]
        let before = verus_exec_expr!(Ghost(out@));
        out.push(byte as char);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(fixed::valid(byte));
            fixed::ascii_push(before@, byte);
            assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + digits@.take(i as int + 1));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digits@.take(16) =~= digits@); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        encode_utf8(result@) == match suffix {
            Some(name) => base(space@, seq).push(45u8) + fixed::hex(name@),
            None => base(space@, seq),
        },
        encode_utf8(result@).len() == if suffix.is_some() { 154nat } else { 89nat },
        encode_utf8(result@).len() == if suffix.is_some() { TOP_BYTES } else { CHILD_BYTES },
))]
pub(super) fn key(space: &[u8; 32], seq: u64, suffix: Option<&[u8; 32]>, mut out: String) -> String {
    start(space, &mut out);
    #[cfg(verus_keep_ghost)]
    let dir = verus_exec_expr!(Ghost(out@));
    out.push('/');
    #[cfg(verus_keep_ghost)]
    proof! {
        fixed::ascii_push(dir@, 47u8);
        fixed::spelling(seq, 16);
        assert(encode_utf8(out@) =~= directory(space@).push(47u8));
        fixed::width(space@);
    }
    sequence(&mut out, seq);
    if let Some(name) = suffix {
        #[cfg(verus_keep_ghost)]
        let parent = verus_exec_expr!(Ghost(out@));
        out.push('-');
        #[cfg(verus_keep_ghost)]
        proof! {
            fixed::ascii_push(parent@, 45u8);
            assert(encode_utf8(out@) =~= base(space@, seq).push(45u8));
            fixed::width(name@);
        }
        fixed::append(&mut out, name);
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        encode_utf8(result@) == directory(space@) + seq![47u8, 99, 101, 110, 115, 117, 115, 45] + fixed::hex(name@),
        encode_utf8(result@).len() == 144, encode_utf8(result@).len() == SNAPSHOT_BYTES,
))]
pub(super) fn snapshot(space: &[u8; 32], name: &[u8; 32], mut out: String) -> String {
    start(space, &mut out);
    #[cfg(verus_keep_ghost)]
    let dir = verus_exec_expr!(Ghost(out@));
    out.push_str("/census-");
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_strlit("/census-");
        is_ascii_spec_bytes("/census-");
        utf8::encode_utf8_concat(dir@, "/census-"@);
        assert(encode_utf8("/census-"@) =~= seq![47u8, 99, 101, 110, 115, 117, 115, 45]);
        assert(encode_utf8(out@) =~= directory(space@) + seq![47u8, 99, 101, 110, 115, 117, 115, 45]);
        fixed::width(space@);
        fixed::width(name@);
    }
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
