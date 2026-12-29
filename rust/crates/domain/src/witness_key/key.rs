//! The text of a witness key: its kind, then a slash and two hexadecimal digits a byte for each component.
//!
//! No digit is a slash, so two lists of components never have one text under one kind.
//!
//! `verification/verus/witness_record` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

use rtdb_storage_encoding::ordered_hex::fixed;

#[cfg(verus_keep_ghost)]
verus! {

#[verifier::opaque]
pub open spec fn spelled(kind: Seq<u8>, parts: Seq<Seq<u8>>) -> Seq<u8>
    decreases parts.len(),
{
    if parts.len() == 0 { kind } else { spelled(kind, parts.drop_last()).push(47u8) + fixed::hex(parts.last()) }
}

/// The bytes of each component.
pub open spec fn listed(parts: Seq<&[u8]>) -> Seq<Seq<u8>> { Seq::new(parts.len(), |i: int| parts[i]@) }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encode_utf8(out@) == spelled(encode_utf8(kind@), listed(parts@)),
))]
pub fn spell(kind: &str, parts: &[&[u8]]) -> String {
    let mut out = kind.to_owned();
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        let start = encode_utf8(kind@);
        assert(spelled(start, listed(parts@).take(0)) == start) by {
            assert(listed(parts@).take(0).len() == 0);
            reveal(spelled);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= parts@.len(),
            encode_utf8(out@) == spelled(encode_utf8(kind@), listed(parts@).take(i as int)),
        decreases parts@.len() - i,
    ))]
    while i < parts.len() {
        #[cfg(verus_keep_ghost)]
        proof! { fixed::ascii_push(out@, b'/'); }
        out.push(b'/' as char);
        fixed::append(&mut out, parts[i]);
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let part = listed(parts@).take(i as int);
            assert(part.drop_last() =~= listed(parts@).take(i as int - 1));
            assert(part.last() == parts@[i as int - 1]@);
            let start = encode_utf8(kind@);
            assert(spelled(start, part) == spelled(start, part.drop_last()).push(47u8) + fixed::hex(part.last()))
                by { reveal(spelled); }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(listed(parts@).take(i as int) =~= listed(parts@)); }
    out
}
