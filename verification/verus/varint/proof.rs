#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/varint.rs"]
mod varint;

use vstd::prelude::*;

verus! {

/// No field is a strict prefix of another. A decoder cannot borrow
/// from the next field when the current encoding is complete.
proof fn prefix(a: u64, b: u64, tail: Seq<u8>)
    requires varint::bytes(a) == varint::bytes(b) + tail,
    ensures a == b, tail.len() == 0,
{
    varint::prepend(a, Seq::empty(), u64::MAX);
    varint::prepend(b, tail, u64::MAX);
    assert(varint::bytes(a) + Seq::<u8>::empty() =~= varint::bytes(a));
}

fn signed(n: i64, suffix: &[u8], k: u8)
    requires suffix@.len() + 10 <= isize::MAX, k > 0,
{
    let code = varint::zigzag(n);
    let length = varint::encoded_len(code);
    let mut buffer = Vec::new();
    varint::append(&mut buffer, code);
    buffer.extend_from_slice(suffix);
    proof {
        varint::signed_width(n, k);
        assert(buffer@ =~= varint::bytes(code) + suffix@);
        varint::prepend(code, suffix@, u64::MAX);
    }
    assert(length <= k <==> -varint::capacity(k) <= 2 * n < varint::capacity(k));
    assert(buffer@.len() == suffix@.len() + length);
    let Ok((read, rest)) = varint::split(buffer.as_slice()) else { assert(false); return; };
    let time = varint::unzigzag(read);
    assert(time == n && rest@ == suffix@);
}

fn consecutive(first: u64, second: u64, suffix: &[u8])
    requires suffix@.len() + 20 <= isize::MAX,
{
    let mut buffer = Vec::new();
    let lengths = varint::encoded_len(first) + varint::encoded_len(second);
    varint::append(&mut buffer, first);
    varint::append(&mut buffer, second);
    buffer.extend_from_slice(suffix);
    let mut cursor = buffer.as_slice();
    proof {
        assert(buffer@ =~= varint::bytes(first) + (varint::bytes(second) + suffix@));
        varint::prepend(first, varint::bytes(second) + suffix@, u64::MAX);
        varint::prepend(second, suffix@, u64::MAX);
    }
    assert(buffer@.len() == suffix@.len() + lengths);
    assert(buffer@.len() <= suffix@.len() + 20);
    let Ok(a) = varint::consume(&mut cursor) else { assert(false); return; };
    let Ok(b) = varint::consume(&mut cursor) else { assert(false); return; };
    assert(a == first && b == second && cursor@ == suffix@);
}

/// Every strict prefix, including the empty prefix, is truncated.
/// A refusal never consumes even a partial field.
fn unfinished(n: u64, cut: usize) {
    let mut buffer = Vec::new();
    varint::append(&mut buffer, n);
    if cut >= buffer.len() { return; }
    proof { varint::interrupted(n, u64::MAX, cut as int); }
    let mut cursor = &buffer[..cut];
    let out = varint::consume(&mut cursor);
    assert(out == Err(varint::Issue::Truncated));
    assert(cursor@ == buffer@.take(cut as int));
}

fn redundant(low: u8)
    requires low < 128,
{
    let buffer = [128 + low, 0];
    let out = varint::split(&buffer);
    proof { reveal_with_fuel(varint::parse, 2); }
    assert(out == Err(varint::Issue::NonMinimal));
}

}

fn main() {}
