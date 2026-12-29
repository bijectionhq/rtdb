//! What the keyed digests of rows, places and groups are taken over.
//!
//! Every name in a message follows its length, so two different rows never give one message, and neither do two different
//! places.
//! The contract identifies every byte passed to the digest provider, in order.
//! `verification/verus/keyed_message` mounts this file.

#![allow(unexpected_cfgs)]

#[path = "keyed_message_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyed_message_step;

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
mod provider;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub use provider::{Keyed, Running, place, row, value};

#[cfg(verus_keep_ghost)]
verus! {

/// `bytes` after their length.
pub open spec fn framed(bytes: Seq<u8>) -> Seq<u8> { big_endian::bytes(bytes.len() as u64) + bytes }

/// The length of a payload with its tag.
pub open spec fn counted(length: nat) -> u64 { if length >= u64::MAX { 0 } else { (length + 1) as u64 } }

/// A payload of the kind `tag`, after the length of both.
pub open spec fn tagged(tag: u8, payload: Seq<u8>) -> Seq<u8> { big_endian::bytes(counted(payload.len())) + (seq![tag] + payload) }

pub open spec fn row_message(domain: Seq<u8>, schema: Seq<u8>, table: Seq<u8>, tag: u8, payload: Seq<u8>) -> Seq<u8> {
    domain + (framed(schema) + (framed(table) + tagged(tag, payload)))
}

pub open spec fn place_message(domain: Seq<u8>, group: Seq<u8>, tag: u8, payload: Seq<u8>) -> Seq<u8> {
    domain + (framed(group) + tagged(tag, payload))
}

pub open spec fn value_message(domain: Seq<u8>, schema: Seq<u8>, table: Seq<u8>, name: Seq<u8>, value: Seq<u8>) -> Seq<u8> {
    domain + (framed(schema) + (framed(table) + (framed(name) + framed(value))))
}

pub open spec fn range_payload(start: Seq<u8>, end: Seq<u8>) -> Seq<u8> { framed(start) + end }

/// The bytes supplied to the provider in each fixed-size array of slices.
pub open spec fn row_input(p: [&[u8]; 8]) -> Seq<u8> {
    p[0]@ + ((p[1]@ + p[2]@) + ((p[3]@ + p[4]@) + (p[5]@ + (p[6]@ + p[7]@))))
}

pub open spec fn place_input(p: [&[u8]; 6]) -> Seq<u8> {
    p[0]@ + ((p[1]@ + p[2]@) + (p[3]@ + (p[4]@ + p[5]@)))
}

pub open spec fn value_input(p: [&[u8]; 9]) -> Seq<u8> {
    p[0]@ + ((p[1]@ + p[2]@) + ((p[3]@ + p[4]@) + ((p[5]@ + p[6]@) + (p[7]@ + p[8]@))))
}

/// Where a framed part ends is known, so what follows it is known too.
pub proof fn framed_apart(one: Seq<u8>, after: Seq<u8>, other: Seq<u8>, behind: Seq<u8>)
    requires framed(one) + after == framed(other) + behind, one.len() <= u64::MAX, other.len() <= u64::MAX,
    ensures one == other, after == behind,
{
    let whole = framed(one) + after;
    big_endian::value_bytes(one.len() as u64);
    big_endian::value_bytes(other.len() as u64);
    assert(whole.take(8) =~= big_endian::bytes(one.len() as u64));
    assert(whole.take(8) =~= big_endian::bytes(other.len() as u64));
    assert(one.len() == other.len());
    assert(whole.subrange(8, 8 + one.len() as int) =~= one);
    assert(whole.subrange(8, 8 + one.len() as int) =~= other);
    assert(whole.skip(8 + one.len() as int) =~= after);
    assert(whole.skip(8 + one.len() as int) =~= behind);
}

pub proof fn tagged_apart(tag: u8, payload: Seq<u8>, other: u8, behind: Seq<u8>)
    requires tagged(tag, payload) == tagged(other, behind),
    ensures tag == other, payload == behind,
{
    let whole = tagged(tag, payload);
    assert(whole[8] == tag);
    assert(tagged(other, behind)[8] == other);
    assert(whole.skip(9) =~= payload);
    assert(whole.skip(9) =~= behind);
}

pub proof fn behind_domain(domain: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires domain + one == domain + other,
    ensures one == other,
{
    assert((domain + one).skip(domain.len() as int) =~= one);
    assert((domain + other).skip(domain.len() as int) =~= other);
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ + bytes@ == framed(bytes@),
))]
fn frame_header(bytes: &[u8]) -> [u8; 8] {
    big_endian::encode(keyed_message_step::part_length(bytes))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ + (out.1@ + payload@) == tagged(tag, payload@),
))]
fn tagged_header(tag: u8, payload: &[u8]) -> ([u8; 8], [u8; 1]) {
    let length = keyed_message_step::part_length(payload);
    let length = big_endian::encode(if !keyed_message_step::tag_fits(length) { 0 } else { length + 1 });
    let kind = keyed_message_step::tag_byte(tag);
    #[cfg(verus_keep_ghost)]
    proof! { assert(kind@ =~= seq![tag]); }
    (length, kind)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|parts: [&[u8]; 8]| #[trigger] call_requires(sign, (parts,)),
    ensures exists|parts: [&[u8]; 8]| #[trigger] call_ensures(sign, (parts,), out)
        && row_input(parts) == row_message(domain@, schema@, table@, tag, payload@),
))]
pub(crate) fn row_with<F: FnOnce([&[u8]; 8]) -> [u8; 32]>(
    sign: F, domain: &[u8], schema: &[u8], table: &[u8], tag: u8, payload: &[u8],
) -> [u8; 32] {
    let schema_len = frame_header(schema);
    let table_len = frame_header(table);
    let (length, kind) = tagged_header(tag, payload);
    let parts: [&[u8]; 8] = [domain, &schema_len, schema, &table_len, table, &length, &kind, payload];
    #[cfg(verus_keep_ghost)]
    proof! { assert(row_input(parts) == row_message(domain@, schema@, table@, tag, payload@)); }
    sign(parts)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|parts: [&[u8]; 6]| #[trigger] call_requires(sign, (parts,)),
    ensures exists|parts: [&[u8]; 6]| #[trigger] call_ensures(sign, (parts,), out)
        && place_input(parts) == place_message(domain@, group@, tag, payload@),
))]
pub(crate) fn place_with<F: FnOnce([&[u8]; 6]) -> [u8; 32]>(
    sign: F, domain: &[u8], group: &[u8], tag: u8, payload: &[u8],
) -> [u8; 32] {
    let group_len = frame_header(group);
    let (length, kind) = tagged_header(tag, payload);
    let parts: [&[u8]; 6] = [domain, &group_len, group, &length, &kind, payload];
    #[cfg(verus_keep_ghost)]
    proof! { assert(place_input(parts) == place_message(domain@, group@, tag, payload@)); }
    sign(parts)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|parts: [&[u8]; 9]| #[trigger] call_requires(sign, (parts,)),
    ensures exists|parts: [&[u8]; 9]| #[trigger] call_ensures(sign, (parts,), out)
        && value_input(parts) == value_message(domain@, schema@, table@, name@, cell@),
))]
pub(crate) fn value_with<F: FnOnce([&[u8]; 9]) -> [u8; 32]>(
    sign: F, domain: &[u8], schema: &[u8], table: &[u8], name: &[u8], cell: &[u8],
) -> [u8; 32] {
    let schema_len = frame_header(schema);
    let table_len = frame_header(table);
    let name_len = frame_header(name);
    let cell_len = frame_header(cell);
    let parts: [&[u8]; 9] = [domain, &schema_len, schema, &table_len, table, &name_len, name, &cell_len, cell];
    #[cfg(verus_keep_ghost)]
    proof! { assert(value_input(parts) == value_message(domain@, schema@, table@, name@, cell@)); }
    sign(parts)
}

/// The payload that names the key range from `start` to `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == range_payload(start@, end@)))]
pub(crate) fn range(start: &[u8], end: &[u8]) -> Vec<u8> {
    let length = big_endian::encode(keyed_message_step::part_length(start));
    let mut payload = keyed_message_step::range_header(&length);
    payload.extend_from_slice(start);
    let payload = keyed_message_step::finish_range(payload, end);
    #[cfg(verus_keep_ghost)]
    proof! { assert(payload@ =~= range_payload(start@, end@)); }
    payload
}

/// The first sixteen bytes of a digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == digest@.take(16)))]
pub(crate) fn first_sixteen(digest: [u8; 32]) -> [u8; 16] {
    let one = first_four(digest);
    let two = keyed_message_step::second_word(&digest);
    let three = keyed_message_step::third_word(&digest);
    let first = [
        one[0], one[1], one[2], one[3], two[0], two[1], two[2], two[3],
        three[0], three[1], three[2], three[3], digest[12], digest[13], digest[14], digest[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(first@ =~= digest@.take(16)); }
    first
}

/// The first four bytes of a digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == digest@.take(4)))]
pub fn first_four(digest: [u8; 32]) -> [u8; 4] {
    let pair = keyed_message_step::leading_pair(&digest);
    let first = [pair[0], pair[1], digest[2], digest[3]];
    #[cfg(verus_keep_ghost)]
    proof! { assert(first@ =~= digest@.take(4)); }
    first
}

/// The row coordinate, written most significant byte first, is exactly the digest prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures big_endian::bytes32(out) == digest@.take(4)))]
pub(crate) fn coordinate(digest: [u8; 32]) -> u32 {
    let prefix = first_four(digest);
    #[cfg(verus_keep_ghost)]
    proof! {
        big_endian::bytes_value32(prefix@);
        assert(prefix@.take(4) =~= prefix@);
    }
    big_endian::word32(prefix)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::symmetric::HmacSha256;

    #[test]
    fn the_pieces_of_a_message_do_not_change_its_digest() {
        // RFC 4231, test case 2.
        let (key, message) = (HmacSha256::new(b"Jefe"), b"what do ya want for nothing?");
        let digest = "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843";
        let hex = |digest: [u8; 32]| digest.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        for cut in 0..=message.len() {
            let (mut one, mut other) = (key.begin(), key.begin());
            one.take(&message[..cut]);
            other.take(b"another message");
            one.take(b"");
            one.take(&message[cut..]);
            assert_eq!(hex(one.end()), digest, "{cut}");
            assert_eq!(other.end(), key.sign(b"another message"));
        }
        let long: Vec<u8> = (0..300u32).map(|i| i as u8).collect();
        for size in [1, 63, 64, 65, 128] {
            let mut run = key.begin();
            for piece in long.chunks(size) { run.take(piece); }
            assert_eq!(run.end(), key.sign(&long), "{size}");
        }
    }

    #[test]
    fn a_provider_gets_every_slice_even_when_a_name_is_empty() {
        let domain = b"domain";
        let empty = 0u64.to_be_bytes();
        let one = 1u64.to_be_bytes();
        let two = 2u64.to_be_bytes();
        let tag = [17u8];
        let row_tag = row_with(|parts| {
            let expected: [&[u8]; 8] = [domain, &empty, b"", &one, b"t", &two, &tag, b"k"];
            assert_eq!(parts, expected);
            [1; 32]
        }, domain, b"", b"t", 17, b"k");
        let place_tag = place_with(|parts| {
            let expected: [&[u8]; 6] = [domain, &empty, b"", &one, &tag, b""];
            assert_eq!(parts, expected);
            [2; 32]
        }, domain, b"", 17, b"");
        let value_tag = value_with(|parts| {
            let expected: [&[u8]; 9] = [domain, &one, b"s", &empty, b"", &one, b"n", &empty, b""];
            assert_eq!(parts, expected);
            [3; 32]
        }, domain, b"s", b"", b"n", b"");
        assert_eq!((row_tag, place_tag, value_tag), ([1; 32], [2; 32], [3; 32]));
    }

    #[test]
    fn a_message_is_the_lengths_and_the_names_in_order() {
        let key = HmacSha256::new(b"key");
        let whole = |parts: &[&[u8]]| key.sign(&parts.concat());
        assert_eq!(row(&key, b"d\0", b"public", b"t", 3, b"id"),
            whole(&[b"d\0", &6u64.to_be_bytes(), b"public", &1u64.to_be_bytes(), b"t", &3u64.to_be_bytes(), &[3], b"id"]));
        assert_eq!(place(&key, b"d\0", b"group", 3, b"id"),
            whole(&[b"d\0", &5u64.to_be_bytes(), b"group", &3u64.to_be_bytes(), &[3], b"id"]));
        assert_eq!(value(&key, b"", b"s", b"t", b"c", b"v"),
            whole(&[&1u64.to_be_bytes(), b"s", &1u64.to_be_bytes(), b"t", &1u64.to_be_bytes(), b"c", &1u64.to_be_bytes(), b"v"]));
        assert_eq!(range(b"a", b"bc"), [&1u64.to_be_bytes()[..], b"a", b"bc"].concat());
        let digest = key.sign(b"");
        assert_eq!((&first_sixteen(digest)[..], &first_four(digest)[..]), (&digest[..16], &digest[..4]));
        assert_eq!(coordinate(digest).to_be_bytes(), digest[..4]);
    }
}
