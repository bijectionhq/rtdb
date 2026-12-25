//! What the keyed digests of rows, places and groups are taken over.
//!
//! Every name in a message follows its length, so two different rows never give one message, and neither do two different
//! places. That the digest is HMAC-SHA256 is the premise ([`Keyed`]). `verification/verus/keyed_message` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::symmetric::{HmacSha256, HmacSha256Context};

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Digest {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<K> Digest for K {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Taken {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<R> Taken for R {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub trait Digest {
    /// The digest of a whole message under this key.
    spec fn digest(&self, message: Seq<u8>) -> Seq<u8>;
}

pub trait Taken {
    /// The bytes that it was given so far.
    spec fn taken(&self) -> Seq<u8>;

    /// The digest that it ends with, had it been given `message`.
    spec fn answer(&self, message: Seq<u8>) -> Seq<u8>;
}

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

/// A digest that is still taking its message.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Running: Taken + Sized {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
        final(self).taken() == old(self).taken() + bytes@,
        forall|message: Seq<u8>| #[trigger] final(self).answer(message) == old(self).answer(message),
    ))]
    fn take(&mut self, bytes: &[u8]);

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == self.answer(self.taken())))]
    fn end(self) -> [u8; 32];
}

/// A key that digests messages.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Keyed<R: Running>: Digest {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.taken() == Seq::<u8>::empty(),
        forall|message: Seq<u8>| #[trigger] out.answer(message) == self.digest(message),
    ))]
    fn begin(&self) -> R;
}

/// Believed of the HMAC of `aws-lc-rs`, which has no proof here: a context signs all the bytes that it was given, in order and
/// however they were cut, under the key that it was made with. `the_pieces_of_a_message_do_not_change_its_digest` tests it.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl Running for HmacSha256Context {
    fn take(&mut self, bytes: &[u8]) { self.update(bytes); }
    fn end(self) -> [u8; 32] { self.sign() }
}

/// Believed of the same HMAC: a new context was given nothing, and two contexts of one key do not see each other.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl Keyed<HmacSha256Context> for HmacSha256 {
    fn begin(&self) -> HmacSha256Context { self.context() }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
    final(run).taken() == old(run).taken() + framed(bytes@),
    forall|message: Seq<u8>| #[trigger] final(run).answer(message) == old(run).answer(message),
))]
fn take_framed<R: Running>(run: &mut R, bytes: &[u8]) {
    let length = big_endian::encode(bytes.len() as u64);
    run.take(&length);
    run.take(bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(run.taken() =~= old(run).taken() + framed(bytes@)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
    final(run).taken() == old(run).taken() + tagged(tag, payload@),
    forall|message: Seq<u8>| #[trigger] final(run).answer(message) == old(run).answer(message),
))]
fn take_tagged<R: Running>(run: &mut R, tag: u8, payload: &[u8]) {
    let length = payload.len() as u64;
    // No slice is that long.
    let length = big_endian::encode(if length == u64::MAX { 0 } else { length + 1 });
    let kind = [tag];
    run.take(&length);
    run.take(&kind);
    run.take(payload);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(kind@ =~= seq![tag]);
        assert(run.taken() =~= old(run).taken() + tagged(tag, payload@));
    }
}

/// The digest of the row of `schema.table` whose key is `payload` of the kind `tag`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out@ == key.digest(row_message(domain@, schema@, table@, tag, payload@)),
))]
pub fn row<R: Running, K: Keyed<R>>(key: &K, domain: &[u8], schema: &[u8], table: &[u8], tag: u8, payload: &[u8]) -> [u8; 32] {
    let mut run = key.begin();
    run.take(domain);
    take_framed(&mut run, schema);
    take_framed(&mut run, table);
    take_tagged(&mut run, tag, payload);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(run.taken() =~= row_message(domain@, schema@, table@, tag, payload@)); }
    run.end()
}

/// The digest of the place of `group` whose locality is `payload` of the kind `tag`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out@ == key.digest(place_message(domain@, group@, tag, payload@)),
))]
pub fn place<R: Running, K: Keyed<R>>(key: &K, domain: &[u8], group: &[u8], tag: u8, payload: &[u8]) -> [u8; 32] {
    let mut run = key.begin();
    run.take(domain);
    take_framed(&mut run, group);
    take_tagged(&mut run, tag, payload);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(run.taken() =~= place_message(domain@, group@, tag, payload@)); }
    run.end()
}

/// The digest of `cell` under `name`, a column or a constraint of `schema.table`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out@ == key.digest(value_message(domain@, schema@, table@, name@, cell@)),
))]
pub fn value<R: Running, K: Keyed<R>>(key: &K, domain: &[u8], schema: &[u8], table: &[u8], name: &[u8], cell: &[u8]) -> [u8; 32] {
    let mut run = key.begin();
    run.take(domain);
    take_framed(&mut run, schema);
    take_framed(&mut run, table);
    take_framed(&mut run, name);
    take_framed(&mut run, cell);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(run.taken() =~= value_message(domain@, schema@, table@, name@, cell@)); }
    run.end()
}

/// The payload that names the key range from `start` to `end`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == range_payload(start@, end@)))]
pub(crate) fn range(start: &[u8], end: &[u8]) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&big_endian::encode(start.len() as u64));
    payload.extend_from_slice(start);
    payload.extend_from_slice(end);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(payload@ =~= range_payload(start@, end@)); }
    payload
}

/// The first sixteen bytes of a digest.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == digest@.take(16)))]
pub(crate) fn first_sixteen(digest: [u8; 32]) -> [u8; 16] {
    let first = [
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
        digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14], digest[15],
    ];
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(first@ =~= digest@.take(16)); }
    first
}

/// The first four bytes of a digest.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == digest@.take(4)))]
pub fn first_four(digest: [u8; 32]) -> [u8; 4] {
    let first = [digest[0], digest[1], digest[2], digest[3]];
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(first@ =~= digest@.take(4)); }
    first
}

#[cfg(test)]
mod tests {
    use super::*;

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
    }
}
