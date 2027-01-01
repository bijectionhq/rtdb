//! The DER that keys, certificates and P-256 signatures arrive in, and the one form that each of them has.
//!
//! An item is a tag, the length of its content in the fewest bytes, and the content. A certificate carries one key, at one place
//! that the certificate's issuer signed, so nobody who hands on a certificate can make another key of it. A signature has one DER
//! form. That a key is a point of its curve, and that a signature holds, is the cryptography's to say. The Verus area `der_form`
//! proves this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Each index follows a comparison with the length, and the proof covers it.")]

use rtdb_storage_encoding::byte_reader::Reader as Input;
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::big_endian,
    rtdb_storage_encoding::byte_reader::{begins16_be, begins32_be, bytes16_be, number16_be},
    vstd::prelude::*,
};

#[cfg_attr(verus_keep_ghost, verus_verify)]
const SEQUENCE: u8 = 0x30;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const INTEGER: u8 = 0x02;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const BIT_STRING: u8 = 0x03;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const VERSION: u8 = 0xa0;

/// One item from the front of an input.
#[derive(Clone, Copy)]
struct Item<'a> {
    tag: u8,
    /// The item with its tag and length.
    whole: &'a [u8],
    content: &'a [u8],
    /// What follows the item.
    rest: &'a [u8],
}

/// The one encoding of the keys of an algorithm: a prefix, for a point the mark that it is uncompressed, and `width` bytes.
#[derive(Clone, Copy)]
pub struct KeyForm<'a> {
    pub prefix: &'a [u8],
    pub mark: Option<u8>,
    pub width: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const P256_SPKI: &[u8; 26] = &[
    0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01,
    0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00,
];
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ED25519_SPKI: &[u8; 12] = &[
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SignatureAlgorithm {
    EcdsaP256Sha256,
    Ed25519,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum SignatureEncoding { Der, Cose }

/// Only P-256 changes signature format between DER and COSE.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (algorithm is EcdsaP256Sha256 && encoding is Cose),
))]
pub(crate) fn needs_fixed_p256(algorithm: SignatureAlgorithm, encoding: SignatureEncoding) -> bool {
    match (algorithm, encoding) {
        (SignatureAlgorithm::EcdsaP256Sha256, SignatureEncoding::Cose) => true,
        (SignatureAlgorithm::EcdsaP256Sha256, SignatureEncoding::Der)
        | (SignatureAlgorithm::Ed25519, SignatureEncoding::Der | SignatureEncoding::Cose) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SignatureAlgorithm {
    /// P-256 has an uncompressed point marker before its two coordinates.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.prefix@.len() <= 64,
        out.width <= 64,
        match self {
            SignatureAlgorithm::EcdsaP256Sha256 =>
                out.prefix@ == P256_SPKI@ && out.mark == Some(4u8) && out.width == 64,
            SignatureAlgorithm::Ed25519 =>
                out.prefix@ == ED25519_SPKI@ && out.mark is None && out.width == 32,
        },
    ))]
    pub(crate) fn key_form(self) -> KeyForm<'static> {
        match self {
            Self::EcdsaP256Sha256 => KeyForm { prefix: P256_SPKI, mark: Some(4), width: 64 },
            Self::Ed25519 => KeyForm { prefix: ED25519_SPKI, mark: None, width: 32 },
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// A length in the fewest bytes.
pub open spec fn sized(n: u32) -> Seq<u8> {
    if n < 0x80 { seq![n as u8] }
    else if n <= 0xff { seq![0x81u8, n as u8] }
    else if n <= 0xffff { seq![0x82u8] + bytes16_be(n as u16) }
    else if n <= 0xff_ffff { seq![0x83u8, (n / 0x1_0000) as u8] + bytes16_be((n % 0x1_0000) as u16) }
    else { seq![0x84u8] + big_endian::bytes32(n) }
}

/// An input that begins with this length.
pub open spec fn measured(n: u32, tail: Seq<u8>) -> Seq<u8> { sized(n) + tail }

pub open spec fn fits(content: Seq<u8>) -> bool { content.len() <= u32::MAX }

pub open spec fn item(tag: u8, content: Seq<u8>) -> Seq<u8> { seq![tag] + sized(content.len() as u32) + content }

/// An input that begins with this item.
pub open spec fn begun(tag: u8, content: Seq<u8>, tail: Seq<u8>) -> Seq<u8> { item(tag, content) + tail }

/// What the first bytes of an input tell where the length `n` is in front.
pub open spec fn shown(n: u32, input: Seq<u8>) -> bool {
    let behind = input.skip(1);
    input.len() > 0 && input[0] != 0x80 && input[0] <= 0x84
        && (input[0] < 0x80 ==> n == input[0])
        && (input[0] == 0x81 ==> behind.len() >= 1 && n == behind[0] && n >= 0x80)
        && (input[0] == 0x82 ==> behind.len() >= 2 && n == number16_be(behind) && n > 0xff)
        && (input[0] == 0x83 ==> behind.len() >= 3 && n == behind[0] * 0x1_0000 + number16_be(behind.skip(1)) && n > 0xffff)
        && (input[0] == 0x84 ==> behind.len() >= 4 && n == big_endian::value32(behind) && n > 0xff_ffff)
}

pub proof fn a_length_shows_itself(n: u32, tail: Seq<u8>)
    ensures shown(n, measured(n, tail)),
{
    let input = measured(n, tail);
    let behind = input.skip(1);
    if n < 0x80 {
        assert(input[0] == n as u8);
    } else if n <= 0xff {
        assert(input[0] == 0x81);
        assert(behind =~= seq![n as u8] + tail);
    } else if n <= 0xffff {
        begins16_be(n as u16, tail);
        assert(input[0] == 0x82);
        assert(behind =~= bytes16_be(n as u16) + tail);
    } else if n <= 0xff_ffff {
        let low = (n % 0x1_0000) as u16;
        begins16_be(low, tail);
        assert(input[0] == 0x83);
        assert(behind[0] == (n / 0x1_0000) as u8);
        assert(behind.skip(1) =~= bytes16_be(low) + tail);
        assert(n == (n / 0x1_0000) * 0x1_0000 + n % 0x1_0000);
    } else {
        begins32_be(n, tail);
        assert(input[0] == 0x84);
        assert(behind =~= big_endian::bytes32(n) + tail);
    }
}

/// One input begins with one length.
pub proof fn one_length(n: u32, tail: Seq<u8>, other: u32, behind: Seq<u8>)
    requires measured(n, tail) == measured(other, behind),
    ensures n == other, tail == behind,
{
    a_length_shows_itself(n, tail);
    a_length_shows_itself(other, behind);
    big_endian::heads(sized(n), sized(other), tail, behind);
}

/// Behind its tag, an item is its length, its content and the rest.
pub proof fn behind_the_tag(tag: u8, content: Seq<u8>, tail: Seq<u8>)
    ensures
        begun(tag, content, tail).len() > 0, begun(tag, content, tail)[0] == tag,
        begun(tag, content, tail).skip(1) == measured(content.len() as u32, content + tail),
{
    assert(begun(tag, content, tail).skip(1) =~= measured(content.len() as u32, content + tail));
}

/// One input begins with one item.
pub proof fn one_item(tag: u8, content: Seq<u8>, tail: Seq<u8>, tag2: u8, content2: Seq<u8>, tail2: Seq<u8>)
    requires begun(tag, content, tail) == begun(tag2, content2, tail2), fits(content), fits(content2),
    ensures tag == tag2, content == content2, tail == tail2,
{
    behind_the_tag(tag, content, tail);
    behind_the_tag(tag2, content2, tail2);
    one_length(content.len() as u32, content + tail, content2.len() as u32, content2 + tail2);
    big_endian::heads(content, content2, tail, tail2);
}

/// Half of a P-256 signature: a number of 32 bytes at most that is not zero, without zeros in front.
pub open spec fn is_magnitude(number: Seq<u8>) -> bool { 1 <= number.len() <= 32 && number[0] != 0 }

/// A positive number as DER writes it: with a zero in front where its first bit would be a sign.
pub open spec fn signed_number(number: Seq<u8>) -> Seq<u8> { if number[0] >= 0x80 { seq![0u8] + number } else { number } }

pub open spec fn padded(number: Seq<u8>) -> Seq<u8> { Seq::new((32 - number.len()) as nat, |i: int| 0u8) + number }

pub open spec fn der_signature(r: Seq<u8>, s: Seq<u8>) -> Seq<u8> {
    begun(0x30, begun(0x02, signed_number(r), begun(0x02, signed_number(s), Seq::empty())), Seq::empty())
}

/// What a certificate states, each part without its tag and length. Nothing here reads more of `after` than that it is there.
pub struct Stated {
    pub version: Option<Seq<u8>>,
    pub serial: Seq<u8>,
    pub algorithm: Seq<u8>,
    pub issuer: Seq<u8>,
    pub validity: Seq<u8>,
    pub subject: Seq<u8>,
    pub key: Seq<u8>,
    pub after: Seq<u8>,
}

pub open spec fn versioned(version: Option<Seq<u8>>, tail: Seq<u8>) -> Seq<u8> {
    match version { None => tail, Some(version) => begun(0xa0, version, tail) }
}

proof fn has_version(input: Seq<u8>, version: Option<Seq<u8>>, rest: Seq<u8>)
    requires version matches Some(w) ==> fits(w), input == versioned(version, rest),
    ensures exists|v: Option<Seq<u8>>| (v matches Some(w) ==> fits(w)) && input == #[trigger] versioned(v, rest),
{}

/// What stands behind the version.
pub open spec fn unversioned(of: Stated) -> Seq<u8> {
    begun(0x02, of.serial, begun(0x30, of.algorithm, begun(0x30, of.issuer,
        begun(0x30, of.validity, begun(0x30, of.subject, begun(0x30, of.key, of.after))))))
}

pub open spec fn statement(of: Stated) -> Seq<u8> { versioned(of.version, unversioned(of)) }

pub open spec fn certificate(of: Stated, algorithm: Seq<u8>, signature: Seq<u8>) -> Seq<u8> {
    begun(0x30, begun(0x30, statement(of), begun(0x30, algorithm, begun(0x03, signature, Seq::empty()))), Seq::empty())
}

pub open spec fn all_fit(of: Stated, algorithm: Seq<u8>, signature: Seq<u8>) -> bool {
    (of.version matches Some(version) ==> fits(version)) && fits(of.serial) && fits(of.algorithm) && fits(of.issuer)
        && fits(of.validity) && fits(of.subject) && fits(of.key) && fits(statement(of)) && fits(algorithm) && fits(signature)
        && fits(begun(0x30, statement(of), begun(0x30, algorithm, begun(0x03, signature, Seq::empty()))))
}

/// Whether this is a certificate with this key.
pub open spec fn carries(cert: Seq<u8>, key: Seq<u8>) -> bool {
    exists|of: Stated, algorithm: Seq<u8>, signature: Seq<u8>| all_fit(of, algorithm, signature)
        && cert == #[trigger] certificate(of, algorithm, signature) && key == item(0x30, of.key)
}

/// What every key of a form begins with.
pub open spec fn marked(form: KeyForm) -> Seq<u8> {
    match form.mark { Some(mark) => form.prefix@ + seq![mark], None => form.prefix@ }
}

pub open spec fn is_of_form(spki: Seq<u8>, form: KeyForm) -> bool {
    spki.len() == marked(form).len() + form.width && spki.take(marked(form).len() as int) == marked(form)
}

pub(crate) open spec fn spki_prefix(algorithm: SignatureAlgorithm) -> Seq<u8> {
    match algorithm {
        SignatureAlgorithm::EcdsaP256Sha256 => P256_SPKI@,
        SignatureAlgorithm::Ed25519 => ED25519_SPKI@,
    }
}

pub(crate) open spec fn key_encoding(spki: Seq<u8>, algorithm: SignatureAlgorithm) -> bool {
    match algorithm {
        SignatureAlgorithm::EcdsaP256Sha256 => spki.len() == 91 && spki.take(27) == P256_SPKI@ + seq![4u8],
        SignatureAlgorithm::Ed25519 => spki.len() == 44 && spki.take(12) == ED25519_SPKI@,
    }
}

} // verus!

/// The length that is next, in its fewest bytes and in four at most.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> old(input).rest() == measured(n, final(input).rest()),
    out is None ==> forall|n: u32, tail: Seq<u8>| old(input).rest() != #[trigger] measured(n, tail),
))]
fn length(input: &mut Input<'_>) -> Option<u32> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|n: u32, tail: Seq<u8>| old(input).rest() == #[trigger] measured(n, tail)
            implies shown(n, old(input).rest()) by { a_length_shows_itself(n, tail); }
    }
    let first = match input.u8() {
        Ok(first) => first,
        Err(_) => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(old(input).rest().skip(1) =~= input.rest()); }
    let n = if first < 0x80 {
        first as u32
    } else if first == 0x81 {
        match input.u8() {
            Ok(n) => {
                if n < 0x80 { return None; }
                n as u32
            }
            Err(_) => return None,
        }
    } else if first == 0x82 {
        match input.u16_be() {
            Ok(n) => {
                #[cfg(verus_keep_ghost)]
                proof! { begins16_be(n, input.rest()); }
                if n <= 0xff { return None; }
                n as u32
            }
            Err(_) => return None,
        }
    } else if first == 0x83 {
        let high = match input.u8() {
            Ok(high) => high,
            Err(_) => return None,
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(input).rest().skip(1).skip(1) =~= input.rest()); }
        match input.u16_be() {
            Ok(low) => {
                #[cfg(verus_keep_ghost)]
                proof! { begins16_be(low, input.rest()); }
                if high == 0 { return None; }
                high as u32 * 0x1_0000 + low as u32
            }
            Err(_) => return None,
        }
    } else if first == 0x84 {
        match input.u32_be() {
            Ok(n) => {
                #[cfg(verus_keep_ghost)]
                proof! { begins32_be(n, input.rest()); }
                if n <= 0xff_ffff { return None; }
                n
            }
            Err(_) => return None,
        }
    } else {
        return None;
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(old(input).rest() =~= measured(n, input.rest())); }
    Some(n)
}

/// The item in front of an input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(front) ==> fits(front.content@) && front.whole@ == item(front.tag, front.content@)
        && input@ == begun(front.tag, front.content@, front.rest@),
    out is None ==> forall|tag: u8, content: Seq<u8>, tail: Seq<u8>| fits(content) ==> input@ != #[trigger] begun(tag, content, tail),
))]
fn read(input: &[u8]) -> Option<Item<'_>> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|tag: u8, content: Seq<u8>, tail: Seq<u8>| fits(content) && input@ == #[trigger] begun(tag, content, tail)
            implies input@.len() > 0 && input@.skip(1) == measured(content.len() as u32, content + tail) by {
            behind_the_tag(tag, content, tail);
        }
    }
    let mut ahead = Input::new(input);
    let tag = match ahead.u8() {
        Ok(tag) => tag,
        Err(_) => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@.skip(1) =~= ahead.rest()); }
    let size = match length(&mut ahead) {
        Some(size) => size,
        None => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|tag: u8, content: Seq<u8>, tail: Seq<u8>| fits(content) && input@ == #[trigger] begun(tag, content, tail)
            implies content.len() == size && ahead.rest() == content + tail by {
            one_length(size, ahead.rest(), content.len() as u32, content + tail);
        }
    }
    let content = match ahead.take(size as usize) {
        Ok(content) => content,
        Err(_) => return None,
    };
    let rest = ahead.left();
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= begun(tag, content@, rest@)); }
    let mut front = Input::new(input);
    match front.take(input.len() - rest.len()) {
        Ok(whole) => {
            #[cfg(verus_keep_ghost)]
            proof! { big_endian::heads(whole@, item(tag, content@), front.rest(), rest@); }
            Some(Item { tag, whole, content, rest })
        }
        Err(_) => None,
    }
}

/// The item in front of an input, if it has this tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(front) ==> fits(front.content@) && front.whole@ == item(tag, front.content@)
        && input@ == begun(tag, front.content@, front.rest@),
    out is None ==> forall|content: Seq<u8>, tail: Seq<u8>| fits(content) ==> input@ != #[trigger] begun(tag, content, tail),
))]
fn expect(input: &[u8], tag: u8) -> Option<Item<'_>> {
    let front = match read(input) {
        Some(front) => front,
        None => return None,
    };
    if front.tag != tag {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|content: Seq<u8>, tail: Seq<u8>| fits(content) implies input@ != #[trigger] begun(tag, content, tail) by {
                behind_the_tag(tag, content, tail);
                behind_the_tag(front.tag, front.content@, front.rest@);
            }
        }
        return None;
    }
    Some(front)
}

/// The one item that an input is, if it has this tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(front) ==> fits(front.content@) && input@ == begun(tag, front.content@, Seq::empty()),
))]
fn only(input: &[u8], tag: u8) -> Option<Item<'_>> {
    let front = expect(input, tag)?;
    if !front.rest.is_empty() {
        return None;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(front.rest@ =~= Seq::empty()); }
    Some(front)
}

/// The number that a DER integer holds, if it is one half of a P-256 signature.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(number) ==> is_magnitude(number@) && content@ == signed_number(number@),
    out is None ==> forall|number: Seq<u8>| is_magnitude(number) ==> content@ != #[trigger] signed_number(number),
))]
fn magnitude(content: &[u8]) -> Option<&[u8]> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|number: Seq<u8>| is_magnitude(number) && content@ == #[trigger] signed_number(number) implies
            content@.len() > 0 && content@[0] < 0x80
            && (content@[0] == 0 ==> content@.skip(1) == number && number[0] >= 0x80)
            && (content@[0] != 0 ==> content@ == number) by {
            if number[0] >= 0x80 { assert(content@.skip(1) =~= number); }
        }
    }
    let mut ahead = Input::new(content);
    let first = match ahead.u8() {
        Ok(first) => first,
        Err(_) => return None,
    };
    let behind = ahead.left();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(content@.skip(1) =~= behind@);
        assert(content@ =~= seq![0u8] + behind@ || first != 0);
    }
    let number = if first == 0 {
        if behind.is_empty() || behind[0] < 0x80 { return None; }
        behind
    } else {
        if first >= 0x80 { return None; }
        content
    };
    if number.len() > 32 { None } else { Some(number) }
}

/// `into` with `number` before the place `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires number@.len() <= end <= 64,
    ensures forall|i: int| 0 <= i < 64 ==> #[trigger] out@[i]
        == if end - number@.len() <= i < end { number@[i - (end - number@.len())] } else { into@[i] },
))]
fn placed(into: [u8; 64], number: &[u8], end: usize) -> [u8; 64] {
    let mut out = into;
    let start = end - number.len();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= number@.len(), number@.len() <= end <= 64, start == end - number@.len(),
            forall|i: int| 0 <= i < 64 ==> #[trigger] out@[i] == if start <= i < start + at { number@[i - start] } else { into@[i] },
        decreases number@.len() - at,
    ))]
    while at < number.len() {
        out[start + at] = number[at];
        at += 1;
    }
    out
}

/// The two halves of a P-256 signature in 32 bytes each, from its one DER form.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(raw) ==> exists|r: Seq<u8>, s: Seq<u8>| is_magnitude(r) && is_magnitude(s)
        && der@ == #[trigger] der_signature(r, s) && raw@ == padded(r) + padded(s),
))]
pub fn raw_signature(der: &[u8]) -> Option<[u8; 64]> {
    let both = only(der, SEQUENCE)?;
    let first = expect(both.content, INTEGER)?;
    let second = only(first.rest, INTEGER)?;
    let r = magnitude(first.content)?;
    let s = magnitude(second.content)?;
    let raw = placed(placed([0u8; 64], r, 32), s, 64);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(raw@ =~= padded(r@) + padded(s@));
        assert(der@ == der_signature(r@, s@));
    }
    Some(raw)
}

/// What follows the version, which stands in front only where it is stated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(rest) ==> (input@.len() > 0 && input@[0] == VERSION ==> rest@.len() < input@.len())
        && exists|version: Option<Seq<u8>>| (version matches Some(w) ==> fits(w))
            && input@ == #[trigger] versioned(version, rest@),
))]
fn behind_version(input: &[u8]) -> Option<&[u8]> {
    if input.is_empty() || input[0] != VERSION {
        let out = Some(input);
        #[cfg(verus_keep_ghost)]
        proof! { has_version(input@, None, out->Some_0@); }
        return out;
    }
    let version = expect(input, VERSION)?;
    let out = Some(version.rest);
    #[cfg(verus_keep_ghost)]
    proof! { has_version(input@, Some(version.content@), out->Some_0@); }
    out
}

/// The key of a certificate, with its tag and length. Its place is told by what stands before it, and by no name or number in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(key) ==> carries(cert@, key@)))]
pub fn certified_key(cert: &[u8]) -> Option<&[u8]> {
    let whole = only(cert, SEQUENCE)?;
    let stated = expect(whole.content, SEQUENCE)?;
    let algorithm = expect(stated.rest, SEQUENCE)?;
    let signed = only(algorithm.rest, BIT_STRING)?;
    let fields = behind_version(stated.content)?;
    let serial = expect(fields, INTEGER)?;
    let signed_with = expect(serial.rest, SEQUENCE)?;
    let issuer = expect(signed_with.rest, SEQUENCE)?;
    let validity = expect(issuer.rest, SEQUENCE)?;
    let subject = expect(validity.rest, SEQUENCE)?;
    let key = expect(subject.rest, SEQUENCE)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        let version = choose|version: Option<Seq<u8>>| (version matches Some(version) ==> fits(version))
            && stated.content@ == #[trigger] versioned(version, fields@);
        let of = Stated {
            version, serial: serial.content@, algorithm: signed_with.content@, issuer: issuer.content@, validity: validity.content@,
            subject: subject.content@, key: key.content@, after: key.rest@,
        };
        assert(stated.content@ == statement(of));
        assert(cert@ == certificate(of, algorithm.content@, signed.content@));
        assert(all_fit(of, algorithm.content@, signed.content@));
    }
    Some(key.whole)
}

/// Whether these bytes are a key in this form, with nothing behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires form.prefix@.len() <= 64, form.width <= 64,
    ensures out == is_of_form(spki@, form),
))]
pub fn is_key(spki: &[u8], form: KeyForm<'_>) -> bool {
    let start = form.prefix.len();
    let marks: usize = if form.mark.is_some() { 1 } else { 0 };
    if spki.len() != start + marks + form.width {
        return false;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= start, start == form.prefix@.len(), start <= spki@.len(), start <= marked(form).len(),
            marked(form).len() <= spki@.len(),
            forall|i: int| 0 <= i < start ==> #[trigger] marked(form)[i] == form.prefix@[i],
            forall|i: int| 0 <= i < at ==> #[trigger] spki@[i] == form.prefix@[i],
        decreases start - at,
    ))]
    while at < start {
        if spki[at] != form.prefix[at] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(marked(form)[at as int] == form.prefix@[at as int]);
                assert(spki@.take(marked(form).len() as int)[at as int] != marked(form)[at as int]);
            }
            return false;
        }
        at += 1;
    }
    let out = match form.mark {
        Some(mark) => spki[start] == mark,
        None => true,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        if out {
            assert(spki@.take(marked(form).len() as int) =~= marked(form));
        } else {
            assert(spki@.take(marked(form).len() as int)[start as int] != marked(form)[start as int]);
        }
    }
    out
}

/// Identify the exact wire form before the provider checks the public key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(SignatureAlgorithm::EcdsaP256Sha256)) <==> key_encoding(spki@, SignatureAlgorithm::EcdsaP256Sha256),
    (out == Some(SignatureAlgorithm::Ed25519)) <==> key_encoding(spki@, SignatureAlgorithm::Ed25519),
    out matches Some(algorithm) ==> key_encoding(spki@, algorithm),
))]
pub(crate) fn key_algorithm(spki: &[u8]) -> Option<SignatureAlgorithm> {
    if is_key(spki, SignatureAlgorithm::EcdsaP256Sha256.key_form()) {
        Some(SignatureAlgorithm::EcdsaP256Sha256)
    } else if is_key(spki, SignatureAlgorithm::Ed25519.key_form()) {
        Some(SignatureAlgorithm::Ed25519)
    } else {
        None
    }
}

/// The raw P-256 point already includes its uncompressed point marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires raw@.len() <= 65,
    ensures out@ == spki_prefix(algorithm) + raw@,
))]
pub(crate) fn encode_spki(algorithm: SignatureAlgorithm, raw: &[u8]) -> Vec<u8> {
    let prefix = algorithm.key_form().prefix;
    let mut spki = Vec::with_capacity(prefix.len() + raw.len());
    spki.extend_from_slice(prefix);
    spki.extend_from_slice(raw);
    spki
}

/// PublicKey retains the algorithm identified by key_algorithm alongside the original bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key_encoding(spki@, algorithm),
    ensures out@ == spki@.skip(spki_prefix(algorithm).len() as int),
        spki_prefix(algorithm) + out@ == spki@,
        out@.len() <= 65,
))]
pub(crate) fn raw_key(algorithm: SignatureAlgorithm, spki: &[u8]) -> &[u8] {
    let prefix = algorithm.key_form().prefix;
    let raw = spki.split_at(prefix.len()).1;
    #[cfg(verus_keep_ghost)]
    proof! {
        if algorithm is EcdsaP256Sha256 {
            assert(spki@.take(26) =~= spki@.take(27).take(26));
            assert((P256_SPKI@ + seq![4u8]).take(26) =~= P256_SPKI@);
        }
        assert(spki@.take(prefix@.len() as int) =~= prefix@);
        assert(prefix@ + raw@ =~= spki@);
    }
    raw
}
