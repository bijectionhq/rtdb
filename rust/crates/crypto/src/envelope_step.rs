//! The COSE envelope of a signed statement: which bytes it is, and which bytes its signature is taken over.
//!
//! An envelope has one form. The header names the algorithm and the domain of the statement, and the signature covers the header and
//! the payload, so a statement of one domain never stands for one of another. That a signature holds is the cryptography's to say,
//! and what a payload states is its owner's. The Verus area `signed_envelope` proves this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use {crate::cbor::{Kind, begun, carried, head, null, part, whole}, vstd::{prelude::*, string::StringSliceAdditionalSpecFns}};

use rtdb_scalar::lex;

use crate::cbor::{Reader, Writer};

/// The tag of a COSE_Sign1 envelope.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const SIGN1: u64 = 18;

/// The parts of an envelope. None of them is judged yet.
pub struct Parts<'a> {
    pub header: &'a [u8],
    /// The payload, or nothing where the envelope travels without it.
    pub payload: Option<&'a [u8]>,
    pub signature: &'a [u8],
}

/// What an envelope under the expected header claims, before its signature is checked.
pub struct Claimed<'a> {
    pub payload: &'a [u8],
    pub signature: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn payload_item(payload: Option<Seq<u8>>) -> Seq<u8> {
    match payload { Some(payload) => part(Kind::Bytes, payload), None => null() }
}

pub open spec fn viewed(payload: Option<&[u8]>) -> Option<Seq<u8>> {
    match payload { Some(payload) => Some(payload@), None => None }
}

pub open spec fn header_form(algorithm: i32, domain: Seq<u8>) -> Seq<u8> {
    head(Kind::Map, 2) + head(Kind::Unsigned, 1) + whole(algorithm as i64) + head(Kind::Unsigned, 3) + part(Kind::Text, domain)
}

pub open spec fn envelope_form(header: Seq<u8>, payload: Option<Seq<u8>>, signature: Seq<u8>) -> Seq<u8> {
    head(Kind::Tag, 18) + head(Kind::List, 4) + part(Kind::Bytes, header) + head(Kind::Map, 0) + payload_item(payload)
        + part(Kind::Bytes, signature)
}

pub open spec fn signed_form(header: Seq<u8>, payload: Seq<u8>) -> Seq<u8> {
    head(Kind::List, 4) + part(Kind::Text, "Signature1".spec_bytes()) + part(Kind::Bytes, header)
        + part(Kind::Bytes, Seq::empty()) + part(Kind::Bytes, payload)
}

} // verus!

/// The protected header, which names the algorithm of the key and the domain of the statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == header_form(algorithm, domain.spec_bytes())))]
pub fn header_of(algorithm: i32, domain: &str) -> Vec<u8> {
    let mut out = Writer::new();
    out.map(2);
    out.u8(1);
    out.i32(algorithm);
    out.u8(3);
    out.str(domain);
    let out = out.finish();
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= header_form(algorithm, domain.spec_bytes())); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == envelope_form(header@, viewed(payload), signature@)))]
pub fn envelope(header: &[u8], payload: Option<&[u8]>, signature: &[u8]) -> Vec<u8> {
    let mut out = Writer::new();
    out.tag(SIGN1);
    out.array(4);
    out.bytes(header);
    out.map(0);
    match payload {
        Some(payload) => { out.bytes(payload); }
        None => { out.null(); }
    }
    out.bytes(signature);
    let out = out.finish();
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= envelope_form(header@, viewed(payload), signature@)); }
    out
}

/// What the signature of a statement is taken over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == signed_form(header@, payload@)))]
pub fn signed_bytes(header: &[u8], payload: &[u8]) -> Vec<u8> {
    let none: [u8; 0] = [];
    let mut out = Writer::new();
    out.array(4);
    out.str("Signature1");
    out.bytes(header);
    out.bytes(none.as_slice());
    out.bytes(payload);
    let out = out.finish();
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= signed_form(header@, payload@)); }
    out
}

/// Reads an envelope to its end. It is refused in any other form than the one that [`envelope`] writes, and where it carries a
/// payload that it should not, or none that it should.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(read) ==> bytes@ == envelope_form(read.header@, viewed(read.payload), read.signature@)
        && read.signature@.len() == 64 && (read.payload is None <==> detached),
))]
pub fn parts(bytes: &[u8], detached: bool) -> Option<Parts<'_>> {
    let mut input = Reader::new(bytes);
    if input.tag()? != SIGN1 { return None; }
    if input.array()? != 4 { return None; }
    let header = input.bytes()?;
    if input.map()? != 0 { return None; }
    let payload = if detached {
        input.null()?;
        None
    } else {
        Some(input.bytes()?)
    };
    let signature = input.bytes()?;
    if signature.len() != 64 || !input.finished() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input.rest() =~= Seq::empty());
        let end = carried(Kind::Bytes, signature@, Seq::empty());
        let tail = match viewed(payload) { Some(payload) => carried(Kind::Bytes, payload, end), None => null() + end };
        assert(bytes@ == begun(Kind::Tag, 18, begun(Kind::List, 4, carried(Kind::Bytes, header@, begun(Kind::Map, 0, tail)))));
        assert(tail =~= payload_item(viewed(payload)) + part(Kind::Bytes, signature@));
        assert(bytes@ =~= envelope_form(header@, viewed(payload), signature@));
    }
    Some(Parts { header, payload, signature })
}

/// A payload must round-trip byte for byte, and signed envelopes compare by the same rule.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (left@ == right@)))]
pub(crate) fn same_encoding(left: &[u8], right: &[u8]) -> bool {
    let same = left == right;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(left@ =~= right@); } }
    same
}

/// What an envelope claims under this header, with a payload of `most` bytes at most.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(claim) ==> bytes@ == envelope_form(header@, Some(claim.payload@), claim.signature@)
        && claim.payload@.len() <= most && claim.signature@.len() == 64,
))]
pub fn claimed<'a>(bytes: &'a [u8], header: &[u8], most: usize) -> Option<Claimed<'a>> {
    let read = parts(bytes, false)?;
    let payload = read.payload?;
    if !matches!(lex::compare(read.header, header), Ordering::Equal) || payload.len() > most { return None; }
    Some(Claimed { payload, signature: read.signature })
}
