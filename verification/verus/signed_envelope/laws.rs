//! Laws about signed statements, stated over the shipped steps.

use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};

use crate::{cbor::{Kind, begun, begun_whole, carried, one_head, one_part, one_whole, part},
    envelope_step::{claimed, envelope_form, header_form, header_of, payload_item, signed_form}};

verus! {

/// A header names one algorithm and one domain.
pub proof fn one_header(algorithm: i32, domain: Seq<u8>, algorithm2: i32, domain2: Seq<u8>)
    requires
        header_form(algorithm, domain) == header_form(algorithm2, domain2),
        domain.len() <= u64::MAX, domain2.len() <= u64::MAX,
    ensures algorithm == algorithm2, domain == domain2,
{
    let none = Seq::<u8>::empty();
    let (a4, b4) = (carried(Kind::Text, domain, none), carried(Kind::Text, domain2, none));
    let (a3, b3) = (begun(Kind::Unsigned, 3, a4), begun(Kind::Unsigned, 3, b4));
    let (a2, b2) = (begun_whole(algorithm as i64, a3), begun_whole(algorithm2 as i64, b3));
    let (a1, b1) = (begun(Kind::Unsigned, 1, a2), begun(Kind::Unsigned, 1, b2));
    assert(header_form(algorithm, domain) =~= begun(Kind::Map, 2, a1));
    assert(header_form(algorithm2, domain2) =~= begun(Kind::Map, 2, b1));
    one_head(Kind::Map, 2, a1, 2, b1);
    one_head(Kind::Unsigned, 1, a2, 1, b2);
    one_whole(algorithm as i64, a3, algorithm2 as i64, b3);
    one_head(Kind::Unsigned, 3, a4, 3, b4);
    one_part(Kind::Text, domain, none, domain2, none);
}

/// An envelope with its payload has one header, one payload and one signature.
#[verifier::rlimit(30)]
pub proof fn one_envelope(h: Seq<u8>, p: Seq<u8>, s: Seq<u8>, h2: Seq<u8>, p2: Seq<u8>, s2: Seq<u8>)
    requires
        envelope_form(h, Some(p), s) == envelope_form(h2, Some(p2), s2),
        h.len() <= u64::MAX, p.len() <= u64::MAX, s.len() <= u64::MAX,
        h2.len() <= u64::MAX, p2.len() <= u64::MAX, s2.len() <= u64::MAX,
    ensures h == h2, p == p2, s == s2,
{
    let none = Seq::<u8>::empty();
    let (a4, b4) = (carried(Kind::Bytes, s, none), carried(Kind::Bytes, s2, none));
    let (a3, b3) = (carried(Kind::Bytes, p, a4), carried(Kind::Bytes, p2, b4));
    let (a2, b2) = (begun(Kind::Map, 0, a3), begun(Kind::Map, 0, b3));
    let (a1, b1) = (carried(Kind::Bytes, h, a2), carried(Kind::Bytes, h2, b2));
    let (a0, b0) = (begun(Kind::List, 4, a1), begun(Kind::List, 4, b1));
    assert(envelope_form(h, Some(p), s) =~= begun(Kind::Tag, 18, a0));
    assert(envelope_form(h2, Some(p2), s2) =~= begun(Kind::Tag, 18, b0));
    one_head(Kind::Tag, 18, a0, 18, b0);
    one_head(Kind::List, 4, a1, 4, b1);
    one_part(Kind::Bytes, h, a2, h2, b2);
    one_head(Kind::Map, 0, a3, 0, b3);
    one_part(Kind::Bytes, p, a4, p2, b4);
    one_part(Kind::Bytes, s, none, s2, none);
}

/// A signature is over one header and one payload, so it says nothing of another domain, algorithm or value.
#[verifier::rlimit(30)]
pub proof fn a_signature_covers_one_statement(h: Seq<u8>, p: Seq<u8>, h2: Seq<u8>, p2: Seq<u8>)
    requires
        signed_form(h, p) == signed_form(h2, p2),
        h.len() <= u64::MAX, p.len() <= u64::MAX, h2.len() <= u64::MAX, p2.len() <= u64::MAX,
        "Signature1".spec_bytes().len() <= u64::MAX,
    ensures h == h2, p == p2,
{
    let none = Seq::<u8>::empty();
    let word = "Signature1".spec_bytes();
    let (a3, b3) = (carried(Kind::Bytes, p, none), carried(Kind::Bytes, p2, none));
    let (a2, b2) = (carried(Kind::Bytes, none, a3), carried(Kind::Bytes, none, b3));
    let (a1, b1) = (carried(Kind::Bytes, h, a2), carried(Kind::Bytes, h2, b2));
    let (a0, b0) = (carried(Kind::Text, word, a1), carried(Kind::Text, word, b1));
    assert(signed_form(h, p) =~= begun(Kind::List, 4, a0));
    assert(signed_form(h2, p2) =~= begun(Kind::List, 4, b0));
    one_head(Kind::List, 4, a0, 4, b0);
    one_part(Kind::Text, word, a1, word, b1);
    one_part(Kind::Bytes, h, a2, h2, b2);
    one_part(Kind::Bytes, none, a3, none, b3);
    one_part(Kind::Bytes, p, none, p2, none);
}

/// A statement of another domain, or under another algorithm, is refused before its signature is asked.
pub fn a_statement_of_another_domain_is_refused(
    bytes: &[u8], algorithm: i32, domain: &str, most: usize,
    other: Ghost<i32>, other_domain: Ghost<Seq<u8>>, payload: Ghost<Seq<u8>>, signature: Ghost<Seq<u8>>,
)
    requires
        bytes@ == envelope_form(header_form(other@, other_domain@), Some(payload@), signature@),
        other@ != algorithm || other_domain@ != domain.spec_bytes(),
        domain.spec_bytes().len() <= u64::MAX, other_domain@.len() <= u64::MAX,
        header_form(other@, other_domain@).len() <= u64::MAX, payload@.len() <= u64::MAX, signature@.len() <= u64::MAX,
{
    let header = header_of(algorithm, domain);
    let claim = claimed(bytes, header.as_slice(), most);
    proof {
        if claim is Some {
            assert(header.len() == header@.len() && claim->0.payload.len() == claim->0.payload@.len());
            one_envelope(header@, claim->0.payload@, claim->0.signature@, header_form(other@, other_domain@), payload@, signature@);
            one_header(algorithm, domain.spec_bytes(), other@, other_domain@);
        }
    }
    assert(claim is None);
}

} // verus!
