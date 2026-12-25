//! Laws about keys, certificates and signatures in DER, stated over the shipped steps.

use vstd::prelude::*;

use crate::der_step::{KeyForm, Stated, all_fit, begun, behind_the_tag, carries, certificate, certified_key, der_signature, is_key, is_magnitude, item, marked,
    one_item, padded, statement, unversioned};

verus! {

/// Two numbers that fill the same 32 bytes are the same number.
pub proof fn one_number(a: Seq<u8>, b: Seq<u8>)
    requires is_magnitude(a), is_magnitude(b), padded(a) == padded(b),
    ensures a == b,
{
    let (x, y) = (32 - a.len(), 32 - b.len());
    assert(padded(a)[x] == a[0] && padded(b)[y] == b[0]);
    if x < y { assert(padded(b)[x] == 0); }
    if y < x { assert(padded(a)[y] == 0); }
    assert(a =~= padded(a).skip(x));
    assert(b =~= padded(b).skip(y));
}

/// A signature has one DER form, so nobody who hands it on can make another one of it by its form.
pub proof fn a_signature_has_one_form(r: Seq<u8>, s: Seq<u8>, r2: Seq<u8>, s2: Seq<u8>)
    requires
        is_magnitude(r), is_magnitude(s), is_magnitude(r2), is_magnitude(s2),
        padded(r) + padded(s) == padded(r2) + padded(s2),
    ensures der_signature(r, s) == der_signature(r2, s2),
{
    assert(padded(r) =~= (padded(r) + padded(s)).take(32));
    assert(padded(r2) =~= (padded(r2) + padded(s2)).take(32));
    assert(padded(s) =~= (padded(r) + padded(s)).skip(32));
    assert(padded(s2) =~= (padded(r2) + padded(s2)).skip(32));
    one_number(r, r2);
    one_number(s, s2);
}

proof fn one_version(a: Stated, b: Stated)
    requires
        statement(a) == statement(b),
        a.version matches Some(version) ==> version.len() <= u32::MAX,
        b.version matches Some(version) ==> version.len() <= u32::MAX,
    ensures unversioned(a) == unversioned(b),
{
    let (fields, other) = (unversioned(a), unversioned(b));
    assert(fields[0] == 0x02 && fields.len() > 0) by {
        behind_the_tag(0x02, a.serial, begun(0x30, a.algorithm, begun(0x30, a.issuer, begun(0x30, a.validity, begun(0x30, a.subject,
            begun(0x30, a.key, a.after))))));
    }
    assert(other[0] == 0x02 && other.len() > 0) by {
        behind_the_tag(0x02, b.serial, begun(0x30, b.algorithm, begun(0x30, b.issuer, begun(0x30, b.validity, begun(0x30, b.subject,
            begun(0x30, b.key, b.after))))));
    }
    match (a.version, b.version) {
        (Some(x), Some(y)) => { one_item(0xa0, x, fields, 0xa0, y, other); }
        (Some(x), None) => { behind_the_tag(0xa0, x, fields); }
        (None, Some(y)) => { behind_the_tag(0xa0, y, other); }
        (None, None) => {}
    }
}

/// Two readings of one certificate find one key.
pub proof fn one_key(a: Stated, m: Seq<u8>, n: Seq<u8>, b: Stated, p: Seq<u8>, q: Seq<u8>)
    requires certificate(a, m, n) == certificate(b, p, q), all_fit(a, m, n), all_fit(b, p, q),
    ensures a.key == b.key,
{
    let none = Seq::<u8>::empty();
    let (x, y) = (begun(0x30, m, begun(0x03, n, none)), begun(0x30, p, begun(0x03, q, none)));
    one_item(0x30, begun(0x30, statement(a), x), none, 0x30, begun(0x30, statement(b), y), none);
    one_item(0x30, statement(a), x, 0x30, statement(b), y);
    one_version(a, b);
    let (a6, b6) = (begun(0x30, a.key, a.after), begun(0x30, b.key, b.after));
    let (a5, b5) = (begun(0x30, a.subject, a6), begun(0x30, b.subject, b6));
    let (a4, b4) = (begun(0x30, a.validity, a5), begun(0x30, b.validity, b5));
    let (a3, b3) = (begun(0x30, a.issuer, a4), begun(0x30, b.issuer, b4));
    let (a2, b2) = (begun(0x30, a.algorithm, a3), begun(0x30, b.algorithm, b3));
    assert(unversioned(a) == begun(0x02, a.serial, a2));
    assert(unversioned(b) == begun(0x02, b.serial, b2));
    one_item(0x02, a.serial, a2, 0x02, b.serial, b2);
    one_item(0x30, a.algorithm, a3, 0x30, b.algorithm, b3);
    one_item(0x30, a.issuer, a4, 0x30, b.issuer, b4);
    one_item(0x30, a.validity, a5, 0x30, b.validity, b5);
    one_item(0x30, a.subject, a6, 0x30, b.subject, b6);
    one_item(0x30, a.key, a.after, 0x30, b.key, b.after);
}

/// Whoever carries a key in a certificate is taken for the holder of that key and of no other.
pub fn a_certificate_stands_for_its_own_key(cert: &[u8], key: Ghost<Seq<u8>>)
    requires carries(cert@, key@),
{
    let found = certified_key(cert);
    proof {
        if found is Some {
            let (a, m, n) = choose|a: Stated, m: Seq<u8>, n: Seq<u8>| all_fit(a, m, n) && cert@ == #[trigger] certificate(a, m, n)
                && key@ == item(0x30, a.key);
            let (b, p, q) = choose|b: Stated, p: Seq<u8>, q: Seq<u8>| all_fit(b, p, q) && cert@ == #[trigger] certificate(b, p, q)
                && found->0@ == item(0x30, b.key);
            one_key(a, m, n, b, p, q);
        }
    }
    assert(found matches Some(found) ==> found@ == key@);
}

/// No bytes are a key of two algorithms whose keys differ in length.
pub fn a_key_has_one_algorithm(spki: &[u8], one: KeyForm<'_>, other: KeyForm<'_>)
    requires
        one.prefix@.len() <= 64, one.width <= 64, other.prefix@.len() <= 64, other.width <= 64,
        marked(one).len() + one.width != marked(other).len() + other.width,
{
    let first = is_key(spki, one);
    let second = is_key(spki, other);
    assert(!(first && second));
}

} // verus!
