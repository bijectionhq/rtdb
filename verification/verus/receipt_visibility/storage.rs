//! The embedded Receipt codec is the remaining payload boundary.
//! Vary its bytes, declared size and all stored outer fields independently.

use super::*;
use body::Fields;

verus! {

pub(super) fn record(payload: &[u8], declared: usize, fields: Fields) -> (out: Option<Vec<u8>>)
    ensures
        out is Some <==> declared == payload@.len() && body::size(declared as u64, fields) <= isize::MAX,
        out matches Some(wire) ==> wire@ == body::frame(payload@, fields)
            && wire@.len() == body::size(declared as u64, fields)
            && body::parse(wire@) == Some((payload@, fields)),
{
    let length = payload.len();
    let write = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        ensures out matches Some(bytes) && bytes@ == v@ + payload@,
    {
        let mut bytes = v;
        bytes.extend_from_slice(payload);
        assert(bytes@ =~= v@ + payload@);
        Some(bytes)
    };
    proof { body::recover(payload@, fields); }
    #[verus_spec(with Ghost(Some(payload@)))] fields.encode(declared, write)
}

/// Each byte in the embedded message and in each present commitment
/// contributes to exactly one wire image. Neither optional word can
/// stand in for the other, even when both hold the same bytes.
proof fn injective(p: Seq<u8>, a: Fields, q: Seq<u8>, b: Fields)
    requires p.len() <= u64::MAX, q.len() <= u64::MAX,
    ensures (body::frame(p, a) == body::frame(q, b)) == (p == q && a == b),
{
    body::recover(p, a);
    body::recover(q, b);
}

fn round_trip(payload: &[u8], fields: Fields, requested: [u8; 32]) {
    let Some(wire) = record(payload, payload.len(), fields) else {
        assert(body::size(payload@.len() as u64, fields) > isize::MAX);
        return;
    };
    let Some((inner, opened)) = body::decode(wire.as_slice()) else { assert(false); return; };
    assert(inner@ == payload@ && opened == fields);
    let same = judge_step::same_commitment(Some(opened.fingerprint), requested);
    let publish = judge_step::same_commitment(opened.intent, requested);
    proof {
        if same { assert(fields.fingerprint =~= requested); }
        if publish { assert(fields.intent.unwrap() =~= requested); }
        assert(same == (fields.fingerprint == requested));
        assert(publish == (fields.intent == Some(requested)));
    }
}

fn failed_write(declared: usize, fields: Fields) {
    let fail = |_v: Vec<u8>| -> (out: Option<Vec<u8>>)
        ensures out is None,
    {
        None
    };
    let out = #[verus_spec(with Ghost(None))] fields.encode(declared, fail);
    assert(out is None);
}

spec fn core(fields: Fields) -> Fields {
    Fields { fingerprint: fields.fingerprint, namespace: None, intent: None }
}

spec fn before_intent(fields: Fields) -> Fields {
    Fields { fingerprint: fields.fingerprint, namespace: fields.namespace, intent: None }
}

proof fn shorter_suffix(a: Fields, b: Fields, extra: Seq<u8>)
    requires body::suffix(a) + extra == body::suffix(b), extra.len() > 0,
    ensures a == core(b) || a == before_intent(b),
{
    let observed = body::suffix(a);
    let complete = body::suffix(b);
    assert(observed.subrange(2, 34) =~= a.fingerprint@);
    assert(complete.subrange(2, 34) =~= b.fingerprint@);
    assert(observed.subrange(2, 34) =~= complete.subrange(2, 34));
    assert(a.fingerprint =~= b.fingerprint);
    if observed.len() > 34 {
        assert(observed.len() == 68 && complete.len() == 102);
        assert(b.namespace is Some && b.intent is Some);
        assert(complete[34] == 26);
        if a.namespace is None { assert(observed[34] == 34); }
        assert(observed.subrange(36, 68) =~= a.namespace.unwrap()@);
        assert(complete.subrange(36, 68) =~= b.namespace.unwrap()@);
        assert(observed.subrange(36, 68) =~= complete.subrange(36, 68));
        assert(a.namespace.unwrap() =~= b.namespace.unwrap());
    }
}

proof fn prefix(p: Seq<u8>, a: Fields, q: Seq<u8>, b: Fields, extra: Seq<u8>)
    requires body::frame(p, a) + extra == body::frame(q, b),
        p.len() <= u64::MAX, q.len() <= u64::MAX,
    ensures p == q, a == b || a == core(b) || a == before_intent(b),
{
    let complete = body::frame(q, b);
    let tail = body::suffix(a) + extra;
    assert(complete =~= submessage::bytes(10, p) + tail);
    submessage::appended(10, p, tail);
    submessage::appended(10, q, body::suffix(b));
    if extra.len() == 0 {
        assert(body::frame(p, a) =~= complete);
        injective(p, a, q, b);
    } else {
        shorter_suffix(a, b, extra);
    }
}

/// A checked parse alone cannot detect omission of a whole optional
/// suffix. These are all the cuts at which any body can be returned.
fn truncation(payload: &[u8], fields: Fields, cut: usize) {
    let Some(wire) = record(payload, payload.len(), fields) else { return; };
    if cut > wire.len() { return; }
    let bytes = &wire[..cut];
    let opened = body::decode(bytes);
    proof {
        let p = payload@;
        let minimal = body::frame(p, core(fields));
        let without = body::frame(p, before_intent(fields));
        if let Some((inner, observed)) = opened {
            assert(bytes@ + wire@.skip(cut as int) =~= wire@);
            prefix(inner@, observed, p, fields, wire@.skip(cut as int));
            assert(inner@ == p && observed.fingerprint == fields.fingerprint);
            assert(observed == fields || observed == core(fields) || observed == before_intent(fields));
        }
        if cut == minimal.len() {
            assert(bytes@ =~= minimal);
            body::recover(p, core(fields));
        }
        if cut == without.len() {
            assert(bytes@ =~= without);
            body::recover(p, before_intent(fields));
        }
        if cut == wire@.len() { assert(bytes@ =~= wire@); }
        assert(opened is Some <==> cut == wire@.len() || cut == minimal.len() || cut == without.len());
    }
}

} // verus!
