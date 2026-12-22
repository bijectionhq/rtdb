//! Only the answer after the canonical receipt origin remains opaque.
//! Vary its bytes, declared size and all stored outer fields independently.

use super::*;
use body::Fields;

verus! {

pub(super) open spec fn payload(stamp: recorded::Stamp, answer: Seq<u8>) -> Seq<u8> {
    recorded::prefix(stamp) + answer
}

pub(super) open spec fn fits(stamp: recorded::Stamp, answer: Seq<u8>, fields: Fields) -> bool {
    let n = payload(stamp, answer).len();
    n <= usize::MAX && body::size(n as u64, fields) <= isize::MAX
}

pub(super) fn kept(origin: recorded::Origin<'_>, answer: &[u8], fields: Fields) -> (out: Option<Vec<u8>>)
    ensures
        out.is_some() == fits(origin.stamp(), answer@, fields),
        out matches Some(wire) ==> {
            let p = payload(origin.stamp(), answer@);
            &&& wire@ == body::frame(p, fields)
            &&& body::parse(wire@) == Some((p, fields))
            &&& recorded::parse(p) == Some((origin.stamp(), answer@))
        },
{
    let n = origin.len()?.checked_add(answer.len())?;
    let ghost p = payload(origin.stamp(), answer@);
    let write = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        ensures out matches Some(bytes) && bytes@ == v@ + payload(origin.stamp(), answer@),
    {
        let mut bytes = v;
        origin.append(&mut bytes);
        bytes.extend_from_slice(answer);
        assert(bytes@ =~= v@ + payload(origin.stamp(), answer@));
        Some(bytes)
    };
    proof {
        body::recover(p, fields);
        recorded::recover(origin.stamp(), answer@);
    }
    #[verus_spec(with Ghost(Some(p)))] fields.encode(n, write)
}

/// A stored row includes the adapter evidence. A log record can omit
/// that evidence and reconstruct it from the request. The two opaque
/// answers may therefore differ. Their origins and fingerprints cannot.
fn two_owners(
    origin: recorded::Origin<'_>, fields: Fields, row_answer: &[u8], log_answer: &[u8], suffix: &[u8],
)
    requires
        fits(origin.stamp(), row_answer@, fields),
        payload(origin.stamp(), log_answer@).len() <= usize::MAX,
        recorded::charge(payload(origin.stamp(), log_answer@).len() as u64, suffix@.len() as u64) <= isize::MAX,
{
    let Some(row) = kept(origin, row_answer, fields) else { assert(false); return; };
    let ghost p = payload(origin.stamp(), log_answer@);
    let Some(n) = origin.len() else { assert(false); return; };
    let length = n + log_answer.len();
    let receipt = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        ensures out matches Some(bytes) && bytes@ == v@ + payload(origin.stamp(), log_answer@),
    {
        let mut bytes = v;
        origin.append(&mut bytes);
        bytes.extend_from_slice(log_answer);
        assert(bytes@ =~= v@ + payload(origin.stamp(), log_answer@));
        Some(bytes)
    };
    let tail = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        ensures out matches Some(bytes) && bytes@ == v@ + suffix@,
    {
        let mut bytes = v;
        bytes.extend_from_slice(suffix);
        assert(bytes@ =~= v@ + suffix@);
        Some(bytes)
    };
    let tx = #[verus_spec(with Ghost(Some(p)), Ghost(Some(suffix@)))]
        recorded::encode_record(&fields.fingerprint, length, suffix.len(), receipt, tail);
    let Some(tx) = tx else { assert(false); return; };
    proof {
        recorded::recover_record(fields.fingerprint, p, suffix@);
        recorded::recover(origin.stamp(), log_answer@);
    }
    let Some((a, outer)) = body::decode(row.as_slice()) else { assert(false); return; };
    let Some((Some(fp), Some(b), rest)) = recorded::split_record(tx.as_slice()) else { assert(false); return; };
    let Some((x, left)) = recorded::Origin::split(a) else { assert(false); return; };
    let Some((y, right)) = recorded::Origin::split(b) else { assert(false); return; };
    assert(x.stamp() == origin.stamp() && x.stamp() == y.stamp());
    assert(fp@ == outer.fingerprint@ && outer == fields);
    assert(left@ == row_answer@ && right@ == log_answer@ && rest@ == suffix@);
}

proof fn origin_is_unique(a: recorded::Stamp, b: recorded::Stamp, x: Seq<u8>, y: Seq<u8>)
    requires a.key.len() <= u64::MAX, b.key.len() <= u64::MAX,
    ensures (payload(a, x) == payload(b, y)) == (a == b && x == y),
{
    recorded::recover(a, x);
    recorded::recover(b, y);
}

/// Cutting even a single byte before the end of the origin cannot
/// produce a different complete origin, whatever the omitted answer.
fn interrupted(origin: recorded::Origin<'_>, n: usize)
    requires recorded::prefix(origin.stamp()).len() <= isize::MAX,
{
    let mut bytes = Vec::new();
    origin.append(&mut bytes);
    if n >= bytes.len() { return; }
    let partial = &bytes[..n];
    let out = recorded::Origin::split(partial);
    if let Some((other, answer)) = out {
        proof {
            let tail = answer@ + bytes@.skip(n as int);
            assert(bytes@ =~= partial@ + bytes@.skip(n as int));
            assert(partial@ == recorded::prefix(other.stamp()) + answer@);
            assert(bytes@ =~= recorded::prefix(other.stamp()) + tail);
            assert(bytes@ =~= recorded::prefix(origin.stamp()) + Seq::<u8>::empty());
            origin_is_unique(origin.stamp(), other.stamp(), Seq::empty(), tail);
            assert(false);
        }
    }
    assert(out.is_none());
}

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

proof fn cancel_word(tag: u8, a: [u8; 32], b: [u8; 32], left: Seq<u8>, right: Seq<u8>)
    requires body::field(tag, a) + left == body::field(tag, b) + right,
    ensures a == b, left == right,
{
    submessage::appended(tag, a@, left);
    submessage::appended(tag, b@, right);
    assert(a =~= b);
}

spec fn optional(fields: Fields) -> Seq<u8> {
    body::optional(26, fields.namespace) + body::optional(34, fields.intent)
}

proof fn shorter_suffix(a: Fields, b: Fields, extra: Seq<u8>)
    requires body::suffix(a) + extra == body::suffix(b), extra.len() > 0,
    ensures a == core(b) || a == before_intent(b),
{
    let left = optional(a) + extra;
    let right = optional(b);
    assert(body::suffix(a) + extra =~= body::field(18, a.fingerprint) + left);
    assert(body::suffix(b) =~= body::field(18, b.fingerprint) + right);
    cancel_word(18, a.fingerprint, b.fingerprint, left, right);
    if optional(a).len() > 0 {
        assert(optional(a).len() == 34 && right.len() == 68);
        assert(b.namespace is Some && b.intent is Some);
        assert(right[0] == 26);
        if a.namespace is None { assert(left[0] == 34); }
        let x = a.namespace.unwrap();
        let y = b.namespace.unwrap();
        assert(left =~= body::field(26, x) + extra);
        cancel_word(26, x, y, extra, body::optional(34, b.intent));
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
