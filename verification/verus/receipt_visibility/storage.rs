//! Compose both durable owners with the typed answer writer. Also vary
//! raw field bytes and declarations independently to cover damaged input.

use super::*;
use body::Fields;
use answer::{Adapter, Decision};
use answer_writer::{Nested, Writer};
use rtdb_value::error::{Code, one_code};

verus! {

pub(super) open spec fn payload(stamp: recorded::Stamp, answer: Seq<u8>) -> Seq<u8> {
    recorded::prefix(stamp) + answer
}

pub(super) open spec fn fits(stamp: recorded::Stamp, answer: Seq<u8>, fields: Fields) -> bool {
    let n = payload(stamp, answer).len();
    n <= usize::MAX && body::size(n as u64, fields) <= isize::MAX
}

/// This concrete writer needs only the space remaining at the exact
/// origin. In particular it cannot be called on a full unrelated vector.
fn finish(origin: recorded::Origin<'_>, prefix: Vec<u8>, answer: &[u8]) -> (out: Option<Vec<u8>>)
    requires prefix@.len() + payload(origin.stamp(), answer@).len() <= isize::MAX,
    ensures out matches Some(bytes) && bytes@ == prefix@ + payload(origin.stamp(), answer@),
{
    let mut bytes = prefix;
    origin.append(&mut bytes);
    assert(bytes@.len() + answer@.len() <= isize::MAX);
    bytes.extend_from_slice(answer);
    assert(bytes@ =~= prefix@ + payload(origin.stamp(), answer@));
    Some(bytes)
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
    let n = origin.len(answer.len())?;
    let ghost p = payload(origin.stamp(), answer@);
    let write = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires v@ == body::prefix(n as u64), v@.len() + n <= isize::MAX,
        ensures out matches Some(bytes) && bytes@ == v@ + payload(origin.stamp(), answer@),
    {
        finish(origin, v, answer)
    };
    proof {
        assert(body::size(n as u64, fields) <= isize::MAX ==> submessage::writer(write, body::prefix(n as u64), Some(p)));
        body::recover(p, fields);
        recorded::recover(origin.stamp(), answer@);
    }
    fields.encode(n, write)
}

/// A concrete implementation witnesses the nested contract independently
/// of the generated interpreter. The two owners below work for every
/// implementation of the same contract.
impl answer_writer::Image for Vec<u8> {
    open spec fn contents(&self) -> Seq<u8> { self@ }
}
impl answer_writer::Nested for Vec<u8> {
    fn length(&self) -> usize { self.len() }
    fn emit(&self, out: &mut Vec<u8>) { out.extend_from_slice(self.as_slice()); }
}

fn stored<A: Nested, R: Nested, C: Nested>(
    origin: recorded::Origin<'_>, fields: Fields, value: &Writer<'_, A, R, C>,
) -> (out: Option<Vec<u8>>)
    requires value.outcome.measured(),
    ensures
        out.is_some() == ((fields.intent is Some ==> value.adapter is Some) &&
            answer::declared(value.fields().outcome) && fits(origin.stamp(), answer::bytes(value.fields()), fields)),
        out matches Some(wire) ==> {
            let p = value.payload(origin.stamp());
            &&& wire@ == body::frame(p, fields)
            &&& body::parse(wire@) == Some((p, fields))
            &&& recorded::parse(p) == Some((origin.stamp(), answer::bytes(value.fields())))
            &&& answer::parse(answer::bytes(value.fields())) == Some(value.fields())
        },
{
    if !fields.admits(value.adapter.is_some()) { return None; }
    let n = value.receipt_len(origin)?;
    let ghost p = value.payload(origin.stamp());
    let write = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires v@ == body::prefix(n as u64), v@.len() + n <= isize::MAX,
        ensures out matches Some(bytes) && bytes@ == v@ + value.payload(origin.stamp()),
    {
        value.write(origin, v)
    };
    proof {
        assert(body::size(n as u64, fields) <= isize::MAX ==> submessage::writer(write, body::prefix(n as u64), Some(p)));
        answer::recover(value.fields());
        recorded::recover(origin.stamp(), answer::bytes(value.fields()));
        body::recover(p, fields);
    }
    fields.encode(n, write)
}

fn logged<A: Nested, R: Nested, C: Nested>(
    origin: recorded::Origin<'_>, fields: Fields, value: &Writer<'_, A, R, C>, suffix: &[u8],
) -> (out: Option<Vec<u8>>)
    requires value.outcome.measured(),
    ensures
        out.is_some() == (answer::declared(value.fields().outcome) &&
            value.payload(origin.stamp()).len() <= usize::MAX &&
            recorded::charge(value.payload(origin.stamp()).len() as u64, suffix@.len() as u64) <= isize::MAX),
        out matches Some(wire) ==> {
            let p = value.payload(origin.stamp());
            &&& wire@ == recorded::record(fields.fingerprint, p, suffix@)
            &&& recorded::envelope(wire@) == Some((Some(fields.fingerprint@), Some(p), suffix@))
            &&& recorded::parse(p) == Some((origin.stamp(), answer::bytes(value.fields())))
            &&& answer::parse(answer::bytes(value.fields())) == Some(value.fields())
        },
{
    let ghost p = value.payload(origin.stamp());
    let length = value.receipt_len(origin)?;
    let _ = suffix.len();
    let receipt = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires v@ == recorded::lead(fields.fingerprint, length as u64), v@.len() + length <= isize::MAX,
        ensures out matches Some(bytes) && bytes@ == v@ + value.payload(origin.stamp()),
    {
        value.write(origin, v)
    };
    let tail = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires
            v@ == recorded::lead(fields.fingerprint, length as u64) + value.payload(origin.stamp()),
            v@.len() + suffix@.len() <= isize::MAX,
        ensures out matches Some(bytes) && bytes@ == v@ + suffix@,
    {
        let mut bytes = v;
        bytes.extend_from_slice(suffix);
        assert(bytes@ =~= v@ + suffix@);
        Some(bytes)
    };
    proof {
        assert(recorded::charge(length as u64, suffix@.len() as u64) <= isize::MAX ==>
            recorded::writes_record(fields.fingerprint, length, receipt, tail, Some(p), Some(suffix@)));
        answer::recover(value.fields());
        recorded::recover_record(fields.fingerprint, p, suffix@);
        recorded::recover(origin.stamp(), answer::bytes(value.fields()));
    }
    recorded::encode_record(&fields.fingerprint, length, suffix.len(), receipt, tail)
}

/// The typed declaration survives a stored receipt round trip. A named
/// tag determines its full code. A default tag needs the interpretation
/// of the recovered details to reconstruct that code.
fn recorded_refusal(
    origin: recorded::Origin<'_>, fields: Fields, table: &[(i32, Code)],
    code: &Code, fallback: Option<i32>, consistent: bool, unknown: bool, details: Vec<u8>,
) {
    let Some(tag) = refusal_label::select(table, code, fallback, consistent, unknown, None) else {
        assert(!consistent || unknown ||
            forall|t: i32| !#[trigger] refusal_label::declares(table@, *code, fallback, t));
        return;
    };
    assert(consistent && !unknown);
    let value = Writer::<Vec<u8>, Vec<u8>, Vec<u8>> {
        outcome: Decision::Refused { error: (tag, details) },
        erasure: None, adapter: None, cancelled_deadlines: Vec::new(),
    };
    let Some(wire) = stored(origin, fields, &value) else {
        assert(fields.intent is Some || tag <= 0 ||
            !fits(origin.stamp(), answer::bytes(value.fields()), fields));
        return;
    };
    let Some((payload, _)) = body::decode(wire.as_slice()) else { assert(false); return; };
    let Some((stamp, rest)) = recorded::Origin::split(payload) else { assert(false); return; };
    let Some(opened) = answer::split(rest) else { assert(false); return; };
    let Decision::Refused { error: (read, body) } = opened.outcome else { assert(false); return; };
    assert(stamp.stamp() == origin.stamp() && read == tag && body@ == details@);
    match refusal_label::lookup(table, read) {
        Some(declared) => {
            proof {
                assert(one_code(*declared, *code));
                refusal_label::one_label(table@, *code, *declared, fallback, tag);
            }
            let checked = refusal_label::select(table, declared, fallback, consistent, unknown, Some(read));
            assert(checked == Some(tag));
        }
        None => {
            assert(fallback == Some(tag));
            assert(forall|i: int| 0 <= i < table.len() ==> !one_code(#[trigger] table@[i].1, *code));
        }
    }
}

/// Both native projections use the same answer except that the record
/// restores adapter evidence from its frame. Neither owner can change a
/// failed guard, refusal code, cancellation payload or origin field.
fn two_owners<'a, A: Nested, R: Nested, C: Nested, G>(
    origin: recorded::Origin<'_>, fields: Fields, decision: &'a Decision<Vec<u8>, Vec<usize>>,
    replayed: bool, guard: &Option<G>, transient: bool, erasure: Option<i64>,
    adapter: Option<Adapter<A, R>>, deadlines: Vec<C>, suffix: &[u8],
) {
    let local = crate::transaction::request_only(replayed, guard, transient);
    assert(local == (replayed || guard.is_some() || transient));
    if local { return; }
    if let Some(evidence) = &adapter {
        let borrowed = match evidence {
            Adapter::Applied(a) => Adapter::Applied(a),
            Adapter::Refused(r) => Adapter::Refused(r),
        };
        if decision.paired(borrowed).is_none() {
            assert(!decision.agrees(*evidence));
            return;
        }
        assert(decision.agrees(*evidence));
    }
    let guards = |failed: &'a Vec<usize>| -> (out: Result<failed_guards::Packed<'a>, ()>)
        ensures
            out.is_ok() == (failed_guards::valid(failed@) && failed_guards::bytes(failed@).len() <= usize::MAX),
            out matches Ok(p) ==> p.admitted() && p.indices() == failed@,
    {
        match failed_guards::declare(failed.as_slice()) { Some(p) => Ok(p), None => Err(()) }
    };
    // The projected refusal here is the typed declaration and its
    // serialized details. Native JSON interpretation is a separate step.
    let refusal = |error: &'a (i32, Vec<u8>)| -> (out: Result<(i32, Vec<u8>), ()>)
        ensures out matches Ok((code, body)) && code == error.0 && body@ == error.1@,
    {
        let mut body = Vec::new();
        body.extend_from_slice(error.1.as_slice());
        assert(body@ =~= error.1@);
        Ok((error.0, body))
    };
    let Ok(outcome) = decision.as_ref().try_map(guards, refusal) else {
        assert(*decision matches Decision::Otherwise { failed } &&
            (!failed_guards::valid(failed@) || failed_guards::bytes(failed@).len() > usize::MAX));
        return;
    };
    let value = Writer { outcome, erasure, adapter, cancelled_deadlines: deadlines };
    let ghost f = value.fields();
    let row = stored(origin, fields, &value);
    let bare = Writer::<A, R, C> { adapter: None, ..value };
    let tx = logged(origin, fields, &bare, suffix);
    let ghost n = bare.payload(origin.stamp()).len();
    assert(row.is_some() && tx.is_some() <==>
        (fields.intent is Some ==> f.adapter is Some) && answer::declared(f.outcome) &&
        fits(origin.stamp(), answer::bytes(f), fields) &&
        n <= usize::MAX && recorded::charge(n as u64, suffix@.len() as u64) <= isize::MAX);
    let (Some(row), Some(tx)) = (row, tx) else { return; };
    let Some((a, outer)) = body::decode(row.as_slice()) else { assert(false); return; };
    let Some((Some(fp), Some(b), rest)) = recorded::split_record(tx.as_slice()) else { assert(false); return; };
    let Some((x, left)) = recorded::Origin::split(a) else { assert(false); return; };
    let Some((y, right)) = recorded::Origin::split(b) else { assert(false); return; };
    let Some(stored_answer) = answer::split(left) else { assert(false); return; };
    let Some(log_answer) = answer::split(right) else { assert(false); return; };
    assert(x.stamp() == origin.stamp() && x.stamp() == y.stamp());
    assert(fp@ == outer.fingerprint@ && outer == fields && rest@ == suffix@);
    assert(stored_answer.fields() == f);
    assert(log_answer.fields() == answer::Fields { adapter: None, ..f });
    assert(!replayed && guard.is_none() && !transient && f.erasure == erasure);
    assert(f.adapter == answer_writer::attached(adapter));
    assert(f.agrees());
    assert(f.cancelled_deadlines == answer_writer::images(deadlines@));
    proof {
        let requested = *decision;
        match requested {
            Decision::Then => assert(f.outcome is Then),
            Decision::Otherwise { failed } => assert(f.outcome == Decision::Otherwise { failed: failed@ }),
            Decision::Refused { error: (code, details) } =>
                assert(f.outcome == Decision::Refused { error: (code, details@) }),
        }
    }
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
        requires v@ == body::prefix(declared as u64),
        ensures
            out.is_some() == (v@.len() + payload@.len() <= isize::MAX),
            out matches Some(bytes) ==> bytes@ == v@ + payload@,
    {
        if v.len() as u128 + length as u128 > isize::MAX as u128 { return None; }
        let mut bytes = v;
        bytes.extend_from_slice(payload);
        assert(bytes@ =~= v@ + payload@);
        Some(bytes)
    };
    proof { body::recover(payload@, fields); }
    let ghost supplied = if body::prefix(declared as u64).len() + payload@.len() <= isize::MAX {
        Some(payload@)
    } else { None };
    assert(body::size(declared as u64, fields) <= isize::MAX ==> submessage::writer(write, body::prefix(declared as u64), supplied));
    fields.encode(declared, write)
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

/// A row of the receipt ledger answers a key only for the caller that wrote it and for the request that it decided. A retry
/// and a keyed request that comes while Control is silent both ask through these two comparisons. The namespace stands for
/// the caller, and the fingerprint for the request.
fn a_key_is_answered_only_for_its_own_caller_and_request(
    payload: &[u8], fields: Fields, key: &[u8], caller: Option<[u8; 32]>, recorded_key: &[u8], request: [u8; 32],
) {
    let Some(wire) = record(payload, payload.len(), fields) else { return; };
    let Some((inner, opened)) = body::decode(wire.as_slice()) else { assert(false); return; };
    assert(inner@ == payload@ && opened == fields);
    let slot = crate::retry_identity::same_slot(key, caller, recorded_key, opened.namespace);
    let same = judge_step::same_commitment(Some(opened.fingerprint), request);
    proof {
        if same { assert(fields.fingerprint =~= request); }
        assert((slot && same) == (key@ == recorded_key@ && fields.namespace == caller && fields.fingerprint == request));
    }
}

fn failed_write(origin: recorded::Origin<'_>, answer_size: usize, fields: Fields) {
    let Some(declared) = origin.len(answer_size) else { return; };
    let fail = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires v@ == body::prefix(declared as u64), v@.len() + declared <= isize::MAX,
        ensures out is None,
    {
        let mut bytes = v;
        origin.append(&mut bytes);
        assert(bytes@.len() + answer_size <= isize::MAX);
        None
    };
    assert(body::size(declared as u64, fields) <= isize::MAX ==> submessage::writer(fail, body::prefix(declared as u64), None));
    let out = fields.encode(declared, fail);
    assert(out is None);
}

/// Two writers produce no bytes. The first can also fail. An oversized
/// declaration calls neither. Even a single missing receipt byte makes
/// the second writer unreachable regardless of the total declaration.
fn empty_writers(fp: [u8; 32], length: usize, remaining: usize, stop: bool) {
    let first = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires
            recorded::charge(length as u64, remaining as u64) <= isize::MAX,
            v@ == recorded::lead(fp, length as u64),
        ensures out == if stop { None } else { Some(v) },
    {
        if stop { None } else { Some(v) }
    };
    let next = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires !stop, length == 0, v@ == recorded::lead(fp, 0), v@.len() + remaining <= isize::MAX,
        ensures out == Some(v),
    {
        Some(v)
    };
    let ghost receipt = if stop { None } else { Some(Seq::<u8>::empty()) };
    assert(recorded::charge(length as u64, remaining as u64) <= isize::MAX ==>
        recorded::writes_record(fp, length, first, next, receipt, Some(Seq::<u8>::empty())));
    let out = recorded::encode_record(&fp, length, remaining, first, next);
    assert(out.is_some() <==> !stop && length == 0 && remaining == 0);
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
