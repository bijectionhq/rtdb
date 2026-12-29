//! Finite admission revisions and the debt left by an unanswered create.
//! The provider must apply each replacement to exactly the sampled tag.
#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/storage-encoding/src/submessage.rs"]
pub mod submessage;
#[path = "../../../rust/crates/unit-store/src/retirement/codec.rs"]
mod codec;
#[path = "../../../rust/crates/unit-store/src/retirement/admission.rs"]
mod admission;
mod transitions;
use admission::{Admission, Change, Closing, LateSend, RecoveryTarget};
use codec::{Record, complete, parse};
use vstd::{prelude::*, utf8};

verus! {
spec fn sends(gate: Admission) -> nat {
    match gate { Admission::Open { sends, .. } => sends as nat, _ => 0 }
}

spec fn consumed(gate: Admission) -> nat {
    match gate { Admission::Open { revision, sends, .. } => revision as nat + sends as nat, _ => 0 }
}

spec fn target(gate: Admission) -> RecoveryTarget {
    match gate {
        Admission::Open { target, .. } | Admission::Closed { target } => target,
        _ => RecoveryTarget::Local,
    }
}

// Delivery of every answer consumes exactly the prepaid revisions.
// Each iteration assumes one new, definite response to a pending send.
fn drain(start: Admission) -> (out: Admission)
    requires start.valid(), start is Open,
    ensures
        out.valid(), out is Open, sends(out) == 0,
        consumed(out) == consumed(start), target(out) == target(start),
{
    let mut state = start;
    while state.pending()
        invariant
            state.valid(), state is Open, consumed(state) == consumed(start),
            target(state) == target(start),
        decreases sends(state),
    {
        let ghost prior = state;
        let next = state.changed(Change::Answer);
        assert(next.is_some());
        state = next.unwrap();
        assert(sends(state) + 1 == sends(prior));
    }
    state
}

// One more send fits exactly when there are two revisions in addition
// to the replies already owed. After the last answer the captured target
// is the only one forwarded to the conditional close.
fn capacity(state: Admission) {
    if !state.well_formed() { return; }
    let next = state.changed(Change::Send);
    assert(next.is_some() == (state is Open && consumed(state) + 2 <= u64::MAX));
    if let Some(sent) = next {
        assert(consumed(sent) == consumed(state) + 2);
        let cleared = drain(sent);
        assert(consumed(cleared) == consumed(state) + 2);
        let close = cleared.closing((), LateSend::Readable).unwrap();
        assert(close matches Closing::Compare(_, raw) &&
            raw@ == Record::Closed(target(state).raw()).wire());
    }
}

// A close over unanswered sends keeps the recovery target. The slow
// sender is refused at its answer, so its upload has no receipt and no
// publication can name it.
fn slow_sender(state: Admission)
    requires state.valid(), sends(state) > 0,
{
    let ghost before = state;
    let decision = state.closing((), LateSend::Unreadable).unwrap();
    assert(decision matches Closing::Compare(_, raw) &&
        raw@ == Record::Closed(target(before).raw()).wire());
    let closed = Admission::Closed { target: RecoveryTarget::Local };
    let answered = closed.changed(Change::Answer);
    assert(answered.is_none());
}

// Any number of fully answered retries preserves the earlier debt. The
// outstanding count may include operations from a different process.
fn retries(initial: Admission, count: u64)
    requires
        initial.valid(), initial is Open, sends(initial) > 0,
        consumed(initial) + 2 * count <= u64::MAX,
{
    let mut state = initial;
    let mut i = 0u64;
    while i < count
        invariant
            i <= count, state.valid(), state is Open,
            sends(state) == sends(initial), sends(initial) > 0,
            consumed(state) == consumed(initial) + 2 * i,
            consumed(initial) + 2 * count <= u64::MAX,
            target(state) == target(initial),
        decreases count - i,
    {
        let sent = state.changed(Change::Send).unwrap();
        state = sent.changed(Change::Answer).unwrap();
        i += 1;
    }
    let stopped = state.closing((), LateSend::Readable).unwrap();
    assert(stopped == Closing::Pending);
}

// The last revision cannot be taken by an intervening admission, a
// transfer or another send when a definite answer still needs it.
fn last_reply(change: Change<'_>) {
    let before = Admission::Open {
        revision: u64::MAX - 2, sends: 0, target: RecoveryTarget::Local,
    };
    let charged = before.changed(Change::Send).unwrap();
    let result = charged.changed(change);
    assert(result.is_some() == (change is Answer));
    if let Some(admitted) = result {
        assert(admitted == (Admission::Open {
            revision: u64::MAX, sends: 0, target: RecoveryTarget::Local,
        }));
        let close = admitted.closing((), LateSend::Readable).unwrap();
        assert(close matches Closing::Compare(_, raw) &&
            raw@ == Record::Closed(Seq::empty()).wire());
    }
}

fn selected_bucket(bucket: &str, second: &str, change: Change<'_>) {
    if !admission::destination(bucket) { return; }
    let first = Admission::initial().changed(Change::Ship(bucket)).unwrap();
    let retry = first.changed(Change::Ship(second));
    assert(retry.is_some() == (bucket@ == second@));
    if let Some(again) = retry {
        let attempt = again.closing((), LateSend::Readable).unwrap();
        if let Closing::Compare(_, bytes) = attempt {
            assert(bytes@ == Record::Closed(utf8::encode_utf8(bucket@)).wire());
            let final_state = Admission::Closed { target: RecoveryTarget::Bucket(bucket.to_owned()) };
            let refused = final_state.changed(change);
            assert(refused.is_none());
        } else {
            assert(false);
        }
    }
    let refused = Admission::Settled.changed(change);
    assert(refused.is_none());
}

// Parsing an arbitrary prefix determines the consumed byte count, even
// before checking the decoded counters or UTF-8.
proof fn canonical(input: Seq<u8>)
    ensures parse(input) matches Some((record, rest)) ==> input == record.wire() + rest,
{
    if input.len() == 0 { return; }
    if input[0] == 0 {
        assert(input =~= seq![0u8] + input.skip(1));
        return;
    }
    submessage::canonical(input, 10);
    if let Some((b, first)) = submessage::parse(input, 10) {
        varint::canonical(first, u64::MAX);
        if let Ok((r, second)) = varint::parse(first, u64::MAX) {
            varint::canonical(second, u64::MAX);
            if let Ok((n, tail)) = varint::parse(second, u64::MAX) {
                assert(input =~= Record::Open(r, n, b).wire() + tail);
            }
        }
    } else {
        submessage::canonical(input, 18);
    }
}

// A different length cannot also be a valid record at the same start.
proof fn strict(record: Record, cut: int, extra: Seq<u8>)
    requires record.valid(), 0 <= cut < record.wire().len(), extra.len() > 0,
    ensures !complete(record.wire().take(cut)), !complete(record.wire() + extra),
{
    let all = record.wire();
    let prefix = all.take(cut);
    let tail = all.skip(cut);
    record.appended(extra);
    record.appended(Seq::empty());
    assert(all + Seq::<u8>::empty() =~= all);
    canonical(prefix);
    if complete(prefix) {
        let smaller = parse(prefix).unwrap().0;
        smaller.appended(tail);
        assert(prefix =~= smaller.wire());
        assert(all =~= prefix + tail);
        assert(false);
    }
}

// Replacing the leading byte cannot change an open record into a
// closed one, or a closed record into an acknowledgment of payment.
proof fn wrong_tag(record: Record, tag: u8)
    requires record.valid(), tag != record.wire()[0],
    ensures !complete(seq![tag] + record.wire().skip(1)),
{
    record.extent();
    let wrong = seq![tag] + record.wire().skip(1);
    assert(wrong[0] == tag);
    match record {
        Record::Open(r, n, b) => {
            assert(record.wire()[0] == 10);
            if tag == 18 {
                let tail = varint::bytes(r) + varint::bytes(n);
                submessage::appended(18, b, tail);
                assert(wrong =~= submessage::bytes(18, b) + tail);
            }
        },
        Record::Closed(b) => {
            varint::width(b.len() as u64);
            assert(record.wire()[0] == 18);
            if tag == 10 {
                submessage::appended(10, b, Seq::empty());
                assert(wrong =~= submessage::bytes(10, b) + Seq::<u8>::empty());
                assert(varint::parse(Seq::empty(), u64::MAX).is_err()) by { reveal(varint::parse); }
            }
        },
        Record::Settled => {
            submessage::canonical(wrong, 10);
            submessage::canonical(wrong, 18);
        },
    }
}

// Exactly nineteen counter bytes can be required by a reachable
// destination, in addition to the tag, bucket length and bucket.
proof fn full_width(bucket: Seq<u8>)
    requires bucket.len() <= u64::MAX, utf8::valid_utf8(bucket),
    ensures
        Record::Open(1u64 << 63, 1u64 << 56, bucket).wire().len() ==
            20 + varint::bytes(bucket.len() as u64).len() + bucket.len(),
        admission::fits_bucket(bucket) ==
            (Record::Open(1u64 << 63, 1u64 << 56, bucket).wire().len() <= isize::MAX),
        admission::fits_bucket(bucket) ==> Record::Open(1u64 << 63, 1u64 << 56, bucket).valid(),
{
    let r = 1u64 << 63;
    let n = 1u64 << 56;
    assert((1u64 << 63) == 9223372036854775808u64 && (1u64 << 56) == 72057594037927936u64) by (compute_only);
    reveal(varint::capacity);
    assert(varint::capacity(9) == 9223372036854775808int) by (compute_only);
    assert(varint::capacity(8) == 72057594037927936int) by (compute_only);
    varint::width(r);
    varint::fits(r, 9);
    varint::fits(n, 9);
    varint::fits(n, 8);
}

proof fn same_target(a: RecoveryTarget, b: RecoveryTarget)
    requires a.installed(), b.installed(), a.raw() == b.raw(),
    ensures
        (a is Local) == (b is Local),
        a matches RecoveryTarget::Bucket(x) ==> b matches RecoveryTarget::Bucket(y) && x@ == y@,
{
    a.exact();
    b.exact();
    if let (RecoveryTarget::Bucket(x), RecoveryTarget::Bucket(y)) = (a, b) {
        utf8::encode_utf8_decode_utf8(x@);
        utf8::encode_utf8_decode_utf8(y@);
    }
}

spec fn equivalent(a: Admission, b: Admission) -> bool {
    &&& a.record() == b.record()
    &&& (target(a) is Local) == (target(b) is Local)
    &&& target(a) matches RecoveryTarget::Bucket(x) ==>
         target(b) matches RecoveryTarget::Bucket(y) && x@ == y@
}

// The consumed bytes determine the state and the original bucket name.
fn reopen<F: Fn(&[u8]) -> Option<String>>(state: &Admission, text: F) -> (out: Admission)
    requires state.valid(), submessage::utf8(text),
    ensures out.valid(), equivalent(*state, out),
{
    let bytes = state.payload().unwrap();
    proof {
        state.valid_record();
        state.record().appended(Seq::empty());
        assert(bytes@ + Seq::<u8>::empty() =~= bytes@);
    }
    let recovered = Admission::restore(bytes.as_slice(), text).unwrap();
    proof { same_target(target(*state), target(recovered)); }
    recovered
}

fn reencode<F: Fn(&[u8]) -> Option<String>>(input: &[u8], text: F)
    requires submessage::utf8(text),
{
    if let Some(state) = Admission::restore(input, text) {
        let wire = state.payload().unwrap();
        assert(input@ == wire@);
    }
}

// A known terminal name and an exhausted open register both refuse
// edits. Only the former permits a writer to select another name.
fn refusal<T>(sample: Option<(Admission, T)>, sending: bool)
    requires Admission::prior(sample).valid(),
{
    let ghost state = Admission::prior(sample);
    let retired = Admission::retired(&sample);
    let change = if sending { Change::Send } else { Change::Admit };
    let next = Admission::edit(sample, change);
    let ghost cost: nat = if sending { 2nat } else { 1nat };
    assert(retired == (state is Closed || state is Settled));
    assert(next.is_none() == (retired || consumed(state) + cost > u64::MAX));
    assert(retired ==> consumed(state) + cost <= u64::MAX);
}
}

fn main() {}
