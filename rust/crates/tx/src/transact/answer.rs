//! The part of rtdb.tx.Receipt following its origin. Each choice occupies
//! exactly one field. Merging oneof occurrences could turn an invalid refusal
//! into an accepted decision or replace the answer to a retry.

#![allow(unexpected_cfgs)]

use super::{failed_guards, recorded};
use rtdb_value::{submessage, varint};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) use crate::transaction_api::settlement::Adapter;
pub(super) type Decision<B, G> = crate::transaction_api::settlement::Ordered<G, (i32, B)>;

#[cfg(verus_keep_ghost)]
verus! {
spec fn choice(input: Seq<u8>) -> Option<(u8, Seq<u8>)> {
    if input.len() == 0 { None }
    else {
        match submessage::parse(input, input[0]) {
            Some((body, tail)) if tail.len() == 0 => Some((input[0], body)),
            _ => None,
        }
    }
}

proof fn one_field(tag: u8, body: Seq<u8>)
    requires body.len() <= u64::MAX,
    ensures choice(submessage::bytes(tag, body)) == Some((tag, body)),
{
    let wire = submessage::bytes(tag, body);
    assert(wire[0] == tag);
    submessage::appended(tag, body, Seq::empty());
    assert(wire + Seq::<u8>::empty() =~= wire);
}

proof fn no_second_field(tag: u8, body: Seq<u8>, tail: Seq<u8>)
    requires body.len() <= u64::MAX, tail.len() > 0,
    ensures choice(submessage::bytes(tag, body) + tail).is_none(),
{
    let wire = submessage::bytes(tag, body) + tail;
    assert(wire[0] == tag);
    submessage::appended(tag, body, tail);
}

impl<'a> Decision<&'a [u8], Vec<usize>> {
    pub(super) open spec fn fields(self) -> Decision<Seq<u8>, Seq<usize>> {
        match self {
            Decision::Then => Decision::Then,
            Decision::Otherwise { failed } => Decision::Otherwise { failed: failed@ },
            Decision::Refused { error: (code, details) } => Decision::Refused { error: (code, details@) },
        }
    }
}

pub(super) open spec fn decision_bytes(d: Decision<Seq<u8>, Seq<usize>>) -> Seq<u8> {
    match d {
        Decision::Then => submessage::bytes(10, Seq::empty()),
        Decision::Otherwise { failed } => submessage::bytes(18, submessage::bytes(10, failed_guards::bytes(failed))),
        Decision::Refused { error: (code, details) } => submessage::bytes(34,
            recorded::number(8, code as u64) + submessage::bytes(18, details)),
    }
}

pub(super) closed spec fn decision(input: Seq<u8>) -> Option<Decision<Seq<u8>, Seq<usize>>> {
    match choice(input) {
        Some((10, empty)) if empty.len() == 0 => Some(Decision::Then),
        Some((18, body)) => match choice(body) {
            Some((10, packed)) => match failed_guards::parse(packed) {
                Some(failed) => Some(Decision::Otherwise { failed }),
                None => None,
            },
            _ => None,
        },
        Some((34, body)) => match recorded::integer(body, 8) {
            Some((code, rest)) if 0 < code <= i32::MAX => match choice(rest) {
                Some((18, details)) => Some(Decision::Refused { error: (code as i32, details) }),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// No suffix can redeem the retired JSON-only branch. This includes a
/// well-formed typed refusal or a successful outcome appended after it.
pub(super) proof fn retired(input: Seq<u8>)
    requires input.len() > 0, input[0] == 26,
    ensures decision(input).is_none(),
{}

pub(super) open spec fn declared(d: Decision<Seq<u8>, Seq<usize>>) -> bool {
    match d {
        Decision::Then => true,
        Decision::Otherwise { failed } => failed_guards::valid(failed),
        Decision::Refused { error: (code, _) } => code > 0,
    }
}

pub(super) proof fn recover_decision(d: Decision<Seq<u8>, Seq<usize>>)
    requires
        decision_bytes(d).len() <= u64::MAX,
        declared(d),
    ensures decision(decision_bytes(d)) == Some(d),
{
    match d {
        Decision::Then => one_field(10, Seq::empty()),
        Decision::Otherwise { failed } => {
            let packed = failed_guards::bytes(failed);
            one_field(18, submessage::bytes(10, packed));
            one_field(10, packed);
            failed_guards::recover(failed);
        },
        Decision::Refused { error: (code, details) } => {
            let tail = submessage::bytes(18, details);
            let body = recorded::number(8, code as u64) + tail;
            one_field(34, body);
            recorded::with_number(8, code as u64, tail);
            one_field(18, details);
        },
    }
}

impl<'a> Adapter<&'a [u8]> {
    pub(super) open spec fn fields(self) -> Adapter<Seq<u8>> {
        match self {
            Adapter::Applied(body) => Adapter::Applied(body@),
            Adapter::Refused(body) => Adapter::Refused(body@),
        }
    }
}

pub(super) open spec fn adapter_bytes(a: Adapter<Seq<u8>>) -> Seq<u8> {
    match a {
        Adapter::Applied(body) => submessage::bytes(10, body),
        Adapter::Refused(body) => submessage::bytes(18, body),
    }
}

pub(super) closed spec fn evidence(input: Seq<u8>) -> Option<Adapter<Seq<u8>>> {
    match choice(input) {
        Some((10, body)) => Some(Adapter::Applied(body)),
        Some((18, body)) => Some(Adapter::Refused(body)),
        _ => None,
    }
}

pub(super) proof fn recover_evidence(a: Adapter<Seq<u8>>)
    requires adapter_bytes(a).len() <= u64::MAX,
    ensures evidence(adapter_bytes(a)) == Some(a),
{
    match a {
        Adapter::Applied(body) => one_field(10, body),
        Adapter::Refused(body) => one_field(18, body),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == choice(input@).is_none(),
    out matches Some((tag, body)) ==> choice(input@) == Some((tag, body@)) &&
        input@ == submessage::bytes(tag, body@),
))]
fn single(input: &[u8]) -> Option<(u8, &[u8])> {
    if input.is_empty() { return None; }
    let tag = input[0];
    let (body, rest) = submessage::split(input, tag)?;
    if !rest.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= submessage::bytes(tag, body@)); }
    Some((tag, body))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == decision(input@).is_none(),
    out matches Some(d) ==> decision(input@) == Some(d.fields()) &&
        input@ == decision_bytes(d.fields()) && declared(d.fields()),
))]
pub(super) fn outcome(input: &[u8]) -> Option<Decision<&[u8], Vec<usize>>> {
    match single(input)? {
        (10, empty) if empty.is_empty() => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(empty@ =~= Seq::<u8>::empty()); }
            Some(Decision::Then)
        }
        (18, body) => {
            let (10, packed) = single(body)? else { return None; };
            Some(Decision::Otherwise { failed: failed_guards::decode(packed)? })
        }
        (34, body) => {
            let (code, rest) = recorded::read(body, 8)?;
            if code == 0 || code > i32::MAX as u64 { return None; }
            let (18, details) = single(rest)? else { return None; };
            Some(Decision::Refused { error: (code as i32, details) })
        }
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == evidence(input@).is_none(),
    out matches Some(a) ==> evidence(input@) == Some(a.fields()) &&
        input@ == adapter_bytes(a.fields()),
))]
fn adapter(input: &[u8]) -> Option<Adapter<&[u8]>> {
    match single(input)? {
        (10, body) => Some(Adapter::Applied(body)),
        (18, body) => Some(Adapter::Refused(body)),
        _ => None,
    }
}

pub(super) struct Answer<'a> {
    pub(super) outcome: Decision<&'a [u8], Vec<usize>>,
    pub(super) replayed: bool,
    pub(super) erasure: Option<i64>,
    pub(super) adapter: Option<Adapter<&'a [u8]>>,
    pub(super) cancelled_deadlines: Vec<&'a [u8]>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) struct Fields {
    pub(super) outcome: Decision<Seq<u8>, Seq<usize>>,
    pub(super) replayed: bool,
    pub(super) erasure: Option<i64>,
    pub(super) adapter: Option<Adapter<Seq<u8>>>,
    pub(super) cancelled_deadlines: Seq<Seq<u8>>,
}

impl Fields {
    pub(super) open spec fn agrees(self) -> bool {
        self.adapter matches Some(a) ==> self.outcome.agrees(a)
    }
}

pub(super) open spec fn optional_adapter(answer: Option<Adapter<&[u8]>>) -> Option<Adapter<Seq<u8>>> {
    match answer {
        Some(a) => Some(a.fields()),
        None => None,
    }
}

impl<'a> Answer<'a> {
    pub(super) open spec fn fields(self) -> Fields {
        Fields {
            outcome: self.outcome.fields(), replayed: self.replayed, erasure: self.erasure,
            adapter: optional_adapter(self.adapter),
            cancelled_deadlines: submessage::borrowed(self.cancelled_deadlines@),
        }
    }
}

pub(super) open spec fn erased(value: Option<i64>) -> Seq<u8> {
    match value {
        Some(time) => recorded::number(48, varint::encoded_signed(time)),
        None => Seq::empty(),
    }
}

pub(super) open spec fn carried(value: Option<Adapter<Seq<u8>>>) -> Seq<u8> {
    match value {
        Some(a) => submessage::bytes(66, adapter_bytes(a)),
        None => Seq::empty(),
    }
}

pub(super) open spec fn bit(replayed: bool) -> Seq<u8> {
    seq![40u8, if replayed { 1u8 } else { 0u8 }]
}

pub(super) closed spec fn bytes(f: Fields) -> Seq<u8> {
    submessage::bytes(34, decision_bytes(f.outcome)) +
        (bit(f.replayed) +
            (erased(f.erasure) + (carried(f.adapter) + submessage::rows(74, f.cancelled_deadlines))))
}

pub(super) proof fn parts(f: Fields)
    ensures bytes(f) == submessage::bytes(34, decision_bytes(f.outcome)) +
        (bit(f.replayed) +
            (erased(f.erasure) + (carried(f.adapter) + submessage::rows(74, f.cancelled_deadlines)))),
{}

spec fn flag(input: Seq<u8>) -> Option<(bool, Seq<u8>)> {
    if input.len() >= 2 && input[0] == 40 && input[1] <= 1 {
        Some((input[1] == 1, input.skip(2)))
    } else { None }
}

spec fn time(input: Seq<u8>) -> Option<(Option<i64>, Seq<u8>)> {
    if input.len() == 0 || input[0] != 48 { Some((None, input)) }
    else {
        match recorded::integer(input, 48) {
            Some((code, tail)) => Some((Some(varint::decoded_signed(code)), tail)),
            None => None,
        }
    }
}

spec fn attachment(input: Seq<u8>) -> Option<(Option<Adapter<Seq<u8>>>, Seq<u8>)> {
    if input.len() == 0 || input[0] != 66 { Some((None, input)) }
    else {
        match submessage::parse(input, 66) {
            Some((body, tail)) => match evidence(body) {
                Some(a) => Some((Some(a), tail)),
                None => None,
            },
            None => None,
        }
    }
}

spec fn deadlines(input: Seq<u8>) -> Option<Seq<Seq<u8>>> {
    match submessage::scan(74, input, Seq::empty()) {
        Some((rows, end)) if end.len() == 0 => Some(rows),
        _ => None,
    }
}

spec fn first(input: Seq<u8>) -> Option<(Decision<Seq<u8>, Seq<usize>>, Seq<u8>)> {
    match submessage::parse(input, 34) {
        Some((branch, rest)) => match decision(branch) {
            Some(outcome) => Some((outcome, rest)),
            None => None,
        },
        None => None,
    }
}

pub(super) closed spec fn parse(input: Seq<u8>) -> Option<Fields> {
    match first(input) {
        Some((outcome, next)) => match flag(next) {
            Some((replayed, after)) => match time(after) {
                Some((erasure, rest)) => match attachment(rest) {
                    Some((adapter, tail)) => match deadlines(tail) {
                        Some(cancelled_deadlines) => Some(Fields {
                            outcome, replayed, erasure, adapter, cancelled_deadlines,
                        }),
                        None => None,
                    },
                    None => None,
                },
                None => None,
            },
            None => None,
        },
        None => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == first(input@).is_none(),
    out matches Some((d, rest)) ==> first(input@) == Some((d.fields(), rest@)) &&
        input@ == submessage::bytes(34, decision_bytes(d.fields())) + rest@ && declared(d.fields()),
))]
fn open_decision(input: &[u8]) -> Option<(Decision<&[u8], Vec<usize>>, &[u8])> {
    let (branch, next) = submessage::split(input, 34)?;
    Some((outcome(branch)?, next))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == flag(input@).is_none(),
    out matches Some((replayed, rest)) ==> flag(input@) == Some((replayed, rest@)) &&
        input@ == bit(replayed) + rest@,
))]
fn replay(input: &[u8]) -> Option<(bool, &[u8])> {
    if input.len() < 2 || input[0] != 40 || input[1] > 1 { return None; }
    let replayed = input[1] == 1;
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= bit(replayed) + input@.skip(2)); }
    Some((replayed, &input[2..]))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == time(input@).is_none(),
    out matches Some((when, rest)) ==> time(input@) == Some((when, rest@)) &&
        input@ == erased(when) + rest@,
))]
fn erasure(input: &[u8]) -> Option<(Option<i64>, &[u8])> {
    if input.is_empty() || input[0] != 48 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(erased(None) + input@ =~= input@); }
        return Some((None, input));
    }
    let (code, rest) = recorded::read(input, 48)?;
    Some((Some(varint::unzigzag(code)), rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == attachment(input@).is_none(),
    out matches Some((a, rest)) ==> attachment(input@) == Some((optional_adapter(a), rest@)) &&
        input@ == carried(optional_adapter(a)) + rest@,
))]
fn attached(input: &[u8]) -> Option<(Option<Adapter<&[u8]>>, &[u8])> {
    if input.is_empty() || input[0] != 66 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(carried(None) + input@ =~= input@); }
        return Some((None, input));
    }
    let (body, rest) = submessage::split(input, 66)?;
    Some((Some(adapter(body)?), rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == deadlines(input@).is_none(),
    out matches Some(rows) ==> deadlines(input@) == Some(submessage::borrowed(rows@)) &&
        input@ == submessage::rows(74, submessage::borrowed(rows@)),
))]
fn cancelled(input: &[u8]) -> Option<Vec<&[u8]>> {
    let (rows, end) = submessage::unpack(input, 74)?;
    if !end.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= submessage::rows(74, submessage::borrowed(rows@))); }
    Some(rows)
}

/// Consume the entire suffix. A second origin, replay flag, adapter, or
/// outcome cannot be accepted as part of the list of cancelled deadlines.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == parse(input@).is_none(),
    out matches Some(a) ==> parse(input@) == Some(a.fields()) && input@ == bytes(a.fields()) &&
        declared(a.fields().outcome),
))]
pub(super) fn split(input: &[u8]) -> Option<Answer<'_>> {
    let (outcome, next) = open_decision(input)?;
    let (replayed, after) = replay(next)?;
    let (erasure, rest) = erasure(after)?;
    let (adapter, tail) = attached(rest)?;
    let cancelled_deadlines = cancelled(tail)?;
    Some(Answer { outcome, replayed, erasure, adapter, cancelled_deadlines })
}

#[cfg(verus_keep_ghost)]
verus! {
proof fn recover_deadlines(rows: Seq<Seq<u8>>)
    requires forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i].len() <= u64::MAX,
    ensures
        deadlines(submessage::rows(74, rows)) == Some(rows),
        submessage::rows(74, rows).len() == 0 || submessage::rows(74, rows)[0] == 74,
{
    let tail = submessage::rows(74, rows);
    submessage::with_rows(74, rows, Seq::empty());
    assert(tail + Seq::<u8>::empty() =~= tail);
    assert(submessage::scan(74, tail, Seq::empty()) == Some((rows, Seq::<u8>::empty())));
}

proof fn recover_attachment(a: Option<Adapter<Seq<u8>>>, tail: Seq<u8>)
    requires carried(a).len() <= u64::MAX, tail.len() == 0 || tail[0] == 74,
    ensures
        attachment(carried(a) + tail) == Some((a, tail)),
        (carried(a) + tail).len() == 0 || (carried(a) + tail)[0] != 48,
{
    let rest = carried(a) + tail;
    match a {
        Some(answer) => {
            recover_evidence(answer);
            submessage::appended(66, adapter_bytes(answer), tail);
            assert(rest[0] == 66);
        }
        None => assert(rest =~= tail),
    }
}

proof fn recover_erasure(e: Option<i64>, rest: Seq<u8>)
    requires rest.len() == 0 || rest[0] != 48,
    ensures time(erased(e) + rest) == Some((e, rest)),
{
    let next = erased(e) + rest;
    match e {
        Some(n) => {
            varint::signed_width(n, 10);
            recorded::with_number(48, varint::encoded_signed(n), rest);
            assert(next[0] == 48);
        }
        None => assert(next =~= rest),
    }
}

proof fn recover_replay(r: bool, rest: Seq<u8>)
    ensures flag(bit(r) + rest) == Some((r, rest)),
{
    let replay = bit(r) + rest;
    assert(replay[0] == 40 && replay[1] == if r { 1u8 } else { 0u8 });
    assert(replay.skip(2) =~= rest);
}

/// Recover every choice, failed guard and occurrence in order. The refusal
/// details, adapter payloads and cancelled deadlines are byte strings
/// here. Their own interpreters can still reject them.
pub(super) proof fn recover(f: Fields)
    requires
        bytes(f).len() <= u64::MAX,
        declared(f.outcome),
    ensures parse(bytes(f)) == Some(f),
{
    let rows = f.cancelled_deadlines;
    let tail = submessage::rows(74, rows);
    let rest = carried(f.adapter) + tail;
    let next = erased(f.erasure) + rest;
    let replay = bit(f.replayed) + next;
    submessage::appended(34, decision_bytes(f.outcome), replay);
    recover_decision(f.outcome);
    recover_replay(f.replayed, next);
    assert forall|i: int| 0 <= i < rows.len() implies #[trigger] rows[i].len() <= u64::MAX by {
        submessage::next_row(74, rows, i);
        submessage::prefix_bound(74, rows, i + 1);
    }
    recover_deadlines(rows);
    recover_attachment(f.adapter, tail);
    recover_erasure(f.erasure, rest);
}

/// A unique origin and a unique answer even when their lengths vary.
pub(super) proof fn receipt_injective(x: recorded::Stamp, left: Fields, y: recorded::Stamp, right: Fields)
    requires
        recorded::prefix(x) + bytes(left) == recorded::prefix(y) + bytes(right),
        (recorded::prefix(x) + bytes(left)).len() <= u64::MAX,
        declared(left.outcome),
        declared(right.outcome),
    ensures x == y && left == right,
{
    recorded::recover(x, bytes(left));
    recorded::recover(y, bytes(right));
    recover(left);
    recover(right);
}
}
