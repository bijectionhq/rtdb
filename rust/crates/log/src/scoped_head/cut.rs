//! A scoped head and a Park preparation carry the same cut. The
//! payload length in eight-byte words also identifies all fields.
//! The high bit distinguishes this prefix from a bare option tag.

#![allow(unexpected_cfgs)]

use crate::head_word as big_endian;
use logkeeper_contract::{Digest32, Lsn};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq))]
pub struct RecordedCut {
    pub time_micros: Option<i64>,
    pub frame_digest: Option<Digest32>,
    pub(crate) pending: Option<(Lsn, i64)>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RecordedCut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == parked_value(time_micros, frame_digest),
    ))]
    pub fn parked(time_micros: Option<i64>, frame_digest: Digest32) -> Self {
        Self { time_micros, frame_digest: Some(frame_digest), pending: None }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub closed spec fn parked_value(time: Option<i64>, digest: Digest32) -> RecordedCut {
    RecordedCut { time_micros: time, frame_digest: Some(digest), pending: None }
}

pub(super) open spec fn words(cut: RecordedCut) -> int {
    (if cut.frame_digest is Some { 4int } else { 0int })
        + (if cut.pending is Some { 2int } else { 0int })
        + (if cut.time_micros is Some { 1int } else { 0int })
}

pub(super) open spec fn time_field(time: Option<i64>) -> Seq<u8> {
    match time {
        None => Seq::empty(),
        Some(t) => big_endian::bytes(t as u64),
    }
}

pub(super) open spec fn pending_field(pending: Option<(Lsn, i64)>) -> Seq<u8> {
    match pending {
        None => Seq::empty(),
        Some((at, t)) => big_endian::bytes(at.0) + big_endian::bytes(t as u64),
    }
}

pub(super) open spec fn digest_field(digest: Option<Digest32>) -> Seq<u8> {
    match digest {
        None => Seq::empty(),
        Some(d) => d@,
    }
}

pub(super) open spec fn body(cut: RecordedCut) -> Seq<u8> {
    seq![(128 + words(cut)) as u8] + digest_field(cut.frame_digest)
        + pending_field(cut.pending) + time_field(cut.time_micros)
}

pub(super) open spec fn readable(bytes: Seq<u8>) -> bool {
    &&& bytes.len() > 0
    &&& 128 <= bytes[0] <= 135
    &&& bytes.len() >= 1 + 8 * (bytes[0] - 128)
}

pub(super) proof fn size(cut: RecordedCut, rest: Seq<u8>)
    ensures
        0 <= words(cut) <= 7,
        body(cut).len() == 1 + 8 * words(cut),
        readable(body(cut) + rest),
        (body(cut) + rest)[0] == 128 + words(cut),
{
    assert((body(cut) + rest)[0] == (128 + words(cut)) as u8);
}

pub(super) open spec fn normalized(through: u64, cut: RecordedCut) -> RecordedCut {
    if through == 0 {
        RecordedCut { time_micros: None, frame_digest: None, pending: None }
    } else {
        cut
    }
}

pub(super) open spec fn admissible(through: u64, private: bool, cut: RecordedCut, tail: Seq<u8>) -> bool {
    &&& cut.pending is None
    &&& normalized(through, cut) == cut
    &&& (tail.len() == 0 || (private && cut.frame_digest is Some))
}

proof fn prefix(x: Seq<u8>, y: Seq<u8>, a: Seq<u8>, b: Seq<u8>)
    requires x + a == y + b, x.len() == y.len(),
    ensures x == y, a == b,
{
    assert((x + a).take(x.len() as int) =~= x);
    assert((y + b).take(y.len() as int) =~= y);
    assert((x + a).skip(x.len() as int) =~= a);
    assert((y + b).skip(y.len() as int) =~= b);
}

proof fn signed(x: i64, y: i64)
    requires big_endian::bytes(x as u64) == big_endian::bytes(y as u64),
    ensures x == y,
{
    big_endian::value_bytes(x as u64);
    big_endian::value_bytes(y as u64);
    assert(x as u64 as i64 == x && y as u64 as i64 == y) by (bit_vector);
}

// No two cuts can consume different parts of the same head or Park record.
pub(super) proof fn injective(x: RecordedCut, y: RecordedCut, a: Seq<u8>, b: Seq<u8>)
    requires body(x) + a == body(y) + b,
    ensures x == y, a == b,
{
    size(x, a);
    size(y, b);
    assert(words(x) == words(y));
    assert(x.frame_digest.is_some() == y.frame_digest.is_some());
    assert(x.pending.is_some() == y.pending.is_some());
    assert(x.time_micros.is_some() == y.time_micros.is_some());
    prefix(body(x), body(y), a, b);
    let tag = seq![(128 + words(x)) as u8];
    let dx = digest_field(x.frame_digest);
    let dy = digest_field(y.frame_digest);
    let px = pending_field(x.pending);
    let py = pending_field(y.pending);
    prefix(tag + dx + px, tag + dy + py, time_field(x.time_micros), time_field(y.time_micros));
    prefix(tag + dx, tag + dy, px, py);
    prefix(tag, tag, dx, dy);
    if let (Some(d), Some(e)) = (x.frame_digest, y.frame_digest) {
        assert(d =~= e);
    }
    if let (Some((i, t)), Some((j, u))) = (x.pending, y.pending) {
        prefix(big_endian::bytes(i.0), big_endian::bytes(j.0),
            big_endian::bytes(t as u64), big_endian::bytes(u as u64));
        big_endian::value_bytes(i.0);
        big_endian::value_bytes(j.0);
        signed(t, u);
    }
    if let (Some(t), Some(u)) = (x.time_micros, y.time_micros) {
        signed(t, u);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@ + body(cut),
))]
pub(super) fn append(bytes: &mut Vec<u8>, cut: RecordedCut) {
    let count = if cut.frame_digest.is_some() { 4u8 } else { 0u8 };
    let count = if cut.pending.is_some() { count + 2 } else { count };
    let count = if cut.time_micros.is_some() { count + 1 } else { count };
    bytes.push(128 + count);
    if let Some(digest) = cut.frame_digest {
        bytes.extend_from_slice(&digest);
    }
    if let Some((at, time)) = cut.pending {
        bytes.extend_from_slice(&big_endian::encode(at.0));
        bytes.extend_from_slice(&big_endian::encode(time as u64));
    }
    if let Some(time) = cut.time_micros {
        bytes.extend_from_slice(&big_endian::encode(time as u64));
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= old(bytes)@ + body(cut)); }
}

/// Parse exactly one cut. A caller decodes the suffix as the head
/// record or as an optional attached birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> readable(bytes@),
        out matches Some((cut, rest)) ==> bytes@ == body(cut) + rest@,
))]
pub(super) fn split(bytes: &[u8]) -> Option<(RecordedCut, &[u8])> {
    if bytes.is_empty() || bytes[0] < 128 || bytes[0] > 135 { return None; }
    let mut count = bytes[0] - 128;
    let mut rest = &bytes[1..];
    let frame_digest = if count >= 4 {
        if rest.len() < 32 { return None; }
        let mut digest = [0; 32];
        digest.copy_from_slice(&rest[..32]);
        rest = &rest[32..];
        count -= 4;
        Some(digest)
    } else {
        None
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@ =~= seq![bytes[0]] + digest_field(frame_digest) + rest@);
    }
    let pending = if count >= 2 {
        let (position, tail) = big_endian::split(rest)?;
        let (time, tail) = big_endian::split(tail)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(time as i64 as u64 == time) by (bit_vector); }
        rest = tail;
        count -= 2;
        Some((Lsn(position), time as i64))
    } else {
        None
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@ =~= seq![bytes[0]] + digest_field(frame_digest) + pending_field(pending) + rest@);
    }
    let time_micros = if count != 0 {
        let (time, tail) = big_endian::split(rest)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(time as i64 as u64 == time) by (bit_vector); }
        rest = tail;
        Some(time as i64)
    } else {
        None
    };
    let cut = RecordedCut { time_micros, frame_digest, pending };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes[0] == 128 + words(cut));
        assert(bytes@ =~= body(cut) + rest@);
    }
    Some((cut, rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admissible(through, private, cut, tail@),
))]
fn permitted(through: u64, private: bool, cut: RecordedCut, tail: &[u8]) -> bool {
    cut.pending.is_none()
        && (through != 0 || (cut.time_micros.is_none() && cut.frame_digest.is_none()))
        && (tail.is_empty() || (private && cut.frame_digest.is_some()))
}

/// A Park with no log position carries no frame evidence. Otherwise a
/// staged attachment is meaningful only on a private cut with a digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> admissible(through, private, normalized(through, cut), tail@),
        out matches Some(bytes) ==> bytes@ == body(normalized(through, cut)) + tail@,
))]
pub(super) fn prepare(through: u64, private: bool, cut: RecordedCut, tail: &[u8]) -> Option<Vec<u8>> {
    let cut = if through == 0 {
        RecordedCut { time_micros: None, frame_digest: None, pending: None }
    } else {
        cut
    };
    if !permitted(through, private, cut, tail) { return None; }
    let mut bytes = Vec::new();
    append(&mut bytes, cut);
    bytes.extend_from_slice(tail);
    Some(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((cut, tail)) ==> {
            &&& bytes@ == body(cut) + tail@
            &&& admissible(through, private, cut, tail@)
        },
        forall |c: RecordedCut, suffix: Seq<u8>| bytes@ == #[trigger] (body(c) + suffix)
            ==> (out is Some <==> admissible(through, private, c, suffix)),
))]
pub(super) fn reopen(through: u64, private: bool, bytes: &[u8]) -> Option<(RecordedCut, &[u8])> {
    let decoded = split(bytes);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall |c: RecordedCut, suffix: Seq<u8>| bytes@ == #[trigger] (body(c) + suffix)
            implies decoded matches Some((got, rest)) && got == c && rest@ == suffix by {
            size(c, suffix);
            if let Some((got, rest)) = decoded {
                injective(c, got, suffix, rest@);
            }
        }
    }
    let (cut, tail) = decoded?;
    if !permitted(through, private, cut, tail) { return None; }
    Some((cut, tail))
}
