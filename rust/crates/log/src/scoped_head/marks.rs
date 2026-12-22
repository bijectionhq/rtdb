//! A stored restore mark has two strictly ordered endpoints. Ascending
//! order carries no cap instant. Descending order is followed by the
//! signed instant. No separate presence byte is required.

#![allow(unexpected_cfgs)]

use crate::head_word as word;
use rtdb_history::{basis::UndoneSpan, lineage::RestoreMark};
#[cfg(verus_keep_ghost)]
use crate::interval::{clear, covers, wins};
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn span(mark: RestoreMark) -> UndoneSpan {
    UndoneSpan { cap: mark.position, marker: mark.at }
}

pub(super) open spec fn history(prior: Seq<RestoreMark>) -> Seq<UndoneSpan> {
    prior.map_values(|m: RestoreMark| span(m))
}

pub(super) open spec fn canonical(mark: RestoreMark) -> bool {
    mark.position < mark.at && (mark.position != 0 || mark.cap.0 == i64::MIN)
}

#[verifier::opaque]
pub(super) open spec fn frame(mark: RestoreMark) -> Seq<u8> {
    if mark.cap.0 == i64::MIN {
        word::bytes(mark.position) + word::bytes(mark.at)
    } else {
        word::bytes(mark.at) + word::bytes(mark.position) + word::bytes(mark.cap.0 as u64)
    }
}

#[verifier::opaque]
pub(super) open spec fn first(raw: Seq<u8>) -> Option<(RestoreMark, Seq<u8>)> {
    if raw.len() < 16 {
        None
    } else {
        let a = word::value(raw);
        let b = word::value(raw.skip(8));
        if a < b {
            Some((RestoreMark { position: a, at: b, cap: Timestamp(i64::MIN) }, raw.skip(16)))
        } else if a == b || b == 0 || raw.len() < 24 {
            None
        } else {
            let t = word::value(raw.skip(16)) as i64;
            if t == i64::MIN { None } else {
                Some((RestoreMark { position: b, at: a, cap: Timestamp(t) }, raw.skip(24)))
            }
        }
    }
}

pub(super) proof fn recover(mark: RestoreMark, rest: Seq<u8>)
    requires canonical(mark),
    ensures
        first(frame(mark) + rest) == Some((mark, rest)),
        frame(mark).len() == if mark.cap.0 == i64::MIN { 16int } else { 24int },
{
    reveal(frame);
    reveal(first);
    word::value_bytes(mark.position);
    word::value_bytes(mark.at);
    let raw = frame(mark) + rest;
    if mark.cap.0 == i64::MIN {
        assert(raw.take(8) =~= word::bytes(mark.position));
        assert(raw.skip(8).take(8) =~= word::bytes(mark.at));
        assert(raw.skip(16) =~= rest);
    } else {
        let t = mark.cap.0;
        word::value_bytes(t as u64);
        assert(t as u64 as i64 == t) by (bit_vector);
        assert(raw.take(8) =~= word::bytes(mark.at));
        assert(raw.skip(8).take(8) =~= word::bytes(mark.position));
        assert(raw.skip(16).take(8) =~= word::bytes(t as u64));
        assert(raw.skip(24) =~= rest);
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == canonical(mark),
        out ==> final(bytes)@ == old(bytes)@ + frame(mark),
        !out ==> final(bytes)@ == old(bytes)@,
))]
pub(super) fn append(bytes: &mut Vec<u8>, mark: RestoreMark) -> bool {
    if !mark.span().valid() { return false; }
    if let Some(time) = mark.cap_time_micros() {
        bytes.extend_from_slice(&word::encode(mark.at));
        bytes.extend_from_slice(&word::encode(mark.position));
        bytes.extend_from_slice(&word::encode(time as u64));
    } else {
        if mark.cap.0 != i64::MIN { return false; }
        bytes.extend_from_slice(&word::encode(mark.position));
        bytes.extend_from_slice(&word::encode(mark.at));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(frame);
        assert(bytes@ =~= old(bytes)@ + frame(mark));
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> first(raw@) is Some,
        out matches Some((mark, tail)) ==> first(raw@) == Some((mark, tail@))
            && canonical(mark) && raw@ == frame(mark) + tail@,
))]
pub(super) fn split(raw: &[u8]) -> Option<(RestoreMark, &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(frame); reveal(first); }
    let (a, rest) = word::split(raw)?;
    let (b, tail) = word::split(rest)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(tail@ =~= raw@.skip(16)); }
    if a < b {
        let mark = RestoreMark { position: a, at: b, cap: Timestamp(i64::MIN) };
        #[cfg(verus_keep_ghost)]
        proof! { assert(raw@ =~= frame(mark) + tail@); }
        return Some((mark, tail));
    }
    if a == b || b == 0 { return None; }
    let (time, tail) = word::split(tail)?;
    if time as i64 == i64::MIN { return None; }
    let mark = RestoreMark { position: b, at: a, cap: Timestamp(time as i64) };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(time as i64 as u64 == time) by (bit_vector);
        assert(tail@ =~= raw@.skip(24));
        assert(raw@ =~= frame(mark) + tail@);
    }
    Some((mark, tail))
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn answers(
    prior: Seq<RestoreMark>, last: RestoreMark, position: u64, out: Option<RestoreMark>,
) -> bool {
    &&& out is None <==> !covers(span(last), position) && clear(history(prior), position, 0)
    &&& covers(span(last), position) ==> out == Some(last)
    &&& forall|i: int| !covers(span(last), position) && #[trigger] wins(history(prior), position, i)
        ==> out == Some(prior[i])
}
}

/// Prefer the authenticated last record. Only a position it leaves
/// visible can obtain an answer from the compact history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures answers(prior@, last, position, out),
))]
pub(super) fn undone(prior: &[RestoreMark], last: RestoreMark, position: u64) -> Option<RestoreMark> {
    if last.span().contains(position) { return Some(last); }
    let project = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == span(*mark)))]
        |mark: &RestoreMark| -> UndoneSpan { mark.span() }
    };
    let found = UndoneSpan::newest(
        prior, position, project,
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(history(prior@)) },
    )?;
    Some(*found)
}
