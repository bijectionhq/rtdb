//! Both head layouts store the same collection section. A nonzero
//! collected position takes one word. An armed claim takes three,
//! including the prior position even when it is zero.

#![allow(unexpected_cfgs)]

use crate::WitnessedDeadline;
use crate::head_word as big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const COLLECTED: u16 = 0x20;
pub(super) const CANDIDATE: u16 = 0x40;

type Pending = Option<(u64, WitnessedDeadline)>;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) proof fn masks()
    ensures COLLECTED == 0x20, CANDIDATE == 0x40, COLLECTED | CANDIDATE == 0x60,
{
    assert(32u16 | 64u16 == 96u16) by (bit_vector);
}

pub(super) open spec fn bits(before: u64, pending: Pending) -> u16 {
    if pending is Some { COLLECTED | CANDIDATE } else if before != 0 { COLLECTED } else { 0 }
}

pub(super) open spec fn body(before: u64, pending: Pending) -> Seq<u8> {
    match pending {
        Some((at, d)) => big_endian::bytes(before) + big_endian::bytes(at)
            + big_endian::bytes(d.instant().0 as u64),
        None if before > 0 => big_endian::bytes(before),
        _ => Seq::empty(),
    }
}

pub(super) open spec fn parse(raw: Seq<u8>, floor: u64, flags: u16)
    -> Option<(u64, Pending, Seq<u8>)>
{
    let present = flags & COLLECTED != 0;
    let armed = flags & CANDIDATE != 0;
    if !present {
        if armed { None } else { Some((0, None, raw)) }
    } else if raw.len() < 8 {
        None
    } else {
        let before = big_endian::value(raw);
        let tail = raw.skip(8);
        if before > floor {
            None
        } else if !armed {
            if before == 0 { None } else { Some((before, None, tail)) }
        } else if tail.len() < 16 {
            None
        } else {
            let at = big_endian::value(tail);
            let d = big_endian::value(tail.skip(8)) as i64;
            if before < at <= floor {
                Some((before, Some((at, WitnessedDeadline::exact(rtdb_value::timestamp::Timestamp(d)))),
                    tail.skip(8).skip(8)))
            } else {
                None
            }
        }
    }
}

proof fn peel(word: u64, suffix: Seq<u8>)
    ensures
        big_endian::value(big_endian::bytes(word) + suffix) == word,
        (big_endian::bytes(word) + suffix).skip(8) == suffix,
{
    big_endian::value_bytes(word);
    assert((big_endian::bytes(word) + suffix).skip(8) =~= suffix);
}

/// A bounded restart preserves every byte following the section.
/// Other flags cannot change the decoded claim.
pub(super) proof fn recover(
    before: u64, pending: Pending, floor: u64, rest: Seq<u8>, flags: u16,
)
    requires
        before <= floor,
        pending matches Some((at, _)) ==> before < at <= floor,
        flags & (COLLECTED | CANDIDATE) == bits(before, pending),
    ensures
        parse(body(before, pending) + rest, floor, flags) == Some((before, pending, rest)),
        body(before, pending).len() == if pending is Some { 24int } else if before == 0 { 0int } else { 8int },
{
    masks();
    assert((flags & 96u16 == 0 ==> flags & 32u16 == 0 && flags & 64u16 == 0)
        && (flags & 96u16 == 32 ==> flags & 32u16 != 0 && flags & 64u16 == 0)
        && (flags & 96u16 == 96 ==> flags & 32u16 != 0 && flags & 64u16 != 0))
        by (bit_vector);
    if let Some((at, d)) = pending {
        let t = d.instant().0;
        d.from_instant();
        assert(t as u64 as i64 == t) by (bit_vector);
        let last = big_endian::bytes(t as u64) + rest;
        let claim = big_endian::bytes(at) + last;
        assert(body(before, pending) + rest =~= big_endian::bytes(before) + claim);
        peel(before, claim);
        peel(at, last);
        peel(t as u64, rest);
    } else if before != 0 {
        peel(before, rest);
    } else {
        assert(body(before, pending) + rest =~= rest);
    }
}

}

/// The bounded layout stores the two returned bits in its flags.
/// In the inline layout the section length determines the bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == bits(before, pending),
        final(data)@ == old(data)@ + body(before, pending),
))]
pub(super) fn append(data: &mut Vec<u8>, before: u64, pending: Pending) -> u16 {
    if before == 0 && pending.is_none() {
        return 0;
    }
    data.extend_from_slice(&big_endian::encode(before));
    let Some((at, until)) = pending else { return COLLECTED; };
    data.extend_from_slice(&big_endian::encode(at));
    data.extend_from_slice(&big_endian::encode(until.as_micros() as u64));
    COLLECTED | CANDIDATE
}

/// Consume exactly the flagged section. The following bytes belong
/// to the retained deadlines and control evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (parse(input@, floor, flags) is Some),
        out matches Some((before, pending, rest)) ==> parse(input@, floor, flags) == Some((before, pending, rest@)),
        out matches Some((before, _, _)) ==> before <= floor,
        out matches Some((before, Some((at, _)), _)) ==> before < at <= floor,
        out matches Some((before, pending, rest)) ==> input@ == body(before, pending) + rest@,
        out matches Some((before, pending, _)) ==> flags & (COLLECTED | CANDIDATE) == bits(before, pending),
))]
pub(super) fn read(input: &[u8], floor: u64, flags: u16) -> Option<(u64, Pending, &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! {
        let c = COLLECTED;
        let d = CANDIDATE;
        assert(flags & (c | d) == (if flags & c == 0 {
            if flags & d == 0 { 0u16 } else { d }
        } else if flags & d == 0 { c } else { c | d })) by (bit_vector)
            requires c == 32u16, d == 64u16;
    }
    if flags & COLLECTED == 0 {
        return if flags & CANDIDATE == 0 { Some((0, None, input)) } else { None };
    }
    let (before, tail) = big_endian::split(input)?;
    if before > floor {
        return None;
    }
    if flags & CANDIDATE == 0 {
        return if before == 0 { None } else { Some((before, None, tail)) };
    }
    let (at, tail) = big_endian::split(tail)?;
    if at <= before || at > floor {
        return None;
    }
    let (word, rest) = big_endian::split(tail)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(word as i64 as u64 == word) by (bit_vector); }
    let until = WitnessedDeadline::from_micros(word as i64);
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= body(before, Some((at, until))) + rest@); }
    Some((before, Some((at, until)), rest))
}

/// Inline annexes end the section at the optional retained digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == ({
            let flags = if input@.len() == 0 { 0u16 }
                else if input@.len() == 8 { COLLECTED } else { COLLECTED | CANDIDATE };
            &&& (input@.len() == 0 || input@.len() == 8 || input@.len() == 24)
            &&& parse(input@, floor, flags) is Some
        }),
        out matches Some((before, pending)) ==> input@ == body(before, pending) && before <= floor,
        out matches Some((before, Some((at, _)))) ==> before < at <= floor,
))]
pub(super) fn inline(input: &[u8], floor: u64) -> Option<(u64, Pending)> {
    let flags = match input.len() {
        0 => 0,
        8 => COLLECTED,
        24 => COLLECTED | CANDIDATE,
        _ => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        masks();
        assert(0u16 & 96u16 == 0u16 && 32u16 & 96u16 == 32u16 && 96u16 & 96u16 == 96u16)
            by (bit_vector);
    }
    let (before, pending, _) = read(input, floor, flags)?;
    Some((before, pending))
}
