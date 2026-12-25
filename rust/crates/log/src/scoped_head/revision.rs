//! A scoped head and its private restore wrapper have one sequence of
//! successful conditional writes. The logical head version may repeat
//! after cancellation. The revision in the outer object cannot.

#![allow(unexpected_cfgs)]

use crate::head_word as big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const PREFIX: usize = 21;
pub(super) const WIDTH: usize = 16;
const END: usize = PREFIX + WIDTH;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Failure {
    Short,
    Exhausted,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn ordinal(high: u64, low: u64) -> int {
    high as int * 18446744073709551616 + low as int
}

pub(super) open spec fn number(raw: Seq<u8>) -> int
    recommends raw.len() >= 37,
{
    ordinal(big_endian::value(raw.skip(21)), big_endian::value(raw.skip(29)))
}

pub(super) open spec fn start(prior: Option<&[u8]>) -> int {
    match prior {
        None => -1,
        Some(raw) => number(raw@),
    }
}

pub(super) open spec fn readable(prior: Option<&[u8]>) -> bool {
    prior matches Some(raw) ==> raw@.len() >= 37
}

pub(super) proof fn bounds(raw: Seq<u8>)
    requires raw.len() >= 37,
    ensures 0 <= number(raw) <= u128::MAX,
{}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> raw@.len() >= 37,
        out matches Some((h, l)) ==> ordinal(h, l) == number(raw@),
))]
fn read(raw: &[u8]) -> Option<(u64, u64)> {
    if raw.len() < END { return None; }
    let (high, low_bytes) = big_endian::split(&raw[PREFIX..])?;
    let (low, _) = big_endian::split(low_bytes)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(low_bytes@ =~= raw@.skip(29));
    }
    Some((high, low))
}

/// Count the current comparison and all writes still needed to finish.
/// Only the last high word can leave fewer than a u64 of writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (raw@.len() >= 37 && number(raw@) + needed <= u128::MAX),
))]
pub(super) fn room(raw: &[u8], needed: u64) -> bool {
    let Some((high, low)) = read(raw) else { return false; };
    high != u64::MAX || low <= u64::MAX - needed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Err(Failure::Short) <==> !readable(prior),
        out matches Err(Failure::Exhausted) <==> readable(prior) && start(prior) == u128::MAX,
        out matches Ok((h, l)) ==> readable(prior) && ordinal(h, l) == start(prior) + 1,
))]
fn successor(prior: Option<&[u8]>) -> Result<(u64, u64), Failure> {
    let Some(raw) = prior else { return Ok((0, 0)); };
    let (high, low) = read(raw).ok_or(Failure::Short)?;
    if let Some(next) = low.checked_add(1) {
        Ok((high, next))
    } else {
        Ok((high.checked_add(1).ok_or(Failure::Exhausted)?, 0))
    }
}

/// Stamp the complete object immediately before its conditional put.
/// A short input or exhausted counter leaves the proposed bytes intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Err(Failure::Short) <==> !readable(prior) || old(next)@.len() < 37,
        out matches Err(Failure::Exhausted) <==> readable(prior) && old(next)@.len() >= 37 && start(prior) == u128::MAX,
        out is Err ==> final(next)@ == old(next)@,
        out is Ok ==> readable(prior) && old(next)@.len() >= 37
            && final(next)@.len() == old(next)@.len()
            && final(next)@.take(21) == old(next)@.take(21)
            && final(next)@.skip(37) == old(next)@.skip(37)
            && number(final(next)@) == start(prior) + 1,
))]
pub(super) fn stamp(prior: Option<&[u8]>, next: &mut [u8]) -> Result<(), Failure> {
    if next.len() < END { return Err(Failure::Short); }
    let (high, low) = successor(prior)?;
    next[PREFIX..PREFIX + 8].copy_from_slice(&big_endian::encode(high));
    next[PREFIX + 8..END].copy_from_slice(&big_endian::encode(low));
    #[cfg(verus_keep_ghost)]
    proof! {
        big_endian::value_bytes(high);
        big_endian::value_bytes(low);
        assert(next@.skip(21).take(8) =~= big_endian::bytes(high));
        assert(next@.skip(29).take(8) =~= big_endian::bytes(low));
        big_endian::bytes_value(next@.skip(21));
        big_endian::bytes_value(next@.skip(29));
        big_endian::value_bytes(big_endian::value(next@.skip(21)));
        big_endian::value_bytes(big_endian::value(next@.skip(29)));
    }
    Ok(())
}
