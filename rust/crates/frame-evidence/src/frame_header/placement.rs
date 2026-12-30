#![allow(unexpected_cfgs)]

//! Physical membership is independent of the frame's signed version offset.
//! A birth seals exactly the first record. A continuing frame may also be
//! first, for example after a writer change.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 < base <= previous + 1 && previous < last <= allowed
            && index < last - previous && (!birth || last == base)),
        out matches Some(at) ==> at as int == previous + 1 + index,
))]
pub(super) fn position(base: u64, allowed: u64, previous: u64, last: u64, index: u64, birth: bool) -> Option<u64> {
    if base == 0 || previous < base - 1 || previous >= last || last > allowed
        || index >= last - previous || (birth && last != base)
    {
        return None;
    }
    Some(previous + 1 + index)
}

/// Only a fresh creation has an initial writer epoch. A fork can have
/// a predecessor and must still name this segment's child database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (database == child && match created {
            Some(epoch) => empty && database != 0 && epoch != 0,
            None => true,
        }),
))]
pub(super) fn origin(database: u128, child: u128, created: Option<u64>, empty: bool) -> bool {
    if database != child { return false; }
    match created {
        Some(epoch) => empty && child != 0 && epoch != 0,
        None => true,
    }
}

/// The index that selects the physical member also selects its evidence.
/// A receipt names every tag of its batch, so the batch limit of 4096 records bounds it.
/// Decode only for this batch's segment. Hand the exact decoded opening to
/// the inclusion check only if its header reproduces all the supplied bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        segment == batch && tags@.len() <= 4096 ==> call_requires(decode, (header, index)),
        forall |opening: H, at: u64| call_requires(verify, (opening, at, index, tags)),
    ensures
        if segment != batch || tags@.len() > 4096 {
            out == Err(seal)
        } else {
            exists |d: Option<(H, Vec<u8>, Option<u64>)>| #[trigger] call_ensures(decode, (header, index), d) &&
                match d {
                    Some((opening, bytes, member)) if bytes@ == header@ => match member {
                        Some(at) => call_ensures(verify, (opening, at, index, tags), out),
                        None => out == Err(seal),
                    },
                    _ => out == Err(malformed),
                }
        },
))]
pub(crate) fn open_receipt<H, R, E>(
    segment: u128, batch: u128, header: &[u8], index: u64, tags: &[[u8; 32]],
    seal: E, malformed: E,
    decode: impl FnOnce(&[u8], u64) -> Option<(H, Vec<u8>, Option<u64>)>,
    verify: impl FnOnce(H, u64, u64, &[[u8; 32]]) -> Result<R, E>,
) -> Result<R, E> {
    if segment != batch || tags.len() > 4096 {
        return Err(seal);
    }
    let decoded = decode(header, index);
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(decode, (header, index), decoded)); };
    let Some((opening, bytes, member)) = decoded else { return Err(malformed); };
    if bytes.as_slice() != header { return Err(malformed); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= header@); };
    let Some(at) = member else { return Err(seal); };
    verify(opening, at, index, tags)
}
