#![allow(unexpected_cfgs)]

//! A resident run contains one 32-byte frame digest per physical
//! position. Compute offsets relative to the run, including its append
//! point, without ever constructing a successor of the last LSN.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 < base <= at && len % 32 == 0 && (at - base) * 32 <= len),
        out matches Some(i) ==> i as int == (at - base) * 32 && i % 32 == 0,
))]
fn offset(base: u64, at: u64, len: usize) -> Option<usize> {
    if base == 0 || at < base || len % 32 != 0 { return None; }
    let delta = at - base;
    if delta > (len / 32) as u64 { return None; }
    Some(delta as usize * 32)
}

/// Return every byte of the inclusive range, or no bytes at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 < base <= first <= last && bytes@.len() % 32 == 0
            && (last - base + 1) * 32 <= bytes@.len()),
        out matches Some(data) ==> data@ == bytes@.subrange((first - base) * 32, (last - base + 1) * 32),
))]
pub(super) fn window(bytes: &[u8], base: u64, first: u64, last: u64) -> Option<&[u8]> {
    let start = offset(base, first, bytes.len())?;
    let end = offset(base, last, bytes.len())?;
    if start > end || end == bytes.len() { return None; }
    Some(&bytes[start..end + 32])
}

/// The first retained position and the number of bytes to retire.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 < base && len % 32 == 0 && len > 0 && (floor - base) * 32 < len),
        out matches Some((first, skip)) ==> first == (if base < floor { floor } else { base })
            && skip as int == (first - base) * 32 && skip < len && skip % 32 == 0,
))]
pub(super) fn retain(base: u64, len: usize, floor: u64) -> Option<(u64, usize)> {
    let first = base.max(floor);
    let skip = offset(base, first, len)?;
    if skip == len { return None; }
    Some((first, skip))
}

pub(super) enum Admission {
    Separate,
    Append,
    Duplicate,
    Conflict,
}

/// The nearest run starting at or before `at` is the only one that
/// can contain it. Never introduce a second binding at a resident LSN.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Admission::Separate) == (0 < base <= at && bytes@.len() % 32 == 0
            && (at - base) * 32 > bytes@.len()),
        (out == Admission::Append) == (0 < base <= at && bytes@.len() % 32 == 0
            && (at - base) * 32 == bytes@.len()),
        (out == Admission::Duplicate) == (0 < base <= at && bytes@.len() % 32 == 0
            && (at - base + 1) * 32 <= bytes@.len()
            && bytes@.subrange((at - base) * 32, (at - base + 1) * 32) == digest@),
))]
pub(super) fn admit(bytes: &[u8], base: u64, at: u64, digest: &[u8; 32]) -> Admission {
    if base == 0 || at < base || bytes.len() % 32 != 0 { return Admission::Conflict; }
    match offset(base, at, bytes.len()) {
        None => Admission::Separate,
        Some(i) if i == bytes.len() => Admission::Append,
        Some(i) => {
            let existing = &bytes[i..i + 32];
            if existing == digest.as_slice() {
                #[cfg(verus_keep_ghost)]
                proof! { assert(existing@ =~= digest@); }
                Admission::Duplicate
            } else {
                Admission::Conflict
            }
        }
    }
}
