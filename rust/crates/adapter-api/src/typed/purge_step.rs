//! When the parts of a typed purge receipt fit each other.
//!
//! `verification/verus/w23_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The holds that a receipt may state beside its log line.
pub open spec fn admits(in_order: bool, holds: nat, pending: bool) -> bool { in_order && (holds == 0 || pending) }
}

/// Whether a log line has to state what still holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_log && is_pending))]
pub(super) fn log_is_held(is_log: bool, is_pending: bool) -> bool {
    is_log && is_pending
}

/// Whether the stated holds stand: one for each database in order, and none beside a settled log line.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admits(in_order, holds as nat, pending)))]
pub(super) fn holds_admitted(in_order: bool, holds: usize, pending: bool) -> bool {
    in_order && (holds == 0 || pending)
}

/// Whether the family begins with the database of the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first == Some(issuer)))]
pub(super) fn leads_family(first: Option<u128>, issuer: u128) -> bool {
    match first {
        Some(first) => first == issuer,
        None => false,
    }
}

/// Whether a member's discharge is of this erase and of a database that the receipt names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stated == erased && named))]
pub(super) fn member_fits(stated: u64, erased: u64, named: bool) -> bool {
    stated == erased && named
}

/// Whether the receipt states a mask of the family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes > 0))]
pub(super) fn states_mask(bytes: usize) -> bool {
    bytes != 0
}

/// An absent mask has no bytes. A present mask always has all 32, including a zero digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match *mask {
        None => out@.len() == 0,
        Some(digest) => out@ == digest@,
    },
))]
pub(super) fn write_mask(mask: &Option<[u8; 32]>) -> &[u8] {
    match mask {
        None => &[],
        Some(digest) => digest.as_slice(),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct MaskWidth;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok(None) <==> bytes@.len() == 0,
        out is Err <==> (bytes@.len() != 0 && bytes@.len() != 32),
        out matches Ok(Some(digest)) ==> digest@ == bytes@,
))]
pub(super) fn read_mask(bytes: &[u8]) -> Result<Option<[u8; 32]>, MaskWidth> {
    if !states_mask(bytes.len()) { return Ok(None); }
    if bytes.len() != 32 { return Err(MaskWidth); }
    let mut digest = [0u8; 32];
    digest.copy_from_slice(bytes);
    Ok(Some(digest))
}

/// Purge surfaces reserve wire numbers 6 through 11. The table has no placeholders for them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (1 <= tag <= 5 || 12 <= tag <= 15),
    out matches Some(slot) ==> slot < 9 && tag == (if slot < 5 { slot as int + 1 } else { slot as int + 7 }),
))]
pub(super) const fn surface_slot(tag: i32) -> Option<usize> {
    if 1 <= tag && tag <= 5 { return Some((tag - 1) as usize); }
    if 12 <= tag && tag <= 15 { return Some((tag - 7) as usize); }
    None
}

/// Log holds have contiguous, one-based wire numbers. Zero establishes no reason.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 1 <= tag <= 11,
    out matches Some(slot) ==> slot < 11 && tag == slot as int + 1,
))]
pub(super) const fn hold_slot(tag: i32) -> Option<usize> {
    if tag < 1 || tag > 11 { return None; }
    Some((tag - 1) as usize)
}
