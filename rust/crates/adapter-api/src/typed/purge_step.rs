//! When the parts of a typed purge receipt fit each other.
//!
//! `verification/verus/w23_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Every position is above all that stand before it.
pub open spec fn rising(positions: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < positions.len() ==> #[trigger] positions[i] < #[trigger] positions[j]
}

/// The holds that a receipt may state beside its log line.
pub open spec fn admits(in_order: bool, holds: nat, pending: bool) -> bool { in_order && (holds == 0 || pending) }

/// Something that may have a time has none after `observed`.
pub open spec fn dated_by(at: Option<i64>, observed: i64) -> bool { at is None || at->0 <= observed }

/// A retirement stands above the erase that it covers.
pub open spec fn covered(erased: u64, floor: u64) -> bool { erased < floor }
}

/// Whether the positions rise from each to the next, so none is stated twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rising(positions@)))]
pub(super) fn positions_rise(positions: &[u64]) -> bool {
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at, at == 1 || at <= positions@.len(),
            forall|i: int, j: int| 0 <= i < j < at && j < positions@.len()
                ==> #[trigger] positions@[i] < #[trigger] positions@[j],
        decreases positions@.len() - at,
    ))]
    while at < positions.len() {
        if positions[at - 1] >= positions[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(positions@[at - 1] >= positions@[at as int]); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < at + 1 && j < positions@.len()
                implies #[trigger] positions@[i] < #[trigger] positions@[j] by {
                if j == at && i < at - 1 { assert(positions@[i] < positions@[at - 1]); }
            }
        }
        at += 1;
    }
    true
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

/// Whether a retirement covers the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered(erased, floor)))]
pub(super) fn is_retired(erased: u64, floor: u64) -> bool {
    erased < floor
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

/// Whether something that may have a time had it by `observed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> dated_by(at, observed)))]
pub(super) fn happened_by(at: Option<i64>, observed: i64) -> bool {
    match at {
        Some(at) => at <= observed,
        None => true,
    }
}

/// Whether the times of a receipt are in order: asked for, then erased, then observed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> dated_by(requested, erased) && dated_by(Some(erased), observed),
))]
pub(super) fn times_in_order(requested: Option<i64>, erased: i64, observed: i64) -> bool {
    happened_by(requested, erased) && erased <= observed
}

/// Whether a decoded receipt stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> well_formed && in_order && lines && regions))]
pub(super) fn receipt_stands(well_formed: bool, in_order: bool, lines: bool, regions: bool) -> bool {
    well_formed && in_order && lines && regions
}
