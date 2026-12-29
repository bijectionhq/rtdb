//! Staging stock counts a cell and part name once. Each protected
//! unit additionally carries its descriptor digest and a reverse key
//! containing the complete directory address.

#![allow(unexpected_cfgs)]

use rtdb_tx_derive::publication::PartKey;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn total(
    address: &PartKey, directory: Seq<u8>, body: u64, units: usize, extensions: u64,
) -> int {
    body as int + extensions + address.cell.wire().len() + address.name@.len()
        + units * (32 + (32 + 1 + directory.len()))
}

} // verus!

/// Charge the exact reverse entries. The receipt prefix is variable
/// width, even though its digest always occupies 32 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> total(address, directory@, body, units, extensions) <= u64::MAX,
        out matches Some(charge) ==> charge == total(address, directory@, body, units, extensions),
))]
pub(super) fn part_charge(
    address: &PartKey, directory: &[u8], body: u64, units: usize, extensions: u64,
) -> Option<u64> {
    let identity = (address.cell.encoded_len() as u64).checked_add(address.name.len() as u64)?;
    let base = body.checked_add(identity)?.checked_add(extensions)?;
    if units == 0 { return Some(base); }
    #[cfg(verus_keep_ghost)]
    proof! {
        let cost = directory@.len() + 65;
        assert(cost <= units * cost) by (nonlinear_arith) requires units >= 1;
    };
    let per_unit = (directory.len() as u64).checked_add(32 + 1 + 32)?;
    base.checked_add((units as u64).checked_mul(per_unit)?)
}
